#include "call_stack.h"
#include "compile.h"
#include "registry_helpers.h"

#include <ydb/library/wasm/api/bytecode.h>
#include <ydb/library/wasm/api/function.h>
#include <ydb/library/wasm/api/pointer.h>
#include <ydb/library/wasm/api/type_builder.h>
#include <ydb/library/wasm/engine/wavm_private_imports.h>

#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/string/printf.h>

#include <array>
#include <bit>
#include <limits>

namespace {

// Bump allocator used when a UDF has empty required_libraries.
// CreateEmptyImage alone has host intrinsics but no RuntimeLibraryInstance_
// with wasm malloc/free; compartment->AllocateBytes needs those exports.
//
// Use the compartment memory layout: its heap starts above module static
// storage and the guest stack. A fixed 64 KiB break overlaps coroutine arenas
// in libc-free modules and corrupts arguments during repeated calls.
//
// malloc goes through "sbrk" rather than bumping the heap global directly,
// because the host moves that same break past regions it pins into linear
// memory (see IWebAssemblyCompartment::ReserveGuestHeapBelow). A stub without
// "sbrk" would let the resident cache and malloc hand out the same bytes.
//
// That fence leaves the break at the top of linear memory, so "sbrk" has to
// grow memory itself before handing anything out -- a pure pointer bump would
// return an offset the guest cannot store to. Real libc sbrk does the same.
constexpr TStringBuf DefaultRegistrySdkWast = R"WAST(
(module
    (import "env" "memory" (memory i64 8 2097152))
    (import "env" "__heap_base" (global $heap_base (mut i64)))
    (global $heap (mut i64) (i64.const 0))
    (func $sbrk (param $n i64) (result i64)
        (local $p i64)
        (local $break i64)
        (local $pages i64)
        ;; Initialize lazily: mutable layout globals cannot be used in a
        ;; constant initializer. Both malloc and a first host fence go here.
        (if (i64.eqz (global.get $heap))
            (then (global.set $heap (global.get $heap_base))))
        (local.set $p (global.get $heap))
        (local.set $break
            (i64.and
                (i64.add (i64.add (local.get $p) (local.get $n)) (i64.const 7))
                (i64.const -8)))
        (local.set $pages
            (i64.sub
                (i64.shr_u
                    (i64.add (local.get $break) (i64.const 65535))
                    (i64.const 16))
                (memory.size)))
        (if (i64.gt_s (local.get $pages) (i64.const 0))
            (then
                (if (i64.eq (memory.grow (local.get $pages)) (i64.const -1))
                    (then (return (i64.const -1))))))
        (global.set $heap (local.get $break))
        (local.get $p)
    )
    (func $malloc (param $n i64) (result i64)
        (call $sbrk (local.get $n))
    )
    (func $free (param $p i64))
    (export "sbrk" (func $sbrk))
    (export "malloc" (func $malloc))
    (export "free" (func $free))
)
)WAST";

NYdb::NWasm::TModuleBytecode MakeDefaultRegistrySdkBytecode() {
    using namespace NKikimr::NUdfStore::NWasm;
    using namespace NYdb::NWasm;
    const auto objectCode = CompileModuleObjectCode(DefaultRegistrySdkWast, EBytecodeFormat::HumanReadable);
    return MakeModuleBytecode(DefaultRegistrySdkWast, objectCode, EBytecodeFormat::HumanReadable);
}

}   // namespace

namespace NKikimr::NUdfStore::NWasm {

using namespace NYdb::NWasm;

NYdb::NWasm::TModuleBytecode MakeModuleBytecode(TStringBuf wasmData, TStringBuf objectCode, NYdb::NWasm::EBytecodeFormat format)
{
    TModuleBytecode bytecode;
    bytecode.Format = format;
    bytecode.Data = TSharedRef::FromString(TString(wasmData));
    if (!objectCode.empty()) {
        bytecode.ObjectCode = TSharedRef::FromString(TString(objectCode));
    }
    return bytecode;
}

void AddPrecompiledModule(IWebAssemblyCompartment* compartment, const TModuleBytecode& bytecode, TStringBuf name)
{
    if (!bytecode.ObjectCode) {
        ythrow yexception() << "Precompiled module object code is required for '" << name << "'";
    }
    compartment->AddPrecompiledModule(bytecode, name);
}

std::unique_ptr<IWebAssemblyCompartment> CreateRegistryCompartment(const TVector<TNamedModuleBytecode>& libraries)
{
    // CreateImageFromSdk clones from a process-wide cache (first call is slow,
    // later Acquires are cheap). MinimalRuntime must not be used — it lacks
    // AllocateBytes / ThrowException.
    //
    // Empty required_libraries: install a default bump-allocator as "env"
    // (CreateEmptyImage alone has host intrinsics but no RuntimeLibraryInstance_
    // with wasm malloc/free that compartment->AllocateBytes needs).
    const TModuleBytecode* sdkBytecode = nullptr;
    static const auto defaultSdk = MakeDefaultRegistrySdkBytecode();
    if (libraries.empty()) {
        sdkBytecode = &defaultSdk;
    } else {
        for (const auto& library : libraries) {
            if (!library.Bytecode.ObjectCode) {
                ythrow yexception() << "Precompiled object code is required for library '" << library.Name << "'";
            }
        }
        sdkBytecode = &libraries.front().Bytecode;
    }

    auto compartment = CreateImageFromSdk(*sdkBytecode);
    for (size_t i = 1; i < libraries.size(); ++i) {
        AddPrecompiledModule(compartment.get(), libraries[i].Bytecode, libraries[i].Name);
    }
    return compartment;
}

ui32 CheckedAbiLength(size_t size, TStringBuf what) {
    if (size > std::numeric_limits<ui32>::max()) {
        ythrow yexception() << what << " length " << size << " exceeds ABI ui32 limit (" << std::numeric_limits<ui32>::max() << ")";
    }
    return static_cast<ui32>(size);
}

TCurrentCompartmentGuard::TCurrentCompartmentGuard(IWebAssemblyCompartment* compartment)
    : Previous_(GetCurrentCompartment())
{
    SetCurrentCompartment(compartment);
}

TCurrentCompartmentGuard::~TCurrentCompartmentGuard() {
    SetCurrentCompartment(Previous_);
}

namespace {

std::string ReadGuestExceptionMessage(IWebAssemblyCompartment* compartment, void* runtimeFunction, const WAVM::Runtime::Exception* exception)
{
    if (WAVM::Runtime::describeExceptionType(WAVM::Runtime::getExceptionType(exception)) != "__cpp_exception") {
        return {};
    }

    // An opt-in export in the throwing module decodes the C++ ABI's unwind
    // pointer. The host cannot interpret arbitrary guest C++ object layouts.
    void* messageFunction = compartment->GetFunctionInSameModule(runtimeFunction, "__ydb_wasm_exception_message");
    if (!messageFunction) {
        return {};
    }

    const std::array<EWebAssemblyValueType, 1> argumentTypes = { EWebAssemblyValueType::UintPtr };
    const auto runtimeType = GetTypeId(
        /*intrinsic*/ false, EWebAssemblyValueType::UintPtr, TRange(argumentTypes.data(), argumentTypes.size()));
    TWavmPodValue argument{};
    TWavmPodValue result{};
    argument.Data = WAVM::Runtime::getExceptionArgument(exception, 0).u64;
    NYdb::NWasm::NDetail::WavmInvoke(compartment, runtimeType, messageFunction, &result, TRange(&argument, 1));

    if (!result.Data) {
        return {};
    }

    constexpr size_t maxMessageLength = 4096;
    std::string message;
    for (size_t i = 0; i < maxMessageLength; ++i) {
        if (result.Data > std::numeric_limits<ui64>::max() - i) {
            return {};
        }
        const auto* character = static_cast<const char*>(compartment->GetHostPointer(result.Data + i, 1));
        if (!*character) {
            return message;
        }
        message.push_back(*character);
    }
    return message + "...";
}

}   // namespace

void InvokeUdfExport(IWebAssemblyCompartment* compartment, void* runtimeFunction, const TString& functionNameForErrors, uintptr_t context,
    uintptr_t result, std::span<const uintptr_t> args)
{
    if (runtimeFunction == nullptr) {
        ythrow yexception() << "Unknown wasm export: " << functionNameForErrors;
    }

    constexpr size_t kMaxArgs = 32;
    constexpr size_t kImplicitArgs = 2;   // context and result slot
    if (args.size() > kMaxArgs - kImplicitArgs) {
        ythrow yexception() << "Too many wasm UDF arguments: " << args.size();
    }

    const size_t totalArgs = kImplicitArgs + args.size();
    // Every bridge export uses the same pointer-only ABI, keyed by its arity.
    static const auto runtimeTypes = [] {
        std::array<TWebAssemblyRuntimeType, kMaxArgs + 1> types{};
        std::array<EWebAssemblyValueType, kMaxArgs> params;
        params.fill(EWebAssemblyValueType::UintPtr);
        for (size_t i = kImplicitArgs; i <= kMaxArgs; ++i) {
            types[i] = GetTypeId(false, EWebAssemblyValueType::Void, TRange(params.data(), i));
        }
        return types;
    }();
    const auto runtimeType = runtimeTypes[totalArgs];

    std::array<TWavmPodValue, kMaxArgs> wavmArgs{};
    wavmArgs[0].Data = context;
    wavmArgs[1].Data = result;
    for (size_t i = 0; i < args.size(); ++i) {
        wavmArgs[kImplicitArgs + i].Data = args[i];
    }

    try {
        NYdb::NWasm::NDetail::WavmInvoke(compartment, runtimeType, runtimeFunction, /*result*/ nullptr, TRange(wavmArgs.data(), totalArgs));
    } catch (WAVM::Runtime::Exception* exception) {
        // Type/args from WAVM, but only user wasm frames in the stack (like ThrowException).
        std::string message = WAVM::Runtime::describeException(exception);
        const auto stackPos = message.find("\nCall stack:");
        if (stackPos != std::string::npos) {
            message.resize(stackPos);
        }
        try {
            const auto guestMessage = ReadGuestExceptionMessage(compartment, runtimeFunction, exception);
            if (!guestMessage.empty()) {
                message += ": " + guestMessage;
            }
        } catch (WAVM::Runtime::Exception* nestedException) {
            WAVM::Runtime::destroyException(nestedException);
        } catch (const std::exception&) {
            // A malformed or absent guest diagnostic must not hide the original exception.
        }
        TString stack;
        try {
            stack = FormatUserWasmCallStack(WAVM::Runtime::getExceptionCallStack(exception));
        } catch (const std::exception& ex) {
            stack = TStringBuilder() << "<wasm call stack unavailable: " << ex.what() << ">\n";
        } catch (...) {
            stack = "<wasm call stack unavailable>\n";
        }
        WAVM::Runtime::destroyException(exception);

        // Plain throw: do not prefix with registry_helpers.cpp:line for users.
        throw yexception() << "WAVM runtime exception while calling \"" << functionNameForErrors << "\": " << message << "\n\n" << stack;
    }
}

void InvokeUdfExport(
    IWebAssemblyCompartment* compartment, const TString& functionName, uintptr_t context, uintptr_t result, const TVector<uintptr_t>& args)
{
    InvokeUdfExport(compartment, compartment->GetFunction(std::string(functionName)), functionName, context, result, args);
}

namespace {

EWasmExportValueType ConvertExportValueType(WAVM::IR::ValueType type) {
    switch (type) {
        case WAVM::IR::ValueType::i32:
            return EWasmExportValueType::I32;
        case WAVM::IR::ValueType::i64:
            return EWasmExportValueType::I64;
        case WAVM::IR::ValueType::f32:
            return EWasmExportValueType::F32;
        case WAVM::IR::ValueType::f64:
            return EWasmExportValueType::F64;
        default:
            return EWasmExportValueType::Other;
    }
}

void CollectFunctionExports(const WAVM::IR::Module& module, THashMap<TString, TWasmExportSignature>& exports)
{
    for (const auto& exportItem : module.exports) {
        if (exportItem.kind != WAVM::IR::ExternKind::function) {
            continue;
        }
        // Function exports index the joint import+definition space; the type
        // they name is an index into the module's type section.
        const auto& functionType = module.types[module.functions.getType(exportItem.index).index];
        TWasmExportSignature signature{
            .ParamCount = functionType.params().size(),
            .ResultCount = functionType.results().size(),
        };
        signature.ParamTypes.reserve(signature.ParamCount);
        for (const auto param : functionType.params()) {
            signature.ParamTypes.push_back(ConvertExportValueType(param));
        }
        exports[TString(exportItem.name)] = std::move(signature);
    }
}

}   // namespace

const char* WasmExportValueTypeAsStr(EWasmExportValueType type) {
    switch (type) {
        case EWasmExportValueType::I32:
            return "i32";
        case EWasmExportValueType::I64:
            return "i64";
        case EWasmExportValueType::F32:
            return "f32";
        case EWasmExportValueType::F64:
            return "f64";
        case EWasmExportValueType::Other:
            return "<unsupported>";
    }
    return "<unsupported>";
}

THashMap<TString, TWasmExportSignature> CollectWasmExports(TStringBuf bytes, EBytecodeFormat format)
{
    THashMap<TString, TWasmExportSignature> exports;

    using namespace WAVM;
    using namespace WAVM::IR;

    if (format == EBytecodeFormat::HumanReadable) {
        Module module;
        module.featureSpec.memory64 = true;
        module.featureSpec.table64 = true;
        module.featureSpec.exceptionHandling = true;
        std::vector<WAST::Error> errors;
        if (!WAST::parseModule(bytes.data(), bytes.size() + 1, module, errors)) {
            ythrow yexception() << "Failed to parse WAST module";
        }
        CollectFunctionExports(module, exports);
        return exports;
    }

    auto featureSpec = FeatureSpec();
    featureSpec.memory64 = true;
    featureSpec.table64 = true;
    featureSpec.exceptionHandling = true;
    auto loadError = WASM::LoadError();
    Runtime::ModuleRef wasmModule;
    if (!Runtime::loadBinaryModule(std::bit_cast<const U8*>(bytes.data()), bytes.size(), wasmModule, featureSpec, &loadError))
    {
        ythrow yexception() << "Failed to load wasm binary module: " << loadError.message;
    }
    CollectFunctionExports(Runtime::getModuleIR(wasmModule), exports);
    return exports;
}

}   // namespace NKikimr::NUdfStore::NWasm
