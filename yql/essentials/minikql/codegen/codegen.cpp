#include "codegen.h"
#include "codegen_target.h"
Y_PRAGMA_DIAGNOSTIC_PUSH
Y_PRAGMA("GCC diagnostic ignored \"-Wbitwise-instead-of-logical\"")
#include "codegen_llvm_deps.h" // Y_IGNORE
Y_PRAGMA_DIAGNOSTIC_POP
#include <contrib/libs/re2/re2/re2.h>

#include <util/generic/maybe.h>
#include <util/generic/singleton.h>
#include <util/generic/hash_set.h>
#include <util/generic/hash.h>
#include <util/generic/yexception.h>
#include <util/generic/strbuf.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/stream/format.h>
#include <util/system/defaults.h>
#include <util/system/platform.h>
#include <util/datetime/base.h>

#if defined(_asan_enabled_)
extern "C" void __asan_init();
extern "C" void __asan_version_mismatch_check_v8();
extern "C" void __asan_register_elf_globals(uintptr_t* flag, void* start, void* stop);
extern "C" void __asan_unregister_elf_globals(uintptr_t* flag, void* start, void* stop);
#endif

#if defined(_msan_enabled_)

extern __thread unsigned long long __msan_param_tls[];
extern __thread unsigned int __msan_param_origin_tls[];
extern __thread unsigned long long __msan_retval_tls[];
extern __thread unsigned int __msan_retval_origin_tls;
extern __thread unsigned long long __msan_va_arg_tls[];
extern __thread unsigned int __msan_va_arg_origin_tls[];
extern __thread unsigned long long __msan_va_arg_overflow_size_tls;
extern __thread unsigned int __msan_origin_tls;

namespace {

// See https://github.com/google/sanitizers/wiki/MemorySanitizerJIT
// for information on making MSan, C++, and JIT compatible.
enum class TMSanTLS {
    Param = 1,         // __msan_param_tls
    ParamOrigin,       // __msan_param_origin_tls
    Retval,            // __msan_retval_tls
    RetvalOrigin,      // __msan_retval_origin_tls
    VaArg,             // __msan_va_arg_tls
    VaArgOrigin,       // __msan_va_arg_origin_tls
    VaArgOverflowSize, // __msan_va_arg_overflow_size_tls
    Origin             // __msan_origin_tls
};

static void* GetTLSAddress(void* control) {
    auto tlsIndex = static_cast<TMSanTLS>(reinterpret_cast<uintptr_t>(control));
    switch (tlsIndex) {
        case TMSanTLS::Param:
            return reinterpret_cast<void*>(&__msan_param_tls);
        case TMSanTLS::ParamOrigin:
            return reinterpret_cast<void*>(&__msan_param_origin_tls);
        case TMSanTLS::Retval:
            return reinterpret_cast<void*>(&__msan_retval_tls);
        case TMSanTLS::RetvalOrigin:
            return reinterpret_cast<void*>(&__msan_retval_origin_tls);
        case TMSanTLS::VaArg:
            return reinterpret_cast<void*>(&__msan_va_arg_tls);
        case TMSanTLS::VaArgOrigin:
            return reinterpret_cast<void*>(&__msan_va_arg_origin_tls);
        case TMSanTLS::VaArgOverflowSize:
            return reinterpret_cast<void*>(&__msan_va_arg_overflow_size_tls);
        case TMSanTLS::Origin:
            return reinterpret_cast<void*>(&__msan_origin_tls);
        default:
            Y_ENSURE(false, "Unknown TLS variable");
            return nullptr;
    }
}

} // namespace

#endif

#if !defined(_win_) || defined(__clang__)
extern "C" void __divti3();      // NOLINT(readability-identifier-naming)
extern "C" void __fixdfti();     // NOLINT(readability-identifier-naming)
extern "C" void __fixsfti();     // NOLINT(readability-identifier-naming)
extern "C" void __fixunsdfti();  // NOLINT(readability-identifier-naming)
extern "C" void __floattidf();   // NOLINT(readability-identifier-naming)
extern "C" void __floattisf();   // NOLINT(readability-identifier-naming)
extern "C" void __floatuntidf(); // NOLINT(readability-identifier-naming)
extern "C" void __floatuntisf(); // NOLINT(readability-identifier-naming)
extern "C" void __modti3();      // NOLINT(readability-identifier-naming)
extern "C" void __muloti4();     // NOLINT(readability-identifier-naming)
extern "C" void __udivti3();     // NOLINT(readability-identifier-naming)
extern "C" void __umodti3();     // NOLINT(readability-identifier-naming)
#else
    #include <yql/essentials/public/decimal/yql_decimal.h>
    #define CRT_HAS_128BIT
    #define INT_LIB_H
    #define COMPILER_RT_ABI
typedef NYql::NDecimal::TInt128 ti_int;
typedef NYql::NDecimal::TUint128 tu_int;

typedef int si_int;
typedef unsigned su_int;

typedef long long di_int;
typedef unsigned long long du_int;

typedef union {
    tu_int all;
    struct
    {
        du_int low;
        du_int high;
    } s;
} utwords;

typedef union {
    ti_int all;
    struct
    {
        du_int low;
        di_int high;
    } s;
} twords;

typedef union {
    du_int all;
    struct
    {
        su_int low;
        su_int high;
    } s;
} udwords;

typedef union {
    su_int u;
    float f;
} float_bits;

typedef union {
    udwords u;
    double f;
} double_bits;

int __builtin_ctzll(ui64 value) {
    DWORD trailing_zero = 0;
    if (_BitScanForward64(&trailing_zero, value)) {
        return trailing_zero;
    } else {
        return 64;
    }
}

int __builtin_clzll(ui64 value) {
    DWORD leading_zero = 0;
    if (_BitScanReverse64(&leading_zero, value)) {
        return 63 - leading_zero;
    } else {
        return 64;
    }
}

    #define __divti3 __divti3impl
    #define __udivmodti4 __udivmodti4impl
    #define __modti3 __modti3impl
    #define __clzti2 __clzti2impl
    #define __floattisf __floattisfimpl
    #define __floattidf __floattidfimpl

    #include <contrib/libs/cxxsupp/builtins/udivmodti4.c>
    #include <contrib/libs/cxxsupp/builtins/divti3.c>
    #include <contrib/libs/cxxsupp/builtins/modti3.c>
    #include <contrib/libs/cxxsupp/builtins/clzti2.c>
    #include <contrib/libs/cxxsupp/builtins/floattisf.c>
    #include <contrib/libs/cxxsupp/builtins/floattidf.c>
    #include <intrin.h>
    #include <xmmintrin.h>

// Return value in XMM0
__m128 __vectorcall __divti3abi(ti_int* x, ti_int* y) {
    __m128 ret;
    auto z = __divti3(*x, *y);
    memcpy(&ret, &z, sizeof(ti_int));
    return ret;
}

// Return value in XMM0
__m128 __vectorcall __modti3abi(ti_int* x, ti_int* y) {
    __m128 ret;
    auto z = __modti3(*x, *y);
    memcpy(&ret, &z, sizeof(ti_int));
    return ret;
}

float __floattisfabi(du_int x, du_int y) {
    utwords t;
    t.s.low = x;
    t.s.high = y;
    return __floattisf(t.all);
}

double __floattidfabi(du_int x, du_int y) {
    utwords t;
    t.s.low = x;
    t.s.high = y;
    return __floattidf(t.all);
}

#endif

namespace NYql::NCodegen {

namespace {

void FatalErrorHandler(void* user_data, const char* reason, bool gen_crash_diag) {
    Y_UNUSED(user_data);
    Y_UNUSED(gen_crash_diag);
    ythrow yexception() << "LLVM fatal error: " << reason;
}

struct TCodegenInit {
    TCodegenInit() {
        // Explicit OS targets retain their x86 backend. Do not rely on LLVM's
        // configured native target: its Darwin configuration may still be x86.
        LLVMInitializeX86TargetInfo();
        LLVMInitializeX86Target();
        LLVMInitializeX86TargetMC();
        LLVMInitializeX86AsmPrinter();
        LLVMInitializeX86AsmParser();
        LLVMInitializeX86Disassembler();
#if defined(__aarch64__) || defined(_M_ARM64)
        LLVMInitializeAArch64TargetInfo();
        LLVMInitializeAArch64Target();
        LLVMInitializeAArch64TargetMC();
        LLVMInitializeAArch64AsmPrinter();
        LLVMInitializeAArch64AsmParser();
        LLVMInitializeAArch64Disassembler();
#endif
        llvm::install_fatal_error_handler(&FatalErrorHandler, /*user_data=*/nullptr);
    }
};

bool CompareFuncOffsets(const std::pair<ui64, llvm::Function*>& lhs,
                        const std::pair<ui64, llvm::Function*>& rhs) {
    return lhs.first < rhs.first;
}

#if defined(_asan_enabled_)
// LLVM 18 ASan emits ELF boundary symbols even for an empty globals range.
// RuntimeDyld treats address 0 as "not found", so use a real empty range.
uintptr_t AsanGlobalsAnchor;
#endif
} // namespace

bool ICodegen::IsCodegenAvailable() {
    return true;
}

void NPrivate::ConfigureNativeTarget(llvm::EngineBuilder& builder, const llvm::Triple& triple,
                                     const std::string& hostCpu, const std::vector<std::string>& hostFeatures)
{
    if (triple.isAArch64() && triple.isOSLinux()) {
        // CPU models can imply optional instructions absent from the actual SoC:
        // LLVM's cortex-a72 enables crypto, while Raspberry Pi 4 lacks it.
        // Start with ARMv8-A and add only extensions reported by the OS.
        builder.setMCPU("generic");
        builder.setMAttrs(hostFeatures);
    } else {
        builder.setMCPU(hostCpu);
    }
}

class TCodegen: public ICodegen, private llvm::JITEventListener {
public:
    TCodegen(ETarget target, ESanitize sanitize)
        : Target_(target)
        , Sanitize_(sanitize)
        , EffectiveTarget_(Target_)
        , EffectiveSanitize_(Sanitize_)
    {
        Singleton<TCodegenInit>();
        Context_.setDiagnosticHandlerCallBack(&DiagnosticHandler, this);

        std::unique_ptr<llvm::Module> module(new llvm::Module("yql", Context_));
        Module_ = module.get();
        std::string triple;
        if (EffectiveTarget_ == ETarget::Native && EffectiveSanitize_ == ESanitize::Auto) {
#if defined(_asan_enabled_)
            EffectiveSanitize_ = ESanitize::Asan;
#elif defined(_tsan_enabled_)
            EffectiveSanitize_ = ESanitize::Tsan;
#elif defined(_msan_enabled_)
            EffectiveSanitize_ = ESanitize::Msan;
#endif
        }

        if (EffectiveTarget_ == ETarget::CurrentOS || EffectiveTarget_ == ETarget::Native) {
#if defined(_linux_)
            EffectiveTarget_ = ETarget::Linux;
#elif defined(_darwin_)
            EffectiveTarget_ = ETarget::Darwin;
#elif defined(_win_)
            EffectiveTarget_ = ETarget::Windows;
#else
    #error Unsupported OS
#endif
        }

        switch (EffectiveTarget_) {
            case ETarget::Linux:
                triple = "x86_64-unknown-linux-gnu";
                break;
            case ETarget::Darwin:
                triple = "x86_64-apple-darwin";
                break;
            case ETarget::Windows:
                triple = "x86_64-unknown-windows-msvc";
                break;
            default:
                ythrow yexception() << "Failed to select target";
        }

#if defined(__aarch64__) || defined(_M_ARM64)
        if (Target_ == ETarget::Native || Target_ == ETarget::CurrentOS) {
            llvm::Triple hostTriple(triple);
            hostTriple.setArch(llvm::Triple::aarch64);
            triple = hostTriple.str();
        }
#endif
        Triple_ = llvm::Triple::normalize(triple);
        Module_->setTargetTriple(Triple_);
        Module_->addModuleFlag(llvm::Module::Warning, "Dwarf Version", llvm::dwarf::DWARF_VERSION);
        Module_->addModuleFlag(llvm::Module::Warning, "Debug Info Version", llvm::DEBUG_METADATA_VERSION);

        llvm::TargetOptions targetOptions;
        targetOptions.EnableFastISel = true;

        std::string what;
        auto&& engineBuilder = llvm::EngineBuilder(std::move(module));
        engineBuilder
            .setEngineKind(llvm::EngineKind::JIT)
            .setErrorStr(&what)
            .setTargetOptions(targetOptions);

        if (Target_ == ETarget::Native) {
            std::vector<std::string> hostFeatures;
            const llvm::Triple nativeTriple(Triple_);
            if (nativeTriple.isAArch64() && nativeTriple.isOSLinux()) {
                llvm::StringMap<bool> features;
                if (llvm::sys::getHostCPUFeatures(features)) {
                    for (const auto& feature : features) {
                        hostFeatures.push_back(std::string(feature.second ? "+" : "-") + feature.first().str());
                    }
                }
            }
            NPrivate::ConfigureNativeTarget(engineBuilder, nativeTriple,
                                            llvm::sys::getHostCPUName().str(), hostFeatures);
        }

        Engine_.reset(engineBuilder.create());
        if (!Engine_) {
            ythrow yexception() << "Failed to construct ExecutionEngine: " << what;
        }

        Module_->setDataLayout(Engine_->getDataLayout().getStringRepresentation());
        Engine_->RegisterJITEventListener(this);
    }

    void TogglePerfJITEventListener() override {
#ifdef __linux__
        PerfListener_ = llvm::JITEventListener::createPerfJITEventListener();
        Engine_->RegisterJITEventListener(PerfListener_);
#endif
    }

    void AddUnwindFrameCallback(TUnwindFrameCallback callback, void* context) override {
        Y_ENSURE(!TotalObjectSize_, "Add unwind frame callbacks before compilation");
        Y_ENSURE(callback, "Unwind frame callback must not be null");
#if defined(_linux_) && defined(_x86_64_)
        Y_ENSURE(EffectiveTarget_ == ETarget::Linux, "Unwind frame callbacks require a Linux amd64 target");
#else
        Y_ENSURE(false, "Unwind frame callbacks are only supported on Linux amd64");
#endif
        UnwindFrameCallbacks_.emplace_back(callback, context);
    }

    ~TCodegen() override {
        if (!UnwindFrameCallbacks_.empty()) {
            for (size_t index = 0; index < RegisteredUnwindSections_; ++index) {
                for (const auto& [callback, context] : UnwindFrameCallbacks_) {
                    callback(context, UnwindSections_[index], false);
                }
            }
        }
#ifdef __linux__
        if (PerfListener_) {
            Engine_->UnregisterJITEventListener(PerfListener_);
        }
#endif
        Engine_->UnregisterJITEventListener(this);
    }

    ETarget GetEffectiveTarget() const override {
        return EffectiveTarget_;
    }

    llvm::LLVMContext& GetContext() override {
        return Context_;
    }

    llvm::Module& GetModule() override {
        return *Module_;
    }

    llvm::ExecutionEngine& GetEngine() override {
        return *Engine_;
    }

    void Verify() override {
        std::string what;
        llvm::raw_string_ostream os(what);
        if (llvm::verifyModule(*Module_, &os)) {
            ythrow yexception() << "Verification error: " << what;
        }
    }

    void GetStats(TCodegenStats& stats) override {
        TCodegenStats ret;
        for (auto& func : Module_->functions()) {
            if (func.isDeclaration()) {
                continue;
            }

            ui64 instructions = func.getInstructionCount();
            ret.TotalInstructions += instructions;
            ret.MaxFunctionInstructions = Max(ret.MaxFunctionInstructions, instructions);
            ++ret.TotalFunctions;
        }

        stats = ret;
    }

    void ExportSymbol(llvm::Function* function) override {
        if (!ExportedSymbols_) {
            ExportedSymbols_.ConstructInPlace();
        }

        auto name = function->getName();
        ExportedSymbols_->emplace(TString(name.data(), name.size()));
    }

    void Compile(const TStringBuf compileOpts, TCompileStats* compileStats) override {
        bool dumpTimers = compileOpts.Contains("time-passes");
        bool disableOpt = compileOpts.Contains("disable-opt");
#ifndef NDEBUG
        disableOpt = true;
#endif
        auto* targetMachine = Engine_->getTargetMachine();
        using TOptimizationLevel = decltype(targetMachine->getOptLevel());
        targetMachine->setOptLevel(disableOpt ? TOptimizationLevel::None : TOptimizationLevel::Default);

#if defined(_msan_enabled_)
        AddGlobalMapping("__emutls_get_address", reinterpret_cast<void*>(GetTLSAddress));
        AddGlobalMapping("__emutls_v.__msan_param_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::Param)));
        AddGlobalMapping("__emutls_v.__msan_param_origin_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::ParamOrigin)));
        AddGlobalMapping("__emutls_v.__msan_retval_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::Retval)));
        AddGlobalMapping("__emutls_v.__msan_retval_origin_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::RetvalOrigin)));
        AddGlobalMapping("__emutls_v.__msan_va_arg_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::VaArg)));
        AddGlobalMapping("__emutls_v.__msan_va_arg_origin_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::VaArgOrigin)));
        AddGlobalMapping("__emutls_v.__msan_va_arg_overflow_size_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::VaArgOverflowSize)));
        AddGlobalMapping("__emutls_v.__msan_origin_tls", reinterpret_cast<void*>(static_cast<uintptr_t>(TMSanTLS::Origin)));
#endif
#if defined(_asan_enabled_)
        AddGlobalMapping("__asan_init", (const void*)&__asan_init);
        AddGlobalMapping("__asan_version_mismatch_check_v8", (const void*)&__asan_version_mismatch_check_v8);
        AddGlobalMapping("__start_asan_globals", (const void*)&AsanGlobalsAnchor);
        AddGlobalMapping("__stop_asan_globals", (const void*)&AsanGlobalsAnchor);
        AddGlobalMapping("__asan_register_elf_globals", (const void*)&__asan_register_elf_globals);
        AddGlobalMapping("__asan_unregister_elf_globals", (const void*)&__asan_unregister_elf_globals);
#endif
#if defined(_win_)
        AddGlobalMapping("__security_check_cookie", (const void*)&__security_check_cookie);
        AddGlobalMapping("__security_cookie", (const void*)&__security_cookie);
#endif
        AddGlobalMapping("__divti3", (const void*)&__divti3);
        AddGlobalMapping("__fixdfti", (const void*)&__fixdfti);
        AddGlobalMapping("__fixsfti", (const void*)&__fixsfti);
        AddGlobalMapping("__fixunsdfti", (const void*)&__fixunsdfti);
        AddGlobalMapping("__floattidf", (const void*)&__floattidf);
        AddGlobalMapping("__floattisf", (const void*)&__floattisf);
        AddGlobalMapping("__floatuntidf", (const void*)&__floatuntidf);
        AddGlobalMapping("__floatuntisf", (const void*)&__floatuntisf);
        AddGlobalMapping("__modti3", (const void*)&__modti3);
        AddGlobalMapping("__muloti4", (const void*)&__muloti4);
        AddGlobalMapping("__udivti3", (const void*)&__udivti3);
        AddGlobalMapping("__umodti3", (const void*)&__umodti3);

        for (auto& function : Module_->getFunctionList()) {
            if (llvm::Triple(Triple_).isX86()) {
                function.addFnAttr("target-cpu", "x86-64");
                function.addFnAttr("target-features", "+sse,+sse2");
            } else {
                // Loaded bitcode can carry attributes from another target.
                // Use the execution engine's CPU and features on ARM.
                function.removeFnAttr("target-cpu");
                function.removeFnAttr("target-features");
            }
        }

        if (dumpTimers) {
            llvm::TimePassesIsEnabled = true;
        }

        llvm::PassBuilder passBuilder;

        llvm::LoopAnalysisManager lam;
        llvm::FunctionAnalysisManager fam;
        llvm::CGSCCAnalysisManager cgam;
        llvm::ModuleAnalysisManager mam;

        // Register the target library analysis directly and give it a customized
        // preset TLI.
        std::unique_ptr<llvm::TargetLibraryInfoImpl> tlii(new llvm::TargetLibraryInfoImpl(llvm::Triple(Triple_)));
        fam.registerPass([&] { return llvm::TargetLibraryAnalysis(*tlii); });

        // Register all the basic analyses with the managers.
        passBuilder.registerModuleAnalyses(mam);
        passBuilder.registerCGSCCAnalyses(cgam);
        passBuilder.registerFunctionAnalyses(fam);
        passBuilder.registerLoopAnalyses(lam);
        passBuilder.crossRegisterProxies(lam, fam, cgam, mam);

        auto sanitizersCallback = [&](llvm::ModulePassManager& mpm, llvm::OptimizationLevel level) {
            Y_UNUSED(level);
            if (EffectiveSanitize_ == ESanitize::Asan) {
                llvm::AddressSanitizerOptions options;
                mpm.addPass(llvm::AddressSanitizerPass(options));
            }

            if (EffectiveSanitize_ == ESanitize::Msan) {
                llvm::MemorySanitizerOptions options;
                mpm.addPass(llvm::MemorySanitizerPass(options));
            }

            if (EffectiveSanitize_ == ESanitize::Tsan) {
                mpm.addPass(llvm::ModuleThreadSanitizerPass());
                mpm.addPass(llvm::createModuleToFunctionPassAdaptor(llvm::ThreadSanitizerPass()));
            }
        };

        passBuilder.registerOptimizerLastEPCallback(sanitizersCallback);

        llvm::ModulePassManager modulePassManager;
        if (disableOpt) {
            modulePassManager = passBuilder.buildO0DefaultPipeline(llvm::OptimizationLevel::O0, /*LTOPreLink=*/false);
        } else {
            modulePassManager = passBuilder.buildPerModuleDefaultPipeline(llvm::OptimizationLevel::O2);
        }

        if (ExportedSymbols_) {
            modulePassManager.addPass(llvm::InternalizePass([&](const llvm::GlobalValue& gv) -> bool {
                auto name = TString(gv.getName().str());
                return ExportedSymbols_->contains(name);
            }));

            modulePassManager.addPass(llvm::GlobalDCEPass());
        }

        auto modulePassStart = Now();
        modulePassManager.run(*Module_, mam);

        if (compileStats) {
            compileStats->ModulePassTime = (Now() - modulePassStart).MilliSeconds();
        }

        auto finalizeStart = Now();
        Engine_->finalizeObject();
        if (Engine_->hasError()) {
            ythrow yexception() << "LLVM JIT finalization error: " << Engine_->getErrorMessage();
        }
        if (!UnwindFrameCallbacks_.empty()) {
            // Loaded-object notifications precede relocation. Register only finalized sections.
            while (RegisteredUnwindSections_ < UnwindSections_.size()) {
                for (const auto& [callback, context] : UnwindFrameCallbacks_) {
                    callback(context, UnwindSections_[RegisteredUnwindSections_], true);
                }
                ++RegisteredUnwindSections_;
            }
        }
        if (compileStats) {
            compileStats->FinalizeTime = (Now() - finalizeStart).MilliSeconds();
        }

        for (const auto& secEntry : CodeSections_) {
            for (auto& func : Module_->functions()) {
                if (func.isDeclaration()) {
                    continue;
                }

                auto addr = (ui64)Engine_->getPointerToFunction(&func);
                if (addr < secEntry.second || addr >= secEntry.second + secEntry.first.getSize()) {
                    continue;
                }

                SortedFuncs_.emplace_back(addr, &func);
            }

            SortedFuncs_.emplace_back(secEntry.second + secEntry.first.getSize(), nullptr);
        }

        std::sort(SortedFuncs_.begin(), SortedFuncs_.end(), CompareFuncOffsets);
        if (dumpTimers) {
            llvm::TimerGroup::printAll(llvm::errs());
            llvm::TimePassesIsEnabled = false;
        }

        if (compileStats) {
            compileStats->TotalObjectSize = TotalObjectSize_;
        }
    }

    void* GetPointerToFunction(llvm::Function* function) override {
        return Engine_->getPointerToFunction(function);
    }

    ui64 GetFunctionCodeSize(llvm::Function* function) override {
        auto addr = (ui64)Engine_->getPointerToFunction(function);
        auto it = std::upper_bound(SortedFuncs_.begin(), SortedFuncs_.end(), std::make_pair(addr, nullptr), CompareFuncOffsets);
        return it->first - addr;
    }

    void ShowGeneratedFunctions(IOutputStream* out) override {
        *out << "--- functions begin ---\n";
        for (const auto& secEntry : CodeSections_) {
            auto expName = secEntry.first.getName();
            auto name = expName.get();
            auto sectionName = TStringBuf(name.data(), name.size());
            *out << "section: " << sectionName << ", addr: " << (void*)secEntry.second << ", size: " << secEntry.first.getSize() << "\n";
        }

        for (const auto& funcEntry : SortedFuncs_) {
            if (!funcEntry.second) {
                continue;
            }

            const auto& name = funcEntry.second->getName();
            auto funcName = TStringBuf(name.data(), name.size());
            auto codeSize = GetFunctionCodeSize(funcEntry.second);
            *out << "function: " << funcName << ", addr: " << (void*)funcEntry.first << ", size: " << codeSize << "\n";

            Disassemble(out, (const unsigned char*)funcEntry.first, codeSize);
        }

        *out << "--- functions end ---\n";
    }

    void Disassemble(IOutputStream* out, const unsigned char* buf, size_t size) {
        InitRegexps();
        auto dis = LLVMCreateDisasm(
            Triple_.c_str(),
            /*DisInfo=*/nullptr,
            0,
            /*GetOpInfo=*/nullptr,
            /*SymbolLookUp=*/nullptr);
        if (!dis) {
            ythrow yexception() << "Cannot create disassembler";
        }

        std::unique_ptr<void, void (*)(void*)> delDis(dis, LLVMDisasmDispose);
        LLVMSetDisasmOptions(dis, LLVMDisassembler_Option_AsmPrinterVariant);
        std::array<char, 1024> outline;
        size_t pos = 0;
        while (pos < size) {
            size_t l = LLVMDisasmInstruction(dis, (uint8_t*)buf + pos, size - pos, 0, outline.data(), outline.size());
            if (!l) {
                *out << "  " << LeftPad(pos, 4, '0') << "\t???";
                ++pos;
            } else {
                *out << "  " << LeftPad(pos, 4, '0') << outline.data();
                TStringBuf s(outline.data());
                const re2::StringPiece piece(s.data(), s.size());
                std::array<re2::StringPiece, 2> captures;
                if (Patterns_->Imm.Match(piece, 0, s.size(), re2::RE2::UNANCHORED, captures.data(), captures.size())) {
                    auto numBuf = TStringBuf(captures[1].data(), captures[1].size());
                    ui64 addr = FromString<ui64>(numBuf);
                    auto it = ReverseGlobalMapping_.find((void*)addr);
                    if (it != ReverseGlobalMapping_.end()) {
                        *out << " ; &" << it->second;
                    }
                } else if (Patterns_->Jump.Match(piece, 0, s.size(), re2::RE2::UNANCHORED, captures.data(), captures.size())) {
                    auto numBuf = TStringBuf(captures[1].data(), captures[1].size());
                    i64 offset = FromString<i64>(numBuf);
                    *out << " ; -> " << pos + l + offset;
                }

                pos += l;
            }

            *out << '\n';
        }
    }

    void LoadBitCode(TStringBuf bitcode, TStringBuf uniqId) override {
        if (uniqId && LoadedModules_.contains(uniqId)) {
            return;
        }
        llvm::SMDiagnostic error;
        auto buffer = llvm::MemoryBuffer::getMemBuffer(
            llvm::StringRef(bitcode.data(), bitcode.size()));
        std::unique_ptr<llvm::Module> module = llvm::parseIR(buffer->getMemBufferRef(), error, Context_);

        if (!module) {
            std::string what;
            llvm::raw_string_ostream os(what);
            error.print("error after ParseIR()", os);
            ythrow yexception() << what;
        }

        module->setTargetTriple(Triple_);
        module->setDataLayout(Engine_->getDataLayout().getStringRepresentation());
        if (uniqId) {
            module->setModuleIdentifier(llvm::StringRef(uniqId.data(), uniqId.size()));
        }

        if (llvm::Linker::linkModules(*Module_, std::move(module))) {
            TString err;
            err.append("LLVM: error linking module");
            if (uniqId) {
                err.append(' ').append(uniqId);
            }
            if (!Diagnostic_.empty()) {
                err.append(": ").append(Diagnostic_.c_str(), Diagnostic_.size());
            }
            ythrow yexception() << err;
        }

        if (uniqId) {
            LoadedModules_.emplace(uniqId);
        }
    }

    void AddGlobalMapping(TStringBuf name, const void* address) override {
        ReverseGlobalMapping_[address] = TString(name);
        std::string mangledName;
        llvm::raw_string_ostream stream(mangledName);
        llvm::Mangler::getNameWithPrefix(stream, llvm::StringRef(name.data(), name.size()), Engine_->getDataLayout());
        Engine_->updateGlobalMapping(mangledName, (uint64_t)address);
    }

    void notifyObjectLoaded(ObjectKey key, const llvm::object::ObjectFile& obj,
                            const llvm::RuntimeDyld::LoadedObjectInfo& loi) override {
        Y_UNUSED(key);
        TotalObjectSize_ += obj.getData().size();

        for (const auto& section : obj.sections()) {
            // auto nameExp = section.getName();
            // auto name = nameExp.get();
            // auto nameStr = TStringBuf(name.data(), name.size());
            // Cerr << nameStr << "\n";
            if (section.isText()) {
                CodeSections_.emplace_back(section, loi.getSectionLoadAddress(section));
            }
        }
#if defined(_linux_) && defined(_x86_64_)
        if (!UnwindFrameCallbacks_.empty()) {
            for (const auto& section : obj.sections()) {
                auto name = section.getName();
                Y_ENSURE(name, "Cannot read JIT section name: " << llvm::toString(name.takeError()));
                if (*name == ".eh_frame" && section.getSize()) {
                    const auto address = loi.getSectionLoadAddress(section);
                    Y_ENSURE(address, "JIT unwind section has no load address");
                    UnwindSections_.push_back(reinterpret_cast<const void*>(address));
                }
            }
        }
#endif
    }

private:
    void OnDiagnosticInfo(const llvm::DiagnosticInfo& info) {
        llvm::raw_string_ostream ostream(Diagnostic_);
        llvm::DiagnosticPrinterRawOStream printer(ostream);
        info.print(printer);
    }

    static void DiagnosticHandler(const llvm::DiagnosticInfo& info, void* context) {
        static_cast<TCodegen*>(context)->OnDiagnosticInfo(info);
    }

    struct TPatterns {
        TPatterns()
            : Imm(re2::StringPiece(R"(\s*movabs\s+[0-9a-z]+\s*,\s*(\d+)\s*)"))
            , Jump(re2::StringPiece(R"(\s*(?:j[a-z]+)\s*(-?\d+)\s*)"))
        {
        }

        re2::RE2 Imm;
        re2::RE2 Jump;
    };

    void InitRegexps() {
        if (!Patterns_) {
            Patterns_.ConstructInPlace();
        }
    }

    const ETarget Target_;
    const ESanitize Sanitize_;
    ETarget EffectiveTarget_;
    ESanitize EffectiveSanitize_;
    llvm::LLVMContext Context_;
    std::string Diagnostic_;
    std::string Triple_;
    llvm::Module* Module_;
#ifdef __linux__
    llvm::JITEventListener* PerfListener_ = nullptr;
#endif
    std::unique_ptr<llvm::ExecutionEngine> Engine_;
    TVector<std::pair<TUnwindFrameCallback, void*>> UnwindFrameCallbacks_;
    TVector<const void*> UnwindSections_;
    size_t RegisteredUnwindSections_ = 0;
    std::vector<std::pair<llvm::object::SectionRef, ui64>> CodeSections_;
    ui64 TotalObjectSize_ = 0;
    std::vector<std::pair<ui64, llvm::Function*>> SortedFuncs_;
    TMaybe<THashSet<TString>> ExportedSymbols_;
    THashMap<const void*, TString> ReverseGlobalMapping_;
    TMaybe<TPatterns> Patterns_;
    THashSet<TString> LoadedModules_;
};

ICodegen::TPtr
ICodegen::Make(ETarget target, ESanitize sanitize) {
    return std::make_unique<TCodegen>(target, sanitize);
}

ICodegen::TSharedPtr
ICodegen::MakeShared(ETarget target, ESanitize sanitize) {
    return std::make_shared<TCodegen>(target, sanitize);
}

} // namespace NYql::NCodegen
