#include <yql/essentials/minikql/codegen/codegen.h>
#include <yql/essentials/minikql/codegen/unwind/unwind.h>

#include <codegen_ut_llvm_deps.h> // Y_IGNORE

#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/testing/common/env.h>

#include <util/generic/hash_set.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>
#include <util/system/dynlib.h>

#if defined(_linux_) && defined(_x86_64_) && !defined(_ubsan_enabled_) && !defined(HAVE_VALGRIND)

using namespace NYql::NCodegen;
using namespace llvm;

namespace {

int ThrowFromGeneratedCode() {
    ythrow yexception() << "exception through generated frame";
}

Function* CreateThrowingFunction(Module& module, LLVMContext& context) {
    const auto type = FunctionType::get(Type::getInt32Ty(context), /*isVarArg=*/false);
    auto* function = Function::Create(type, GlobalValue::ExternalLinkage, "throwing_function", module);
    function->setUWTableKind(UWTableKind::Default);
    auto* block = BasicBlock::Create(context, "entry", function);
    const auto callback = module.getOrInsertFunction("throwing_callback", type);
    auto* call = CallInst::Create(callback, {}, "result", block);
    call->setTailCallKind(CallInst::TCK_NoTail);
    auto* result = BinaryOperator::CreateAdd(call, ConstantInt::get(Type::getInt32Ty(context), 1), "incremented", block);
    ReturnInst::Create(context, result, block);
    return function;
}

struct TFrames {
    THashSet<const void*> Active;
    bool Valid = true;

    static void Callback(void* context, const void* frame, bool registerFrame) noexcept {
        auto& frames = *static_cast<TFrames*>(context);
        frames.Valid &= frame && (registerFrame ? frames.Active.insert(frame).second : frames.Active.erase(frame) == 1);
    }
};

void CheckDynamicUdfUnwind(size_t jitDepth) {
    const auto path = BinaryPath("yql/essentials/minikql/codegen/ut/udf/libunwind_test_udf.so");
    TDynamicLibrary library(path.c_str());
    // Match production UDF loading: keep the library and its exception runtime alive.
    library.SetUnloadable(false);
    using TGetCallback = TUnwindFrameCallback (*)() noexcept;
    const auto getCallback = reinterpret_cast<TGetCallback>(library.Sym("GetUnwindFrameCallback"));
    void* target = library.Sym("ThrowFromUdf");
    TVector<ICodegen::TPtr> codegens;
    for (size_t index = 0; index < jitDepth; ++index) {
        auto codegen = ICodegen::Make(ETarget::Native);
        codegen->AddUnwindFrameCallback(getCallback(), /*context=*/nullptr);
        auto* function = CreateThrowingFunction(codegen->GetModule(), codegen->GetContext());
        codegen->AddGlobalMapping("throwing_callback", target);
        codegen->Verify();
        codegen->Compile();
        target = codegen->GetPointerToFunction(function);
        codegens.push_back(std::move(codegen));
    }
    // Keep throw and typed catch in the same exception runtime, across all JIT frames.
    using TInvoke = int (*)();
    using TCatchOverJit = int (*)(TInvoke);
    const auto catchOverJit = reinterpret_cast<TCatchOverJit>(library.Sym("CatchOverJit"));
    UNIT_ASSERT_VALUES_EQUAL(catchOverJit(reinterpret_cast<TInvoke>(target)), 42);
}

} // namespace

Y_UNIT_TEST_SUITE(TCodegenUnwindTests) {

Y_UNIT_TEST(ExceptionThroughGeneratedFrame) {
    auto codegen = ICodegen::Make(ETarget::Native);
    auto* function = CreateThrowingFunction(codegen->GetModule(), codegen->GetContext());
    codegen->AddGlobalMapping("throwing_callback", reinterpret_cast<const void*>(&ThrowFromGeneratedCode));
    codegen->Verify();
    codegen->Compile();
    const auto invoke = reinterpret_cast<int (*)()>(codegen->GetPointerToFunction(function));
    UNIT_ASSERT_EXCEPTION_CONTAINS(invoke(), yexception, "exception through generated frame");
}

Y_UNIT_TEST(ExternalUnwindFrameLifetime) {
    TFrames frames;
    TFrames otherFrames;
    const auto callback = &TFrames::Callback;
    {
        auto codegen = ICodegen::Make(ETarget::Native);
        codegen->AddUnwindFrameCallback(callback, &frames);
        codegen->AddUnwindFrameCallback(callback, &otherFrames);
        codegen->AddUnwindFrameCallback(GetLibunwindFrameCallback(), /*context=*/nullptr);
        UNIT_ASSERT(frames.Active.empty());
        auto* function = CreateThrowingFunction(codegen->GetModule(), codegen->GetContext());
        codegen->AddGlobalMapping("throwing_callback", reinterpret_cast<const void*>(&ThrowFromGeneratedCode));
        codegen->Verify();
        codegen->Compile();
        const auto invoke = reinterpret_cast<int (*)()>(codegen->GetPointerToFunction(function));
        UNIT_ASSERT(!frames.Active.empty());
        UNIT_ASSERT(frames.Active == otherFrames.Active);
        UNIT_ASSERT_EXCEPTION_CONTAINS(codegen->AddUnwindFrameCallback(callback, &frames), yexception, "before compilation");
        UNIT_ASSERT_EXCEPTION_CONTAINS(invoke(), yexception, "exception through generated frame");
    }
    UNIT_ASSERT(frames.Valid);
    UNIT_ASSERT(frames.Active.empty());
    UNIT_ASSERT(otherFrames.Valid);
    UNIT_ASSERT(otherFrames.Active.empty());
}

Y_UNIT_TEST(UnwindCallbackRequiresNonNullFunction) {
    auto codegen = ICodegen::Make(ETarget::Native);
    UNIT_ASSERT_EXCEPTION_CONTAINS(codegen->AddUnwindFrameCallback(nullptr, nullptr), yexception, "must not be null");
}

Y_UNIT_TEST(UnwindCallbackWithoutCompilation) {
    TFrames frames;
    {
        auto codegen = ICodegen::Make(ETarget::Native);
        codegen->AddUnwindFrameCallback(&TFrames::Callback, &frames);
    }
    UNIT_ASSERT(frames.Valid);
    UNIT_ASSERT(frames.Active.empty());
}

Y_UNIT_TEST(UnwindCallbackFromDynamicUdf) {
    CheckDynamicUdfUnwind(1);
}

Y_UNIT_TEST(CatchOverJit) {
    CheckDynamicUdfUnwind(3);
}

} // Y_UNIT_TEST_SUITE(TCodegenUnwindTests)

#endif
