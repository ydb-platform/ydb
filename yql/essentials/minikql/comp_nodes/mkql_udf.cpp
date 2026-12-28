#include "mkql_udf.h"
#include "mkql_udf_profile.h"
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders_codegen.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_codegen.h> // Y_IGNORE
#include <yql/essentials/minikql/computation/mkql_bridge.h>
#include <yql/essentials/minikql/computation/mkql_bridge_inprocess.h>
#include <yql/essentials/minikql/computation/mkql_bridge_outprocess.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/computation/mkql_validate.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_node_printer.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_type_builder.h>
#include <yql/essentials/minikql/mkql_utils.h>
#include <yql/essentials/minikql/datetime/datetime64.h>
#include <yql/essentials/utils/yql_panic.h>

#include <library/cpp/containers/stack_array/stack_array.h>

namespace NKikimr::NMiniKQL {

namespace {

constexpr size_t TypeDiffLimit = 1000;

TString TruncateTypeDiff(const TString& s) {
    if (s.size() < TypeDiffLimit) {
        return s;
    }

    return s.substr(0, TypeDiffLimit) + "...";
}

const char TMResourceName[] = "DateTime2.TM";
const char TM64ResourceName[] = "DateTime2.TM64";
// XXX: This class implements the wrapper to properly handle the
// case when the signature of the emitted callable (i.e. callable
// type) requires the extended datetime resource as an argument,
// but the basic one is given. It wraps the unboxed value with
// the closure to add the bridge with the implicit datetime
// resource conversion.
class TDateTimeConvertWrapper: public NUdf::TBoxedValue {
public:
    explicit TDateTimeConvertWrapper(NUdf::TUnboxedValue&& callable)
        : Callable_(callable)
    {};

private:
    NUdf::TUnboxedValue Run(const NUdf::IValueBuilder* valueBuilder, const NUdf::TUnboxedValuePod* args) const final {
        return NUdf::TUnboxedValuePod(new TDateTimeConverter(Callable_.Run(valueBuilder, args)));
    }

    class TDateTimeConverter: public NUdf::TBoxedValue {
    public:
        explicit TDateTimeConverter(NUdf::TUnboxedValue&& closure)
            : Closure_(closure)
        {
        }

    private:
        NUdf::TUnboxedValue Run(const NUdf::IValueBuilder* valueBuilder, const NUdf::TUnboxedValuePod* args) const final {
            NUdf::TUnboxedValuePod newArg;
            const auto arg = args[0];
            const auto& narrow = *reinterpret_cast<const NYql::NDateTime::TTMStorage*>(arg.GetRawPtr());
            auto& extended = *reinterpret_cast<NYql::NDateTime::TTM64Storage*>(newArg.GetRawPtr());
            extended.From(narrow);
            return Closure_.Run(valueBuilder, &newArg);
        }

        const NUdf::TUnboxedValue Closure_;
    };

    const NUdf::TUnboxedValue Callable_;
};

NUdf::TUnboxedValue MaybeWrapUdfBridge(
    TComputationContext& ctx, NUdf::TUnboxedValue udf, const TCallableType* functionType,
    const TString& functionName, const TString& typeConfig, TType* userType) {
    if (ctx.BridgeMode == NUdf::EBridgeMode::None) {
        return udf;
    }

    TBridgeUdfSpec spec;
    spec.FunctionName = functionName;
    spec.TypeConfig = typeConfig;
    if (!userType->IsVoid()) {
        spec.SerializedUserType = SerializeNode(userType, ctx.TypeEnv);
    }
    spec.LangVer = ctx.LangVer;

    TIntrusivePtr<TBridgeChannel> channel;
    switch (ctx.BridgeMode) {
        case NUdf::EBridgeMode::InProcess: {
            static const TString GlobalInProcessKey("__inprocess__");
            channel = ctx.GetOrCreateBridgeChannel(GlobalInProcessKey, [&](TBridgeNamespaceId workerNamespace) -> TIntrusivePtr<TBridgeChannel> {
                return CreateInProcessBridgeChannel(*ctx.HolderFactory.GetFunctionRegistry(), ctx.HolderFactory, ctx.Builder, workerNamespace, ctx.GetRuntimeSettingsSharedPtr());
            });
            break;
        }
        case NUdf::EBridgeMode::OutProcess: {
            const TString moduleName(ModuleName(functionName));
            const auto modulePath = ctx.HolderFactory.GetFunctionRegistry()->FindUdfPath(moduleName);
            if (!modulePath || !*modulePath || modulePath->StartsWith(StaticModulePrefix)) {
                // Can't be bridged out-of-process -- it was never dlopen'd,
                // so there's no real .so to hand to a child process. Leave
                // channel null so this one function just runs undecorated
                // instead of failing the whole query over an incidental
                // non-bridgeable UDF (e.g. a statically-linked system one).
                break;
            }
            channel = ctx.GetOrCreateBridgeChannel(*modulePath, [&](TBridgeNamespaceId workerNamespace) -> TIntrusivePtr<TBridgeChannel> {
                return CreateOutProcessBridgeChannel(ctx.BridgeBinaryPath, *modulePath, ctx.HolderFactory, ctx.Builder, workerNamespace, ctx.GetRuntimeSettingsSharedPtr());
            });
            break;
        }
        default:
            MKQL_ENSURE(false, "Unexpected bridge mode: " << static_cast<unsigned>(ctx.BridgeMode));
    }

    if (!channel) {
        return udf;
    }

    WrapCallableWithBridge(functionType, udf, ctx.BridgeMode, std::move(channel), spec);
    return udf;
}

template <class TValidatePolicy, class TValidateMode>
class TSimpleUdfWrapper: public TMutableComputationNode<TSimpleUdfWrapper<TValidatePolicy, TValidateMode>> {
    using TBaseComputation = TMutableComputationNode<TSimpleUdfWrapper<TValidatePolicy, TValidateMode>>;

public:
    TSimpleUdfWrapper(
        TComputationMutables& mutables,
        TString&& functionName,
        TString&& typeConfig,
        NUdf::TSourcePosition pos,
        const TCallableType* callableType,
        const TCallableType* functionType,
        TType* userType,
        bool wrapDateTimeConvert)
        : TBaseComputation(mutables, EValueRepresentation::Boxed)
        , FunctionName_(std::move(functionName))
        , TypeConfig_(std::move(typeConfig))
        , Pos_(pos)
        , CallableType_(callableType)
        , FunctionType_(functionType)
        , UserType_(userType)
        , WrapDateTimeConvert_(wrapDateTimeConvert)
        , ProfileStateIndex_(mutables.CurValueIndex++)
    {
        this->Stateless_ = false;
    }

    NUdf::TUnboxedValuePod DoCalculate(TComputationContext& ctx) const {
        ui32 flags = 0;
        TFunctionTypeInfo funcInfo;
        const auto status = ctx.HolderFactory.GetFunctionRegistry()->FindFunctionTypeInfo(
            ctx.LangVer, ctx.RuntimeSettings, ctx.TypeEnv, ctx.TypeInfoHelper, ctx.CountersProvider, FunctionName_, UserType_->IsVoid() ? nullptr : UserType_,
            TypeConfig_, flags, Pos_, ctx.SecureParamsProvider, ctx.LogProvider, &funcInfo);

        if (!status.IsOk()) {
            UdfTerminate((TStringBuilder() << Pos_ << " Failed to find UDF function " << FunctionName_ << ", reason: "
                                           << status.GetError())
                             .c_str());
        }

        if (!funcInfo.Implementation) {
            UdfTerminate((TStringBuilder() << Pos_ << " UDF implementation is not set for function " << FunctionName_).c_str());
        }

        NUdf::TUnboxedValue udf(NUdf::TUnboxedValuePod(funcInfo.Implementation.Release()));
        udf = MaybeWrapUdfBridge(ctx, std::move(udf), FunctionType_, FunctionName_, TypeConfig_, UserType_);
        TValidate<TValidatePolicy, TValidateMode>::WrapCallable(FunctionType_, udf, TStringBuilder() << "FunctionWithConfig<" << FunctionName_ << ">");
        ExtendArgs(udf, CallableType_, funcInfo.FunctionType);
        ConvertDateTimeArg(udf);
        udf = MaybeWrapUdfProfiling(std::move(udf), FunctionType_, FunctionName_, ctx, ProfileStateIndex_);
        return udf.Release();
    }

private:
    // xXX: This class implements the wrapper to properly handle
    // the case when the signature of the emitted callable (i.e.
    // callable type) requires less arguments than the actual
    // function (i.e. function type). It wraps the unboxed value
    // with the resolved UDF to introduce the bridge in the
    // Run chain, preparing the valid argument vector for the
    // chosen UDF implementation.
    class TExtendedArgsWrapper: public NUdf::TBoxedValue {
    public:
        TExtendedArgsWrapper(NUdf::TUnboxedValue&& callable, size_t usedArgs, size_t requiredArgs)
            : Callable_(callable)
            , UsedArgs_(usedArgs)
            , RequiredArgs_(requiredArgs)
        {};

    private:
        NUdf::TUnboxedValue Run(const NUdf::IValueBuilder* valueBuilder, const NUdf::TUnboxedValuePod* args) const final {
            NStackArray::TStackArray<NUdf::TUnboxedValue> values(ALLOC_ON_STACK(NUdf::TUnboxedValue, RequiredArgs_));
            for (size_t i = 0; i < UsedArgs_; i++) {
                values[i] = args[i];
            }
            return Callable_.Run(valueBuilder, values.data());
        }

        const NUdf::TUnboxedValue Callable_;
        const size_t UsedArgs_;
        const size_t RequiredArgs_;
    };

    void ExtendArgs(NUdf::TUnboxedValue& callable, const TCallableType* callableType, const TCallableType* functionType) const {
        const auto callableArgc = callableType->GetArgumentsCount();
        const auto functionArgc = functionType->GetArgumentsCount();
        if (callableArgc < functionArgc) {
            callable = NUdf::TUnboxedValuePod(new TExtendedArgsWrapper(std::move(callable), callableArgc, functionArgc));
        }
    }

    void ConvertDateTimeArg(NUdf::TUnboxedValue& callable) const {
        if (WrapDateTimeConvert_) {
            callable = NUdf::TUnboxedValuePod(new TDateTimeConvertWrapper(std::move(callable)));
        }
    }

    void RegisterDependencies() const final {
    }

    const TString FunctionName_;
    const TString TypeConfig_;
    const NUdf::TSourcePosition Pos_;
    const TCallableType* const CallableType_;
    const TCallableType* const FunctionType_;
    TType* const UserType_;
    bool WrapDateTimeConvert_;
    const ui32 ProfileStateIndex_;
};

class TUdfRunCodegeneratorNode: public TSimpleUdfWrapper<TValidateErrorPolicyNone, TValidateModeLazy<TValidateErrorPolicyNone>>
#ifndef MKQL_DISABLE_CODEGEN
    ,
                                public ICodegeneratorRunNode
#endif
{
public:
    TUdfRunCodegeneratorNode(
        TComputationMutables& mutables,
        TString&& functionName,
        TString&& typeConfig,
        NUdf::TSourcePosition pos,
        const TCallableType* callableType,
        const TCallableType* functionType,
        TType* userType,
        bool wrapDateTimeConvert,
        TString&& moduleIRUniqID,
        TString&& moduleIR,
        TString&& fuctioNameIR,
        NUdf::TUniquePtr<NUdf::IBoxedValue>&& impl)
        : TSimpleUdfWrapper(mutables, std::move(functionName), std::move(typeConfig), pos, callableType, functionType, userType, wrapDateTimeConvert)
        , ModuleIrUniqId_(std::move(moduleIRUniqID))
        , ModuleIr_(std::move(moduleIR))
        , IrFunctionName_(std::move(fuctioNameIR))
        , Impl_(std::move(impl))
    {
    }
#ifndef MKQL_DISABLE_CODEGEN
    void CreateRun(const TCodegenContext& ctx, BasicBlock*& block, Value* result, Value* args) const final {
        ctx.Codegen.LoadBitCode(ModuleIr_, ModuleIrUniqId_);

        auto& context = ctx.Codegen.GetContext();

        const auto type = Type::getInt128Ty(context);
        YQL_ENSURE(result->getType() == PointerType::getUnqual(type));

        const auto data = ConstantInt::get(Type::getInt64Ty(context), reinterpret_cast<ui64>(Impl_.Get()));
        const auto ptrStructType = PointerType::getUnqual(StructType::get(context));
        const auto boxed = CastInst::Create(Instruction::IntToPtr, data, ptrStructType, "boxed", block);
        const auto builder = ctx.GetBuilder();

        const auto funType = FunctionType::get(Type::getVoidTy(context), {boxed->getType(), result->getType(), builder->getType(), args->getType()}, /*isVarArg=*/false);
        const auto runFunc = ctx.Codegen.GetModule().getOrInsertFunction(llvm::StringRef(IrFunctionName_.data(), IrFunctionName_.size()), funType);
        CallInst::Create(runFunc, {boxed, result, builder, args}, "", block);
    }
#endif
private:
    const TString ModuleIrUniqId_;
    const TString ModuleIr_;
    const TString IrFunctionName_;
    const NUdf::TUniquePtr<NUdf::IBoxedValue> Impl_;
};

template <class TValidatePolicy, class TValidateMode>
class TUdfWrapper: public TMutableCodegeneratorPtrNode<TUdfWrapper<TValidatePolicy, TValidateMode>> {
    using TBaseComputation = TMutableCodegeneratorPtrNode<TUdfWrapper<TValidatePolicy, TValidateMode>>;

public:
    TUdfWrapper(
        TComputationMutables& mutables,
        TString&& functionName,
        TString&& typeConfig,
        NUdf::TSourcePosition pos,
        IComputationNode* runConfigNode,
        ui32 runConfigArgs,
        const TCallableType* callableType,
        const TCallableType* closureFuncType,
        TType* userType,
        bool wrapDateTimeConvert)
        : TBaseComputation(mutables, EValueRepresentation::Boxed)
        , FunctionName_(std::move(functionName))
        , TypeConfig_(std::move(typeConfig))
        , Pos_(pos)
        , RunConfigNode_(runConfigNode)
        , RunConfigArgs_(runConfigArgs)
        , CallableType_(callableType)
        , ClosureFuncType_(closureFuncType)
        , UserType_(userType)
        , WrapDateTimeConvert_(wrapDateTimeConvert)
        , UdfIndex_(mutables.CurValueIndex++)
        , ProfileStateIndex_(mutables.CurValueIndex++)
    {
        this->Stateless_ = false;
    }

    NUdf::TUnboxedValue DoCalculate(TComputationContext& ctx) const {
        auto& udf = ctx.MutableValues[UdfIndex_];
        if (!udf.HasValue()) {
            MakeUdf(ctx, udf);
        }
        ConvertDateTimeArg(udf);
        NStackArray::TStackArray<NUdf::TUnboxedValue> args(ALLOC_ON_STACK(NUdf::TUnboxedValue, RunConfigArgs_));
        args[0] = RunConfigNode_->GetValue(ctx);
        auto callable = udf.Run(ctx.Builder, args.data());
        Wrap(callable);
        ProfileCallable(ctx, callable);
        return callable;
    }
#ifndef MKQL_DISABLE_CODEGEN
    void DoGenerateGetValue(const TCodegenContext& ctx, Value* pointer, BasicBlock*& block) const override {
        auto& context = ctx.Codegen.GetContext();

        const auto indexType = Type::getInt32Ty(context);
        const auto valueType = Type::getInt128Ty(context);

        const auto udfPtr = GetElementPtrInst::CreateInBounds(valueType, ctx.GetMutables(), {ConstantInt::get(Type::getInt32Ty(context), UdfIndex_)}, "udf_ptr", block);

        const auto make = BasicBlock::Create(context, "make", ctx.Func);
        const auto main = BasicBlock::Create(context, "main", ctx.Func);

        const auto ptrType = PointerType::getUnqual(StructType::get(context));
        const auto self = CastInst::Create(Instruction::IntToPtr, ConstantInt::get(Type::getInt64Ty(context), uintptr_t(this)), ptrType, "self", block);

        BranchInst::Create(main, make, HasValue(udfPtr, block, context), block);

        block = make;

        EmitFunctionCall<&TUdfWrapper::MakeUdf>(Type::getVoidTy(context), {self, ctx.Ctx, udfPtr}, ctx, block);
        BranchInst::Create(main, block);

        block = main;

        EmitFunctionCall<&TUdfWrapper::ConvertDateTimeArg>(Type::getVoidTy(context), {self, udfPtr}, ctx, block);

        const auto argsType = ArrayType::get(valueType, RunConfigArgs_);
        const auto args = new AllocaInst(argsType, 0U, "args", block);
        const auto zero = ConstantInt::get(indexType, 0);
        Value* runConfigValue;
        for (ui32 i = 0; i < RunConfigArgs_; i++) {
            const auto argIndex = ConstantInt::get(indexType, i);
            const auto argSlot = GetElementPtrInst::CreateInBounds(argsType, args, {zero, argIndex}, "arg", block);
            if (i == 0) {
                GetNodeValue(argSlot, RunConfigNode_, ctx, block);
                runConfigValue = new LoadInst(valueType, argSlot, "runconfig", block);
            } else {
                new StoreInst(ConstantInt::get(valueType, 0U), argSlot, block);
            }
        }
        const auto udf = new LoadInst(valueType, udfPtr, "udf", block);

        CallBoxedValueVirtualMethod<NUdf::TBoxedValueAccessor::EMethod::Run>(pointer, udf, ctx.Codegen, block, ctx.GetBuilder(), args);

        ValueUnRef(RunConfigNode_->GetRepresentation(), runConfigValue, ctx, block);

        EmitFunctionCall<&TUdfWrapper::Wrap>(Type::getVoidTy(context), {self, pointer}, ctx, block);

        EmitFunctionCall<&TUdfWrapper::ProfileCallable>(Type::getVoidTy(context), {self, ctx.Ctx, pointer}, ctx, block);
    }
#endif
private:
    void MakeUdf(TComputationContext& ctx, NUdf::TUnboxedValue& udf) const {
        ui32 flags = 0;
        TFunctionTypeInfo funcInfo;
        const auto status = ctx.HolderFactory.GetFunctionRegistry()->FindFunctionTypeInfo(
            ctx.LangVer, ctx.RuntimeSettings, ctx.TypeEnv, ctx.TypeInfoHelper, ctx.CountersProvider, FunctionName_, UserType_->IsVoid() ? nullptr : UserType_,
            TypeConfig_, flags, Pos_, ctx.SecureParamsProvider, ctx.LogProvider, &funcInfo);

        if (!status.IsOk()) {
            UdfTerminate((TStringBuilder() << Pos_ << " Failed to find UDF function " << FunctionName_ << ", reason: "
                                           << status.GetError())
                             .c_str());
        }

        if (!funcInfo.Implementation) {
            UdfTerminate((TStringBuilder() << Pos_ << " UDF implementation is not set for function " << FunctionName_).c_str());
        }

        udf = NUdf::TUnboxedValuePod(funcInfo.Implementation.Release());
        udf = MaybeWrapUdfBridge(ctx, std::move(udf), funcInfo.FunctionType, FunctionName_, TypeConfig_, UserType_);
    }

    void Wrap(NUdf::TUnboxedValue& callable) const {
        TValidate<TValidatePolicy, TValidateMode>::WrapCallable(CallableType_, callable, TStringBuilder() << "FunctionWithConfig<" << FunctionName_ << ">");
    }

    void ProfileCallable(TComputationContext& ctx, NUdf::TUnboxedValue& callable) const {
        callable = MaybeWrapUdfProfiling(std::move(callable), ClosureFuncType_, FunctionName_, ctx, ProfileStateIndex_);
    }

    void ConvertDateTimeArg(NUdf::TUnboxedValue& callable) const {
        if (WrapDateTimeConvert_) {
            callable = NUdf::TUnboxedValuePod(new TDateTimeConvertWrapper(std::move(callable)));
        }
    }

    void RegisterDependencies() const final {
        this->DependsOn(RunConfigNode_);
    }

    const TString FunctionName_;
    const TString TypeConfig_;
    const NUdf::TSourcePosition Pos_;
    IComputationNode* const RunConfigNode_;
    const ui32 RunConfigArgs_;
    const TCallableType* CallableType_;
    const TCallableType* const ClosureFuncType_;
    TType* const UserType_;
    bool WrapDateTimeConvert_;
    const ui32 UdfIndex_;
    const ui32 ProfileStateIndex_;
};

template <bool Simple, class TValidatePolicy, class TValidateMode>
using TWrapper = std::conditional_t<Simple, TSimpleUdfWrapper<TValidatePolicy, TValidateMode>, TUdfWrapper<TValidatePolicy, TValidateMode>>;

template <bool Simple, typename... TArgs>
inline IComputationNode* CreateUdfWrapper(const TComputationNodeFactoryContext& ctx, TArgs&&... args)
{
    switch (ctx.ValidateMode) {
        case NUdf::EValidateMode::None:
            return new TWrapper<Simple, TValidateErrorPolicyNone, TValidateModeLazy<TValidateErrorPolicyNone>>(ctx.Mutables, std::forward<TArgs>(args)...);
        case NUdf::EValidateMode::Lazy:
            if (ctx.ValidatePolicy == NUdf::EValidatePolicy::Fail) {
                return new TWrapper<Simple, TValidateErrorPolicyFail, TValidateModeLazy<TValidateErrorPolicyFail>>(ctx.Mutables, std::forward<TArgs>(args)...);
            } else {
                return new TWrapper<Simple, TValidateErrorPolicyThrow, TValidateModeLazy<TValidateErrorPolicyThrow>>(ctx.Mutables, std::forward<TArgs>(args)...);
            }
        case NUdf::EValidateMode::Greedy:
            if (ctx.ValidatePolicy == NUdf::EValidatePolicy::Fail) {
                return new TWrapper<Simple, TValidateErrorPolicyFail, TValidateModeGreedy<TValidateErrorPolicyFail>>(ctx.Mutables, std::forward<TArgs>(args)...);
            } else {
                return new TWrapper<Simple, TValidateErrorPolicyThrow, TValidateModeGreedy<TValidateErrorPolicyThrow>>(ctx.Mutables, std::forward<TArgs>(args)...);
            }
        default:
            Y_ABORT("Unexpected validate mode: %u", static_cast<unsigned>(ctx.ValidateMode));
    };
}

// XXX: The helper below allows to make a stitchless upgrade
// of MKQL runtime, regarding the incompatible changes made for
// DateTime::Format UDF.
template <bool Extended>
bool IsDateTimeResource(const TType* type) {
    if (!type->IsResource()) {
        return false;
    }
    const auto resourceName = AS_TYPE(TResourceType, type)->GetTag();

    if constexpr (Extended) {
        return resourceName == NUdf::TStringRef::Of(TM64ResourceName);
    } else {
        return resourceName == NUdf::TStringRef::Of(TMResourceName);
    }
}

bool SameCallableArgs(const TCallableType* left, const TCallableType* right) {
    if (left->GetArgumentsCount() != right->GetArgumentsCount() ||
        left->GetOptionalArgumentsCount() != right->GetOptionalArgumentsCount())
    {
        return false;
    }
    for (ui32 i = 0; i < left->GetArgumentsCount(); ++i) {
        if (!left->GetArgumentType(i)->IsSameType(*right->GetArgumentType(i))) {
            return false;
        }
    }
    return true;
}

bool IsDateTimeConvertible(const NUdf::TStringRef& funcName,
                           const TCallableType* nodeType,
                           const TCallableType* funcType,
                           bool& needConvert)
{
    Y_DEBUG_ABORT_UNLESS(!needConvert);
    if (funcName == NUdf::TStringRef::Of("DateTime2.Format")) {
        // The compatibility exception applies only to the formatter closure:
        // one required DateTime resource argument and no optional arguments.
        // Optional format settings stay on the outer DateTime2.Format function.
        if (nodeType->GetArgumentsCount() != 1 || funcType->GetArgumentsCount() != 1 ||
            nodeType->GetOptionalArgumentsCount() != 0 || funcType->GetOptionalArgumentsCount() != 0)
        {
            return false;
        }
        if (!nodeType->GetReturnType()->IsSameType(*funcType->GetReturnType())) {
            return false;
        }
        // XXX: In general, DateTime resources are not convertible
        // in runtime, but for the stitchless upgrade of MKQL
        // runtime, we consider the basic resource, being
        // convertible to the extended one for DateTime2.Format...
        if (IsDateTimeResource<false>(nodeType->GetArgumentType(0)) &&
            IsDateTimeResource<true>(funcType->GetArgumentType(0)))
        {
            // XXX: ... and to implicitly convert the basic resource
            // to the extended one, the closure has to be wrapped by
            // DateTimeConvertWrapper.
            needConvert = true;
            return true;
        }
    }
    if (funcName == NUdf::TStringRef::Of("DateTime2.Convert")) {
        // XXX: Vice versa convertion is forbidden as well, but
        // for the stitchless upgrade of MKQL runtime, we consider
        // the extended resource, being compatible with the basic
        // one for the return type of DateTime2.Convert.
        if (!SameCallableArgs(nodeType, funcType)) {
            return false;
        }
        if (IsDateTimeResource<true>(nodeType->GetReturnType()) &&
            IsDateTimeResource<false>(funcType->GetReturnType()))
        {
            // XXX: However, DateTime2.Convert has to convert the
            // basic resource to the extended one.
            needConvert = false;
            return true;
        }
    }
    return false;
}

} // namespace

IComputationNode* WrapUdf(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    MKQL_ENSURE(callable.GetInputsCount() == 4 || callable.GetInputsCount() == 7, "Expected 4 or 7 arguments");

    const auto funcNameNode = callable.GetInput(0);
    const auto userTypeNode = callable.GetInput(1);
    const auto typeCfgNode = callable.GetInput(2);
    const auto runCfgNode = callable.GetInput(3);

    MKQL_ENSURE(userTypeNode.IsImmediate(), "Expected immediate node");
    MKQL_ENSURE(userTypeNode.GetStaticType()->IsType(), "Expected type");

    TString funcName(AS_VALUE(TDataLiteral, funcNameNode)->AsValue().AsStringRef());
    TString typeConfig(AS_VALUE(TDataLiteral, typeCfgNode)->AsValue().AsStringRef());

    NUdf::TSourcePosition pos;
    if (callable.GetInputsCount() == 7) {
        pos.File = AS_VALUE(TDataLiteral, callable.GetInput(4))->AsValue().AsStringRef();
        pos.Row = AS_VALUE(TDataLiteral, callable.GetInput(5))->AsValue().Get<ui32>();
        pos.Column = AS_VALUE(TDataLiteral, callable.GetInput(6))->AsValue().Get<ui32>();
    }

    ui32 flags = 0;
    TFunctionTypeInfo funcInfo;
    const auto userType = static_cast<TType*>(userTypeNode.GetNode());

    const auto status = ctx.FunctionRegistry.FindFunctionTypeInfo(
        ctx.LangVer, *ctx.RuntimeSettings, ctx.Env, ctx.TypeInfoHelper, ctx.CountersProvider, funcName, userType->IsVoid() ? nullptr : userType,
        typeConfig, flags, pos, ctx.SecureParamsProvider, ctx.LogProvider, &funcInfo);

    if (!status.IsOk()) {
        UdfTerminate((TStringBuilder() << pos << " Failed to find UDF function " << funcName << ", reason: "
                                       << status.GetError())
                         .c_str());
    }

    bool wrapDateTimeConvert = false;
    const auto callableFuncType = AS_TYPE(TCallableType, funcInfo.FunctionType);
    const auto callableNodeType = AS_TYPE(TCallableType, callable.GetType()->GetReturnType());
    const auto runConfigFuncType = funcInfo.RunConfigType;
    const auto runConfigNodeType = runCfgNode.GetStaticType();

    if (!runConfigFuncType->IsSameType(*runConfigNodeType)) {
        // It's only legal, when the compiled UDF declares its
        // signature using run config at compilation phase, but then
        // omits it in favor to function currying at execution phase.
        // And vice versa for the forward compatibility.
        if (!runConfigNodeType->IsVoid() && !runConfigFuncType->IsVoid()) {
            TString diff = TStringBuilder()
                           << "run config type mismatch, expected: "
                           << PrintNode((runConfigNodeType), /*singleLine=*/true)
                           << ", actual: "
                           << PrintNode(runConfigFuncType, /*singleLine=*/true);
            UdfTerminate((TStringBuilder() << pos
                                           << " UDF Function '"
                                           << funcName
                                           << "' "
                                           << TruncateTypeDiff(diff))
                             .c_str());
        }

        const auto callableType = runConfigNodeType->IsVoid()
                                      ? callableNodeType
                                      : callableFuncType;
        const auto runConfigType = runConfigNodeType->IsVoid()
                                       ? runConfigFuncType
                                       : runConfigNodeType;

        // If so, check the following invariants:
        // * The first argument of the head function in the sequence
        //   of the curried functions has to be the same as the
        //   run config type.
        // * All other arguments of the head function in the sequence
        //   of the curried function have to be optional.
        // * The type of the resulting callable has to be the same
        //   as the function type.
        if (callableType->GetArgumentsCount() - callableType->GetOptionalArgumentsCount() != 1U) {
            UdfTerminate((TStringBuilder() << pos
                                           << " Udf Function '"
                                           << funcName
                                           << "' wrapper has more than one required argument: "
                                           << PrintNode(callableType))
                             .c_str());
        }
        const auto firstArgType = callableType->GetArgumentType(0);
        if (!runConfigType->IsSameType(*firstArgType)) {
            TString diff = TStringBuilder()
                           << "type mismatch, expected run config type: "
                           << PrintNode(runConfigType, /*singleLine=*/true)
                           << ", actual: "
                           << PrintNode(firstArgType, /*singleLine=*/true);
            UdfTerminate((TStringBuilder() << pos
                                           << " Udf Function '"
                                           << funcName
                                           << "' "
                                           << TruncateTypeDiff(diff))
                             .c_str());
        }
        const auto closureFuncType = runConfigNodeType->IsVoid()
                                         ? callableFuncType
                                         : AS_TYPE(TCallableType, callableFuncType->GetReturnType());
        const auto closureNodeType = runConfigNodeType->IsVoid()
                                         ? AS_TYPE(TCallableType, callableNodeType->GetReturnType())
                                         : callableNodeType;
        if (!closureNodeType->IsConvertableTo(*closureFuncType)) {
            if (!IsDateTimeConvertible(funcName, closureNodeType, closureFuncType, wrapDateTimeConvert)) {
                TString diff = TStringBuilder()
                               << "type mismatch, expected return type: "
                               << PrintNode(closureNodeType, /*singleLine=*/true)
                               << ", actual: "
                               << PrintNode(closureFuncType, /*singleLine=*/true);
                UdfTerminate((TStringBuilder() << pos
                                               << " Udf Function '"
                                               << funcName
                                               << "' "
                                               << TruncateTypeDiff(diff))
                                 .c_str());
            }
            MKQL_ENSURE(funcName == NUdf::TStringRef::Of("DateTime2.Format") ||
                            funcName == NUdf::TStringRef::Of("DateTime2.Convert"),
                        "Unexpected function violates the convertible invariants");
        }

        const auto runConfigCompNode = LocateNode(ctx.NodeLocator, *runCfgNode.GetNode());
        const auto runConfigArgs = funcInfo.FunctionType->GetArgumentsCount();
        return runConfigNodeType->IsVoid()
                   ? CreateUdfWrapper<true>(ctx, std::move(funcName), std::move(typeConfig), pos, callableNodeType, callableFuncType, userType, wrapDateTimeConvert)
                   : CreateUdfWrapper<false>(ctx, std::move(funcName), std::move(typeConfig), pos, runConfigCompNode, runConfigArgs, callableNodeType, closureFuncType, userType, wrapDateTimeConvert);
    }

    if (!callableFuncType->IsConvertableTo(*callableNodeType, /*ignoreTagged=*/true)) {
        if (!IsDateTimeConvertible(funcName, callableNodeType, callableFuncType, wrapDateTimeConvert)) {
            TString diff = TStringBuilder() << "type mismatch, expected return type: " << PrintNode(callableNodeType, /*singleLine=*/true) << ", actual:" << PrintNode(callableFuncType, /*singleLine=*/true);
            UdfTerminate((TStringBuilder() << pos << " UDF Function '" << funcName << "' " << TruncateTypeDiff(diff)).c_str());
        }
        MKQL_ENSURE(funcName == NUdf::TStringRef::Of("DateTime2.Format") ||
                        funcName == NUdf::TStringRef::Of("DateTime2.Convert"),
                    "Unexpected function violates the convertible invariants");
    }

    if (!funcInfo.Implementation) {
        UdfTerminate((TStringBuilder() << pos << " UDF implementation is not set for function " << funcName).c_str());
    }

    if (runConfigFuncType->IsVoid()) {
        if (ctx.ValidateMode == NUdf::EValidateMode::None && ctx.BridgeMode == NUdf::EBridgeMode::None && funcInfo.ModuleIR && funcInfo.IRFunctionName) {
            return new TUdfRunCodegeneratorNode(
                ctx.Mutables, std::move(funcName), std::move(typeConfig), pos, callableNodeType, callableFuncType, userType, wrapDateTimeConvert,
                std::move(funcInfo.ModuleIRUniqID), std::move(funcInfo.ModuleIR), std::move(funcInfo.IRFunctionName), std::move(funcInfo.Implementation));
        }
        return CreateUdfWrapper<true>(ctx, std::move(funcName), std::move(typeConfig), pos, callableNodeType, callableFuncType, userType, wrapDateTimeConvert);
    }

    const auto runCfgCompNode = LocateNode(ctx.NodeLocator, *runCfgNode.GetNode());
    return CreateUdfWrapper<false>(ctx, std::move(funcName), std::move(typeConfig), pos, runCfgCompNode, 1U, callableNodeType, callableFuncType, userType, wrapDateTimeConvert);
}

IComputationNode* WrapScriptUdf(TCallable& callable, const TComputationNodeFactoryContext& ctx) {
    MKQL_ENSURE(callable.GetInputsCount() == 4 || callable.GetInputsCount() == 7, "Expected 4 or 7 arguments");

    const auto funcNameNode = callable.GetInput(0);
    const auto userTypeNode = callable.GetInput(1);
    const auto typeConfigNode = callable.GetInput(2);
    const auto programNode = callable.GetInput(3);
    MKQL_ENSURE(userTypeNode.IsImmediate() && userTypeNode.GetStaticType()->IsType(), "Expected immediate type");

    TString funcName(AS_VALUE(TDataLiteral, funcNameNode)->AsValue().AsStringRef());
    TString typeConfig(AS_VALUE(TDataLiteral, typeConfigNode)->AsValue().AsStringRef());

    NUdf::TSourcePosition pos;
    if (callable.GetInputsCount() == 7) {
        pos.File = AS_VALUE(TDataLiteral, callable.GetInput(4))->AsValue().AsStringRef();
        pos.Row = AS_VALUE(TDataLiteral, callable.GetInput(5))->AsValue().Get<ui32>();
        pos.Column = AS_VALUE(TDataLiteral, callable.GetInput(6))->AsValue().Get<ui32>();
    }

    const auto userType = static_cast<TType*>(userTypeNode.GetNode());
    ui32 flags = 0;
    TFunctionTypeInfo funcInfo;
    const auto status = ctx.FunctionRegistry.FindFunctionTypeInfo(
        ctx.LangVer, *ctx.RuntimeSettings, ctx.Env, ctx.TypeInfoHelper, ctx.CountersProvider, funcName, userType,
        typeConfig, flags, pos, ctx.SecureParamsProvider, ctx.LogProvider, &funcInfo);

    if (!status.IsOk()) {
        UdfTerminate((TStringBuilder() << pos << " Failed to find UDF function " << funcName << ", reason: "
                                       << status.GetError())
                         .c_str());
    }

    if (!funcInfo.Implementation) {
        UdfTerminate((TStringBuilder() << pos << " UDF implementation is not set for function " << funcName).c_str());
    }

    if (funcInfo.FunctionType) {
        UdfTerminate((TStringBuilder() << pos << " UDF function type exists for function " << funcName).c_str());
    }

    const auto callableType = callable.GetType();
    MKQL_ENSURE(callableType->GetKind() == TType::EKind::Callable, "Expected callable type in callable type info");
    const auto callableResultType = callableType->GetReturnType();
    MKQL_ENSURE(callableResultType->GetKind() == TType::EKind::Callable, "Expected callable type in result of script wrapper");
    const auto funcTypeInfo = static_cast<TCallableType*>(callableResultType);

    const auto programCompNode = LocateNode(ctx.NodeLocator, *programNode.GetNode());
    return CreateUdfWrapper<false>(ctx, std::move(funcName), std::move(typeConfig), pos, programCompNode, 1U, funcTypeInfo, funcTypeInfo, userType, false);
}

} // namespace NKikimr::NMiniKQL
