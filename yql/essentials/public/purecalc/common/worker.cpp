#include "worker.h"
#include "worker_abi.h"
#include "compile_mkql.h"

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_user_data.h>
#include <yql/essentials/core/yql_user_data_storage.h>
#include <yql/essentials/providers/common/comp_nodes/yql_factory.h>
#include <yql/essentials/public/purecalc/common/names.h>
#include <yql/essentials/minikql/mkql_function_registry.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_node_builder.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_node_visitor.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_program_builder.h>
#include <yql/essentials/minikql/comp_nodes/mkql_factories.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_holders.h>
#include <yql/essentials/minikql/computation/mkql_computation_node_impl.h>
#include <yql/essentials/minikql/computation/mkql_external_node_invalidator.h>
#include <yql/essentials/providers/common/mkql/yql_provider_mkql.h>
#include <yql/essentials/providers/common/mkql/yql_type_mkql.h>
#include <yql/essentials/providers/common/schema/mkql/yql_mkql_schema.h>

#include <library/cpp/random_provider/random_provider.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/stream/file.h>
#include <yql/essentials/minikql/computation/mkql_custom_list.h>
#include <yql/essentials/parser/pg_wrapper/interface/comp_factory.h>

using namespace NYql;
using namespace NYql::NPureCalc;

TWorkerGraph::TWorkerGraph(
    const TExprNode::TPtr& exprRoot,
    TExprContext& exprCtx,
    const TString& serializedProgram,
    const NKikimr::NMiniKQL::IFunctionRegistry& funcRegistry,
    const TUserDataTable& userData,
    const TVector<const TStructExprType*>& inputTypes,
    const TVector<const TStructExprType*>& originalInputTypes,
    const TVector<const TStructExprType*>& rawInputTypes,
    const TTypeAnnotationNode* outputType,
    const TTypeAnnotationNode* rawOutputType,
    const TString& LLVMSettings,
    NKikimr::NUdf::ICountersProvider* countersProvider,
    ui64 nativeYtTypeFlags,
    TMaybe<ui64> deterministicTimeProviderSeed,
    TLangVersion langver,
    bool insideEvaluation,
    NYql::TRuntimeSettings::TConstPtr runtimeSettings)
    : ScopedAlloc(__LOCATION__)
    , Env(ScopedAlloc)
    , FuncRegistry(funcRegistry)
    , RandomProvider(CreateDefaultRandomProvider())
    , TimeProvider(deterministicTimeProviderSeed ? CreateDeterministicTimeProvider(*deterministicTimeProviderSeed) : CreateDefaultTimeProvider())
    , LLVMSettings(LLVMSettings)
    , NativeYtTypeFlags(nativeYtTypeFlags)
    , RuntimeSettings(std::move(runtimeSettings))
{
    // Build the root MKQL node
    NCommon::TMemoizedTypesMap typeMemoization;
    NKikimr::NMiniKQL::TRuntimeNode rootNode;
    if (exprRoot) {
        rootNode = CompileMkql(exprRoot, exprCtx, FuncRegistry, Env, userData, &typeMemoization);
    } else {
        rootNode = NKikimr::NMiniKQL::DeserializeRuntimeNode(serializedProgram, Env);
    }

    // Prepare container for input nodes

    const ui32 inputsCount = inputTypes.size();

    YQL_ENSURE(inputTypes.size() == originalInputTypes.size());

    SelfNodes.resize(inputsCount, nullptr);

    YQL_ENSURE(SelfNodes.size() == inputsCount);

    // Setup struct types

    NKikimr::NMiniKQL::TProgramBuilder pgmBuilder(Env, FuncRegistry, /*voidWithEffects=*/false, langver);
    for (ui32 i = 0; i < inputsCount; ++i) {
        const auto* type = static_cast<NKikimr::NMiniKQL::TStructType*>(NCommon::BuildType(TPositionHandle(), *inputTypes[i], pgmBuilder, typeMemoization));
        const auto* originalType = type;
        const auto* rawType = static_cast<NKikimr::NMiniKQL::TStructType*>(NCommon::BuildType(TPositionHandle(), *rawInputTypes[i], pgmBuilder, typeMemoization));
        if (inputTypes[i] != originalInputTypes[i]) {
            YQL_ENSURE(inputTypes[i]->GetSize() >= originalInputTypes[i]->GetSize());
            originalType = static_cast<NKikimr::NMiniKQL::TStructType*>(NCommon::BuildType(TPositionHandle(), *originalInputTypes[i], pgmBuilder, typeMemoization));
        }

        InputTypes.push_back(type);
        OriginalInputTypes.push_back(originalType);
        RawInputTypes.push_back(rawType);
    }

    if (outputType) {
        OutputType = NCommon::BuildType(TPositionHandle(), *outputType, pgmBuilder, typeMemoization);
    }
    if (rawOutputType) {
        RawOutputType = NCommon::BuildType(TPositionHandle(), *rawOutputType, pgmBuilder, typeMemoization);
    }

    if (!exprRoot) {
        auto outMkqlType = rootNode.GetStaticType();
        if (outMkqlType->GetKind() == NKikimr::NMiniKQL::TType::EKind::List) {
            outMkqlType = static_cast<NKikimr::NMiniKQL::TListType*>(outMkqlType)->GetItemType();
        } else if (outMkqlType->GetKind() == NKikimr::NMiniKQL::TType::EKind::Stream) {
            outMkqlType = static_cast<NKikimr::NMiniKQL::TStreamType*>(outMkqlType)->GetItemType();
        } else {
            ythrow TCompileError("", "") << "unexpected mkql output type " << NKikimr::NMiniKQL::TType::KindAsStr(outMkqlType->GetKind());
        }
        if (OutputType) {
            if (!OutputType->IsSameType(*outMkqlType)) {
                ythrow TCompileError("", "") << "precompiled program output type doesn't match the output schema";
            }
        } else {
            OutputType = outMkqlType;
            RawOutputType = outMkqlType;
        }
    }

    // Compile computation pattern

    const THashSet<NKikimr::NMiniKQL::TInternName> selfCallableNames = {
        Env.InternName(PurecalcInputCallableName),
        Env.InternName(PurecalcBlockInputCallableName)};

    NKikimr::NMiniKQL::TExploringNodeVisitor explorer;
    explorer.Walk(rootNode.GetNode(), Env.GetNodeStack());

    auto compositeNodeFactory = NKikimr::NMiniKQL::GetCompositeWithBuiltinFactory(
        {NKikimr::NMiniKQL::GetYqlFactory(), NYql::GetPgFactory()});

    auto nodeFactory = [&](
                           NKikimr::NMiniKQL::TCallable& callable, const NKikimr::NMiniKQL::TComputationNodeFactoryContext& ctx) -> NKikimr::NMiniKQL::IComputationNode* {
        if (selfCallableNames.contains(callable.GetType()->GetNameStr())) {
            if (insideEvaluation) {
                throw TErrorException(0) << "Inputs aren't available during evaluation";
            }

            YQL_ENSURE(callable.GetInputsCount() == 1, "Self takes exactly 1 argument");
            const auto inputIndex = AS_VALUE(NKikimr::NMiniKQL::TDataLiteral, callable.GetInput(0))->AsValue().Get<ui32>();
            YQL_ENSURE(inputIndex < inputsCount, "Self index is out of range");
            YQL_ENSURE(!SelfNodes[inputIndex], "Self can be called at most once with each index");
            return SelfNodes[inputIndex] = new NKikimr::NMiniKQL::TExternalComputationNode(ctx.Mutables);
        } else {
            return compositeNodeFactory(callable, ctx);
        }
    };

    NKikimr::NMiniKQL::TComputationPatternOpts computationPatternOpts(
        ScopedAlloc.Ref(),
        Env,
        nodeFactory,
        &funcRegistry,
        NKikimr::NUdf::EValidateMode::None,
        NKikimr::NUdf::EValidatePolicy::Exception,
        LLVMSettings,
        NKikimr::NMiniKQL::EGraphPerProcess::Multi,
        /*stats=*/nullptr,
        countersProvider,
        /*secureParamsProvider=*/nullptr,
        /*logProvider=*/nullptr,
        langver,
        RuntimeSettings);

    ComputationPattern = NKikimr::NMiniKQL::MakeComputationPattern(
        explorer,
        rootNode,
        {rootNode.GetNode()},
        computationPatternOpts);

    ComputationGraph = ComputationPattern->Clone(
        computationPatternOpts.ToComputationOptions(*RandomProvider, *TimeProvider));
    ComputationGraph->Prepare();
    TVector<NKikimr::NMiniKQL::IComputationExternalNode*> externalNodes;
    // Here is a problem, because invalidation of SelfNodes and Caches is not enough.
    // We must invalidate all nodes that "depend" on SelfNodes.
    // By "depend" we mean that these nodes somehow by some code flow can store values from SelfNodes.
    // But now there is no way to do this.
    //
    // So here we invalidate all external nodes to prevent only small subset of problems that we found by tests.
    for (const auto& node : ComputationGraph->GetNodes()) {
        if (dynamic_cast<NKikimr::NMiniKQL::IComputationExternalNode*>(node.Get())) {
            externalNodes.push_back(static_cast<NKikimr::NMiniKQL::IComputationExternalNode*>(node.Get()));
        }
    }
    for (auto* selfNode : SelfNodes) {
        if (selfNode) {
            externalNodes.push_back(selfNode);
        }
    }

    ExternalNodeInvalidator = NKikimr::NMiniKQL::TComputationExternalNodeInvalidator(externalNodes);

    // Scoped alloc acquires itself on construction. We need to release it before returning control to user.
    // Note that scoped alloc releases itself on destruction so it is no problem if the above code throws.
    ScopedAlloc.Release();
}

TWorkerGraph::~TWorkerGraph() {
    // Remember, we've released scoped alloc in constructor? Now, we need to acquire it back before destroying.
    ScopedAlloc.Acquire();
}

template <typename TBase>
TWorkerImpl<TBase>::TWorkerImpl(
    TWorkerFactoryPtr factory,
    const TExprNode::TPtr& exprRoot,
    TExprContext& exprCtx,
    const TString& serializedProgram,
    const NKikimr::NMiniKQL::IFunctionRegistry& funcRegistry,
    const TUserDataTable& userData,
    const TVector<const TStructExprType*>& inputTypes,
    const TVector<const TStructExprType*>& originalInputTypes,
    const TVector<const TStructExprType*>& rawInputTypes,
    const TTypeAnnotationNode* outputType,
    const TTypeAnnotationNode* rawOutputType,
    const TString& LLVMSettings,
    NKikimr::NUdf::ICountersProvider* countersProvider,
    ui64 nativeYtTypeFlags,
    TMaybe<ui64> deterministicTimeProviderSeed,
    TLangVersion langver,
    NYql::TRuntimeSettings::TConstPtr runtimeSettings)
    : WorkerFactory_(std::move(factory))
    , Graph_(exprRoot, exprCtx, serializedProgram, funcRegistry, userData,
             inputTypes, originalInputTypes, rawInputTypes, outputType, rawOutputType,
             LLVMSettings, countersProvider, nativeYtTypeFlags, deterministicTimeProviderSeed, langver, /*insideEvaluation=*/false,
             std::move(runtimeSettings))
{
}

template <typename TBase>
inline ui32 TWorkerImpl<TBase>::GetInputsCount() const {
    return Graph_.InputTypes.size();
}

template <typename TBase>
void TWorkerImpl<TBase>::InitializeAbi() {
    auto& api = static_cast<NAbi::TWorkerV1&>(*this);
    api.Allocator = NKikimr::NMiniKQL::MakeAllocatorApi(Graph_.ScopedAlloc);
    api.AllocatorScope = {&Graph_.ScopedAlloc,
                          [](void* context) noexcept {
                              static_cast<NKikimr::NMiniKQL::TScopedAlloc*>(context)->Acquire();
                          },
                          [](void* context) noexcept { static_cast<NKikimr::NMiniKQL::TScopedAlloc*>(context)->Release(); }};
    api.MemoryUsage = &GetGraph().GetMemInfo();
    api.ValueBuilder = GetGraph().GetContext().Builder;
    api.TypeInfoHelper = GetGraph().GetContext().TypeInfoHelper.Get();
    api.InputsCount = Graph_.InputTypes.size();
    api.NativeYtTypeFlags = Graph_.NativeYtTypeFlags;
    api.LLVMSettings = {.Data = Graph_.LLVMSettings.data(), .Size = Graph_.LLVMSettings.size()};
    api.ScopedAlloc = &Graph_.ScopedAlloc;
    api.Graph = Graph_.ComputationGraph.Get();
    api.FunctionRegistry = &Graph_.FuncRegistry;
    api.TypeEnvironment = &Graph_.Env;
    api.RuntimeSettings = Graph_.RuntimeSettings.Get();
    InitializeAbiTypes();
    using TConcrete = std::conditional_t<std::is_same_v<TBase, IPullStreamWorker>, TPullStreamWorker,
                                         std::conditional_t<std::is_same_v<TBase, IPullListWorker>, TPullListWorker, TPushStreamWorker>>;
    auto& worker = static_cast<TConcrete&>(*this);
    InitializeWorkerOperations(worker);
    InitializeWorkerTypes(worker);
    InitializeWorkerMode(worker);
}

template <typename TBase>
void TWorkerImpl<TBase>::InitializeAbiTypes() {
    auto& api = static_cast<NAbi::TWorkerV1&>(*this);
    AbiInputTypes_.assign(Graph_.InputTypes.begin(), Graph_.InputTypes.end());
    AbiOriginalInputTypes_.assign(Graph_.OriginalInputTypes.begin(), Graph_.OriginalInputTypes.end());
    AbiRawInputTypes_.assign(Graph_.RawInputTypes.begin(), Graph_.RawInputTypes.end());
    api.InputTypes = AbiInputTypes_.data();
    api.OriginalInputTypes = AbiOriginalInputTypes_.data();
    api.RawInputTypes = AbiRawInputTypes_.data();
    api.OutputType = Graph_.OutputType;
    api.RawOutputType = Graph_.RawOutputType;
}

template <typename TBase>
inline const NKikimr::NMiniKQL::TStructType* TWorkerImpl<TBase>::GetInputType(ui32 inputIndex, bool original) const {
    const auto& container = original ? Graph_.OriginalInputTypes : Graph_.InputTypes;

    YQL_ENSURE(inputIndex < container.size(), "invalid input index (" << inputIndex << ") in GetInputType call");

    return container[inputIndex];
}

template <typename TBase>
inline const NKikimr::NMiniKQL::TStructType* TWorkerImpl<TBase>::GetInputType(bool original) const {
    const auto& container = original ? Graph_.OriginalInputTypes : Graph_.InputTypes;

    YQL_ENSURE(container.size() == 1, "GetInputType() can be used only for single-input programs");

    return container[0];
}

template <typename TBase>
inline const NKikimr::NMiniKQL::TStructType* TWorkerImpl<TBase>::GetRawInputType(ui32 inputIndex) const {
    const auto& container = Graph_.RawInputTypes;
    YQL_ENSURE(inputIndex < container.size(), "invalid input index (" << inputIndex << ") in GetInputType call");
    return container[inputIndex];
}

template <typename TBase>
inline const NKikimr::NMiniKQL::TStructType* TWorkerImpl<TBase>::GetRawInputType() const {
    const auto& container = Graph_.RawInputTypes;
    YQL_ENSURE(container.size() == 1, "GetInputType() can be used only for single-input programs");
    return container[0];
}

template <typename TBase>
inline const NKikimr::NMiniKQL::TType* TWorkerImpl<TBase>::GetOutputType() const {
    return Graph_.OutputType;
}

template <typename TBase>
inline const NKikimr::NMiniKQL::TType* TWorkerImpl<TBase>::GetRawOutputType() const {
    return Graph_.RawOutputType;
}

template <typename TBase>
NYT::TNode TWorkerImpl<TBase>::MakeInputSchema(ui32 inputIndex) const {
    auto p = WorkerFactory_.lock();
    YQL_ENSURE(p, "Access to destroyed worker factory");
    return p->MakeInputSchema(inputIndex);
}

template <typename TBase>
NYT::TNode TWorkerImpl<TBase>::MakeInputSchema() const {
    auto p = WorkerFactory_.lock();
    YQL_ENSURE(p, "Access to destroyed worker factory");
    return p->MakeInputSchema();
}

template <typename TBase>
NYT::TNode TWorkerImpl<TBase>::MakeOutputSchema() const {
    auto p = WorkerFactory_.lock();
    YQL_ENSURE(p, "Access to destroyed worker factory");
    return p->MakeOutputSchema();
}

template <typename TBase>
NYT::TNode TWorkerImpl<TBase>::MakeOutputSchema(ui32) const {
    auto p = WorkerFactory_.lock();
    YQL_ENSURE(p, "Access to destroyed worker factory");
    return p->MakeOutputSchema();
}

template <typename TBase>
NYT::TNode TWorkerImpl<TBase>::MakeOutputSchema(TStringBuf) const {
    auto p = WorkerFactory_.lock();
    YQL_ENSURE(p, "Access to destroyed worker factory");
    return p->MakeOutputSchema();
}

template <typename TBase>
NYT::TNode TWorkerImpl<TBase>::MakeFullOutputSchema() const {
    return NCommon::TypeToYsonNode(GetOutputType());
}

template <typename TBase>
inline NKikimr::NMiniKQL::TScopedAlloc& TWorkerImpl<TBase>::GetScopedAlloc() {
    return Graph_.ScopedAlloc;
}

template <typename TBase>
inline NKikimr::NMiniKQL::IComputationGraph& TWorkerImpl<TBase>::GetGraph() {
    return *Graph_.ComputationGraph;
}

template <typename TBase>
inline const NKikimr::NMiniKQL::IFunctionRegistry&
TWorkerImpl<TBase>::GetFunctionRegistry() const {
    return Graph_.FuncRegistry;
}

template <typename TBase>
inline NKikimr::NMiniKQL::TTypeEnvironment&
TWorkerImpl<TBase>::GetTypeEnvironment() {
    return Graph_.Env;
}

template <typename TBase>
inline const TString& TWorkerImpl<TBase>::GetLLVMSettings() const {
    return Graph_.LLVMSettings;
}

template <typename TBase>
inline ui64 TWorkerImpl<TBase>::GetNativeYtTypeFlags() const {
    return Graph_.NativeYtTypeFlags;
}

template <typename TBase>
ITimeProvider* TWorkerImpl<TBase>::GetTimeProvider() const {
    return Graph_.TimeProvider.Get();
}

template <typename TBase>
void TWorkerImpl<TBase>::Release() {
    if (auto p = WorkerFactory_.lock()) {
        p->ReturnWorker(this);
    } else {
        delete this;
    }
}

template <typename TBase>
void TWorkerImpl<TBase>::Invalidate() {
    auto& ctx = Graph_.ComputationGraph->GetContext();
    Graph_.ExternalNodeInvalidator.InvalidateMutables(ctx);
    Graph_.ComputationGraph->InvalidateCaches();
}

template <typename TBase>
void TWorkerImpl<TBase>::CheckState(bool finish) {
    PrepareCheckState(finish);
    if (finish) {
        Graph_.ComputationGraph->Invalidate();
    }

    if (auto pos = Graph_.ComputationGraph->GetNotConsumedLinear()) {
        UdfTerminate((TStringBuilder() << pos << " Linear value is not consumed").c_str());
    }
}

TPullStreamWorker::~TPullStreamWorker() {
    auto guard = Guard(GetScopedAlloc());
    Output_.Clear();
}

void TPullStreamWorker::SetInput(NKikimr::NUdf::TUnboxedValue&& value, ui32 inputIndex) {
    const auto inputsCount = Graph_.SelfNodes.size();

    if (Y_UNLIKELY(inputIndex >= inputsCount)) {
        ythrow yexception() << "invalid input index (" << inputIndex << ") in SetInput call";
    }

    if (HasInput_.size() < inputsCount) {
        HasInput_.resize(inputsCount, false);
    }

    if (Y_UNLIKELY(HasInput_[inputIndex])) {
        ythrow yexception() << "input value for #" << inputIndex << " input is already set";
    }

    auto selfNode = Graph_.SelfNodes[inputIndex];

    if (selfNode) {
        YQL_ENSURE(value);
        selfNode->SetValue(Graph_.ComputationGraph->GetContext(), std::move(value));
    }

    HasInput_[inputIndex] = true;

    if (CheckAllInputsSet()) {
        NKikimr::NMiniKQL::TBindTerminator bind(Graph_.ComputationGraph->GetTerminator());
        Output_ = Graph_.ComputationGraph->GetValue();
    }
}

NKikimr::NUdf::TUnboxedValue& TPullStreamWorker::GetOutput() {
    if (Y_UNLIKELY(!CheckAllInputsSet())) {
        ythrow yexception() << "some input values have not been set";
    }

    return Output_;
}

void TPullStreamWorker::PrepareCheckState(bool finish) {
    if (finish) {
        Output_ = NKikimr::NUdf::TUnboxedValue::Invalid();
    }
}

void TPullStreamWorker::Release() {
    with_lock (GetScopedAlloc()) {
        Output_ = NKikimr::NUdf::TUnboxedValue::Invalid();
        for (auto selfNode : Graph_.SelfNodes) {
            if (selfNode) {
                selfNode->SetValue(Graph_.ComputationGraph->GetContext(), NKikimr::NUdf::TUnboxedValue::Invalid());
            }
        }
    }
    HasInput_.clear();
    TWorkerImpl<IPullStreamWorker>::Release();
}

TPullListWorker::~TPullListWorker() {
    auto guard = Guard(GetScopedAlloc());
    Output_.Clear();
    OutputIterator_.Clear();
}

void TPullListWorker::SetInput(NKikimr::NUdf::TUnboxedValue&& value, ui32 inputIndex) {
    const auto inputsCount = Graph_.SelfNodes.size();

    if (Y_UNLIKELY(inputIndex >= inputsCount)) {
        ythrow yexception() << "invalid input index (" << inputIndex << ") in SetInput call";
    }

    if (HasInput_.size() < inputsCount) {
        HasInput_.resize(inputsCount, false);
    }

    if (Y_UNLIKELY(HasInput_[inputIndex])) {
        ythrow yexception() << "input value for #" << inputIndex << " input is already set";
    }

    auto selfNode = Graph_.SelfNodes[inputIndex];

    if (selfNode) {
        YQL_ENSURE(value);
        selfNode->SetValue(Graph_.ComputationGraph->GetContext(), std::move(value));
    }

    HasInput_[inputIndex] = true;

    if (CheckAllInputsSet()) {
        NKikimr::NMiniKQL::TBindTerminator bind(Graph_.ComputationGraph->GetTerminator());
        Output_ = Graph_.ComputationGraph->GetValue();
        ResetOutputIterator();
    }
}

NKikimr::NUdf::TUnboxedValue& TPullListWorker::GetOutput() {
    if (Y_UNLIKELY(!CheckAllInputsSet())) {
        ythrow yexception() << "some input values have not been set";
    }

    return Output_;
}

NKikimr::NUdf::TUnboxedValue& TPullListWorker::GetOutputIterator() {
    if (Y_UNLIKELY(!CheckAllInputsSet())) {
        ythrow yexception() << "some input values have not been set";
    }

    return OutputIterator_;
}

void TPullListWorker::ResetOutputIterator() {
    if (Y_UNLIKELY(!CheckAllInputsSet())) {
        ythrow yexception() << "some input values have not been set";
    }

    OutputIterator_ = Output_.GetListIterator();
}

void TPullListWorker::Release() {
    with_lock (GetScopedAlloc()) {
        Output_ = NKikimr::NUdf::TUnboxedValue::Invalid();
        OutputIterator_ = NKikimr::NUdf::TUnboxedValue::Invalid();

        for (auto selfNode : Graph_.SelfNodes) {
            if (selfNode) {
                selfNode->SetValue(Graph_.ComputationGraph->GetContext(), NKikimr::NUdf::TUnboxedValue::Invalid());
            }
        }
    }
    HasInput_.clear();
    TWorkerImpl<IPullListWorker>::Release();
}

void TPullListWorker::PrepareCheckState(bool finish) {
    if (finish) {
        Output_ = NKikimr::NUdf::TUnboxedValue::Invalid();
        OutputIterator_ = NKikimr::NUdf::TUnboxedValue::Invalid();
    }
}

namespace {
class TPushStream final: public NKikimr::NMiniKQL::TCustomListValue {
private:
    mutable bool HasIterator_ = false;
    bool HasValue_ = false;
    bool IsFinished_ = false;
    NKikimr::NUdf::TUnboxedValue Value_ = NKikimr::NUdf::TUnboxedValue::Invalid();

public:
    using TCustomListValue::TCustomListValue;

    void SetValue(NKikimr::NUdf::TUnboxedValue&& value) {
        Value_ = std::move(value);
        HasValue_ = true;
    }

    void SetFinished() {
        IsFinished_ = true;
    }

    NKikimr::NUdf::TUnboxedValue GetListIterator() const override {
        YQL_ENSURE(!HasIterator_, "only one pass over input is supported");
        HasIterator_ = true;
        return NKikimr::NUdf::TUnboxedValuePod(const_cast<TPushStream*>(this));
    }

    NKikimr::NUdf::EFetchStatus Fetch(NKikimr::NUdf::TUnboxedValue& result) override {
        if (IsFinished_) {
            return NKikimr::NUdf::EFetchStatus::Finish;
        } else if (!HasValue_) {
            return NKikimr::NUdf::EFetchStatus::Yield;
        } else {
            result = std::move(Value_);
            HasValue_ = false;
            return NKikimr::NUdf::EFetchStatus::Ok;
        }
    }
};
} // namespace

void TPushStreamWorker::FeedToConsumer() {
    NKikimr::NMiniKQL::TBindTerminator bind(Graph_.ComputationGraph->GetTerminator());
    auto value = Graph_.ComputationGraph->GetValue();

    for (;;) {
        NKikimr::NUdf::TUnboxedValue item;
        auto status = value.Fetch(item);

        if (status != NKikimr::NUdf::EFetchStatus::Ok) {
            break;
        }

        Consumer_->OnObject(&item);
    }
}

NYql::NUdf::IBoxedValue* TPushStreamWorker::GetPushStream() const {
    auto& ctx = Graph_.ComputationGraph->GetContext();
    NUdf::TUnboxedValue pushStream = SelfNode_->GetValue(ctx);

    if (Y_UNLIKELY(pushStream.IsInvalid())) {
        SelfNode_->SetValue(ctx, Graph_.ComputationGraph->GetHolderFactory().Create<TPushStream>());
        pushStream = SelfNode_->GetValue(ctx);
    }

    return pushStream.AsBoxed().Get();
}

void TPushStreamWorker::SetConsumer(THolder<IConsumer<const NKikimr::NUdf::TUnboxedValue*>> consumer) {
    auto guard = Guard(GetScopedAlloc());
    const auto inputsCount = Graph_.SelfNodes.size();

    YQL_ENSURE(inputsCount < 2, "push stream mode doesn't support several inputs");
    YQL_ENSURE(!Consumer_, "consumer is already set");

    Consumer_ = std::move(consumer);

    if (inputsCount == 1) {
        SelfNode_ = Graph_.SelfNodes[0];
    }

    if (SelfNode_) {
        SelfNode_->SetValue(
            Graph_.ComputationGraph->GetContext(),
            Graph_.ComputationGraph->GetHolderFactory().Create<TPushStream>());
    }

    FeedToConsumer();
}

void TPushStreamWorker::Push(NKikimr::NUdf::TUnboxedValue&& value) {
    YQL_ENSURE(Consumer_, "consumer is not set");
    YQL_ENSURE(!Finished_, "OnFinish has already been sent to the consumer; no new values can be pushed");

    if (Y_LIKELY(SelfNode_)) {
        static_cast<TPushStream*>(GetPushStream())->SetValue(std::move(value));
    }

    FeedToConsumer();
}

void TPushStreamWorker::OnFinish() {
    YQL_ENSURE(Consumer_, "consumer is not set");
    YQL_ENSURE(!Finished_, "already finished");

    if (Y_LIKELY(SelfNode_)) {
        static_cast<TPushStream*>(GetPushStream())->SetFinished();
    }

    FeedToConsumer();

    Consumer_->OnFinish();

    Finished_ = true;
}

void TPushStreamWorker::Release() {
    with_lock (GetScopedAlloc()) {
        Consumer_.reset();
        if (SelfNode_) {
            SelfNode_->SetValue(Graph_.ComputationGraph->GetContext(), NKikimr::NUdf::TUnboxedValue::Invalid());
        }
        SelfNode_ = nullptr;
    }
    Finished_ = false;
    TWorkerImpl<IPushStreamWorker>::Release();
}

void TPushStreamWorker::PrepareCheckState(bool finish) {
    Y_UNUSED(finish);
}

namespace NYql::NPureCalc {
template class TWorkerImpl<IPullStreamWorker>;

template class TWorkerImpl<IPullListWorker>;

template class TWorkerImpl<IPushStreamWorker>;
} // namespace NYql::NPureCalc
