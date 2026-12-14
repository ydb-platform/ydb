#pragma once

#include <yql/essentials/public/purecalc/common/interface.h>

#include <yql/essentials/public/udf/udf_value.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_user_data.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/mkql_node.h>
#include <yql/essentials/minikql/mkql_node_visitor.h>
#include <yql/essentials/minikql/computation/mkql_computation_node.h>
#include <yql/essentials/minikql/computation/mkql_external_node_invalidator.h>
#include <yql/essentials/minikql/runtime_settings/runtime_settings.h>
#include <yql/essentials/providers/common/mkql/yql_provider_mkql.h>

#include <memory>

namespace NYql::NPureCalc {
struct TWorkerGraph {
    TWorkerGraph(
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
        NYql::TRuntimeSettings::TConstPtr runtimeSettings);

    ~TWorkerGraph();

    NKikimr::NMiniKQL::TScopedAlloc ScopedAlloc;
    NKikimr::NMiniKQL::TTypeEnvironment Env;
    const NKikimr::NMiniKQL::IFunctionRegistry& FuncRegistry;
    TIntrusivePtr<IRandomProvider> RandomProvider;
    TIntrusivePtr<ITimeProvider> TimeProvider;
    NKikimr::NMiniKQL::IComputationPattern::TPtr ComputationPattern;
    THolder<NKikimr::NMiniKQL::IComputationGraph> ComputationGraph;
    TString LLVMSettings;
    ui64 NativeYtTypeFlags;
    TMaybe<TString> TimestampColumn;
    const NKikimr::NMiniKQL::TType* OutputType = nullptr;
    const NKikimr::NMiniKQL::TType* RawOutputType = nullptr;
    NYql::TRuntimeSettings::TConstPtr RuntimeSettings;
    TVector<NKikimr::NMiniKQL::IComputationExternalNode*> SelfNodes;
    NKikimr::NMiniKQL::TComputationExternalNodeInvalidator ExternalNodeInvalidator;
    TVector<const NKikimr::NMiniKQL::TStructType*> InputTypes;
    TVector<const NKikimr::NMiniKQL::TStructType*> OriginalInputTypes;
    TVector<const NKikimr::NMiniKQL::TStructType*> RawInputTypes;
};

template <typename TBase>
class TWorkerImpl: public TBase {
public:
    using TWorkerFactoryPtr = std::weak_ptr<IWorkerFactory>;

private:
    // Worker factory implementation should stay alive for this worker to operate correctly.
    TWorkerFactoryPtr WorkerFactory_;

protected:
    TWorkerGraph Graph_;
    TVector<const NKikimr::NUdf::TType*> AbiInputTypes_;
    TVector<const NKikimr::NUdf::TType*> AbiOriginalInputTypes_;
    TVector<const NKikimr::NUdf::TType*> AbiRawInputTypes_;

public:
    virtual ~TWorkerImpl() = default;

    TWorkerImpl(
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
        NYql::TRuntimeSettings::TConstPtr runtimeSettings);

    void InitializeAbi();
    void InitializeAbiTypes();

    ui32 GetInputsCount() const;
    const NKikimr::NMiniKQL::TStructType* GetInputType(ui32, bool) const;
    const NKikimr::NMiniKQL::TStructType* GetInputType(bool) const;
    const NKikimr::NMiniKQL::TStructType* GetRawInputType(ui32) const;
    const NKikimr::NMiniKQL::TStructType* GetRawInputType() const;
    const NKikimr::NMiniKQL::TType* GetOutputType() const;
    const NKikimr::NMiniKQL::TType* GetRawOutputType() const;
    NYT::TNode MakeInputSchema() const;
    NYT::TNode MakeInputSchema(ui32) const;
    NYT::TNode MakeOutputSchema() const;
    NYT::TNode MakeOutputSchema(ui32) const;
    NYT::TNode MakeOutputSchema(TStringBuf) const;
    NYT::TNode MakeFullOutputSchema() const;
    NKikimr::NMiniKQL::TScopedAlloc& GetScopedAlloc();
    NKikimr::NMiniKQL::IComputationGraph& GetGraph();
    const NKikimr::NMiniKQL::IFunctionRegistry& GetFunctionRegistry() const;
    NKikimr::NMiniKQL::TTypeEnvironment& GetTypeEnvironment();
    const TString& GetLLVMSettings() const;
    ui64 GetNativeYtTypeFlags() const;
    ITimeProvider* GetTimeProvider() const;
    void Invalidate();
    void CheckState(bool finish);
    virtual void PrepareCheckState(bool finish) = 0;

    void Release();
};

class TPullStreamWorker final: public TWorkerImpl<IPullStreamWorker> {
private:
    NKikimr::NUdf::TUnboxedValue Output_ = NKikimr::NUdf::TUnboxedValue::Invalid();
    TVector<bool> HasInput_;

    inline bool CheckAllInputsSet() {
        return AllOf(HasInput_, [](bool x) { return x; });
    }

public:
    using TWorkerImpl::TWorkerImpl;
    ~TPullStreamWorker() override;

    void SetInput(NKikimr::NUdf::TUnboxedValue&&, ui32);
    NKikimr::NUdf::TUnboxedValue& GetOutput();
    void PrepareCheckState(bool finish) final;

    void Release();
};

class TPullListWorker final: public TWorkerImpl<IPullListWorker> {
private:
    NKikimr::NUdf::TUnboxedValue Output_ = NKikimr::NUdf::TUnboxedValue::Invalid();
    NKikimr::NUdf::TUnboxedValue OutputIterator_ = NKikimr::NUdf::TUnboxedValue::Invalid();
    TVector<bool> HasInput_;

    inline bool CheckAllInputsSet() {
        return AllOf(HasInput_, [](bool x) { return x; });
    }

public:
    using TWorkerImpl::TWorkerImpl;
    ~TPullListWorker() override;

    void SetInput(NKikimr::NUdf::TUnboxedValue&&, ui32);
    NKikimr::NUdf::TUnboxedValue& GetOutput();
    NKikimr::NUdf::TUnboxedValue& GetOutputIterator();
    void ResetOutputIterator();
    void PrepareCheckState(bool finish) final;

    void Release();
};

class TPushStreamWorker final: public TWorkerImpl<IPushStreamWorker> {
private:
    THolder<IConsumer<const NKikimr::NUdf::TUnboxedValue*>> Consumer_{};
    bool Finished_ = false;
    NKikimr::NMiniKQL::IComputationExternalNode* SelfNode_ = nullptr;

public:
    using TWorkerImpl::TWorkerImpl;

private:
    void FeedToConsumer();
    NYql::NUdf::IBoxedValue* GetPushStream() const;
    void PrepareCheckState(bool finish) final;

public:
    void SetConsumer(THolder<IConsumer<const NKikimr::NUdf::TUnboxedValue*>>);
    void Push(NKikimr::NUdf::TUnboxedValue&&);
    void OnFinish();

    void Release();
};
} // namespace NYql::NPureCalc
