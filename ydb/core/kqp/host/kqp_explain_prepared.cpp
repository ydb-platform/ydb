#include "kqp_host_impl.h"

#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/host/kqp_transform.h>
#include <ydb/core/kqp/opt/kqp_query_plan.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo.h>

namespace NKikimr::NKqp {

namespace {

using namespace NYql;
using namespace NYql::NNodes;
using namespace NThreading;

class TKqpExplainPreparedTransformer : public NYql::TGraphTransformerBase {
public:
    TKqpExplainPreparedTransformer(TIntrusivePtr<IKqpGateway> gateway, const TString& cluster,
        TIntrusivePtr<TKqlTransformContext> transformCtx, const NMiniKQL::IFunctionRegistry* funcRegistry,
        TTypeAnnotationContext& typeCtx, TIntrusivePtr<NOpt::TKqpOptimizeContext> optCtx)
        : Gateway(gateway)
        , Cluster(cluster)
        , TransformCtx(transformCtx)
        , FuncRegistry(funcRegistry)
        , CurrentTxIndex(0)
        , TypeCtx(typeCtx)
        , OptimizeCtx(optCtx)
    {
        TxAlloc = TransformCtx->QueryCtx->QueryData->GetAllocState();
    }

    TStatus DoTransform(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output, NYql::TExprContext& ctx) override {
        if (!TransformCtx->ExplainTransformerInput) {
            ctx.IssueManager.RaiseIssue(TIssue("No input nodes for explain transformer"));
            return TStatus::Error;
        }

        output = input;
        auto preparedQueryCopy = std::make_unique<NKikimrKqp::TPreparedQuery>(*TransformCtx->QueryCtx->PreparingQuery);
        TPreparedQueryHolder::TConstPtr queryConstPtr = std::make_shared<TPreparedQueryHolder>(
            preparedQueryCopy.release(), FuncRegistry);

        auto& query = *TransformCtx->QueryCtx->PreparingQuery->MutablePhysicalQuery();
        TxResults.resize(query.TransactionsSize());
        while (CurrentTxIndex < query.TransactionsSize()) {
            const auto& tx = queryConstPtr->GetPhyTx(CurrentTxIndex);
            bool prepared = PrepareParameters(tx);

            if (tx->IsLiteralTx() && prepared) {
                IKqpGateway::TExecPhysicalRequest request(TxAlloc);
                request.Transactions.emplace_back(tx, TransformCtx->QueryCtx->QueryData);
                request.NeedTxId = false;

                ExecuteFuture = Gateway->ExecuteLiteral(std::move(request), TransformCtx->QueryCtx->QueryData, CurrentTxIndex);

                Promise = NewPromise();
                ExecuteFuture.Apply([promise = Promise](const TFuture<IKqpGateway::TExecPhysicalResult> future) mutable {
                    YQL_ENSURE(future.HasValue());
                    promise.SetValue();
                });

                return TStatus::Async;
            }

            ++CurrentTxIndex;
        }

        SetPlans(input, query, TKqpPhysicalQuery(TransformCtx->ExplainTransformerInput), TKqpPhysicalQuery(input), std::move(TxResults), 
            ctx, Gateway->GetDatabase(), Cluster, TransformCtx->Tables, TransformCtx->Config, TypeCtx, OptimizeCtx);

        if (const auto* bindings = TransformCtx->Tables->GetBindings()) {
            // ColumnHints and ItemType describe the compiled row layout. Only public
            // result names and diagnostic text use the current request's table names.
            const auto render = [&](TString* text) {
                if (text->Contains(TTableBindings::Stem)) {
                    *text = bindings->Render(*text);
                }
            };
            for (auto& binding : *query.MutableResultBindings()) {
                for (auto& column : *binding.MutableResultSetMeta()->Mutablecolumns()) {
                    render(column.Mutablename());
                }
            }
            render(query.MutableQueryAst());
            render(query.MutableQueryPlan());
            for (auto& tx : *query.MutableTransactions()) {
                render(tx.MutablePlan());
                for (auto& stage : *tx.MutableStages()) {
                    render(stage.MutableProgramAst());
                }
            }
        }

        return TStatus::Ok;
    }

    virtual void SetPlans(NYql::TExprNode::TPtr input, NKqpProto::TKqpPhyQuery& queryProto, const NYql::NNodes::TKqpPhysicalQuery& query, const NYql::NNodes::TKqpPhysicalQuery& peepHoleOptimizedQuery,
             TVector<TVector<NKikimrMiniKQL::TResult>> pureTxResults, NYql::TExprContext& ctx, const TString& database,
            const TString& cluster, const TIntrusivePtr<NYql::TKikimrTablesData> tablesData, NYql::TKikimrConfiguration::TPtr config,
            NYql::TTypeAnnotationContext& typeCtx, TIntrusivePtr<NOpt::TKqpOptimizeContext> optCtx) {

        PhyQuerySetTxPlans(queryProto, query, peepHoleOptimizedQuery, pureTxResults, ctx, database, cluster, tablesData, config, typeCtx, optCtx);
        queryProto.SetQueryAst(KqpExprToPrettyString(*input, ctx, config->GetEnableCompilerOptimizations()));
        TransformCtx->ExplainTransformerInput = nullptr;
    }

    NThreading::TFuture<void> DoGetAsyncFuture(const NYql::TExprNode& /*input*/) override {
        return Promise.GetFuture();
    }

    TStatus DoApplyAsyncChanges(NYql::TExprNode::TPtr input, NYql::TExprNode::TPtr& output,
        NYql::TExprContext& ctx) override
    {
        output = input;

        auto result = ExecuteFuture.ExtractValue();
        result.ReportIssues(ctx.IssueManager);
        if (!result.Success()) {
            return TStatus::Error;
        }

        auto& txResults = result.Results;
        TxResults[CurrentTxIndex] = {txResults.begin(), txResults.end()};

        ++CurrentTxIndex;
        return TStatus::Repeat;
    }

    void Rewind() override {
        CurrentTxIndex = 0;
        TxResults.clear();
    }

protected:
    bool PrepareParameters(const TKqpPhyTxHolder::TConstPtr& tx) {
        for (const auto& paramBinding : tx->GetParamBindings()) {
            bool res = TransformCtx->QueryCtx->QueryData->MaterializeParamValue(/*ensure*/ false,
                paramBinding);
            if (!res) {
                return false;
            }
        }

        return true;
    }

    TIntrusivePtr<IKqpGateway> Gateway;
    TString Cluster;
    TVector<TVector<NKikimrMiniKQL::TResult>> TxResults;
    TIntrusivePtr<TKqlTransformContext> TransformCtx;
    const NMiniKQL::IFunctionRegistry* FuncRegistry;
    ui32 CurrentTxIndex;
    NThreading::TFuture<IKqpGateway::TExecPhysicalResult> ExecuteFuture;
    NThreading::TPromise<void> Promise;
    TTxAllocatorState::TPtr TxAlloc;
    TTypeAnnotationContext& TypeCtx;
    TIntrusivePtr<NOpt::TKqpOptimizeContext> OptimizeCtx;
};

class TKqpRBOExplainPreparedTransformer : public TKqpExplainPreparedTransformer {
public:
    TKqpRBOExplainPreparedTransformer(TIntrusivePtr<IKqpGateway> gateway, const TString& cluster,
        TIntrusivePtr<TKqlTransformContext> transformCtx, const NMiniKQL::IFunctionRegistry* funcRegistry,
        TTypeAnnotationContext& typeCtx, TIntrusivePtr<NOpt::TKqpOptimizeContext> optCtx) :
            TKqpExplainPreparedTransformer(gateway, cluster, transformCtx, funcRegistry, typeCtx, optCtx)
        {}

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) override {
        if (!TransformCtx->Config->GetEnableCompilerOptimizations()) {
            return TKqpExplainPreparedTransformer::DoTransform(input, output, ctx);
        }
        if (!TransformCtx->ExplainTransformerInput) {
            ctx.IssueManager.RaiseIssue(TIssue("No input nodes for explain transformer"));
            return TStatus::Error;
        }

        output = input;
        // RBO already has its operator plans. Skip the prepared-query copy and
        // literal execution, sharing serialization with the original path.
        auto& queryProto = *TransformCtx->QueryCtx->PreparingQuery->MutablePhysicalQuery();
        const TKqpPhysicalQuery query(TransformCtx->ExplainTransformerInput);
        // Table summaries use symbolic ranges when literal results are absent.
        TVector<TVector<NKikimrMiniKQL::TResult>> pureTxResults(query.Transactions().Size());
        SetPlans(input, queryProto, query, TKqpPhysicalQuery(input), std::move(pureTxResults),
            ctx, Gateway->GetDatabase(), Cluster, TransformCtx->Tables, TransformCtx->Config,
            TypeCtx, OptimizeCtx);
        TransformCtx->ExplainTransformerInput = nullptr;
        return TStatus::Ok;
    }

        void SetPlans(NYql::TExprNode::TPtr input, NKqpProto::TKqpPhyQuery& queryProto, const NYql::NNodes::TKqpPhysicalQuery& query, const NYql::NNodes::TKqpPhysicalQuery& peepHoleOptimizedQuery,
             TVector<TVector<NKikimrMiniKQL::TResult>> pureTxResults, NYql::TExprContext& ctx, const TString& database,
            const TString& cluster, const TIntrusivePtr<NYql::TKikimrTablesData> tablesData, NYql::TKikimrConfiguration::TPtr config,
            NYql::TTypeAnnotationContext& typeCtx, TIntrusivePtr<NOpt::TKqpOptimizeContext> optCtx) override {

        // RBO's plan covers the whole query. Attach it to every physical
        // transaction so statistics are available before the final one runs.
        if (TransformCtx->PlanJson.has_value()) {
            YQL_CLOG(TRACE, CoreDq) << "Set query plan";
            const bool enableCompilerOptimizations = config->GetEnableCompilerOptimizations();
            auto copiedPlan = enableCompilerOptimizations ? NJson::TJsonValue() : TransformCtx->PlanJson.value();
            auto& plan = enableCompilerOptimizations ? TransformCtx->PlanJson.value() : copiedPlan;
            plan["tables"] = PhyQueryGetTableSummary(queryProto, query, peepHoleOptimizedQuery,
                std::move(pureTxResults), ctx, database, cluster, tablesData, config, typeCtx, optCtx);
            NJsonWriter::TBuf txWriter;
            txWriter.WriteJsonValue(&plan, true, PREC_NDIGITS, 17);
            for (auto& txProto : *queryProto.MutableTransactions()) {
                txProto.SetPlan(txWriter.Str());
            }

            NJson::TJsonValue queryStats;
            if (optCtx && optCtx->UserRequestContext && optCtx->UserRequestContext->PoolId) {
                queryStats["ResourcePoolId"] = optCtx->UserRequestContext->PoolId;
            }
            queryProto.SetQueryPlan(SerializeRBOExplainPlan(enableCompilerOptimizations ? std::move(plan) : plan, queryStats, enableCompilerOptimizations));
        }
        queryProto.SetQueryAst(KqpExprToPrettyString(*input, ctx, config->GetEnableCompilerOptimizations()));
    }

};

} // anonymous namespace

TAutoPtr<IGraphTransformer> CreateKqpExplainPreparedTransformer(TIntrusivePtr<IKqpGateway> gateway,
    const TString& cluster, TIntrusivePtr<TKqlTransformContext> transformCtx, const NMiniKQL::IFunctionRegistry* funcRegistry,
    TTypeAnnotationContext& typeCtx, TIntrusivePtr<NOpt::TKqpOptimizeContext> optimizeCtx)
{
    return new TKqpExplainPreparedTransformer(gateway, cluster, transformCtx, funcRegistry, typeCtx, optimizeCtx);
}

TAutoPtr<IGraphTransformer> CreateKqpRBOExplainPreparedTransformer(TIntrusivePtr<IKqpGateway> gateway,
    const TString& cluster, TIntrusivePtr<TKqlTransformContext> transformCtx, const NMiniKQL::IFunctionRegistry* funcRegistry,
    TTypeAnnotationContext& typeCtx, TIntrusivePtr<NOpt::TKqpOptimizeContext> optimizeCtx)
{
    return new TKqpRBOExplainPreparedTransformer(gateway, cluster, transformCtx, funcRegistry, typeCtx, optimizeCtx);
}

} // namespace NKikimr::NKqp
