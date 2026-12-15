#include "kqp_host_impl.h"

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/kqp_user_request_context.h>
#include <ydb/core/kqp/opt/kqp_column_statistics_requester.h>
#include <ydb/core/kqp/opt/kqp_constant_folding_transformer.h>
#include <ydb/core/kqp/opt/kqp_opt.h>
#include <ydb/core/kqp/opt/kqp_opt_hash_func_propagate_transformer.h>
#include <ydb/core/kqp/opt/kqp_query_plan.h>
#include <ydb/core/kqp/opt/kqp_statistics_transformer.h>
#include <ydb/core/kqp/opt/logical/kqp_opt_cbo.h>
#include <ydb/core/kqp/opt/logical/kqp_opt_log.h>
#include <ydb/core/kqp/opt/peephole/kqp_opt_peephole.h>
#include <ydb/core/kqp/opt/physical/kqp_opt_phy.h>
#include <ydb/core/kqp/opt/rbo/kqp_rbo_transformer.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider_impl.h>
#include <ydb/core/kqp/query_compiler/kqp_query_compiler.h>
#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>
#include <ydb/library/yql/providers/dq/opt/dqs_opt.h>

#include <yql/essentials/core/peephole_opt/yql_opt_peephole_physical.h>
#include <yql/essentials/core/services/yql_transform_pipeline.h>
#include <yql/essentials/core/type_ann/type_ann_expr.h>
#include <yql/essentials/core/yql_gc_transformer.h>
#include <yql/essentials/core/yql_graph_transformer.h>
#include <yql/essentials/core/yql_opt_proposed_by_data.h>
#include <yql/essentials/providers/common/transform/yql_visit.h>
#include <yql/essentials/utils/log/log.h>

#include <util/generic/is_in.h>

namespace NKikimr::NKqp {

using namespace NOpt;
using namespace NYql;
using namespace NYql::NCommon;
using namespace NYql::NNodes;
using namespace NThreading;

namespace {

class TRboGcTransformer final : public TSyncTransformerBase {
public:
    TRboGcTransformer()
        : Inner(CreateGcNodeTransformer())
    {
    }

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) override {
        return Inner->Transform(input, output, ctx);
    }

    void Rewind() override {
        // RBO rewinds annotation for each lambda in the same expression context.
        // Keep the GC allocation watermark across those calls. PrepareQueryInternal
        // creates a new pipeline (and GC transformer) for each query.
    }

private:
    TAutoPtr<IGraphTransformer> Inner;
};

TAutoPtr<IGraphTransformer> Log(const TStringBuf& transformerName, NYql::NLog::ELevel level = NYql::NLog::ELevel::TRACE) {
    return TLogExprTransformer::Sync(TStringBuilder() << transformerName << "Transformer",
        NYql::NLog::EComponent::ProviderKqp,
        level);
}

TTransformStage LogStage(const TStringBuf& transformerName, NYql::NLog::ELevel level = NYql::NLog::ELevel::TRACE) {
    return TTransformStage{ Log(transformerName, level), TStringBuilder() << "Log" << transformerName, TIssuesIds::DEFAULT_ERROR };
}

class TCompilePhysicalQueryTransformer : public TSyncTransformerBase {
public:
    TCompilePhysicalQueryTransformer(
        const TString& cluster,
        const TString& database,
        TKqlTransformContext& transformCtx,
        TKqpOptimizeContext& optimizeCtx,
        TTypeAnnotationContext& typesCtx,
        const NMiniKQL::IFunctionRegistry& funcRegistry,
        const TKikimrConfiguration::TPtr& config
    )
        : Cluster(cluster)
        , Database(database)
        , TransformCtx(transformCtx)
        , OptimizeCtx(optimizeCtx)
        , TypesCtx(typesCtx)
        , FuncRegistry(funcRegistry)
        , Config(config)
    {
    }

    TStatus DoTransform(TExprNode::TPtr input, TExprNode::TPtr& output, TExprContext& ctx) override {
        output = input;

        if (!TransformerFinished) {
            TransformerFinished = true;
            auto& preparedQuery = *TransformCtx.QueryCtx->PreparingQuery;
            TKqpPhysicalQuery physicalQuery(input);

            YQL_ENSURE(TransformCtx.DataQueryBlocks);
            auto compiler = CreateKqpQueryCompiler(Cluster, Database, FuncRegistry, TypesCtx, OptimizeCtx, Config);
            if (!ctx.IssueManager.GetIssues().Empty()) {
                bool errorFound = false;
                bool wrongIndexUsageFound = false;
                const auto& issues = ctx.IssueManager.GetIssues();
                for(const auto& issue: issues) {
                    WalkThroughIssues(issue, false, [&errorFound, &wrongIndexUsageFound](const NYql::TIssue& issue, int level) {
                        Y_UNUSED(level);
                        if (issue.GetSeverity() == NYql::TSeverityIds::S_FATAL || issue.GetSeverity() == NYql::TSeverityIds::S_ERROR) {
                            errorFound = true;
                        }

                        if (issue.GetCode() == EYqlIssueCode::TIssuesIds_EIssueCode_KIKIMR_WRONG_INDEX_USAGE) {
                            wrongIndexUsageFound = true;
                        }
                    });
                }

                if (errorFound && wrongIndexUsageFound) {
                    ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), "Failed to compile physical query."));
                    return TStatus::Error;
                }
            }

            auto ret = compiler->CompilePhysicalQuery(physicalQuery, *TransformCtx.DataQueryBlocks, *preparedQuery.MutablePhysicalQuery(), ctx);
            if (!ret) {
                ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), "Failed to compile physical query."));
                return TStatus::Error;
            }

            preparedQuery.SetVersion(NKikimrKqp::TPreparedQuery::VERSION_PHYSICAL_V1);
        }

        return TStatus::Ok;
    }

    void Rewind() override {
        TransformerFinished = false;
    }

private:
    const TString Cluster;
    const TString Database;
    TKqlTransformContext& TransformCtx;
    TKqpOptimizeContext& OptimizeCtx;
    TTypeAnnotationContext& TypesCtx;
    const NMiniKQL::IFunctionRegistry& FuncRegistry;
    TKikimrConfiguration::TPtr Config;
    bool TransformerFinished = false;
};

class TPrepareQueryAsyncResult : public TKqpAsyncResultBase<IKikimrQueryExecutor::TQueryResult, false> {
public:
    using TResult = IKikimrQueryExecutor::TQueryResult;

    TPrepareQueryAsyncResult(
        const TExprNode::TPtr& queryRoot,
        IGraphTransformer& transformer,
        TExprContext& ctx,
        TKqlTransformContext& transformCtx)
        : TKqpAsyncResultBase(queryRoot, ctx, transformer, nullptr)
        , TransformCtx(transformCtx)
    {
    }

    void FillResult(TResult& queryResult) const override {
        queryResult.QueryStats.CopyFrom(TransformCtx.QueryStats);
    }

private:
    TKqlTransformContext& TransformCtx;
};

class TKqpRunner : public IKqpRunner {
public:
    TKqpRunner(TIntrusivePtr<IKqpGateway> gateway, const TString& cluster,
        const TIntrusivePtr<TTypeAnnotationContext>& typesCtx, const TIntrusivePtr<TKikimrSessionContext>& sessionCtx,
        const TIntrusivePtr<TKqlTransformContext>& transformCtx, const NMiniKQL::IFunctionRegistry& funcRegistry,
        TActorSystem* actorSystem, bool usePessimisticLocks = false)
        : Gateway(gateway)
        , Cluster(cluster)
        , TypesCtx(*typesCtx)
        , SessionCtx(sessionCtx)
        , FunctionRegistry(funcRegistry)
        , Config(sessionCtx->ConfigPtr())
        , TransformCtx(transformCtx)
        , OptimizeCtx(MakeIntrusive<TKqpOptimizeContext>(cluster, Config, sessionCtx->QueryPtr(),
            sessionCtx->TablesPtr(), sessionCtx->GetUserRequestContext(), usePessimisticLocks))
        , BuildQueryCtx(MakeIntrusive<TKqpBuildQueryContext>())
        , Pctx(TKqpProviderContext(*OptimizeCtx,
            Config->CostBasedOptimizationLevel.Get().GetOrElse(Config->GetDefaultCostBasedOptimizationLevel()),
            Config->UseBlockHashJoin.Get().GetOrElse(false),
            Config))
        , ActorSystem(actorSystem)
    {
        CreateGraphTransformer(typesCtx, sessionCtx, funcRegistry);
    }

    TIntrusivePtr<TAsyncQueryResult> PrepareDataQuery(const TString& cluster, const TExprNode::TPtr& query,
        TExprContext& ctx, const IKikimrQueryExecutor::TExecuteSettings& settings) override
    {
        YQL_ENSURE(TransformCtx->QueryCtx->Type == EKikimrQueryType::Dml);
        YQL_ENSURE(TMaybeNode<TKiDataQueryBlocks>(query));

        YQL_CLOG(DEBUG, CoreDq) << "Before any rewrites: " << KqpExprToPrettyString(*query, ctx);

        return PrepareQueryInternal(cluster, TKiDataQueryBlocks(query), ctx, settings);
    }

    TIntrusivePtr<TAsyncQueryResult> PrepareScanQuery(const TString& cluster, const TExprNode::TPtr& query,
        TExprContext& ctx, const IKikimrQueryExecutor::TExecuteSettings& settings) override
    {
        YQL_ENSURE(TransformCtx->QueryCtx->Type == EKikimrQueryType::Scan);
        YQL_ENSURE(TMaybeNode<TKiDataQueryBlocks>(query));

        TKiDataQueryBlocks dataQueryBlocks(query);

        if (dataQueryBlocks.ArgCount() != 1) {
            ctx.AddError(YqlIssue(ctx.GetPosition(dataQueryBlocks.Pos()), TIssuesIds::KIKIMR_PRECONDITION_FAILED,
               "Scan query should have single query block."));
            return MakeKikimrResultHolder(ResultFromErrors<IKqpHost::TQueryResult>(ctx.IssueManager.GetIssues()));
        }

        const auto& queryBlock = dataQueryBlocks.Arg(0);
        if (queryBlock.Results().Size() != 1) {
            ctx.AddError(YqlIssue(ctx.GetPosition(dataQueryBlocks.Pos()), TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                "Scan query should have a single result set."));
            return MakeKikimrResultHolder(ResultFromErrors<IKqpHost::TQueryResult>(ctx.IssueManager.GetIssues()));
        }
        if (queryBlock.Effects().ArgCount() > 0) {
            ctx.AddError(YqlIssue(ctx.GetPosition(dataQueryBlocks.Pos()), TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                "Scan query cannot have data modifications."));
            return MakeKikimrResultHolder(ResultFromErrors<IKqpHost::TQueryResult>(ctx.IssueManager.GetIssues()));
        }

        IKikimrQueryExecutor::TExecuteSettings scanSettings(settings);
        return PrepareQueryInternal(cluster, dataQueryBlocks, ctx, scanSettings);
    }

    TIntrusivePtr<TAsyncQueryResult> PrepareQuery(const TString& cluster, const TExprNode::TPtr& query,
        TExprContext& ctx, const IKikimrQueryExecutor::TExecuteSettings& settings) override
    {
        YQL_ENSURE(IsIn({EKikimrQueryType::Query, EKikimrQueryType::Script}, TransformCtx->QueryCtx->Type));
        YQL_ENSURE(TMaybeNode<TKiDataQueryBlocks>(query));

        YQL_CLOG(DEBUG, CoreDq) << "Before any rewrites: " << KqpExprToPrettyString(*query, ctx);

        const auto dataQueryBlocks = TKiDataQueryBlocks(query);

        if (IsOlapQuery(dataQueryBlocks)) {
            if (TransformCtx->Config->DisableBlockExecution.Get().GetOrElse(false)) {
                TypesCtx.BlockEngineMode = NYql::EBlockEngineMode::Disable;
            } else {
                switch (TransformCtx->Config->GetBlockChannelsMode()) {
                    case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_SCALAR:
                    case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_AUTO:
                        TypesCtx.BlockEngineMode = NYql::EBlockEngineMode::Auto;
                        break;
                    case NKikimrConfig::TTableServiceConfig_EBlockChannelsMode_BLOCK_CHANNELS_FORCE:
                        TypesCtx.BlockEngineMode = NYql::EBlockEngineMode::Force;
                        break;
                    default:
                        YQL_ENSURE(false);
                }
            }
        }

        return PrepareQueryInternal(cluster, dataQueryBlocks, ctx, settings);
    }

private:
    bool IsOlapQuery(const TKiDataQueryBlocks& dataQueryBlocks) {
        if (dataQueryBlocks.ArgCount() != 1) {
            return false;
        }
        const auto& operations = dataQueryBlocks.Arg(0).Operations();
        return std::any_of(
                std::begin(operations),
                std::end(operations),
                [this](const auto& operation) {
                    if (operation.Operation() == "FillTable") {
                        // FillTable operation compiles without existing table.
                        return false;
                    }
                    const auto& tableData = SessionCtx->Tables().ExistingTable(operation.Cluster(), operation.Table());
                    return tableData.Metadata->IsOlap();
                });
    }

    TIntrusivePtr<TAsyncQueryResult> PrepareQueryInternal(const TString& cluster,
        const TKiDataQueryBlocks& dataQueryBlocks, TExprContext& ctx,
        const IKikimrQueryExecutor::TExecuteSettings& settings)
    {
        CreateGraphTransformer(&TypesCtx, SessionCtx, FunctionRegistry);

        YQL_ENSURE(cluster == Cluster);
        YQL_ENSURE(!settings.CommitTx);
        YQL_ENSURE(!settings.RollbackTx);
        YQL_ENSURE(TransformCtx->QueryCtx->PrepareOnly);
        YQL_ENSURE(TransformCtx->QueryCtx->PreparingQuery);

        auto* queryCtx = TransformCtx->QueryCtx.Get();

        if (queryCtx->Type == EKikimrQueryType::Dml) {
            ui32 resultsCount = 0;
            for (const auto& block : dataQueryBlocks) {
                for (ui32 i = 0; i < block.Results().Size(); ++i, ++resultsCount) {
                    auto& result = *queryCtx->PreparingQuery->AddResults();
                    result.SetKqlIndex(0);
                    result.SetResultIndex(resultsCount);
                    for (const auto& column : block.Results().Item(i).Columns()) {
                        *result.AddColumnHints() = column.Value();
                    }
                    result.SetRowsLimit(FromString<ui64>(block.Results().Item(i).RowsLimit()));
                }
            }
        }

        const bool sysColumnsEnabled = TransformCtx->Config->SystemColumnsEnabled();
        auto kqlQueryBlocks = BuildKqlQuery(dataQueryBlocks, *TransformCtx->Tables, ctx, sysColumnsEnabled, OptimizeCtx, TypesCtx);
        if (!kqlQueryBlocks) {
            return MakeKikimrResultHolder(ResultFromErrors<IKqpHost::TQueryResult>(ctx.IssueManager.GetIssues()));
        }

        TExprNode::TPtr query = kqlQueryBlocks->Ptr();
        YQL_CLOG(DEBUG, ProviderKqp) << "Initial KQL query: " << KqpExprToPrettyString(*query, ctx);
        YQL_CLOG(DEBUG, CoreDq) << "Initial KQL query: " << KqpExprToPrettyString(*query, ctx);


        TransformCtx->Reset();
        BuildQueryCtx->Reset();
        Transformer->Rewind();

        TransformCtx->DataQueryBlocks = dataQueryBlocks;

        if (Config->GetEnableNewRBO()) {
            YQL_CLOG(INFO, CoreDq) << "Taking the new RBO branch";
            Y_ENSURE(NewRBOTransformer, "NewRBO composite graph transformer was not initialized.");
            NewRBOTransformer->Rewind();
            return MakeIntrusive<TPrepareQueryAsyncResult>(query, *NewRBOTransformer, ctx, *TransformCtx);
        } else {
            YQL_CLOG(INFO, CoreDq) << "Taking the old RBO branch";
            return MakeIntrusive<TPrepareQueryAsyncResult>(query, *Transformer, ctx, *TransformCtx);
        }
    }

    void CreateGraphTransformer(const TIntrusivePtr<TTypeAnnotationContext>& typesCtx, const TIntrusivePtr<TKikimrSessionContext>& sessionCtx,
        const NMiniKQL::IFunctionRegistry& funcRegistry)
    {
        auto preparedExplainTransformer = CreateKqpExplainPreparedTransformer(
            Gateway, Cluster, TransformCtx, &funcRegistry, *typesCtx, OptimizeCtx);

        sessionCtx->SetInternalTypeAnnTransformer(CreateKqpTypeAnnotationTransformer(Cluster, sessionCtx->TablesPtr(), Config));

<<<<<<< HEAD
        auto physicalOptimizePipeline = TTransformationPipeline(typesCtx)
            .AddServiceTransformers()
            .Add(Log("PhysicalOptimize"), "LogPhysicalOptimize")
            .AddPreTypeAnnotation()
            .AddExpressionEvaluation(funcRegistry)
            .AddIOAnnotation()
            .AddTypeAnnotationTransformer()
            .Add(NOpt::CreateKqpCheckQueryTransformer(), "CheckKqlQuery")
            .AddPostTypeAnnotation(/* forSubgraph */ true)
            .AddCommonOptimization()
            .Add(CreateKqpConstantFoldingTransformer(OptimizeCtx, *typesCtx, Config), "ConstantFolding")
            .Add(CreateKqpColumnStatisticsRequester(Config, *typesCtx, SessionCtx->Tables(), Cluster, sessionCtx->GetDatabase(), ActorSystem), "ColumnStatisticsRequester")
            .Add(CreateKqpStatisticsTransformer(OptimizeCtx, *typesCtx, Config, Pctx), "Statistics")
            .Add(CreateKqpLogOptTransformer(OptimizeCtx, *typesCtx, Config), "LogicalOptimize")
            .Add(CreateLogicalDataProposalsInspector(*typesCtx), "ProvidersLogicalOptimize")
            .Add(CreateKqpPhyOptTransformer(OptimizeCtx, *typesCtx), "KqpPhysicalOptimize");
=======
            auto preparedExplainTransformer = traced(CreateKqpExplainPreparedTransformer(
                Gateway, Cluster, TransformCtx, &funcRegistry, *typesCtx, OptimizeCtx), "Build explain plan");

            auto physicalOptimizePipeline = TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
                .AddServiceTransformers()
                .Add(Log("PhysicalOptimize"), "LogPhysicalOptimize")
                .AddPreTypeAnnotation()
                .AddExpressionEvaluation(funcRegistry)
                .AddIOAnnotation()
                .AddTypeAnnotationTransformer()
                .Add(NOpt::CreateKqpCheckQueryTransformer(), "CheckKqlQuery")
                .AddPostTypeAnnotation(/* forSubgraph */ true)
                .AddCommonOptimization()
                .Add(CreateKqpConstantFoldingTransformer(OptimizeCtx, *typesCtx, Config), "ConstantFolding")
                .Add(CreateKqpColumnStatisticsRequester(Config, *typesCtx, SessionCtx->Tables(), Cluster, sessionCtx->GetDatabase(), ActorSystem, getTrace), "ColumnStatisticsRequester")
                .Add(CreateKqpStatisticsTransformer(OptimizeCtx, *typesCtx, Config, Pctx), "Statistics")
                .Add(CreateKqpLogOptTransformer(OptimizeCtx, *typesCtx, Config), "LogicalOptimize")
                .Add(CreateLogicalDataProposalsInspector(*typesCtx), "ProvidersLogicalOptimize")
                .Add(CreateKqpPhyOptTransformer(OptimizeCtx, *typesCtx), "KqpPhysicalOptimize");

            if (sessionCtx->Config().UseBlockReader.Get().GetOrElse(false)) {
                physicalOptimizePipeline.Add(NDqs::CreateDqsRewritePhyBlockReadOnDqIntegrationTransformer(*typesCtx), "ReplaceWideReadsWithBlock");
            }

            auto physicalOptimizeTransformer = CreateKqpQueryBlocksTransformer(physicalOptimizePipeline
                .Add(CreatePhysicalDataProposalsInspector(*typesCtx), "ProvidersPhysicalOptimize")
                .Add(CreateKqpFinalizingOptTransformer(OptimizeCtx), "FinalizingOptimize")
                .Add(CreateKqpQueryPhasesTransformer(), "QueryPhases")
                .Add(CreateKqpQueryEffectsTransformer(OptimizeCtx), "QueryEffects")
                .Add(CreateKqpSinkPrecomputeTransformer(OptimizeCtx), "KqpSinkPrecompute")
                .Add(CreateKqpCheckPhysicalQueryTransformer(OptimizeCtx), "CheckKqlPhysicalQuery")
                .Build(false));

            auto physicalBuildTxsTransformer = CreateKqpQueryBlocksTransformer(TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
                .AddServiceTransformers()
                .Add(Log("PhysicalBuildTxs"), "LogPhysicalBuildTxs")
                .AddTypeAnnotationTransformer()
                .AddPostTypeAnnotation(/* forSubgraph */ true)
                .Add(
                    CreateKqpBuildTxsTransformer(
                        OptimizeCtx,
                        BuildQueryCtx,
                        *typesCtx,
                        Config),
                    "BuildPhysicalTxs")
                .Build(false));

            auto physicalBuildQueryTransformer = TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
                .AddServiceTransformers()
                .Add(Log("PhysicalBuildQuery"), "LogPhysicalBuildQuery")
                .AddTypeAnnotationTransformer()
                .AddPostTypeAnnotation()
                .Add(CreateKqpBuildPhysicalQueryTransformer(OptimizeCtx, BuildQueryCtx), "BuildPhysicalQuery")
                .Add(CreateKqpTxsHashFuncPropagateTransformer(Config), "HashFuncPropagate")
                .AddTypeAnnotationTransformer()
                .AddPostTypeAnnotation()
                .Add(CreateKqpStatisticsTransformer(OptimizeCtx, *typesCtx, Config, Pctx), "Statistics")
                .Build(false);

            auto physicalPeepholeTransformer = TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
                .AddServiceTransformers()
                .Add(Log("PhysicalPeephole"), "LogPhysicalPeephole")
                .AddTypeAnnotationTransformer()
                .AddPostTypeAnnotation()
                .Add(GetDqIntegrationPeepholeTransformer(false, typesCtx), "DqIntegrationPeephole")
                .Add(CreateKqpTxsPeepholeTransformer(*typesCtx, Config, OptimizeCtx), "Peephole")
                .Build(false);

            auto compilePhysicalQuery = traced(TAutoPtr<IGraphTransformer>(new TCompilePhysicalQueryTransformer(Cluster,
                SessionCtx->GetDatabase(),
                *TransformCtx,
                *OptimizeCtx,
                *typesCtx,
                funcRegistry,
                Config)), "Compile physical query");

            Transformer = CreateCompositeGraphTransformer(
                {
                    // Its logical and physical rules run in one restarting loop, which is one phase.
                    TTransformStage{ CreateCompileTraceBegin(getTrace, TCompileTraceLevels::Phase, "Optimize query", &oldRboPhases, oldRbo), "TraceBeginOptimizeQuery", TIssuesIds::DEFAULT_ERROR },
                    TTransformStage{ physicalOptimizeTransformer, "PhysicalOptimize", TIssuesIds::DEFAULT_ERROR },
                    LogStage("PhysicalOptimize"),
                    TTransformStage{ CreateCompileTraceBegin(getTrace, TCompileTraceLevels::Phase, "Convert to physical plan", &oldRboPhases), "TraceBeginConvertToPhysicalPlan", TIssuesIds::DEFAULT_ERROR },
                    TTransformStage{ traced(std::move(physicalBuildTxsTransformer), "Build transactions", TCompileTraceLevels::Step), "PhysicalBuildTxs", TIssuesIds::DEFAULT_ERROR },
                    LogStage("PhysicalBuildTxs"),
                    TTransformStage{ traced(std::move(physicalBuildQueryTransformer), "Build physical query", TCompileTraceLevels::Step), "PhysicalBuildQuery", TIssuesIds::DEFAULT_ERROR },
                    LogStage("PhysicalBuildQuery"),
                    TTransformStage{ CreateSaveExplainTransformerInput(*TransformCtx), "SaveExplainTransformerInput", TIssuesIds::DEFAULT_ERROR },
                    TTransformStage{ traced(std::move(physicalPeepholeTransformer), "Peephole physical stages", TCompileTraceLevels::Step), "PhysicalPeephole", TIssuesIds::DEFAULT_ERROR },
                    LogStage("PhysicalPeephole"),
                    TTransformStage{ CreateCompileTraceEnd(getTrace, "Convert to physical plan", &oldRboPhases), "TraceEndConvertToPhysicalPlan", TIssuesIds::DEFAULT_ERROR },
                    TTransformStage{ compilePhysicalQuery, "CompilePhysicalQuery", TIssuesIds::DEFAULT_ERROR },
                    TTransformStage{ preparedExplainTransformer, "ExplainQuery", TIssuesIds::DEFAULT_ERROR }, // TODO(sk): only on stats mode or if explain-only
                },
                false
            );
>>>>>>> 74f77d01606 (Harden KQP hash propagation against shared graph lifetime issues (#63173))

        if (sessionCtx->Config().UseBlockReader.Get().GetOrElse(false)) {
            physicalOptimizePipeline.Add(NDqs::CreateDqsRewritePhyBlockReadOnDqIntegrationTransformer(*typesCtx), "ReplaceWideReadsWithBlock");
        }

        auto physicalOptimizeTransformer = CreateKqpQueryBlocksTransformer(physicalOptimizePipeline
            .Add(CreatePhysicalDataProposalsInspector(*typesCtx), "ProvidersPhysicalOptimize")
            .Add(CreateKqpFinalizingOptTransformer(OptimizeCtx), "FinalizingOptimize")
            .Add(CreateKqpQueryPhasesTransformer(), "QueryPhases")
            .Add(CreateKqpQueryEffectsTransformer(OptimizeCtx), "QueryEffects")
            .Add(CreateKqpSinkPrecomputeTransformer(OptimizeCtx), "KqpSinkPrecompute")
            .Add(CreateKqpCheckPhysicalQueryTransformer(OptimizeCtx), "CheckKqlPhysicalQuery")
            .Build(false));

        auto physicalBuildTxsTransformer = CreateKqpQueryBlocksTransformer(TTransformationPipeline(typesCtx)
            .AddServiceTransformers()
            .Add(Log("PhysicalBuildTxs"), "LogPhysicalBuildTxs")
            .AddTypeAnnotationTransformer()
            .AddPostTypeAnnotation(/* forSubgraph */ true)
            .Add(
                CreateKqpBuildTxsTransformer(
                    OptimizeCtx,
                    BuildQueryCtx,
                    *typesCtx,
                    Config),
                "BuildPhysicalTxs")
            .Build(false));

        auto physicalBuildQueryTransformer = TTransformationPipeline(typesCtx)
            .AddServiceTransformers()
            .Add(Log("PhysicalBuildQuery"), "LogPhysicalBuildQuery")
            .AddTypeAnnotationTransformer()
            .AddPostTypeAnnotation()
            .Add(CreateKqpBuildPhysicalQueryTransformer(OptimizeCtx, BuildQueryCtx), "BuildPhysicalQuery")
            .Add(CreateKqpTxsHashFuncPropagateTransformer(*typesCtx, Config), "HashFuncPropagate")
            .Add(CreateKqpStatisticsTransformer(OptimizeCtx, *typesCtx, Config, Pctx), "Statistics")
            .Build(false);

        auto physicalPeepholeTransformer = TTransformationPipeline(typesCtx)
            .AddServiceTransformers()
            .Add(Log("PhysicalPeephole"), "LogPhysicalPeephole")
            .AddTypeAnnotationTransformer()
            .AddPostTypeAnnotation()
            .Add(GetDqIntegrationPeepholeTransformer(false, typesCtx), "DqIntegrationPeephole")
            .Add(CreateKqpTxsPeepholeTransformer(*typesCtx, Config, OptimizeCtx), "Peephole")
            .Build(false);

        TAutoPtr<IGraphTransformer> compilePhysicalQuery(new TCompilePhysicalQueryTransformer(Cluster,
            SessionCtx->GetDatabase(),
            *TransformCtx,
            *OptimizeCtx,
            *typesCtx,
            funcRegistry,
            Config));

        Transformer = CreateCompositeGraphTransformer(
            {
                TTransformStage{ physicalOptimizeTransformer, "PhysicalOptimize", TIssuesIds::DEFAULT_ERROR },
                LogStage("PhysicalOptimize"),
                TTransformStage{ physicalBuildTxsTransformer, "PhysicalBuildTxs", TIssuesIds::DEFAULT_ERROR },
                LogStage("PhysicalBuildTxs"),
                TTransformStage{ physicalBuildQueryTransformer, "PhysicalBuildQuery", TIssuesIds::DEFAULT_ERROR },
                LogStage("PhysicalBuildQuery"),
                TTransformStage{ CreateSaveExplainTransformerInput(*TransformCtx), "SaveExplainTransformerInput", TIssuesIds::DEFAULT_ERROR },
                TTransformStage{ physicalPeepholeTransformer, "PhysicalPeephole", TIssuesIds::DEFAULT_ERROR },
                LogStage("PhysicalPeephole"),
                TTransformStage{ compilePhysicalQuery, "CompilePhysicalQuery", TIssuesIds::DEFAULT_ERROR },
                TTransformStage{ preparedExplainTransformer, "ExplainQuery", TIssuesIds::DEFAULT_ERROR }, // TODO(sk): only on stats mode or if explain-only
            },
            false
        );

        // Create a NewRBO composite transformer only if the special flag is enabled.
        if (Config->GetEnableNewRBO()) {
            
            auto newRBOPreparedExplainTransformer = CreateKqpRBOExplainPreparedTransformer(
                Gateway, Cluster, TransformCtx, &funcRegistry, *typesCtx, OptimizeCtx);

            auto rboKqpTypeAnnTransformer = TTransformationPipeline(typesCtx)
                .Add(TAutoPtr<IGraphTransformer>(new TRboGcTransformer()), "GC")
                .Add(Log("RBOTypeAnnotator"), "LogRBOTypeAnnotator")
                .AddTypeAnnotationTransformer()
                .Build(false);

            // auto newRBOPhysicalBuildQueryTransformer = TTransformationPipeline(typesCtx)
            //    .AddServiceTransformers()
            //    .Add(Log("PhysicalBuildQuery"), "LogPhysicalBuildQuery")
            //    .AddTypeAnnotationTransformer()
            //    .AddPostTypeAnnotation()
            //    .Add(CreateKqpBuildPhysicalQueryTransformer(OptimizeCtx, BuildQueryCtx), "BuildPhysicalQuery")
            //    .Add(CreateKqpStatisticsTransformer(OptimizeCtx, *typesCtx, Config, Pctx), "Statistics")
            //    .Build(false);

            auto newRBOPhysicalOptimizeTransformer = TTransformationPipeline(typesCtx)
                .AddServiceTransformers()
                .Add(Log("NewRBOPhysicalOptimize"), "LogNewRBOPhysicalOptimize")
                .AddPreTypeAnnotation()
                //.AddExpressionEvaluation(funcRegistry)
                .AddIOAnnotation()
                .AddTypeAnnotationTransformer()
                //.Add(CreateKqpCheckQueryTransformer(), "CheckKqlQuery")
                .AddPostTypeAnnotation(/* forSubgraph */ true)
                //.AddCommonOptimization()

                .Add(CreateKqpRewriteSelectTransformer(OptimizeCtx, *typesCtx), "RewriteSelect")
                .Add(CreateKqpNewRBOTransformer(OptimizeCtx, *typesCtx, std::move(rboKqpTypeAnnTransformer),
                    SessionCtx->Tables(), Cluster, sessionCtx->GetDatabase(), ActorSystem, funcRegistry, TransformCtx), "NewRBOTransformer")
                .Add(CreateKqpRBOCleanupTransformer(*typesCtx), "RBOCleanupTransformer")

                //.Add(CreatePhysicalDataProposalsInspector(*typesCtx), "ProvidersPhysicalOptimize")
                //.Add(CreateKqpFinalizingOptTransformer(OptimizeCtx), "FinalizingOptimize")
                //.Add(CreateKqpQueryPhasesTransformer(), "QueryPhases")
                //.Add(CreateKqpQueryEffectsTransformer(OptimizeCtx), "QueryEffects")
                //.Add(CreateKqpCheckPhysicalQueryTransformer(), "CheckKqlPhysicalQuery")
                .Build(false);

            TAutoPtr<IGraphTransformer> newRBOCompilePhysicalQuery(new TCompilePhysicalQueryTransformer(Cluster,
                SessionCtx->GetDatabase(),
                *TransformCtx,
                *OptimizeCtx,
                *typesCtx,
                funcRegistry,
                Config));

            NewRBOTransformer = CreateCompositeGraphTransformer(
                {
                    TTransformStage{newRBOPhysicalOptimizeTransformer, "NewRBOPhysicalOptimize", TIssuesIds::DEFAULT_ERROR},
                    LogStage("NewRBOPhysicalOptimize"),
                    // TTransformStage{ newRBOPhysicalBuildTxsTransformer, "NewRBOPhysicalBuildTxs", TIssuesIds::DEFAULT_ERROR },
                    // LogStage("NewRBOPhysicalBuildTxs"),
                    // TTransformStage{ newRBOPhysicalBuildQueryTransformer, "NewRBOPhysicalBuildQuery", TIssuesIds::DEFAULT_ERROR },
                    // LogStage("NewRBOPhysicalBuildQuery"),
                    TTransformStage{CreateSaveExplainTransformerInput(*TransformCtx), "NewRBOSaveExplainTransformerInput", TIssuesIds::DEFAULT_ERROR},
                    // TTransformStage{ newRBOPhysicalPeepholeTransformer, "NewRBOPhysicalPeephole", TIssuesIds::DEFAULT_ERROR },
                    // LogStage("NewRBOPhysicalPeephole"),
                    TTransformStage{newRBOCompilePhysicalQuery, "CompilePhysicalQuery", TIssuesIds::DEFAULT_ERROR},
                    TTransformStage{newRBOPreparedExplainTransformer, "NewRBOExplainQuery", TIssuesIds::DEFAULT_ERROR}, // TODO(sk): only on stats mode or
                    // if explain-only
                },
                false);
        }
    }

    static bool MergeFlagValue(const TMaybe<bool>& configFlag, const TMaybe<bool>& flag) {
        if (flag) {
            return *flag;
        }

        if (configFlag) {
            return *configFlag;
        }

        return false;
    }

private:
    TIntrusivePtr<IKqpGateway> Gateway;
    TString Cluster;
    TTypeAnnotationContext& TypesCtx;
    TIntrusivePtr<TKikimrSessionContext> SessionCtx;
    const NMiniKQL::IFunctionRegistry& FunctionRegistry;
    TKikimrConfiguration::TPtr Config;

    TIntrusivePtr<TKqlTransformContext> TransformCtx;
    TIntrusivePtr<TKqpOptimizeContext> OptimizeCtx;
    TIntrusivePtr<TKqpBuildQueryContext> BuildQueryCtx;

    TKqpProviderContext Pctx;

    TAutoPtr<IGraphTransformer> Transformer;
    TAutoPtr<IGraphTransformer> NewRBOTransformer;

    TActorSystem* ActorSystem;
};

} // anonymous namespace

TIntrusivePtr<IKqpRunner> CreateKqpRunner(TIntrusivePtr<IKqpGateway> gateway, const TString& cluster,
    const TIntrusivePtr<TTypeAnnotationContext>& typesCtx, const TIntrusivePtr<TKikimrSessionContext>& sessionCtx,
    const TIntrusivePtr<TKqlTransformContext>& transformCtx, const NMiniKQL::IFunctionRegistry& funcRegistry, TActorSystem* actorSystem,
    bool usePessimisticLocks)
{
    return new TKqpRunner(gateway, cluster, typesCtx, sessionCtx, transformCtx, funcRegistry, actorSystem, usePessimisticLocks);
}

} // namespace NKikimr::NKqp
