#include "kqp_host_impl.h"

#include <ydb/core/kqp/opt/rbo/kqp_native_query.h>

#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace_transformer.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>

#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/opt/kqp_column_statistics_requester.h>
#include <ydb/core/kqp/opt/kqp_constant_folding_transformer.h>
#include <ydb/core/kqp/opt/kqp_generic_plan.h>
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
#include <ydb/core/kqp/query_compiler/remote_embedder/secrets.h>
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
            if (Config->FeatureFlags.GetDisablePgCompatibility() && !ValidateOptimizedKqpPgTypes(input, ctx)) {
                return TStatus::Error;
            }
            auto& preparedQuery = *TransformCtx.QueryCtx->PreparingQuery;
            TKqpPhysicalQuery physicalQuery(input);

            YQL_ENSURE(TransformCtx.NativeQuery || TransformCtx.DataQueryBlocks);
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

            if (!ValidateRemoteEmbedderSecretNames(physicalQuery.Ptr(), ctx)) {
                return TStatus::Error;
            }

            auto ret = TransformCtx.NativeQuery
                ? compiler->CompilePhysicalQuery(physicalQuery, TransformCtx.NativeQuery->Execution, *preparedQuery.MutablePhysicalQuery(), ctx)
                : compiler->CompilePhysicalQuery(physicalQuery, *TransformCtx.DataQueryBlocks, *preparedQuery.MutablePhysicalQuery(), ctx);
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
        TActorSystem* actorSystem, bool usePessimisticLocks = false, TOptimizerInput optimizerInput = {})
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
        OptimizeCtx->OptimizerInput = std::move(optimizerInput);
        if (!Config->GetEnableCompilerOptimizations()) {
            CreateGraphTransformer(typesCtx, sessionCtx, funcRegistry);
            return;
        }
        // Providers need this annotator during frontend compilation. The runner
        // pipelines are built by PrepareQueryInternal/PrepareNativeQuery after
        // query settings and the frontend choice are known; building them here
        // only creates a second, unused copy.
        sessionCtx->SetInternalTypeAnnTransformer(CreateKqpTypeAnnotationTransformer(Cluster, sessionCtx->TablesPtr(), Config));
    }

    TIntrusivePtr<TAsyncQueryResult> PrepareDataQuery(const TString& cluster, const TExprNode::TPtr& query,
        TExprContext& ctx, const IKikimrQueryExecutor::TExecuteSettings& settings) override
    {
        YQL_ENSURE(TransformCtx->QueryCtx->Type == EKikimrQueryType::Dml);
        YQL_ENSURE(TMaybeNode<TKiDataQueryBlocks>(query));

        YQL_CLOG(DEBUG, CoreDq) << "Before any rewrites: " << KqpExprToPrettyString(*query, ctx, Config->GetEnableCompilerOptimizations());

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

        YQL_CLOG(DEBUG, CoreDq) << "Before any rewrites: " << KqpExprToPrettyString(*query, ctx, Config->GetEnableCompilerOptimizations());

        const auto dataQueryBlocks = TKiDataQueryBlocks(query);

        ConfigureBlockEngine(IsOlapQuery(dataQueryBlocks));

        return PrepareQueryInternal(cluster, dataQueryBlocks, ctx, settings);
    }

    TIntrusivePtr<TAsyncQueryResult> PrepareNativeQuery(std::shared_ptr<TNativeQuery> query, TExprContext& ctx) override {
        YQL_ENSURE(TransformCtx->QueryCtx->PrepareOnly && Config->GetEnableNewRBO());
        if (TransformCtx->QueryCtx->Type == EKikimrQueryType::Scan && query->Results.size() != 1) {
            ctx.AddError(YqlIssue(TPosition(), TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                "Scan query should have a single result set."));
            return MakeKikimrResultHolder(ResultFromErrors<IKqpHost::TQueryResult>(ctx.IssueManager.GetIssues()));
        }
        const bool isOlap = std::any_of(query->Execution.TableOperations.begin(), query->Execution.TableOperations.end(),
            [this](const auto& op) { return SessionCtx->Tables().ExistingTable(Cluster, op.GetTable()).Metadata->IsOlap(); });
        if (TransformCtx->QueryCtx->Type == EKikimrQueryType::Query) { ConfigureBlockEngine(isOlap); }
        const auto resultRoots = static_cast<size_t>(std::count_if(query->Roots.begin(), query->Roots.end(),
            [](const auto& root) { return !root->PlanProps.WithEffects || root->PlanProps.WithReturning; }));
        YQL_ENSURE(query->Results.size() == resultRoots);
        if (TransformCtx->QueryCtx->Type == EKikimrQueryType::Dml) {
            for (size_t i = 0; i < query->Results.size(); ++i) {
                auto& result = *TransformCtx->QueryCtx->PreparingQuery->AddResults();
                result.SetKqlIndex(0);
                result.SetResultIndex(i);
                result.SetRowsLimit(query->Results[i].RowsLimit);
                for (const auto& column : query->Results[i].ColumnHints) { *result.AddColumnHints() = column; }
            }
        }
        TransformCtx->Reset();
        TransformCtx->NativeQuery = std::move(query);
        BuildQueryCtx->Reset();
        CreateGraphTransformer(&TypesCtx, SessionCtx, FunctionRegistry);
        NewRBOTransformer->Rewind();
        return MakeIntrusive<TPrepareQueryAsyncResult>(ctx.NewWorld(TPositionHandle()), *NewRBOTransformer, ctx, *TransformCtx);
    }

private:
    void ConfigureBlockEngine(bool isOlap) {
        if (isOlap) {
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
    }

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
        CreateGraphTransformer(&TypesCtx, SessionCtx, FunctionRegistry, TGenericPlanner::Prepare(*OptimizeCtx, dataQueryBlocks));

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

        const auto& physical = queryCtx->PreparingQuery->GetPhysicalQuery();
        if (physical.TransactionsSize() && physical.GetTransactions(0).GetSchemeOperation().HasPublishChecksum()) {
            return MakeKikimrResultHolder(PrepareChecksumPublication(*SessionCtx, cluster, dataQueryBlocks, ctx));
        }

        const bool sysColumnsEnabled = TransformCtx->Config->SystemColumnsEnabled();
        auto kqlQueryBlocks = [&] {
            TCompileTraceScope traceScope(queryCtx->CompileTrace.Get(), TCompileTraceLevels::Step, "Build KQL query");
            auto result = BuildKqlQuery(dataQueryBlocks, *TransformCtx->Tables, ctx, sysColumnsEnabled, OptimizeCtx, TypesCtx);
            traceScope.SetSuccess(result.Defined());
            return result;
        }();
        if (!kqlQueryBlocks) {
            return MakeKikimrResultHolder(ResultFromErrors<IKqpHost::TQueryResult>(ctx.IssueManager.GetIssues()));
        }

        TExprNode::TPtr query = kqlQueryBlocks->Ptr();
        YQL_CLOG(DEBUG, ProviderKqp) << "Initial KQL query: " << KqpExprToPrettyString(*query, ctx, Config->GetEnableCompilerOptimizations());
        YQL_CLOG(DEBUG, CoreDq) << "Initial KQL query: " << KqpExprToPrettyString(*query, ctx, Config->GetEnableCompilerOptimizations());


        TransformCtx->Reset();
        BuildQueryCtx->Reset();
        if (!Config->GetEnableCompilerOptimizations()) {
            Transformer->Rewind();
        }

        TransformCtx->DataQueryBlocks = dataQueryBlocks;

        if (Config->GetEnableNewRBO()) {
            YQL_CLOG(INFO, CoreDq) << "Taking the new RBO branch";
            Y_ENSURE(NewRBOTransformer, "NewRBO composite graph transformer was not initialized.");
            NewRBOTransformer->Rewind();
            return MakeIntrusive<TPrepareQueryAsyncResult>(query, *NewRBOTransformer, ctx, *TransformCtx);
        } else {
            YQL_CLOG(INFO, CoreDq) << "Taking the old RBO branch";
            if (Config->GetEnableCompilerOptimizations()) {
                Transformer->Rewind();
            }
            return MakeIntrusive<TPrepareQueryAsyncResult>(query, *Transformer, ctx, *TransformCtx);
        }
    }

    void CreateGraphTransformer(const TIntrusivePtr<TTypeAnnotationContext>& typesCtx, const TIntrusivePtr<TKikimrSessionContext>& sessionCtx,
        const NMiniKQL::IFunctionRegistry& funcRegistry, bool useGenericPlan = false)
    {
        TCompileTraceScope traceScope(sessionCtx->QueryPtr()->CompileTrace.Get(), TCompileTraceLevels::Step,
            "Create transformer pipelines");
        const auto queryCtx = sessionCtx->QueryPtr();
        const auto getTrace = [queryCtx] { return queryCtx->CompileTrace.Get(); };
        const auto traced = [&](TAutoPtr<IGraphTransformer>&& transformer, const TString& name,
                ui8 verbosity = TCompileTraceLevels::Phase) {
            return CreateCompileTraceTransformer(std::move(transformer), getTrace, verbosity, name);
        };
        sessionCtx->SetInternalTypeAnnTransformer(CreateKqpTypeAnnotationTransformer(Cluster, sessionCtx->TablesPtr(), Config));
        const auto buildPipeline = [&](TVector<TTransformStage> stages, bool newRbo) {
            if (!useGenericPlan) {
                return CreateCompositeGraphTransformer(stages, false);
            }
            // Only generic plan hits skip physical preparation. Both paths explain the bound plan.
            auto explain = stages.back();
            stages.pop_back();
            auto annotate = TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
                .AddTypeAnnotationTransformer()
                .Add(CreateKqpStatisticsTransformer(OptimizeCtx, *typesCtx, Config, Pctx), "Statistics")
                .Build(false);
            auto prepare = TGenericPlanner::Wrap(CreateCompositeGraphTransformer(stages, false), annotate,
                sessionCtx, Cluster, *typesCtx, *TransformCtx, newRbo);
            return CreateCompositeGraphTransformer({
                TTransformStage{prepare, "PreparePhysicalQuery", TIssuesIds::DEFAULT_ERROR},
                explain,
            }, false);
        };
        // Build only the optimizer pipeline selected for this compilation.
        if (!Config->GetEnableCompilerOptimizations() || !Config->GetEnableNewRBO()) {
            TCompileTraceScope pipelineTrace(queryCtx->CompileTrace.Get(), TCompileTraceLevels::Step,
                "Create legacy runner pipeline");
            const TCompileTraceAttributes oldRbo{{TString(OptimizerAttribute), TString(OldRboOptimizer)}};
            // The old RBO's pipeline restarts from its optimization when a later stage changes the query. Its
            // optimization and conversion phases follow each other, so a restart ends the conversion in progress.
            static const char oldRboPhases = 0;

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

            TTransformationPipeline buildTxs(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()));
            buildTxs.AddServiceTransformers().Add(Log("PhysicalBuildTxs"), "LogPhysicalBuildTxs");
            if (sessionCtx->Tables().HasTableSlots()) {
                buildTxs.Add(CreateKqpBindTableSlotsTransformer(sessionCtx), "BindTableSlots");
            }
            auto physicalBuildTxsTransformer = CreateKqpQueryBlocksTransformer(buildTxs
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

            Transformer = buildPipeline(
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
                }, /*newRbo=*/false);

        }

        // Create a NewRBO composite transformer only if the special flag is enabled.
        if (Config->GetEnableNewRBO()) {
            TCompileTraceScope pipelineTrace(queryCtx->CompileTrace.Get(), TCompileTraceLevels::Step,
                "Create new RBO runner pipeline");
            const TCompileTraceAttributes newRbo{{TString(OptimizerAttribute), TString(NewRboOptimizer)}};
            // The optimization runs in a loop that restarts until the query stops changing:
            // a phase span covers the loop, and its passes are steps in it.
            static const char optimization = 0;
            static const char passes = 0;
            
            auto newRBOPreparedExplainTransformer = traced(CreateKqpRBOExplainPreparedTransformer(
                Gateway, Cluster, TransformCtx, &funcRegistry, *typesCtx, OptimizeCtx), "Build explain plan");

            auto rboKqpTypeAnnTransformer = TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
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

            auto rboTransformer = CreateKqpNewRBOTransformer(OptimizeCtx, *typesCtx, std::move(rboKqpTypeAnnTransformer),
                SessionCtx->Tables(), Cluster, sessionCtx->GetDatabase(), ActorSystem, funcRegistry, TransformCtx);
            auto rewriteSelect = CreateKqpRewriteSelectTransformer(OptimizeCtx, *typesCtx, *rboTransformer);
            auto nativePipeline = TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
                .AddServiceTransformers()
                .Add(Log("NewRBOPhysicalOptimize"), "LogNewRBOPhysicalOptimize")
                .Add(CreateCompileTraceBegin(getTrace, TCompileTraceLevels::Phase, "Optimize query",
                    &optimization, newRbo), "TraceBeginOptimizeQuery");
            if (!TransformCtx->NativeQuery) {
                nativePipeline
                .Add(CreateCompileTraceBegin(getTrace, TCompileTraceLevels::Step, "Annotate KQL query",
                    &passes), "TraceBeginAnnotateKqlQuery")
                .AddPreTypeAnnotation()
                //.AddExpressionEvaluation(funcRegistry)
                .AddIOAnnotation()
                .AddTypeAnnotationTransformer()
                //.Add(CreateKqpCheckQueryTransformer(), "CheckKqlQuery")
                .AddPostTypeAnnotation(/* forSubgraph */ true)
                .Add(CreateCompileTraceEnd(getTrace, "Annotate KQL query", &passes),
                    "TraceEndAnnotateKqlQuery")
                //.AddCommonOptimization()

                .Add(traced(std::move(rewriteSelect), "Restore snapshot or rewrite select",
                    TCompileTraceLevels::Step), "RewriteSelect");
            }
            auto newRBOPhysicalOptimizeTransformer = nativePipeline
                .Add(traced(TAutoPtr<IGraphTransformer>(rboTransformer.Release()),
                    "Run new RBO", TCompileTraceLevels::Step), "NewRBOTransformer")
                .Add(CreateKqpRBOCleanupTransformer(*typesCtx), "RBOCleanupTransformer")
                .Add(CreateCompileTraceEnd(getTrace, "Optimize query", &optimization),
                    "TraceEndOptimizeQuery")

                //.Add(CreatePhysicalDataProposalsInspector(*typesCtx), "ProvidersPhysicalOptimize")
                //.Add(CreateKqpFinalizingOptTransformer(OptimizeCtx), "FinalizingOptimize")
                //.Add(CreateKqpQueryPhasesTransformer(), "QueryPhases")
                //.Add(CreateKqpQueryEffectsTransformer(OptimizeCtx), "QueryEffects")
                //.Add(CreateKqpCheckPhysicalQueryTransformer(), "CheckKqlPhysicalQuery")
                .Build(false);

            auto newRBOCompilePhysicalQuery = traced(TAutoPtr<IGraphTransformer>(new TCompilePhysicalQueryTransformer(Cluster,
                SessionCtx->GetDatabase(),
                *TransformCtx,
                *OptimizeCtx,
                *typesCtx,
                funcRegistry,
                Config)), "Compile physical query");

            TVector<TTransformStage> stages;
            stages.reserve(6);
            stages.emplace_back(newRBOPhysicalOptimizeTransformer, "NewRBOPhysicalOptimize", TIssuesIds::DEFAULT_ERROR);
            stages.push_back(LogStage("NewRBOPhysicalOptimize"));
            // stages.emplace_back(newRBOPhysicalBuildTxsTransformer, "NewRBOPhysicalBuildTxs", TIssuesIds::DEFAULT_ERROR);
            // stages.push_back(LogStage("NewRBOPhysicalBuildTxs"));
            // stages.emplace_back(newRBOPhysicalBuildQueryTransformer, "NewRBOPhysicalBuildQuery", TIssuesIds::DEFAULT_ERROR);
            // stages.push_back(LogStage("NewRBOPhysicalBuildQuery"));
            if (sessionCtx->Tables().HasTableSlots()) {
                // Replacing table paths invalidates type annotations.
                auto bindSlots = TTransformationPipeline(typesCtx, CreateKqpTypeAnnCallableFactory(*typesCtx, Config->FeatureFlags.GetDisablePgCompatibility()))
                    .Add(CreateKqpBindTableSlotsTransformer(sessionCtx), "BindTableSlots")
                    .AddTypeAnnotationTransformer()
                    .Build(false);
                stages.emplace_back(bindSlots, "NewRBOBindTableSlots", TIssuesIds::DEFAULT_ERROR);
            }
            stages.emplace_back(CreateSaveExplainTransformerInput(*TransformCtx), "NewRBOSaveExplainTransformerInput", TIssuesIds::DEFAULT_ERROR);
            // stages.emplace_back(newRBOPhysicalPeepholeTransformer, "NewRBOPhysicalPeephole", TIssuesIds::DEFAULT_ERROR);
            // stages.push_back(LogStage("NewRBOPhysicalPeephole"));
            stages.emplace_back(newRBOCompilePhysicalQuery, "CompilePhysicalQuery", TIssuesIds::DEFAULT_ERROR);
            stages.emplace_back(newRBOPreparedExplainTransformer, "NewRBOExplainQuery", TIssuesIds::DEFAULT_ERROR); // TODO(sk): only on stats mode or if explain-only
            NewRBOTransformer = buildPipeline(std::move(stages), /*newRbo=*/true);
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
    bool usePessimisticLocks, TOptimizerInput optimizerInput)
{
    return new TKqpRunner(gateway, cluster, typesCtx, sessionCtx, transformCtx, funcRegistry, actorSystem, usePessimisticLocks, std::move(optimizerInput));
}

} // namespace NKikimr::NKqp
