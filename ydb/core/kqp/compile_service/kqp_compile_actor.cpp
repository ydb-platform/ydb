#include "kqp_compile_service.h"
#include "kqp_generic_plan_lookup.h"
#include <ydb/core/kqp/common/warmup/warmup.h>

#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/appdata.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/client/minikql_compile/mkql_compile_service.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/gateway/kqp_metadata_loader.h>
#include <ydb/core/kqp/host/kqp_host.h>
#include <ydb/core/path_aliasing/path_normalizer.h>
#include <ydb/core/protos/kqp_replay.pb.h>
#include <ydb/core/kqp/session_actor/kqp_worker_common.h>

#include <ydb/library/security/util.h>
#include <ydb/library/yql/utils/actor_log/log.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/json/json_writer.h>
#include <library/cpp/protobuf/json/proto2json.h>
#include <library/cpp/string_utils/base64/base64.h>
#include <library/cpp/digest/md5/md5.h>

#include <util/random/random.h>
#include <util/string/escape.h>

#include <ydb/core/base/cputime.h>

#include <algorithm>
#include <functional>
#include <new>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPILE_ACTOR

namespace NKikimr::NKqp {

namespace {

const TString YqlName = "CompileActor";

inline TString GetQueryTextForLog(const TString& queryText) {
    return EscapeC(NKikimr::ProtectQueryForLoggingIfSensitive(queryText));
}

// Picks the optimizer for one compilation. NewRBORolloutRatio applies only when EnableNewRBO is set.
bool ShouldUseNewRBO(const NKikimrConfig::TTableServiceConfig& config, const TKqpQueryId& queryId) {
    // ANALYZE scans use UDAF factories unsupported by new RBO.
    if (!config.GetEnableNewRBO() || queryId.Settings().IsAnalyze) {
        return false;
    }

    const double ratio = config.GetNewRBORolloutRatio();
    if (ratio >= 1.0) {
        return true;
    }
    // A NaN ratio fails both this check and the draw below, so it selects the YQL optimizer.
    if (ratio <= 0.0) {
        return false;
    }
    return RandomNumber<double>() < ratio;
}

} // namespace

using namespace NKikimrConfig;
using namespace NThreading;
using namespace NYql;
using namespace NYql::NDq;


class TKqpCompileActor : public TActorBootstrapped<TKqpCompileActor> {
public:
    using TBase = TActorBootstrapped<TKqpCompileActor>;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_COMPILE_ACTOR;
    }

    TKqpCompileActor(const TActorId& owner, const TKqpSettings::TConstPtr& kqpSettings,
        const TTableServiceConfig& tableServiceConfig,
        const std::shared_ptr<const NPathAliasing::TPathNormalizer>& pathNormalizer,
        const TQueryServiceConfig& queryServiceConfig,
        TIntrusivePtr<TModuleResolverState> moduleResolverState, TIntrusivePtr<TKqpCounters> counters,
        const TGUCSettings::TPtr& gUCSettings,
        const TMaybe<TString>& applicationName, const TString& uid, const TKqpQueryId& queryId,
        const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TString& clientAddress,
        TKqpDbCountersPtr dbCounters, std::optional<TKqpFederatedQuerySetup> federatedQuerySetup,
        const TIntrusivePtr<TUserRequestContext>& userRequestContext,
        NWilson::TTraceId traceId, TKqpTempTablesState::TConstPtr tempTablesState, bool collectFullDiagnostics,
        ECompileActorAction compileAction,
        std::shared_ptr<NYql::TExprContext> splitCtx,
        NYql::TExprNode::TPtr splitExpr,
        bool usePessimisticLocks, TOptimizerInput optimizerInput, std::shared_ptr<const TGenericPlanSettings> genericPlan)
        : Owner(owner)
        , ModuleResolverState(moduleResolverState)
        , Counters(counters)
        , GUCSettings(gUCSettings)
        , ApplicationName(applicationName)
        , FederatedQuerySetup(federatedQuerySetup)
        , Uid(uid)
        , QueryId(queryId)
        , QueryRef(QueryId.Text(), QueryId.QueryParameterTypes())
        , UserToken(userToken)
        , ClientAddress(clientAddress)
        , DbCounters(dbCounters)
        , KqpSettings(kqpSettings)
        , TableServiceConfig(tableServiceConfig)
        , PathNormalizer(pathNormalizer)
        , QueryServiceConfig(queryServiceConfig)
        , CompilationTimeout(TDuration::MilliSeconds(tableServiceConfig.GetCompileTimeoutMs()))
        , SplitCtx(std::move(splitCtx))
        , SplitExpr(std::move(splitExpr))
        , UserRequestContext(userRequestContext)
        , CompileActorSpan(TWilsonKqp::CompileActor, std::move(traceId), "Compile query")
        , TempTablesState(std::move(tempTablesState))
        , CollectFullDiagnostics(collectFullDiagnostics)
        , CompileAction(compileAction)
        // Drawn once per actor: fallback retries rebuild the config from this value.
        , EnableNewRBO(ShouldUseNewRBO(tableServiceConfig, queryId))
        // Detailed fallback policies require a retry with the legacy optimizer.
        , EnableFallbackToYqlOptimizer(tableServiceConfig.GetEnableFallbackToYqlOptimizer()
            || tableServiceConfig.GetEnableFallbackOnDML()
            || tableServiceConfig.GetEnableFallbackOnMultipleStatements()
            || tableServiceConfig.GetEnableFallbackOnRowTables())
        , UsePessimisticLocks(usePessimisticLocks)
        , OptimizerInput(std::move(optimizerInput))
        , GenericPlan(std::move(genericPlan))
    {
        Config = BuildConfiguration(tableServiceConfig);
        // The compile actor works concurrently with the compile service that started it.
        MarkSpawn(CompileActorSpan);
    }

    TKikimrConfiguration::TPtr BuildConfiguration(const TTableServiceConfig& tableServiceConfig) {
        NYql::TKikimrConfiguration::TPtr config = MakeIntrusive<TKikimrConfiguration>();

        config->Init(KqpSettings->DefaultSettings.GetDefaultSettings(), TString(QueryId.Cluster()), KqpSettings->Settings, false);

        if (!QueryId.Database().empty()) {
            config->_KqpTablePathPrefix = TString(QueryId.Database());
        }

        config->ApplyServiceConfig(tableServiceConfig);
        if (PathNormalizer) {
            config->NormalizePath = [normalizer = PathNormalizer](TStringBuf path) { return normalizer->NormalizePath(path); };
        }

        // ANALYZE scans use UDAF factories unsupported by new RBO. Select the
        // YQL optimizer on their first attempt, as well as on fallback retries.
        config->SetEnableNewRBO(EnableNewRBO);
        if (EnableNewRBO && tableServiceConfig.GetQueryReplayVersion() == TTableServiceConfig::V2) {
            config->ReplayOutput = std::make_shared<NKikimrKqp::TQueryReplay>();
        }

        if (QueryId.Settings().QueryType == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT || QueryId.Settings().QueryType == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY) {
            ui32 scriptResultRowsLimit = QueryServiceConfig.GetScriptResultRowsLimit();
            if (scriptResultRowsLimit > 0) {
                config->_ResultRowsLimit = scriptResultRowsLimit;
            } else {
                config->_ResultRowsLimit.Clear();
            }
        }

        if (IsIn({NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY}, QueryId.Settings().QueryType)) {
            config->_KqpYqlConstraintsTransformerEnabled = AppData()->FeatureFlags.GetEnableKqpConstraintsTransformer();
        }

        if (UserRequestContext && UserRequestContext->IsStreamingQuery) {
            config->_KqpEnableSpilling = false;
            config->OptValidateStreamingCheckpoints = true;
        } else {
            config->OptValidateStreamingCheckpoints = false;
        }

        if (UsePessimisticLocks) {
            config->SetEnableIndexStreamWrite(true);
        }

        config->FreezeDefaults();

        return config;
    }

    void Bootstrap(const TActorContext& ctx) {
        switch(CompileAction) {
            case ECompileActorAction::COMPILE:
                StartCompilation(ctx);
                break;
            case ECompileActorAction::SPLIT:
                StartSplitting(ctx);
                break;
        }
    }

    void Die(const NActors::TActorContext& ctx) override {
        if (TimeoutTimerActorId) {
            ctx.Send(TimeoutTimerActorId, new TEvents::TEvPoisonPill());
        }

        TBase::Die(ctx);
    }

    // Every exit, including Die, passes here.
    void PassAway() override {
        ReleaseCompilationState();
        TBase::PassAway();
    }

    // Releasing the compiler takes CPU after the reply: its span follows the compilation
    // in a flow of its own instead of delaying it.
    void ReleaseCompilationState() {
        NWilson::TSpan span(TCompileTraceLevels::Step, CompileActorSpan.GetTraceId(), "Release compilation state",
            NWilson::EFlags::NONE, TActivationContext::ActorSystem());
        MarkSpawn(span);
        if (!CompileActorSpan) {
            LinkFollowsFrom(span, CompileActorSpan.GetTraceId());
        }
        AsyncCompileResult.Reset();
        AsyncSplitResult.Reset();
        KqpHost.Reset();
        PlanLookup.reset();
        Gateway.Reset();
        span.EndOk();
    }

private:
    STFUNC(CompileState) {
        try {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvKqp::TEvContinueProcess, HandleCompile);
                cFunc(TEvents::TSystem::Wakeup, HandleTimeout);
            default:
                UnexpectedEvent("CompileState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        }
    }

    STFUNC(SplitState) {
        try {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvKqp::TEvContinueProcess, HandleSplit);
                cFunc(TEvents::TSystem::Wakeup, HandleTimeout);
            default:
                UnexpectedEvent("SplitState", ev->GetTypeRewrite());
            }
        } catch (const yexception& e) {
            InternalError(e.what());
        }
    }


private:
    void ReplySplitResult(const TActorContext &ctx, IKqpHost::TSplitResult&& result) {
        Y_UNUSED(ctx);
        YDB_LOG_DEBUG("Send split result",
            {"self", SelfId()},
            {"owner", Owner},
            {"success", GetYdbStatus(result)},
            {"issues", result.Issues().ToOneLineString()});

        const auto status = GetYdbStatus(result);
        auto responseEv = NActors::MakeEventUnique<TEvKqp::TEvSplitResponse>(
            status, result.Issues(),
            QueryId, std::move(result.Exprs), std::move(result.World), std::move(result.Ctx));
        AsyncSplitResult.Reset();
        KqpHost.Reset();
        // End the spans before the receiver can consume the result.
        FinishCompileTrace(status);
        EndQueryTraceSpan(CompileActorSpan, status);
        Send(Owner, responseEv.release(), 0, 0, CompileActorSpan.GetTraceId());

        Counters->ReportCompileFinish(DbCounters);

        PassAway();
    }

    void StartSplitting(const TActorContext &ctx) {
        Become(&TKqpCompileActor::SplitState);
        if (QueryId.Settings().Syntax == Ydb::Query::Syntax::SYNTAX_PG) {
            NYql::TIssue issue(NYql::TPosition(), "PostgreSQL syntax is not supported");
            return ReplyError(Ydb::StatusIds::BAD_REQUEST, {issue});
        }
        TimeoutTimerActorId = CreateLongTimer(ctx, CompilationTimeout, IEventHandle::Create(SelfId(), SelfId(),
            NActors::NewEvent<TEvents::TEvWakeup>()));

        const auto prepareSettings = PrepareCompilationSettings(ctx);
        AsyncSplitResult = KqpHost->SplitQuery(QueryRef, prepareSettings);
        ContinueSplittig(ctx);
    }

    void ContinueSplittig(const TActorContext &ctx) {
        TActorSystem* actorSystem = ctx.ActorSystem();
        TActorId selfId = ctx.SelfID;

        auto callback = [actorSystem, selfId](const TFuture<bool>& future) {
            bool finished = future.GetValue();
            actorSystem->Send(selfId, NActors::NewEvent<TEvKqp::TEvContinueProcess>(0, finished));
        };

        AsyncSplitResult->Continue().Apply(callback);
    }

    void HandleSplit(TEvKqp::TEvContinueProcess::TPtr &ev, const TActorContext &ctx) {
        Y_ENSURE(!ev->Get()->QueryId);
        if (CompileTrace) {
            CompileTrace->ResumeWaits();
        }

        if (!ev->Get()->Finished) {
            ContinueSplittig(ctx);
            return;
        }

        auto splitResult = std::move(AsyncSplitResult->GetResult());
        ReplySplitResult(ctx, std::move(splitResult));
    }

    void StartCompilation(const TActorContext &ctx) {
        StartTime = TInstant::Now();

        Counters->ReportCompileStart(DbCounters);

        YDB_LOG_DEBUG_CTX(ctx, "Starting query compilation",
            {"traceVerbosity", std::to_string(CompileActorSpan.GetTraceId().GetVerbosity())},
            {"traceId", std::to_string(CompileActorSpan.GetTraceId().GetTraceId())});

        YDB_LOG_DEBUG_CTX(ctx, "Starting query compilation",
            {"self", ctx.SelfID},
            {"cluster", QueryId.Cluster()},
            {"database", QueryId.Database()},
            {"queryText", GetQueryTextForLog(QueryId.Text())},
            {"startTime", StartTime});

        TimeoutTimerActorId = CreateLongTimer(ctx, CompilationTimeout, IEventHandle::Create(SelfId(), SelfId(),
            NActors::NewEvent<TEvents::TEvWakeup>()));

        TYqlLogScope logScope(ctx, NKikimrServices::KQP_YQL, YqlName, UserRequestContext->TraceId);

        if (UsePessimisticLocks && !Config->GetEnableReadCommittedIsolation()) {
            NYql::TIssue issue(NYql::TPosition(), "Read Committed isolation level is not supported.");
            return ReplyError(Ydb::StatusIds::BAD_REQUEST, {issue});
        }
        if (UsePessimisticLocks
                && QueryId.Settings().QueryType != NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY
                && QueryId.Settings().QueryType != NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY) {
            NYql::TIssue issue(NYql::TPosition(), "Read Committed isolation level is supported only for generic query.");
            return ReplyError(Ydb::StatusIds::BAD_REQUEST, {issue});
        }
        if (QueryId.Settings().Syntax == Ydb::Query::Syntax::SYNTAX_PG) {
            NYql::TIssue issue(NYql::TPosition(), "PostgreSQL syntax is not supported");
            return ReplyError(Ydb::StatusIds::BAD_REQUEST, {issue});
        }

        auto prepareSettings = PrepareCompilationSettings(ctx);
        StartCompilationWithSettings(prepareSettings);
        Continue(ctx);
        Become(&TKqpCompileActor::CompileState);
    }

    std::function<NWilson::TTraceId()> TraceParentProvider() const {
        if (CompileTrace) {
            // Bind to this compilation, even if the actor later starts another one.
            return [trace = CompileTrace] { return trace->GetCurrentParent(); };
        }
        return {};
    }

    TGenericPlanLookup::TTableLoader PlanTableLoader() {
        auto loader = std::make_shared<TKqpTableMetadataLoader>(TString(QueryId.Cluster()), TActivationContext::ActorSystem(),
            Config, /*needCollectSchemeData=*/false, TempTablesState, FederatedQuerySetup, CompileActorSpan.GetTraceId(),
            TraceParentProvider(), TKqpTableMetadataLoader::EStatisticsMode::Deferred);
        return {
            [this, loader](const TString& path) {
                return loader->LoadTableMetadata(TString(QueryId.Cluster()), path, {}, TString(QueryId.Database()), UserToken);
            },
            [this, loader](const TKikimrTableMetadataPtr& table) {
                return loader->LoadTableStatistics(table, TString(QueryId.Database()));
            }
        };
    }

    void CreateHost() {
        auto traceParentProvider = TraceParentProvider();
        TKqpRequestCounters::TPtr counters = new TKqpRequestCounters;
        counters->Counters = Counters;
        counters->DbCounters = DbCounters;
        counters->TxProxyMon = Counters->TxProxyMon;
        std::shared_ptr<NYql::IKikimrGateway::IKqpTableMetadataLoader> loader =
            std::make_shared<TKqpTableMetadataLoader>(
                TString(QueryId.Cluster()), TActivationContext::ActorSystem(), Config, true, TempTablesState, FederatedQuerySetup,
                CompileActorSpan.GetTraceId(), traceParentProvider);
        Gateway = CreateKikimrIcGateway(TString(QueryId.Cluster()), QueryId.Settings().QueryType, TString(QueryId.Database()), TString(QueryId.DatabaseId()), std::move(loader),
            TActivationContext::ActorSystem(), SelfId().NodeId(), counters, QueryServiceConfig, CompileActorSpan.GetTraceId(), std::move(traceParentProvider));
        Gateway->SetToken(TString(QueryId.Cluster()), UserToken);
        Gateway->SetClientAddress(ClientAddress);

        // Retain the session's temporary-table snapshot for compilation retries.
        KqpHost = CreateKqpHost(Gateway, TString(QueryId.Cluster()), TString(QueryId.Database()), Config, ModuleResolverState->ModuleResolver,
            FederatedQuerySetup, UserToken, GUCSettings, QueryServiceConfig, ApplicationName, AppData()->FunctionRegistry,
            false, QueryId.Settings().IsInternalCall, TempTablesState, nullptr, SplitCtx.get(), UserRequestContext, UsePessimisticLocks,
            EnableNewRBO ? OptimizerInput : TOptimizerInput{});
    }

    void StartCompilationWithSettings(IKqpHost::TPrepareSettings& prepareSettings) {
        NCpuTime::TCpuTimer timer(CompileCpuTime);

        switch (QueryId.Settings().QueryType) {
            case NKikimrKqp::QUERY_TYPE_SQL_DML:
                AsyncCompileResult = KqpHost->PrepareDataQuery(QueryRef, prepareSettings);
                break;

            case NKikimrKqp::QUERY_TYPE_AST_DML:
                AsyncCompileResult = KqpHost->PrepareDataQueryAst(QueryRef, prepareSettings);
                break;

            case NKikimrKqp::QUERY_TYPE_SQL_SCAN:
            case NKikimrKqp::QUERY_TYPE_AST_SCAN:
                AsyncCompileResult = KqpHost->PrepareScanQuery(QueryRef, QueryId.IsSql(), prepareSettings);
                break;

            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY:
                prepareSettings.ConcurrentResults = false;
                [[fallthrough]];
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY:
                if (PlanLookup) {
                    // Lookup needs only metadata. Create the gateway and compiler contexts on a miss.
                    prepareSettings.GenericPlanner = PlanLookup;
                    auto prepare = [this, prepareSettings] {
                        CreateHost();
                        return KqpHost->PrepareGenericQuery(QueryRef, prepareSettings);
                    };
                    // A second lookup would release our pending build and wake its waiters.
                    if (FallbackToYqlOptimizerIssue) {
                        AsyncCompileResult = prepare();
                    } else {
                        AsyncCompileResult = TGenericPlanLookup::ReuseOrPrepare(PlanLookup, PlanTableLoader(), QueryRef.Text,
                            CompileTrace, std::move(prepare));
                    }
                } else {
                    AsyncCompileResult = KqpHost->PrepareGenericQuery(QueryRef, prepareSettings, SplitExpr.get());
                }
                break;

            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT:
                AsyncCompileResult = KqpHost->PrepareGenericScript(QueryRef, prepareSettings, SplitExpr.get());
                break;

            default:
                YQL_ENSURE(false, "Unexpected query type: " << QueryId.Settings().QueryType);
        }

        EnableNewRBO = Config->GetEnableNewRBO();
    }

    void Continue(const TActorContext &ctx) {
        TActorSystem* actorSystem = ctx.ActorSystem();
        TActorId selfId = ctx.SelfID;

        auto callback = [actorSystem, selfId](const TFuture<bool>& future) {
            bool finished = future.GetValue();
            actorSystem->Send(selfId, NActors::NewEvent<TEvKqp::TEvContinueProcess>(0, finished));
        };

        AsyncCompileResult->Continue().Apply(callback);
    }

    IKqpHost::TPrepareSettings PrepareCompilationSettings(const TActorContext &ctx) {
        // A restarted compilation gets its own trace.
        FinishCompileTrace(Ydb::StatusIds::ABORTED);
        if (CompileActorSpan) {
            CompileTrace = MakeIntrusive<TCompileTrace>(CompileActorSpan.GetTraceId(), ctx.ActorSystem());
        }
        Config->FeatureFlags = AppData(ctx)->FeatureFlags;
        Config->FeatureFlags.SetDisablePgCompatibility(QueryId.DisablePgCompatibility());

        if (GenericPlan) {
            NCpuTime::TCpuTimer timer(CompileCpuTime);
            PlanLookup = TGenericPlanLookup::TryCreate(GenericPlan, QueryRef.Text);
        }
        // Keep ordinary host setup outside the compilation CPU timer.
        if (!PlanLookup) {
            CreateHost();
        }

        IKqpHost::TPrepareSettings prepareSettings;
        prepareSettings.DocumentApiRestricted = QueryId.Settings().DocumentApiRestricted;
        prepareSettings.IsInternalCall = QueryId.Settings().IsInternalCall;
        prepareSettings.RuntimeParameterSizeLimit = QueryId.Settings().RuntimeParameterSizeLimit;
        prepareSettings.RuntimeParameterSizeLimitSatisfied = QueryId.Settings().RuntimeParameterSizeLimitSatisfied;
        // Internal ANALYZE scans require legacy translation; new RBO forces YqlSelect.
        if (QueryId.Settings().IsAnalyze) {
            prepareSettings.YqlSelect = NSQLTranslation::EYqlSelect::Disable;
        } else if (EnableNewRBO) {
            prepareSettings.YqlSelect = NSQLTranslation::EYqlSelect::Force;
        }
        prepareSettings.UsePessimisticLocks = UsePessimisticLocks;
        prepareSettings.CompileTrace = CompileTrace;

        switch (QueryId.Settings().Syntax) {
            case Ydb::Query::Syntax::SYNTAX_YQL_V1:
                prepareSettings.UsePgParser = false;
                prepareSettings.SyntaxVersion = 1;
                break;

            default:
                break;
        }

        return prepareSettings;
    }

    void FinishCompileTrace(Ydb::StatusIds::StatusCode status) {
        if (CompileTrace) {
            CompileTrace->Finish(status == Ydb::StatusIds::SUCCESS);
            CompileTrace.Reset();
        }
    }

    void AddMessageToReplayLog(const TString& queryPlan) {
        if (NKikimr::IsQueryWithSensitiveInfo(QueryId.Text())) {
            // Skip both replay log and QueryDiagnostics replay message for sensitive queries.
            return;
        }

        const bool writeV2 = TableServiceConfig.GetQueryReplayVersion() == TTableServiceConfig::V2;
        const auto createdAt = TlsActivationContext->ActorSystem()->Timestamp().Seconds();
        auto collectedSchemeData = Gateway->GetCollectedSchemeData();
        if (!writeV2 || CollectFullDiagnostics) {
            BuildReplayJson(queryPlan, collectedSchemeData, createdAt, /*writeV1=*/!writeV2);
        }
        if (writeV2) {
            BuildReplayProto(queryPlan, std::move(collectedSchemeData), createdAt);
        }
        YDB_LOG_DEBUG("Built the replay message", {"selfId", SelfId()}, {"bytes", ReplayMessage->size()});
    }

    void BuildReplayJson(const TString& queryPlan, const TVector<NKikimrKqp::TKqpTableMetadataProto>& collectedSchemeData,
                         ui64 createdAt, bool writeV1) {
        NJson::TJsonValue replayMessage(NJson::JSON_MAP);

        replayMessage.InsertValue("query_id", Uid);
        replayMessage.InsertValue("version", "1.0");
        NJson::TJsonValue queryParameterTypes(NJson::JSON_MAP);
        if (QueryId.QueryParameterTypes()) {
            for (const auto& [paramName, paramType] : *QueryId.QueryParameterTypes()) {
                queryParameterTypes[paramName] = Base64Encode(paramType.SerializeAsString());
            }
        }
        replayMessage.InsertValue("query_parameter_types", std::move(queryParameterTypes));
        replayMessage.InsertValue("created_at", ToString(createdAt));
        // Keep the field for compatibility with existing query replay datasets.
        replayMessage.InsertValue("query_syntax", "1");
        replayMessage.InsertValue("query_database", QueryId.Database());
        replayMessage.InsertValue("query_cluster", QueryId.Cluster());
        replayMessage.InsertValue("query_type", ToString(QueryId.Settings().QueryType));

        if (CollectFullDiagnostics) {
            NJson::TJsonValue tablesMetaUserView(NJson::JSON_ARRAY);
            for (const auto& proto : collectedSchemeData) {
                tablesMetaUserView.AppendValue(NProtobufJson::Proto2Json(proto));
            }

            replayMessage.InsertValue("table_metadata", tablesMetaUserView);
            replayMessage.InsertValue("table_meta_serialization_type", EMetaSerializationType::Json);

            ReplayMessageUserView = NJson::WriteJson(replayMessage, /*formatOutput*/ false);
        }

        if (!writeV1) {
            return;
        }

        NJson::TJsonValue tablesMeta(NJson::JSON_ARRAY);
        for (const auto& proto : collectedSchemeData) {
            tablesMeta.AppendValue(Base64Encode(proto.SerializeAsString()));
        }
        replayMessage.InsertValue("query_plan", queryPlan);
        replayMessage.InsertValue("query_text", EscapeC(QueryId.Text()));
        replayMessage.InsertValue("table_metadata", TString(NJson::WriteJson(tablesMeta, false)));
        replayMessage.InsertValue("table_meta_serialization_type", EMetaSerializationType::EncodedProto);

        GUCSettings->ExportToJson(replayMessage);

        ReplayMessage = NJson::WriteJson(replayMessage, /*formatOutput*/ false);
    }

    void BuildReplayProto(const TString& queryPlan, TVector<NKikimrKqp::TKqpTableMetadataProto>&& collectedSchemeData,
                          ui64 createdAt) {
        NKikimrKqp::TQueryReplay replay;
        if (Config->GetEnableNewRBO() && Config->ReplayOutput) {
            replay.Swap(Config->ReplayOutput.get());
        }
        replay.SetFormatVersion(NKikimrKqp::TQueryReplay::V2);
        replay.SetQueryId(Uid);
        replay.SetCreatedAtSeconds(createdAt);
        replay.SetQuerySyntax(1); // Retain the syntax marker used in existing replay datasets.
        replay.SetQueryDatabase(TString(QueryId.Database()));
        replay.SetQueryCluster(TString(QueryId.Cluster()));
        replay.SetQueryType(QueryId.Settings().QueryType);
        replay.SetQueryPlan(queryPlan);
        replay.SetQueryText(QueryId.Text());
        replay.SetSerializedGUCSettings(GUCSettings->SerializeToString());
        // Capture the effective optimizer choice after rollout and any fallback.
        *replay.MutableFeatureFlags() = Config->FeatureFlags;
        replay.MutableTableServiceConfig()->CopyFrom(*Config);
        replay.SetKqpEnableSpilling(Config->SpillingEnabled());
        if (QueryId.QueryParameterTypes()) {
            for (const auto& [name, type] : *QueryId.QueryParameterTypes()) {
                (*replay.MutableQueryParameterTypes())[name] = type;
            }
        }
        for (auto& table : collectedSchemeData) {
            *replay.AddTableMetadata() = std::move(table);
        }

        ReplayMessage = replay.SerializeAsString();
    }

    void Reply(TOptimizerCacheOutput cacheOutput = {}, std::optional<TString> preCboSnapshot = std::nullopt) {
        Y_ENSURE(KqpCompileResult);
        YDB_LOG_DEBUG("Send response",
            {"self", SelfId()},
            {"owner", Owner},
            {"status", KqpCompileResult->Status},
            {"issues", KqpCompileResult->Issues},
            {"uid", KqpCompileResult->Uid});

        if (ReplayMessageUserView) {
            KqpCompileResult->ReplayMessageUserView = std::move(*ReplayMessageUserView);
        }
        auto responseEv = NActors::MakeEventUnique<TEvKqp::TEvCompileResponse>(KqpCompileResult);
        responseEv->PreCboSnapshot = std::move(preCboSnapshot);

        responseEv->CacheOutput = std::move(cacheOutput);
        responseEv->CacheOutput.ShouldInvalidateInputGraph |= InputGraphRejectedOnFailure;
        if (GenericPlan && KqpCompileResult->Status == Ydb::StatusIds::SUCCESS) {
            responseEv->CapturedGenericPlan = std::move(GenericPlanResult.Captured);
            KqpCompileResult->GenericPlan = GenericPlanResult.Reused ? GenericPlanResult.Reused : responseEv->CapturedGenericPlan;
        }
        responseEv->TableBindings = PlanLookup || (KqpHost && KqpHost->HasTableBindings());
        responseEv->ReplayMessage = std::move(ReplayMessage);
        ReplayMessage = std::nullopt;
        ReplayMessageUserView = std::nullopt;
        auto& stats = responseEv->Stats;
        // A reused generic plan is a cache hit for the client; the server counts it separately.
        stats.GenericPlanHit = GenericPlanResult.Reused && KqpCompileResult->Status == Ydb::StatusIds::SUCCESS;
        if (stats.GenericPlanHit) {
            Counters->ReportGenericPlanHit(DbCounters);
            CompileActorSpan.Attribute("ydb.compile.generic_plan_hit", true);
        }
        stats.DurationUs = (TInstant::Now() - StartTime).MicroSeconds();
        stats.CpuTimeUs = CompileCpuTime.MicroSeconds();

        // End the spans before the receiver can consume the result. The
        // receiver links its span to this one: it waited for the result.
        CompileActorSpan.Attribute("ydb.actor.type", TString("TKqpCompileActor"));
        CompileActorSpan.Attribute("ydb.cpu_us", static_cast<i64>(CompileCpuTime.MicroSeconds()));
        FinishCompileTrace(KqpCompileResult->Status);
        auto compileSpanId = CompileActorSpan.GetTraceId();
        EndQueryTraceSpan(CompileActorSpan, KqpCompileResult->Status);
        Send(Owner, responseEv.release(), 0, 0, std::move(compileSpanId));

        Counters->ReportCompileFinish(DbCounters);

        PassAway();
    }

    void ReplyError(Ydb::StatusIds::StatusCode status, const TIssues& issues) {
        auto meta = CollectMeta();
        if (!KqpCompileResult) {
            KqpCompileResult = TKqpCompileResult::Make(Uid, status, issues, ETableReadType::Other, CompileCpuTime, std::move(QueryId), meta);
        } else {
            KqpCompileResult = TKqpCompileResult::Make(Uid, status, issues, ETableReadType::Other, CompileCpuTime, std::move(KqpCompileResult->Query), meta);
        }
        KqpCompileResult->UsedNewRbo = EnableNewRBO;

        Reply();
    }

    void InternalError(const TString message) {
        YDB_LOG_ERROR("Internal error",
            {"self", SelfId()},
            {"message", message});


        NYql::TIssue issue(NYql::TPosition(), "Internal error while compiling query.");
        issue.AddSubIssue(MakeIntrusive<TIssue>(NYql::TPosition(), message));

        ReplyError(Ydb::StatusIds::INTERNAL_ERROR, {issue});
    }

    void UnexpectedEvent(const TString& state, ui32 eventType) {
        InternalError(TStringBuilder() << "TKqpCompileActor, unexpected event: " << eventType
            << ", at state:" << state);
    }

    void FillCompileResult(std::unique_ptr<NKikimrKqp::TPreparedQuery> preparingQuery, NKikimrKqp::EQueryType queryType,
            bool allowCache, bool success) {
        auto preparedQueryHolder = std::make_shared<TPreparedQueryHolder>(
            preparingQuery.release(), AppData()->FunctionRegistry, !success);
        preparedQueryHolder->SetUseKqpTasksGraphV2(Config->GetUseKqpTasksGraphV2());
        preparedQueryHolder->MutableLlvmSettings().Fill(Config, queryType);
        if (auto& plan = GenericPlanResult.Captured) {
            plan->Execution = {std::make_shared<const TLlvmSettings>(preparedQueryHolder->GetLlvmSettings()),
                KqpCompileResult->MaxReadType, preparedQueryHolder->GetUseKqpTasksGraphV2(), EnableNewRBO};
        }
        KqpCompileResult->PreparedQuery = preparedQueryHolder;
        KqpCompileResult->AllowCache = CanCacheQuery(KqpCompileResult->PreparedQuery->GetPhysicalQuery()) && allowCache;
    }

    void ReportCompileSuccess(const TActorContext& ctx) {
        auto now = TInstant::Now();
        auto duration = now - StartTime;
        Counters->ReportCompileDurations(DbCounters, duration, CompileCpuTime);

        YDB_LOG_DEBUG_CTX(ctx, "Compilation successful",
            {"self", ctx.SelfID},
            {"duration", duration});
    }

    void ReplyFromGenericPlan(const TActorContext& ctx, TGenericPlanLookup::TQueryResult& result) {
        const auto& plan = *GenericPlanResult.Reused;
        const auto& execution = plan.Execution;
        std::shared_ptr<TPreparedQueryHolder> holder;
        // A malformed plan can still fail holder validation after successful binding.
        // Keep QueryId intact so that we can retry without the cached plan.
        try {
            holder = std::make_shared<TPreparedQueryHolder>(result.PreparingQuery.release(), AppData()->FunctionRegistry);
            holder->SetUseKqpTasksGraphV2(execution.UseKqpTasksGraphV2);
            holder->MutableLlvmSettings() = *execution.Llvm;
        } catch (const std::bad_alloc&) {
            throw;
        } catch (const std::exception&) {
            GenericPlan->Reject(plan);
            GenericPlan.reset();
            RebuildConfigAndStartCompilation(ctx, "Failed to build the holder for a generic plan",
                Ydb::StatusIds::INTERNAL_ERROR, result.Issues());
            return;
        }

        auto meta = CollectMeta();
        KqpCompileResult = TKqpCompileResult::Make(Uid, Ydb::StatusIds::SUCCESS, CollectIssues(result.Issues()),
            execution.MaxReadType, CompileCpuTime, std::move(QueryId), meta);
        KqpCompileResult->UsedNewRbo = execution.UsedNewRbo;
        KqpCompileResult->CommandTagName = plan.CommandTagName;
        KqpCompileResult->AllowCache = CanCacheQuery(holder->GetPhysicalQuery()) && plan.AllowCache;
        KqpCompileResult->PreparedQuery = std::move(holder);
        Counters->ReportSqlVersion(DbCounters, 1);
        ReportCompileSuccess(ctx);
        Reply();
    }

    void HandleCompile(TEvKqp::TEvContinueProcess::TPtr &ev, const TActorContext &ctx) {
        Y_ENSURE(!ev->Get()->QueryId);
        if (CompileTrace) {
            CompileTrace->ResumeWaits();
        }

        TYqlLogScope logScope(ctx, NKikimrServices::KQP_YQL, YqlName, UserRequestContext->TraceId);

        if (!ev->Get()->Finished) {
            NCpuTime::TCpuTimer timer(CompileCpuTime);
            Continue(ctx);
            return;
        }

        auto kqpResult = std::move(AsyncCompileResult->GetResult());
        if (PlanLookup) {
            GenericPlanResult = PlanLookup->TakeResult();
            if (GenericPlanResult.Reused) {
                return ReplyFromGenericPlan(ctx, kqpResult);
            }
        }
        // Native frontend fallback can switch optimizers during asynchronous
        // preparation, after the initial Prepare call has returned.
        EnableNewRBO = Config->GetEnableNewRBO();
        auto status = GetYdbStatus(kqpResult);
        auto meta = CollectMeta();

        if (EnableNewRBO && status != Ydb::StatusIds::SUCCESS) {
            // A legacy retry replaces the host. Keep RBO's rejection decision from this attempt.
            InputGraphRejectedOnFailure = KqpHost->TakeOptimizerCacheOutput().ShouldInvalidateInputGraph;
        }

        if (kqpResult.NeedToSplit) {
            KqpCompileResult = TKqpCompileResult::Make(
                Uid, status, CollectIssues(kqpResult.Issues()), ETableReadType::Other, CompileCpuTime, std::move(QueryId), meta, true);
            Reply();
            return;
        }

        if (IsSuitableToFallbackToYqlOptimizer(status)) {
            Counters->ReportCompileNewRBOFailed(DbCounters);
            // Disable compilation with new RBO.
            EnableNewRBO = false;
            FallbackToYqlOptimizerIssue = NYql::TIssue(TStringBuilder()
                                                       << "Compilation with the new RBO failed: "
                                                       << kqpResult.Issues().ToOneLineString());
            FallbackToYqlOptimizerIssue->SetCode(NYql::DEFAULT_ERROR, NYql::TSeverityIds::S_INFO);
            TString logMessage = "Compilation with new RBO failed, retrying with YQL optimizer";
            RebuildConfigAndStartCompilation(ctx, std::move(logMessage), status, kqpResult.Issues());
            return;
        } else if (IsSuitableToReportSuccessOnNewRBO(status)) {
            Counters->ReportCompileNewRBOSuccess(DbCounters);
        } else if (IsSuitableToReportFailOnNewRBO(status)) {
            Counters->ReportCompileNewRBOFailed(DbCounters);
        }

        if (kqpResult.SqlVersion) {
            Counters->ReportSqlVersion(DbCounters, *kqpResult.SqlVersion);
        }

        if (status == Ydb::StatusIds::SUCCESS) {
            AddMessageToReplayLog(kqpResult.QueryPlan);
        }

        ETableReadType maxReadType = ExtractMostHeavyReadType(kqpResult.QueryPlan);

        auto queryType = QueryId.Settings().QueryType;

        KqpCompileResult = TKqpCompileResult::Make(Uid, status, CollectIssues(kqpResult.Issues()), maxReadType, CompileCpuTime, std::move(QueryId), meta);
        KqpCompileResult->UsedNewRbo = EnableNewRBO;
        KqpCompileResult->CommandTagName = kqpResult.CommandTagName;

        if (status == Ydb::StatusIds::SUCCESS) {
            YQL_ENSURE(kqpResult.PreparingQuery);
            FillCompileResult(std::move(kqpResult.PreparingQuery), queryType, kqpResult.AllowCache, true);

            ReportCompileSuccess(ctx);
        } else {
            if (kqpResult.PreparingQuery) {
                FillCompileResult(std::move(kqpResult.PreparingQuery), queryType, kqpResult.AllowCache, false);
            }

            YDB_LOG_ERROR_CTX(ctx, "Compilation failed",
                {"self", ctx.SelfID},
                {"status", Ydb::StatusIds_StatusCode_Name(status)},
                {"issues", kqpResult.Issues()});
            Counters->ReportCompileError(DbCounters);
        }

        auto cacheOutput = status == Ydb::StatusIds::SUCCESS && EnableNewRBO ? KqpHost->TakeOptimizerCacheOutput() : TOptimizerCacheOutput{};
        Reply(std::move(cacheOutput), std::move(kqpResult.PreCboSnapshot));
    }

    void HandleTimeout() {
        YDB_LOG_NOTICE("Query compilation timed out",
            {"self", SelfId()},
            {"cluster", QueryId.Cluster()},
            {"database", QueryId.Database()},
            {"queryText", GetQueryTextForLog(QueryId.Text())},
            {"startTime", StartTime});

        NYql::TIssue issue(NYql::TPosition(), "Query compilation timed out.");
        return ReplyError(Ydb::StatusIds::TIMEOUT, {issue});
    }

    NJson::TJsonValue CollectMeta() {
        NJson::TJsonValue meta;
        NJson::TJsonValue parameters;
        if (QueryId.QueryParameterTypes()) {
            NProtobufJson::TProto2JsonConfig config;
            config.SetEnumMode(NProtobufJson::TProto2JsonConfig::EnumName);
            for (const auto& [name, typedValue] : *QueryId.QueryParameterTypes()) {
                NProtobufJson::Proto2Json(typedValue, parameters[name], config);
            }
        }
        meta["parameters"] = parameters;
        if (UserToken && !UserToken->GetUserSID().empty()) {
            const auto groupSids = UserToken->GetGroupSIDs();
            // Null marks an oversized group set; a missing field means legacy metadata.
            NJson::TJsonValue groups(NJson::JSON_NULL);
            if (groupSids.size() <= MaxWarmupGroupSids) {
                groups.SetType(NJson::JSON_ARRAY);
                size_t bytes = 0;
                for (const auto& sid : groupSids) {
                    if (sid.size() > MaxWarmupGroupSidsBytes - bytes) {
                        groups = NJson::TJsonValue(NJson::JSON_NULL);
                        break;
                    }
                    bytes += sid.size();
                    groups.AppendValue(sid);
                }
            }
            meta["user_group_sids"] = std::move(groups);
        }
        return meta;
    }

private:
    NYql::TIssues CollectIssues(const NYql::TIssues& issues) const {
        if (!FallbackToYqlOptimizerIssue) {
            return issues;
        }

        NYql::TIssues result;
        result.AddIssue(*FallbackToYqlOptimizerIssue);
        result.AddIssues(issues);
        return result;
    }

    void RebuildConfigAndStartCompilation(const TActorContext &ctx, TString&& logMessage,
                                          Ydb::StatusIds::StatusCode status, const NYql::TIssues& issues) {
        YDB_LOG_ERROR_CTX(ctx, "Rebuilding compile configuration and restarting compilation",
            {"logMessage", logMessage},
            {"self", ctx.SelfID},
            {"database", QueryId.Database()},
            {"status", Ydb::StatusIds_StatusCode_Name(status)},
            {"issues", issues},
            {"queryText", GetQueryTextForLog(QueryId.Text())});

        // Explicitly drop a pointer to result, it holds pointer `TExprNode` allocated from `TExprContext` in KqpHost
        // and we want rebuild a KqpHost.
        AsyncCompileResult.Drop();
        PlanLookup.reset();
        GenericPlanResult = {};
        KqpHost.Reset();
        Gateway.Reset();
        Config = BuildConfiguration(TableServiceConfig);
        auto prepareSettings = PrepareCompilationSettings(ctx);

        StartCompilationWithSettings(prepareSettings);
        Continue(ctx);
    }

    bool IsSuitableToFallbackToYqlOptimizer(Ydb::StatusIds::StatusCode status) {
        return EnableNewRBO && EnableFallbackToYqlOptimizer && status != Ydb::StatusIds::SUCCESS
            && !(OptimizerInput.PreCboGraph && IsCompileInterrupted(status));
    }

    bool IsSuitableToReportSuccessOnNewRBO(Ydb::StatusIds::StatusCode status) {
        return EnableNewRBO && status == Ydb::StatusIds::SUCCESS;
    }

    bool IsSuitableToReportFailOnNewRBO(Ydb::StatusIds::StatusCode status) {
        return EnableNewRBO && status != Ydb::StatusIds::SUCCESS;
    }

    TActorId Owner;
    TIntrusivePtr<TModuleResolverState> ModuleResolverState;
    TIntrusivePtr<TKqpCounters> Counters;
    TGUCSettings::TPtr GUCSettings;
    TMaybe<TString> ApplicationName;
    std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    TString Uid;
    TKqpQueryId QueryId;
    TKqpQueryRef QueryRef;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    TString ClientAddress;
    TKqpDbCountersPtr DbCounters;
    TKikimrConfiguration::TPtr Config;
    TKqpSettings::TConstPtr KqpSettings;
    TTableServiceConfig TableServiceConfig;
    std::shared_ptr<const NPathAliasing::TPathNormalizer> PathNormalizer;
    TQueryServiceConfig QueryServiceConfig;
    TDuration CompilationTimeout;
    TInstant StartTime;
    TDuration CompileCpuTime;
    TInstant RecompileStartTime;
    TActorId TimeoutTimerActorId;
    std::shared_ptr<NYql::TExprContext> SplitCtx;
    NYql::TExprNode::TPtr SplitExpr;
    TIntrusivePtr<IKqpGateway> Gateway;
    TIntrusivePtr<IKqpHost> KqpHost;
    TIntrusivePtr<IKqpHost::IAsyncQueryResult> AsyncCompileResult;
    TIntrusivePtr<IKqpHost::IAsyncSplitResult> AsyncSplitResult;
    std::shared_ptr<TKqpCompileResult> KqpCompileResult;
    std::optional<TString> ReplayMessage;  // V1 JSON or V2 protobuf for the log backend.
    std::optional<TString> ReplayMessageUserView;  // here metadata is part of json - full readable json for diagnostics

    TIntrusivePtr<TUserRequestContext> UserRequestContext;
    NWilson::TSpan CompileActorSpan;
    TCompileTrace::TPtr CompileTrace;

    TKqpTempTablesState::TConstPtr TempTablesState;
    bool CollectFullDiagnostics;

    ECompileActorAction CompileAction;
    bool EnableNewRBO;
    bool InputGraphRejectedOnFailure = false;
    TMaybe<NYql::TIssue> FallbackToYqlOptimizerIssue;
    bool EnableFallbackToYqlOptimizer;
    bool UsePessimisticLocks;
    TOptimizerInput OptimizerInput;
    std::shared_ptr<const TGenericPlanSettings> GenericPlan;
    std::shared_ptr<TGenericPlanLookup> PlanLookup;
    TGenericPlanResult GenericPlanResult;
};

IActor* CreateKqpCompileActor(const TActorId& owner, const TKqpSettings::TConstPtr& kqpSettings,
    const TTableServiceConfig& tableServiceConfig,
    const std::shared_ptr<const NPathAliasing::TPathNormalizer>& pathNormalizer,
    const TQueryServiceConfig& queryServiceConfig,
    TIntrusivePtr<TModuleResolverState> moduleResolverState, TIntrusivePtr<TKqpCounters> counters,
    const TString& uid, const TKqpQueryId& query, const TIntrusiveConstPtr<NACLib::TUserToken>& userToken, const TString& clientAddress,
    std::optional<TKqpFederatedQuerySetup> federatedQuerySetup, TKqpDbCountersPtr dbCounters, const TGUCSettings::TPtr& gUCSettings,
    const TMaybe<TString>& applicationName, const TIntrusivePtr<TUserRequestContext>& userRequestContext,
    NWilson::TTraceId traceId, TKqpTempTablesState::TConstPtr tempTablesState,
    ECompileActorAction compileAction, bool collectFullDiagnostics,
    std::shared_ptr<NYql::TExprContext> splitCtx, NYql::TExprNode::TPtr splitExpr,
    bool usePessimisticLocks, TOptimizerInput optimizerInput, std::shared_ptr<const TGenericPlanSettings> genericPlan)
{
    return new TKqpCompileActor(owner, kqpSettings, tableServiceConfig, pathNormalizer, queryServiceConfig,
                                moduleResolverState, counters, gUCSettings, applicationName,
                                uid, query, userToken, clientAddress, dbCounters,
                                federatedQuerySetup, userRequestContext,
                                std::move(traceId), std::move(tempTablesState), collectFullDiagnostics,
                                compileAction,
                                std::move(splitCtx), std::move(splitExpr), usePessimisticLocks, std::move(optimizerInput), std::move(genericPlan));
}

} // namespace NKikimr::NKqp
