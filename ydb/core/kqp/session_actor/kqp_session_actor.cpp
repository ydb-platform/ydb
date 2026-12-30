#include "kqp_log_query.h"
#include "kqp_session_actor.h"
#include "kqp_worker_common.h"
#include "kqp_query_state.h"
#include "kqp_query_stats.h"

#include <ydb/core/base/request_types.h>
#include <ydb/core/base/hnsw_follower_settings.h>
#include <ydb/core/kqp/common/buffer/buffer.h>
#include <ydb/core/kqp/common/buffer/events.h>
#include <ydb/core/kqp/common/kqp_data_integrity_trails.h>
#include <ydb/core/kqp/common/kqp_tli.h>
#include <ydb/core/kqp/common/kqp_query_text_cache_events.h>
#include <ydb/core/kqp/common/kqp_lwtrace_probes.h>
#include <ydb/core/kqp/common/kqp_ru_calc.h>
#include <ydb/core/kqp/common/kqp_timeouts.h>
#include <ydb/core/kqp/common/kqp_tx.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/services/workload_manager/events.h>
#include <ydb/services/workload_manager/gateway.h>
#include <ydb/core/kqp/common/simple/mvcc_version.h>
#include <ydb/core/kqp/compile_service/kqp_compile_service.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/executer_actor/kqp_locks_helper.h>
#include <ydb/core/kqp/executer_actor/kqp_partitioned_executer.h>
#include <ydb/core/kqp/executer_actor/kqp_table_resolver.h>
#include <ydb/core/kqp/executer_actor/shards_resolver/kqp_shards_resolver.h>
#include <ydb/core/kqp/host/kqp_host_impl.h>
#include <ydb/core/kqp/opt/kqp_query_plan.h>
#include <ydb/core/kqp/provider/yql_kikimr_provider.h>
#include <ydb/core/kqp/provider/yql_kikimr_results.h>
#include <ydb/services/workload_manager/query_classifier.h>
#include <ydb/core/kqp/rm_service/kqp_snapshot_manager.h>
#include <ydb/core/kqp/session_actor/kqp_snapshot_tables.h>
#include <ydb/core/kqp/tracing/kqp_query_stats_rendering.h>
#include <ydb/core/ydb_convert/ydb_convert.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/operation_id/operation_id.h>
#include <ydb/core/kqp/common/kqp_yql.h>

#include <ydb/core/util/ulid.h>

#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/cputime.h>
#include <ydb/core/base/path.h>
#include <ydb/library/aclib/user_context.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/protos/kqp.pb.h>
#include <ydb/core/sys_view/service/sysview_service.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/services/workload_manager/service/service.h>

#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/security/util.h>

#include <util/string/printf.h>
#include <util/generic/overloaded.h>

#include <yql/essentials/public/issue/yql_issue_message.h>

#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/actors/wilson/wilson_trace.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_SESSION

LWTRACE_USING(KQP_PROVIDER);

namespace NKikimr {
namespace NKqp {

using namespace NYql;
using namespace NSchemeCache;

namespace {

void FillColumnsMeta(const NKqpProto::TKqpPhyQuery& phyQuery, NKikimrKqp::TQueryResponse& resp) {
    for (size_t i = 0; i < phyQuery.ResultBindingsSize(); ++i) {
        const auto& binding = phyQuery.GetResultBindings(i);
        auto ydbRes = resp.AddYdbResults();
        ydbRes->mutable_columns()->CopyFrom(binding.GetResultSetMeta().columns());
    }
}

bool HasWrites(const TKqpPhyTxHolder& tx) {
    if (tx.GetHasEffects()) {
        return true;
    }

    // External sinks can publish data without setting HasEffects.
    for (const auto& stage : tx.GetStages()) {
        if (stage.SinksSize() || stage.OutputTransformsSize()) {
            return true;
        }
    }
    return false;
}

bool HasHnswVectorSearch(const NKqpProto::TKqpPhyTx& tx, bool allowPrefix = true) {
    return AnyOf(tx.GetStages(), [allowPrefix](const auto& stage) {
        return AnyOf(stage.GetInputs(), [allowPrefix](const auto& input) {
            return input.HasVectorSearch() && input.GetVectorSearch().HasHnswEfSearch()
                && (allowPrefix || !input.GetVectorSearch().GetHasPrefix());
        });
    });
}

const NKqpProto::TKqpPhyCnVectorSearch* FindHnswSearchWithPrecomputedTarget(const NKqpProto::TKqpPhyQuery& query) {
    if (query.TransactionsSize() != 2) {
        return nullptr;
    }

    const auto& lookup = query.GetTransactions(0);
    const auto& search = query.GetTransactions(1);
    if (lookup.GetHasEffects() || lookup.GetHasPqSources() || lookup.TablesSize() != 1
            || lookup.GetTables(0).GetKind() != NKqpProto::TABLE_KIND_DS || HasHnswVectorSearch(lookup)
            || !search.HasVectorExecution()) {
        return nullptr;
    }

    const auto& execution = search.GetVectorExecution();
    if (!execution.GetTarget().HasParamValue()) {
        return nullptr;
    }
    const auto& targetParam = execution.GetTarget().GetParamValue().GetParamName();
    if (!AnyOf(search.GetParamBindings(), [&](const auto& binding) {
            return binding.GetName() == targetParam && binding.HasTxResultBinding()
                && binding.GetTxResultBinding().GetTxIndex() == 0;
        })) {
        return nullptr;
    }

    const auto& stage = search.GetStages(execution.GetSearchStageIndex());
    const auto& vector = stage.GetInputs(0).GetVectorSearch();
    return vector.HasHnswEfSearch() && !vector.GetHasPrefix() ? &vector : nullptr;
}

class TRequestFail : public yexception {
public:
    Ydb::StatusIds::StatusCode Status;
    std::optional<google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>> Issues;

    TRequestFail(Ydb::StatusIds::StatusCode status,
            std::optional<google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>> issues = {})
        : Status(status)
        , Issues(std::move(issues))
    {}
};

struct TKqpCleanupCtx {
    std::deque<TIntrusivePtr<TKqpTransactionContext>> TransactionsToBeAborted;
    bool IsWaitingForWorkerToClose = false;
    bool IsWaitingForWorkloadServiceCleanup = false;
    bool Final = false;
    TInstant Start = TInstant::Now();

    bool CleanupFinished() {
        return TransactionsToBeAborted.empty() && !IsWaitingForWorkerToClose && !IsWaitingForWorkloadServiceCleanup;
    }
};

// Performs cross-node query text lookup for TLI deferred lock logging.
// Sends TEvLookupQueryText to the breaker's node, emits the TLI log, and self-destructs.
class TDeferredTliLogActor : public TActorBootstrapped<TDeferredTliLogActor> {
public:
    static constexpr TDuration LookupTimeout = TDuration::Seconds(5);

    TDeferredTliLogActor(
        ui64 breakerQuerySpanId,
        ui32 breakerNodeId,
        TString traceId,
        bool isCommitAction)
        : BreakerQuerySpanId(breakerQuerySpanId)
        , BreakerNodeId(breakerNodeId)
        , TraceId(std::move(traceId))
        , IsCommitAction(isCommitAction)
    {}

    void Bootstrap() {
        auto request = MakeHolder<TEvLookupQueryText>();
        request->Record.SetQuerySpanId(BreakerQuerySpanId);
        Send(MakeKqpQueryTextCacheServiceId(BreakerNodeId), request.Release(), IEventHandle::FlagTrackDelivery);
        Schedule(LookupTimeout, NActors::NewEvent<TEvents::TEvWakeup>());
        Become(&TDeferredTliLogActor::StateFunc);
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvLookupQueryTextResponse, HandleResponse)
        hFunc(TEvents::TEvUndelivered, HandleUndelivered)
        cFunc(TEvents::TSystem::Wakeup, HandleTimeout)
    )

private:
    void EmitLog(const TString& breakerQueryText) {
        TVector<NDataIntegrity::TTliLogParams::TQueryInfo> breakerQueries;
        if (!breakerQueryText.empty()) {
            breakerQueries.push_back(NDataIntegrity::TTliLogParams::TQueryInfo{BreakerQuerySpanId, breakerQueryText});
        }

        NDataIntegrity::LogTli(NDataIntegrity::TTliLogParams{
            .Component = "SessionActor",
            .Message = IsCommitAction ? "Commit had broken other locks (deferred)" : "Query had broken other locks (deferred)",
            .QueryText = breakerQueryText,
            .AllQueries = breakerQueries,
            .TraceId = TraceId,
            .BreakerQuerySpanId = BreakerQuerySpanId,
            .IsCommitAction = IsCommitAction,
        }, TlsActivationContext->AsActorContext());
    }

    void HandleResponse(TEvLookupQueryTextResponse::TPtr& ev) {
        EmitLog(ev->Get()->Record.GetQueryText());
        PassAway();
    }

    void HandleUndelivered(TEvents::TEvUndelivered::TPtr&) {
        // Target node unreachable, emit log with empty query text
        EmitLog("");
        PassAway();
    }

    void HandleTimeout() {
        // Lookup timed out, emit log with empty query text to avoid leaking actors
        EmitLog("");
        PassAway();
    }

    const ui64 BreakerQuerySpanId;
    const ui32 BreakerNodeId;
    const TString TraceId;
    const bool IsCommitAction;
};

class TKqpSessionActor : public NActors::TActorWithExceptionHandler<TActorBootstrapped<TKqpSessionActor>> {

    class TTimerGuard {
    public:
        TTimerGuard(TKqpSessionActor* this_)
        : This(this_)
        {
            if (This->QueryState) {
                YQL_ENSURE(!This->QueryState->CurrentTimer);
                This->QueryState->CurrentTimer.emplace();
            }
        }

        ~TTimerGuard() {
            if (This->QueryState) {
                This->QueryState->ResetTimer();
            }
        }

    private:
        TKqpSessionActor* This;
    };

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_SESSION_ACTOR;
    }

   TKqpSessionActor(const TActorId& owner,
            TKqpQueryCachePtr queryCache,
            std::shared_ptr<NKikimr::NKqp::NRm::IKqpResourceManager> resourceManager,
            std::shared_ptr<NKikimr::NKqp::NComputeActor::IKqpNodeComputeActorFactory> caFactory,
            const TString& sessionId, TIntrusiveConstPtr<NYql::TKikimrConfiguration> kqpConfig,
            const TKqpSettings::TConstPtr& kqpSettings, const TKqpWorkerSettings& workerSettings,
            std::optional<TKqpFederatedQuerySetup> federatedQuerySetup,
            NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
            TIntrusivePtr<TModuleResolverState> moduleResolverState, TIntrusivePtr<TKqpCounters> counters,
            const TActorId& kqpTempTablesAgentActor,
            std::shared_ptr<NYql::NDq::IDqChannelService> channelService,
            TIntrusivePtr<NACLib::TUserContext> userCtx)
        : Owner(owner)
        , QueryCache(std::move(queryCache))
        , CountPlanUsageInSession(!QueryCache->CountsAccesses())
        , SessionId(sessionId)
        , ResourceManager_(std::move(resourceManager))
        , CaFactory_(std::move(caFactory))
        , Counters(counters)
        , Settings(workerSettings)
        , AsyncIoFactory(std::move(asyncIoFactory))
        , ModuleResolverState(std::move(moduleResolverState))
        , FederatedQuerySetup(federatedQuerySetup)
        , KqpSettings(kqpSettings)
        , Config(std::move(kqpConfig))
        , Transactions(*Config->_KqpMaxActiveTxPerSession.Get(), TDuration::Seconds(*Config->_KqpTxIdleTimeoutSec.Get()))
        , KqpTempTablesAgentActor(kqpTempTablesAgentActor)
        , GUCSettings(std::make_shared<TGUCSettings>())
        , ChannelService(channelService)
        , UserCtx(userCtx)
    {
        RequestCounters = MakeIntrusive<TKqpRequestCounters>();
        RequestCounters->Counters = Counters;
        RequestCounters->DbCounters = Settings.DbCounters;
        RequestCounters->TxProxyMon = Counters->TxProxyMon;
        CompilationCookie = std::make_shared<std::atomic<bool>>(true);

        FillSettings.AllResultsBytesLimit = Nothing();
        FillSettings.RowsLimitPerWrite = Config->_ResultRowsLimit.Get();
        FillSettings.Format = IDataProvider::EResultFormat::Custom;
        FillSettings.FormatDetails = TString(KikimrMkqlProtoFormat);

        TempTablesState.Database = Settings.Database;
        TempTablesState.TempDirName = TAppData::RandomProvider->GenUuid4().AsUuidString();
        YDB_LOG_DEBUG("Create session actor",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"sessionId", SessionId},
            {"tempDirName", TempTablesState.TempDirName},
            {"traceId", TraceId()});
    }

    void Bootstrap() {
        YDB_LOG_DEBUG("Session actor bootstrapped",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"traceId", TraceId()});
        Counters->ReportSessionActorCreated(Settings.DbCounters);
        CreationTime = TInstant::Now();
        FillGUCSettings();

        RequestControls.Reqister(TlsActivationContext->AsActorContext());
        Become(&TKqpSessionActor::ReadyState);
    }

    TString LogPrefix() const {
        TStringBuilder result = TStringBuilder()
            << "SessionId: " << SessionId << ", "
            << "ActorId: " << SelfId() << ", "
            << "ActorState: " << CurrentStateFuncName() << ", ";
        if (Y_LIKELY(QueryState)) {
            result << "LegacyTraceId: " << QueryState->UserRequestContext->TraceId << ", ";
        }
        return result;
    }

    TString TraceId() const {
        if (QueryState && QueryState->KqpSessionSpan) {
            return QueryState->KqpSessionSpan.GetTraceId().GetHexTraceIdLowerCase();
        }
        return TString();
    }

    ui64 GetQuerySpanId() const {
        if (QueryState) {
            return QueryState->GetQuerySpanId();
        }
        return 0;
    }

    void MakeNewQueryState(TEvKqp::TEvQueryRequest::TPtr& ev) {
        ++QueryId;
        YQL_ENSURE(!QueryState);
        YQL_ENSURE(!QueryClassifier);
        auto selfId = SelfId();
        auto as = TActivationContext::ActorSystem();
        ev->Get()->SetClientLostAction(selfId, as);

        QueryState = std::make_shared<TKqpQueryState>(
            ev, QueryId, Settings.Database, Settings.ApplicationName, Settings.Cluster, Settings.DbCounters, Settings.LongSession,
            Settings.TableService, Settings.QueryService, SessionId, AppData()->MonotonicTimeProvider->Now(), Settings.MutableExecuterConfig->RuntimeParameterSizeLimit.load());
        if (QueryState->UserRequestContext->TraceId.empty()) {
            QueryState->UserRequestContext->TraceId = UlidGen.Next().ToString();
        }
    }

    void PassRequestToResourcePool() {
        // PoolConfig should not be set when calling PassRequestToResourcePool
        // If it's set, WLM admission was already done and we shouldn't be here
        Y_VALIDATE(!QueryState->UserRequestContext->PoolConfig,
            "Cannot send to workload manager: PoolConfig is already resolved");

        QueryState->AdmissionSpan = MakeQueryPhaseTraceSpan(TComponentTracingLevels::TQueryProcessor::Basic,
            QueryState->KqpSessionSpan.GetTraceId(), {
                .Name = "Queued",
                .Phase = "Admission",
                .ActorType = "TKqpSessionActor",
                .PeerActorType = "WorkloadService",
            }, NWilson::EFlags::AUTO_END);
        QueryState->AdmissionSpan.Attribute("ydb.pool_id", QueryState->UserRequestContext->PoolId);
        Send(NWorkloadManager::MakeServiceId(SelfId().NodeId()), NActors::NewEvent<NWorkloadManager::TEvPlaceRequestIntoPool>(
            QueryState->QueryId,
            QueryState->UserRequestContext->DatabaseId,
            SessionId,
            QueryState->UserRequestContext->PoolId,
            QueryState->UserToken,
            QueryState->GetQuery(),
            QueryState->RequestEv->GetWmSessionUpdater()
        ), IEventHandle::FlagTrackDelivery, QueryState->QueryId, QueryState->AdmissionSpan.GetTraceId());

        QueryState->PoolHandlerActor = NWorkloadManager::MakeServiceId(SelfId().NodeId());
        Become(&TKqpSessionActor::ExecuteState);
    }

    void ForwardRequest(TEvKqp::TEvQueryRequest::TPtr& ev) {
        if (!WorkerId) {
            std::unique_ptr<IActor> workerActor(CreateKqpWorkerActor(SelfId(), SessionId, KqpSettings, Settings,
                FederatedQuerySetup, ModuleResolverState, Counters, Settings.QueryService, GUCSettings));
            WorkerId = RegisterWithSameMailbox(workerActor.release());
        }
        QueryState->RequestEv->DisablePgCompatibility = QueryState->GetDisablePgCompatibility();
        WorkerStatsMode = QueryState->GetStatsMode();
        TlsActivationContext->Send(new IEventHandle(*WorkerId, SelfId(), QueryState->RequestEv.release(), ev->Flags, ev->Cookie,
                    nullptr, QueryState->KqpSessionSpan.GetTraceId()));
        Become(&TKqpSessionActor::ExecuteState);
    }

    void ForwardResponse(TEvKqp::TEvQueryResponse::TPtr& ev) {
        QueryResponse = std::unique_ptr<TEvKqp::TEvQueryResponse>(ev->Release().Release());
        AddWorkerQueryResultAttributes(QueryState->KqpSessionSpan, QueryState->TraceDescription,
            QueryResponse->Record, QueryResponse->WorkerStats.get(),
            WorkerStatsMode >= Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL);
        Cleanup();
    }

    void ReplyTransactionNotFound(const TString& txId) {
        std::vector<TIssue> issues{YqlIssue(TPosition(), TIssuesIds::KIKIMR_TRANSACTION_NOT_FOUND,
            TStringBuilder() << "Transaction not found: " << txId)};
        ReplyQueryError(Ydb::StatusIds::NOT_FOUND, "", MessageFromIssues(issues));
    }

    void RollbackTx() {
        YQL_ENSURE(QueryState->HasTxControl(), "Can't perform ROLLBACK_TX: TxControl isn't set in TQueryRequest");
        const auto& txControl = QueryState->GetTxControl();
        QueryState->Commit = txControl.commit_tx();
        auto txId = TTxId::FromString(txControl.tx_id());
        if (auto ctx = Transactions.ReleaseTransaction(txId)) {
            ctx->Invalidate();
            Transactions.AddToBeAborted(std::move(ctx));
            ReplySuccess();
        } else {
            ReplyTransactionNotFound(txControl.tx_id());
        }
    }

    void CommitTx() {
        YQL_ENSURE(QueryState->HasTxControl());
        const auto& txControl = QueryState->GetTxControl();
        YQL_ENSURE(txControl.tx_selector_case() == Ydb::Table::TransactionControl::kTxId, "Can't commit transaction - "
            << " there is no TxId in Query's TxControl");

        QueryState->Commit = true;

        auto txId = TTxId::FromString(txControl.tx_id());
        auto txCtx = Transactions.Find(txId);
        YDB_LOG_DEBUG("QueryRequest",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"txControl", txControl.DebugString()},
            {"txCtx", (uintptr_t)txCtx.Get()},
            {"traceId", TraceId()});
        if (!txCtx) {
            ReplyTransactionNotFound(txControl.tx_id());
            return;
        }
        QueryState->TxCtx = std::move(txCtx);
        QueryState->QueryData = std::make_shared<TQueryData>(QueryState->TxCtx->TxAlloc);
        QueryState->TxId.SetValue(txId);
        SetQueryTraceTransactionId(QueryState->KqpSessionSpan, txId.GetHumanStr());
        if (!CheckTransactionLocks(/*tx*/ nullptr)) {
            return;
        }

        bool replied = ExecutePhyTx(/*tx*/ nullptr, /*commit*/ true);
        if (!replied) {
            Become(&TKqpSessionActor::ExecuteState);
        }
    }

    static bool IsQueryTypeSupported(NKikimrKqp::EQueryType type) {
        switch (type) {
            case NKikimrKqp::QUERY_TYPE_SQL_DML:
            case NKikimrKqp::QUERY_TYPE_PREPARED_DML:
            case NKikimrKqp::QUERY_TYPE_SQL_SCAN:
            case NKikimrKqp::QUERY_TYPE_AST_SCAN:
            case NKikimrKqp::QUERY_TYPE_AST_DML:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT:
                return true;

            // should not be compiled. TODO: forward to request executer
            // not supported yet
            case NKikimrKqp::QUERY_TYPE_SQL_DDL:
            case NKikimrKqp::QUERY_TYPE_SQL_SCRIPT:
            case NKikimrKqp::QUERY_TYPE_SQL_SCRIPT_STREAMING:
            case NKikimrKqp::QUERY_TYPE_UNDEFINED:
                return false;
        }
    }

    void ClientLost() {
        YDB_LOG_DEBUG("Got ClientLost event, send AbortExecution to executer",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"executerId", ExecuterId},
            {"traceId", TraceId()});

        if (ExecuterId) {
            auto abortEv = TEvKqp::TEvAbortExecution::Aborted("Client lost"); // any status code can be here

            Send(ExecuterId, abortEv.Release());
        } else {
            Cleanup();
        }
    }

    void HandleClientLost(NGRpcService::TEvClientLost::TPtr&) {
        ClientLost();
    }

    void Handle(TEvKqp::TEvQueryRequest::TPtr& ev) {
        if (AdministrativeTerminationReason) {
            ReplyProcessError(ev, Ydb::StatusIds::CANCELLED, AdministrativeTerminationReason);
            return;
        }
        if (CurrentStateFunc() != &TThis::ReadyState) {
            ReplyBusy(ev);
            return;
        }

        ui64 proxyRequestId = ev->Cookie;
        YQL_ENSURE(ev->Get()->GetSessionId() == SessionId,
                "Invalid session, expected: " << SessionId << ", got: " << ev->Get()->GetSessionId());

        NDataIntegrity::LogIntegrityTrails(ev, TlsActivationContext->AsActorContext());

        if (ev->Get()->HasYdbStatus() && ev->Get()->GetYdbStatus() != Ydb::StatusIds::SUCCESS) {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(ev->Get()->GetQueryIssues(), issues);
            TString errMsg = issues.ToString();
            auto status = ev->Get()->GetYdbStatus();

            YDB_LOG_NOTICE("Got invalid query request, reply with error",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"status", status},
                {"errorMsg", errMsg},
                {"traceId", TraceId()});
            ReplyProcessError(ev, status, errMsg);
            return;
        }

        if (ShutdownState && ShutdownState->SoftTimeoutReached()) {
            // we reached the soft timeout, so at this point we don't allow to accept new queries for session.
            YDB_LOG_NOTICE("System shutdown requested: soft timeout reached, no queries can be accepted",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            ReplyProcessError(ev, Ydb::StatusIds::BAD_SESSION, "Session is under shutdown");
            CleanupAndPassAway();
            return;
        }

        MakeNewQueryState(ev);
        TTimerGuard timer(this);
        YQL_ENSURE(QueryState->GetDatabase() == Settings.Database,
                "Wrong database, expected:" << Settings.Database << ", got: " << QueryState->GetDatabase());

        if (!ValidateMvccVersion()) {
            return;
        }

        auto action = QueryState->GetAction();

        LWTRACK(KqpSessionQueryRequest,
            QueryState->Orbit,
            QueryState->GetDatabase(),
            QueryState->GetType(),
            action,
            QueryState->GetQuery());

        YDB_LOG_DEBUG("Received request",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"proxyRequestId", proxyRequestId},
            {"prepared", QueryState->HasPreparedQuery()},
            {"hasTxControl", QueryState->HasTxControl()},
            {"action", action},
            {"type", QueryState->GetType()},
            {"text", QueryState->GetQuery()},
            {"rpcActor", QueryState->RequestActorId},
            {"database", QueryState->GetDatabase()},
            {"databaseId", QueryState->UserRequestContext->DatabaseId},
            {"poolId", QueryState->UserRequestContext->PoolId},
            {"traceId", TraceId()});

        switch (action) {
            case NKikimrKqp::QUERY_ACTION_EXPLAIN:
            case NKikimrKqp::QUERY_ACTION_EXECUTE:
            case NKikimrKqp::QUERY_ACTION_PREPARE:
            case NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED: {
                auto type = QueryState->GetType();
                YQL_ENSURE(type != NKikimrKqp::QUERY_TYPE_UNDEFINED, "query type is undefined");

                if (action == NKikimrKqp::QUERY_ACTION_PREPARE) {
                   if (QueryState->KeepSession && !Settings.LongSession) {
                        ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST)
                            << "Expected KeepSession=false for non-execute requests";
                   }
                }

                if (!IsQueryTypeSupported(type)) {
                    return ForwardRequest(ev);
                }
                break;
            }
            case NKikimrKqp::QUERY_ACTION_BEGIN_TX: {
                YQL_ENSURE(QueryState->HasTxControl(),
                    "Can't perform BEGIN_TX: TxControl isn't set in TQueryRequest");
                const auto& txControl = QueryState->GetTxControl();
                QueryState->Commit = txControl.commit_tx();
                BeginTx(txControl.begin_tx());
                QueryState->CommandTagName = "BEGIN";
                ReplySuccess();
                return;
            }
            case NKikimrKqp::QUERY_ACTION_ROLLBACK_TX: {
                QueryState->CommandTagName = "ROLLBACK";
                return RollbackTx();
            }
            case NKikimrKqp::QUERY_ACTION_COMMIT_TX:
                QueryState->CommandTagName = "COMMIT";
                return CommitTx();

            // not supported yet
            case NKikimrKqp::QUERY_ACTION_VALIDATE:
            case NKikimrKqp::QUERY_ACTION_PARSE:
                return ForwardRequest(ev);

            case NKikimrKqp::QUERY_ACTION_TOPIC:
                return AddOffsetsToTransaction();
        }

        if (QueryState->GetDisablePgCompatibility()) {
            try {
                TQueryData::ValidateNoPgParameters(QueryState->GetYdbParameters());
            } catch (const yexception& e) {
                ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << e.what();
            }
        }

        QueryState->UpdateTempTablesState(TempTablesState);

        QueryClassifier = TryCreateQueryClassifier();

        if (WmPreCompileClassify()) {
            return;
        }

        CompileQuery();
    }

    void NotifyWmClassification(const TString& poolId,
                                const NWorkloadManager::TResolver& resolver = NWorkloadManager::TResolver::Default()) {
        if (auto updater = QueryState->RequestEv->GetWmSessionUpdater()) {
            updater->SetPoolContext({poolId, resolver.ToSysViewString()});
        }
    }

    NWorkloadManager::IQueryClassifierPtr TryCreateQueryClassifier() const {
        const auto& request = *QueryState->RequestEv;
        if (request.IsInternalCall() || request.GetIsWarmupCompilation()) {
            return nullptr;
        }

        const auto& gateway = AppData()->WorkloadManagerGateway;
        if (!gateway) {
            return nullptr;
        }

        return gateway->TryCreateQueryClassifier(request.GetDatabaseId(), NWorkloadManager::TClassifyContext{
            .PoolId = request.GetPoolId(),
            .AppName = Settings.ApplicationName.GetOrElse(""),
            .UserToken = QueryState->UserToken,
        });
    }

    bool WmPreCompileClassify() {
        auto classifier = QueryClassifier;

        if (!classifier) {
            // A local internal query can inherit its parent's resolved pool and admission.
            if (QueryState->RequestEv->IsInternalCall() && QueryState->UserRequestContext->PoolConfig) {
                return false;
            }
            QueryState->UserRequestContext->PoolId = NResourcePool::DEFAULT_POOL_ID;
            return false;
        }

        bool sent = false;
        const auto result = classifier->PreCompileClassify(*QueryState->UserRequestContext);

        using TError = std::optional<std::pair<Ydb::StatusIds::StatusCode, TString>>;
        auto error = std::visit(
            TOverloaded{
                [this, &sent](const NWorkloadManager::TResolvedPoolId& s) -> TError {
                    YDB_LOG_DEBUG("PreCompile Classify resolved",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"poolId", s.PoolId},
                    {"skipAdmission", s.SkipAdmission},
                    {"traceId", TraceId()});

                    QueryState->UserRequestContext->PoolId = s.PoolId;
                    NotifyWmClassification(s.PoolId, s.Resolver);
                    if (s.SkipAdmission) {
                        QueryState->UserRequestContext->PoolConfig = s.PoolConfig;
                        return std::nullopt;
                    }
                    sent = true;
                    PassRequestToResourcePool();
                    return std::nullopt;
                },
                [this](const NWorkloadManager::TReject& r) -> TError {
                    YDB_LOG_NOTICE("PreCompile Classify rejected",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"traceId", TraceId()});
                    return std::make_pair(r.Code, r.Message);
                },
                [this](const NWorkloadManager::TBypass&) -> TError {
                    YDB_LOG_DEBUG("PreCompile Classify bypass, compiling",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"traceId", TraceId()});
                    QueryState->UserRequestContext->PoolId = NResourcePool::DEFAULT_POOL_ID;
                    NotifyWmClassification(NResourcePool::DEFAULT_POOL_ID);
                    return std::nullopt;
                },
                [this](const NWorkloadManager::IQueryClassifier::TPendingCompilation&) -> TError {
                    YDB_LOG_DEBUG("PreCompile Classify pending, compiling",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"traceId", TraceId()});
                    return std::nullopt;
                },
            }, result);

        if (error) {
            ReplyQueryError(error->first, error->second);
            return true;
        }

        return sent;
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev) {
        if (ev->Get()->SourceType == NWorkloadManager::TWorkloadManagerEvents::EvPlaceRequestIntoPool) {
            if (!AcceptWmAdmissionReply(ev->Cookie, "TEvUndelivered")) {
                return;
            }
            YDB_LOG_WARN("Failed to deliver request to workload service, bypassing WLM",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            EndQueryTraceSpan(QueryState->AdmissionSpan, Ydb::StatusIds::UNAVAILABLE);
            ContinueAfterWmAdmission();
            return;
        }

        if (ev->Get()->SourceType == NGRpcService::TEvSubscribeGrpcCancel::EventType) {
            // The remote gRPC request actor we subscribed to for client-cancel
            // notification is already gone: it raced ahead and died on its own
            // client-lost before our cross-node subscription arrived. Treat it as
            // client lost and tear down now, instead of hanging until the query
            // deadline. See SubscribeRemoteCancel (FlagTrackDelivery).
            YDB_LOG_DEBUG("Grpc cancel subscription undelivered, treat as client lost",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            ClientLost();
            return;
        }
    }

    // Replies are addressed to the session, not to the query, so a duplicated
    // or late one would otherwise re-enter the pipeline of a query that is
    // running now. The reply carries the QueryId of the query that issued
    // the admission request; a reply is valid only if it matches the current
    // query and has not already been accepted for it.
    bool AcceptWmAdmissionReply(ui64 queryId, TStringBuf eventName) {
        if (!QueryState || queryId != QueryState->QueryId || queryId <= LastAcceptedWmAdmissionQueryId) {
            YDB_LOG_WARN("Ignoring stale workload manager reply",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"event", eventName},
                {"queryId", queryId},
                {"traceId", TraceId()});
            return false;
        }
        LastAcceptedWmAdmissionQueryId = queryId;
        return true;
    }

    void Handle(NWorkloadManager::TEvContinueRequest::TPtr& ev) {
        if (!AcceptWmAdmissionReply(ev->Get()->QueryId, "TEvContinueRequest")) {
            return;
        }
        QueryState->ContinueTime = TInstant::Now();
        EndQueryTraceSpan(QueryState->AdmissionSpan, ev->Get()->Status);

        using EAdmissionResult = NWorkloadManager::TEvContinueRequest::EAdmissionResult;
        const auto admissionResult = ev->Get()->GetAdmissionResult();
        if (admissionResult == EAdmissionResult::ContinueWithoutPool) {
            YDB_LOG_TRACE("Failed to place request in resource pool, feature flag is disabled",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            QueryState->UserRequestContext->PoolId.clear();
            ContinueAfterWmAdmission();
            return;
        }

        const TString& poolId = ev->Get()->PoolId;
        if (admissionResult == EAdmissionResult::Reject) {
            google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage> issues;
            NYql::IssuesToMessage(std::move(ev->Get()->Issues), &issues);
            const auto status = ev->Get()->Status;
            TString message;
            if (issues.empty() || (status != Ydb::StatusIds::NOT_FOUND && status != Ydb::StatusIds::UNAUTHORIZED)) {
                message = "Query failed during resource pool admission";
                if (poolId) {
                    message += " for \"" + poolId + "\"";
                }
            }
            ReplyQueryError(status, message, std::move(issues));
            return;
        }

        if (ev->Get()->IsDiskFull()) {
            YDB_LOG_WARN("Database disks are without free space",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"poolId", poolId},
                {"traceId", TraceId()});
            FillQueryIssues(ev->Get()->Issues);
        }

        YDB_LOG_DEBUG("Continue request",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"poolId", poolId},
            {"traceId", TraceId()});

        QueryState->PoolHandlerActor = ev->Sender;
        QueryState->UserRequestContext->PoolId = poolId;
        QueryState->UserRequestContext->PoolConfig = ev->Get()->PoolConfig;

        ContinueAfterWmAdmission();
    }

    // Precondition: QueryClassifier is set. Reached only as a continuation after
    // PassRequestToResourcePool(), which requires a classifier — null here is a
    // caller-side invariant violation, not a runtime edge case to handle.
    void ContinueAfterWmAdmission() {
        Y_VALIDATE(QueryClassifier, "ContinueAfterWmAdmission called without QueryClassifier");

        auto classifier = QueryClassifier;
        auto state = classifier->GetState();

        if (state == NWorkloadManager::IQueryClassifier::EState::PreCompileDone) {
            YDB_LOG_DEBUG("Pre-compile admission completed, compiling",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            CompileQuery();
        } else if (state == NWorkloadManager::IQueryClassifier::EState::PostCompileDone) {
            YDB_LOG_DEBUG("Post-compile admission completed, executing",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            OnSuccessCompileRequest();
        } else {
            Y_VALIDATE(false, TStringBuilder()
                << "QueryClassifier with invalid state after admission: "
                << static_cast<int>(state));
        }
    }

    bool AreAllTheTopicsAndPartitionsKnown() const {
        if (QueryState->HasTopicOperations()) {
            const NKikimrKqp::TTopicOperationsRequest& operations = QueryState->GetTopicOperationsFromRequest();

            if (operations.HasTabletId()) {
                for (const auto& topic : operations.GetTopics()) {
                    auto path = CanonizePath(NPersQueue::GetFullTopicPath(QueryState->GetDatabase(), topic.path()));
                    for (const auto& partition : topic.partitions()) {
                        QueryState->TxCtx->TopicOperations.SetTabletId(path, partition.partition_id(), operations.GetTabletId());
                    }
                }
                return true;
            }

            for (const auto& topic : operations.GetTopics()) {
                auto path = CanonizePath(NPersQueue::GetFullTopicPath(QueryState->GetDatabase(), topic.path()));

                for (const auto& partition : topic.partitions()) {
                    if (!QueryState->TxCtx->TopicOperations.HasThisPartitionAlreadyBeenAdded(path, partition.partition_id())) {
                        return false;
                    }
                }
            }
        }

        if (QueryState->HasKafkaApiOperations()) {
            const NKikimrKqp::TKafkaApiOperationsRequest& operations = QueryState->GetKafkaApiOperationsFromRequest();
            for (const auto& topicAndPartition : operations.GetPartitionsInTxn()) {
                auto path = CanonizePath(NPersQueue::GetFullTopicPath(QueryState->GetDatabase(), topicAndPartition.GetTopicPath()));

                if (!QueryState->TxCtx->TopicOperations.HasThisPartitionAlreadyBeenAdded(path, topicAndPartition.GetPartitionId())) {
                    return false;
                }
            }

            for (const auto& offsetInRequest : operations.GetOffsetsInTxn()) {
                auto path = CanonizePath(NPersQueue::GetFullTopicPath(QueryState->GetDatabase(), offsetInRequest.GetTopicPath()));

                if (!QueryState->TxCtx->TopicOperations.HasThisPartitionAlreadyBeenAdded(path, offsetInRequest.GetPartitionId())) {
                    return false;
                }
            }
        }

        return true;
    }

    void AddOffsetsToTransaction() {
        YQL_ENSURE(QueryState);
        if (!PrepareQueryTransaction()) {
            return;
        }

        if (QueryState->HasDeferredPublication()) {
            QueryState->FillDeferredPublicationOperations();
        } else {
            QueryState->FillTopicOperations();
        }

        if (!AreAllTheTopicsAndPartitionsKnown()) {
            auto navigate = QueryState->BuildSchemeCacheNavigate();
            Become(&TKqpSessionActor::ExecuteState);
            Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(TAutoPtr(navigate.release())),
                0, 0, QueryState->KqpSessionSpan.GetTraceId());
            return;
        }

        TString message;
        if (!QueryState->TryMergeTopicOffsets(QueryState->TopicOperations, message)) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << message;
        }

        if (HasTopicWriteOperations() && !HasTopicApiWriteOperations() && !HasKafkaApiWriteOperations()
            && !HasDeferredPublicationOperations()) {
            Become(&TKqpSessionActor::ExecuteState);
            Send(MakeTxProxyID(), NActors::NewEvent<TEvTxUserProxy::TEvAllocateTxId>(), 0, QueryState->QueryId);
            return;
        }

        ReplySuccess();
    }

    EWarmupAttributionMode QuickPathWarmupAttribution() const {
        return QueryState->IsWarmupCompilation_
            ? EWarmupAttributionMode::Warmup
            : EWarmupAttributionMode::Client;
    }

    void CompileQuery() {
        YQL_ENSURE(QueryState);
        QueryState->CompilationRunning = true;

        Become(&TKqpSessionActor::ExecuteState);

        auto txCtx = GetTxContextForCompilation();

        auto query = BuildQueryId(txCtx);

        // quick path
        if (QueryState->TryGetFromCache(*QueryCache, query, Counters, SelfId(), QuickPathWarmupAttribution()) && !QueryState->CompileResult->NeedToSplit) {
            LWTRACK(KqpSessionQueryCompiled, QueryState->Orbit, TStringBuilder() << QueryState->CompileResult->Status);

            if (CountPlanUsageInSession) {
                QueryState->CompileResult->IncUsage();
            }
            // even if we have successfully compilation result, it doesn't mean anything
            // in terms of current schema version of the table if response of compilation is from the cache.
            // because of that, we are forcing to run schema version check
            if (QueryState->NeedCheckTableVersions()) {
                auto ev = QueryState->BuildNavigateKeySet();
                Send(MakeSchemeCacheID(), ev.release(), 0, 0, QueryState->KqpSessionSpan.GetTraceId());
                return;
            }

            OnSuccessCompileRequest();
            return;
        }

        // TODO: in some cases we could reply right here (e.g. there is uid and query is missing), but
        // for extra sanity we make extra hop to the compile service, which might handle the issue better

        auto ev = QueryState->BuildCompileRequest(CompilationCookie, GUCSettings, std::move(query), txCtx);
        YDB_LOG_DEBUG("Sending CompileQuery request",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"traceId", TraceId()});

        Send(MakeKqpCompileServiceID(SelfId().NodeId()), ev.release(), 0, QueryState->QueryId,
            QueryState->KqpSessionSpan.GetTraceId());
    }

    void CompileSplittedQuery() {
        YQL_ENSURE(QueryState);
        auto txCtx = GetTxContextForCompilation();
        auto ev = QueryState->BuildCompileSplittedRequest(CompilationCookie, GUCSettings, GetEncodedGUCSettings(), txCtx);
        YDB_LOG_DEBUG("Sending CompileSplittedQuery request",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"traceId", TraceId()});

        Send(MakeKqpCompileServiceID(SelfId().NodeId()), ev.release(), 0, QueryState->QueryId,
            QueryState->KqpSessionSpan.GetTraceId());
        Become(&TKqpSessionActor::ExecuteState);
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto* response = ev->Get();
        YQL_ENSURE(response->Request);
        YQL_ENSURE(QueryState);
        // outdated response from scheme cache.
        // ignoring that.
        if (response->Request->Cookie < QueryId)
            return;

        if (QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_TOPIC) {
            ProcessTopicOps(ev);
            return;
        }

        // table versions are not the same. need the query recompilation.
        if (!QueryState->EnsureTableVersions(*response)) {
            if (QueryState->QueryPhysicalGraph) {
                // Query recompilation is not allowed with restore physical graph request
                ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED, "Restore query state failed, table versions are not the same");
                return;
            }

            if (QueryState->PreparedQuery->HasUnsafeTruncate()) {
                // Recompiling under the old UID could let a prepared truncate wipe a replacement
                // table. Retire that UID and perform a fresh lookup by text or prepared ID.
                QueryCache->EraseIfCurrent(QueryState->CompileResult->Uid, QueryState->PublishedEntry);
                QueryState->TableVersions.clear();
                CompileQuery();
                return;
            }

            auto txCtx = GetTxContextForCompilation();
            auto ev = QueryState->BuildReCompileRequest(CompilationCookie, GUCSettings, BuildQueryId(txCtx), txCtx);
            Send(MakeKqpCompileServiceID(SelfId().NodeId()), ev.release(), 0, QueryState->QueryId,
                QueryState->KqpSessionSpan.GetTraceId());
            return;
        }

        SetMinHnswFollowerSnapshotStep(*response->Request);
        OnSuccessCompileRequest();
    }

    void Handle(TEvKqp::TEvCompileResponse::TPtr& ev) {
        // outdated event from previous query.
        // ignoring that.
        if (ev->Cookie < QueryId) {
            return;
        }

        YQL_ENSURE(QueryState);
        TTimerGuard timer(this);

        // saving compile response and checking that compilation status
        // is success.
        if (!QueryState->SaveAndCheckCompileResult(ev->Get())) {
            LWTRACK(KqpSessionQueryCompiled, QueryState->Orbit, TStringBuilder() << QueryState->CompileResult->Status);

            if (QueryState->CompileResult->NeedToSplit) {
                if (!QueryState->HasTxControl()) {
                    YQL_ENSURE(QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_EXECUTE || QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_EXPLAIN);
                    auto ev = QueryState->BuildSplitRequest(CompilationCookie, GUCSettings, GetEncodedGUCSettings());
                    Send(MakeKqpCompileServiceID(SelfId().NodeId()), ev.release(), 0, QueryState->QueryId,
                        QueryState->KqpSessionSpan.GetTraceId());
                } else {
                    NYql::TIssues issues;
                    ReplyQueryError(
                        ::Ydb::StatusIds::StatusCode::StatusIds_StatusCode_BAD_REQUEST,
                        "CTAS statement can be executed only in NoTx mode.",
                        MessageFromIssues(issues));
                }
            } else {
                ReplyQueryCompileError();
            }
            return;
        }

        if (CountPlanUsageInSession) {
            QueryState->CompileResult->IncUsage();
        }
        LWTRACK(KqpSessionQueryCompiled, QueryState->Orbit, TStringBuilder() << QueryState->CompileResult->Status);
        if (ev->Get()->CheckTableVersions || QueryState->NeedCheckTableVersions()
                || GetHnswFollowerSnapshotSearch()) {
            auto ev = QueryState->BuildNavigateKeySet();
            Send(MakeSchemeCacheID(), ev.release(), 0, 0, QueryState->KqpSessionSpan.GetTraceId());
            return;
        }

        OnSuccessCompileRequest();
    }

    void Handle(TEvKqp::TEvSplitResponse::TPtr& ev) {
        // outdated event from previous query.
        // ignoring that.
        if (ev->Cookie < QueryId) {
            return;
        }

        YQL_ENSURE(QueryState);
        TTimerGuard timer(this);
        if (!QueryState->SaveAndCheckSplitResult(ev->Get())) {
            ReplySplitError(ev->Get());
            return;
        }
        OnSuccessSplitRequest();
    }

    void OnSuccessSplitRequest() {
        YQL_ENSURE(ExecuteNextStatementPart());
    }

    bool ExecuteNextStatementPart() {
        if (QueryState->PrepareNextStatementPart()) {
            CompileSplittedQuery();
            return true;
        }
        return false;
    }

    bool WmPostCompileClassify() {
        auto classifier = QueryClassifier;

        if (!classifier || classifier->GetState() != NWorkloadManager::IQueryClassifier::EState::WaitCompile) {
            return false;
        }

        bool sent = false;
        const auto result = classifier->PostCompileClassify(*QueryState->PreparedQuery, *QueryState->UserRequestContext);

        using TError = std::optional<std::pair<Ydb::StatusIds::StatusCode, TString>>;
        auto error = std::visit(
            TOverloaded{ [this, &sent](const NWorkloadManager::TResolvedPoolId& r) -> TError {
                            YDB_LOG_DEBUG("PostCompile Classify resolved",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"poolId", r.PoolId},
                    {"skipAdmission", r.SkipAdmission},
                    {"traceId", TraceId()});
                            QueryState->UserRequestContext->PoolId = r.PoolId;
                            NotifyWmClassification(r.PoolId, r.Resolver);
                            if (r.SkipAdmission) {
                                QueryState->UserRequestContext->PoolConfig = r.PoolConfig;
                                return std::nullopt;
                            }
                            sent = true;
                            PassRequestToResourcePool();
                            return std::nullopt;
                        },
                [this](const NWorkloadManager::TBypass&) -> TError {
                    YDB_LOG_DEBUG("PostCompile Classify bypass",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"traceId", TraceId()});
                    NotifyWmClassification(NResourcePool::DEFAULT_POOL_ID);
                    return std::nullopt;
                },
                [this](const NWorkloadManager::TReject& r) -> TError {
                    YDB_LOG_NOTICE("PostCompile Classify rejected",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"traceId", TraceId()});
                    return std::make_pair(r.Code, r.Message);
                } }, result);

        if (error) {
            ReplyQueryError(error->first, error->second);
            return true;
        }

        return sent;
    }

    void OnSuccessCompileRequest() {
        if (WmPostCompileClassify()) {
            co_return;
        }

        if (QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_EXPLAIN) {
            TVector<IKqpGateway::TPhysicalTxData> txs;
            std::map<TString, TString> secureParams;
            bool isValidParams = true;
            auto txAlloc = std::make_shared<TTxAllocatorState>(AppData()->FunctionRegistry, AppData()->TimeProvider, AppData()->RandomProvider);
            const auto& parameters = QueryState->GetYdbParameters();
            QueryState->QueryData = std::make_shared<TQueryData>(txAlloc);
            QueryState->QueryData->ParseParameters(parameters);

            for (const auto& tx : QueryState->PreparedQuery->GetTransactions()) {
                for (const auto& secretName : tx->GetSecretNames()) {
                    secureParams.emplace(secretName, "");
                }

                // Unsafe truncate is executed outside the tasks graph.
                if (tx->HasUnsafeTruncate()) {
                    continue;
                }

                txs.emplace_back(tx, QueryState->QueryData);
                try {
                    QueryState->QueryData->PrepareParameters(tx, QueryState->PreparedQuery, txAlloc->TypeEnv);
                } catch (const yexception& ex) {
                    // TODO: throw exception instead of silent ignore?
                    // ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << ex.what();
                    isValidParams = false;
                }
            }

            if (!txs.empty() && txs.front().Body->GetType() != NKqpProto::TKqpPhyTx::TYPE_SCHEME && isValidParams) {
                auto tasksGraph = TKqpTasksGraph(
                    Settings.Database, txs, txAlloc,
                    Settings.TableService.GetResourceManager(),
                    Settings.TableService.GetAggregationConfig(),
                    RequestCounters, {}, nullptr,
                    QueryState->PreparedQuery->GetUseKqpTasksGraphV2());
                tasksGraph.GetMeta().AllowOlapDataQuery = Settings.TableService.GetAllowOlapDataQuery();
                tasksGraph.GetMeta().UserRequestContext = QueryState ? QueryState->UserRequestContext : MakeIntrusive<TUserRequestContext>("", Settings.Database, SessionId);
                tasksGraph.GetMeta().SecureParams = std::move(secureParams);

                // Resolve tables
                {
                    auto* kqpTableResolver = CreateKqpTableResolver(SelfId(), 0, QueryState->UserToken, tasksGraph, true,
                        QueryState->KqpSessionSpan.GetTraceId());
                    RegisterWithSameMailbox(kqpTableResolver);
                    auto resolveEv = co_await ActorWaitForEvent<TEvKqpExecuter::TEvTableResolveStatus>(0);
                    if (resolveEv->Get()->Status != Ydb::StatusIds::SUCCESS) {
                        ReplyResolveError(*resolveEv->Get());
                        co_return;
                    }
                }

                // Resolve shards
                {
                    TSet<ui64> shardIds;
                    for (const auto& [stageId, stageInfo] : tasksGraph.GetStagesInfo()) {
                        if (stageInfo.Meta.ShardKey) {
                            for (const auto& partition : stageInfo.Meta.ShardKey->GetPartitions()) {
                                shardIds.insert(partition.ShardId);
                            }
                        }
                    }

                    if (!shardIds.empty()) {
                        // TODO: initialize tasksGraph.GetMeta().UseFollowers ?
                        auto kqpShardsResolver = CreateKqpShardsResolver(SelfId(), 0, false, std::move(shardIds));
                        RegisterWithSameMailbox(kqpShardsResolver);
                        auto resolveEv = co_await ActorWaitForEvent<NShardResolver::TEvShardsResolveStatus>(0);
                        if (resolveEv->Get()->Status != Ydb::StatusIds::SUCCESS) {
                            ReplyResolveError(*resolveEv->Get());
                            co_return;
                        }

                        tasksGraph.ResolveShards(std::move(resolveEv->Get()->ShardsToNodes));
                    }
                }

                bool needResourcesSnapshot = tasksGraph.GetMeta().IsScan;
                if (!tasksGraph.GetMeta().IsScan) {
                    for (const auto& transaction : txs) {
                        for (const auto& stage : transaction.Body->GetStages()) {
                            if (stage.SourcesSize() > 0 && stage.GetSources(0).GetTypeCase() == NKqpProto::TKqpSource::kExternalSource) {
                                needResourcesSnapshot = true;
                            }
                        }
                    }
                    // TODO: better set `needResourcesSnapshot`
                }

                // Get resources snapshot
                TVector<NKikimrKqp::TKqpNodeResources> resourcesSnapshot;
                if (needResourcesSnapshot) {
                    resourcesSnapshot = GetKqpResourceManager()->GetClusterResources();
                }

                try {
                    tasksGraph.BuildAllTasks({}, resourcesSnapshot, nullptr);
                    // TODO: fill tasks count into result
                    // Cerr << tasksGraph.DumpToString();
                } catch (const std::exception&) {
                    // TODO: send warning to user that we failed to estimate number of tasks.
                }
            }

            co_return ReplyPrepareResult();
        }

        if (QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_PREPARE) {
            co_return ReplyPrepareResult();
        }

        if (QueryState->GetDatabase().empty() && AnyOf(
                QueryState->PreparedQuery->GetPhysicalQuery().GetTransactions(),
                [](const auto& tx) { return HasHnswVectorSearch(tx); })) {
            ReplyQueryError(Ydb::StatusIds::BAD_REQUEST, "Database is required for HNSW search");
            co_return;
        }

        if (!PrepareQueryContext()) {
            co_return;
        }

        Become(&TKqpSessionActor::ExecuteState);

        QueryState->TxCtx->OnBeginQuery(QueryState->GetQuerySpanId(), QueryState->ExtractQueryText());

        if (!CheckScriptExecutionState()) {
            co_return;
        }

        // Publication acquires its own checkpoint, including for scan queries.
        if (auto tx = QueryState->PreparedQuery->GetPhyTxOrEmpty(0); tx && tx->GetSchemeOperation().HasPublishChecksum()) {
            if ((QueryState->HasTxControl() && (!QueryState->Commit || QueryState->GetTxControl().has_tx_id())) ||
                QueryState->SplittedExprs.size() > 1 || QueryState->PreparedQuery->GetPhysicalQuery().TransactionsSize() != 1) {
                ReplyQueryError(Ydb::StatusIds::BAD_REQUEST, "Checksum publication requires a standalone statement");
                co_return;
            }
            if (QueryState->TxCtx->Readonly) {
                ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED, "Checksum publication cannot be executed in a read-only transaction");
                co_return;
            }
            // The proxy delivers CancelAfter via TEvAbortExecution. Only an operation timeout should expire the scan.
            ExecuterId = RegisterWithSameMailbox(CreateKqpPublishChecksumExecuter(tx, SelfId(), Settings.Database, QueryState->UserToken,
                QueryState->QueryDeadlines.TimeoutAt, QueryState->QueryData->GetAllocState(),
                QueryState->IsStreamResult(), QueryState->GetFormatsSettings(), *QueryState->UserRequestContext, QueryState->GetStatsMode()));
            ++QueryState->CurrentTx;
            QueryState->Commited = QueryState->Commit;
            co_return;
        }

        if (QueryState->NeedPersistentSnapshot()) {
            AcquirePersistentSnapshot();
            co_return;
        }
        if (NeedsHnswQuerySnapshot()) {
            QueryState->ResetSnapshotOnCleanup = true;
            AcquireMvccSnapshot(SelectHnswFollowerSnapshot());
            co_return;
        }
        if (QueryState->NeedSnapshot(*Config)) {
            AcquireMvccSnapshot();
            co_return;
        }

        // Can reply inside (in case of deferred-only transactions) and become ReadyState
        ExecuteOrDefer();
    }

    void AcquirePersistentSnapshot() {
        YDB_LOG_ENSURE(QueryState->UserRequestContext);
        YDB_LOG_ENSURE(!QueryState->UserRequestContext->IsStreamingQuery);
        QueryState->AcquireSnapshotSpan = MakeQueryPhaseTraceSpan(TWilsonKqp::SessionAcquireSnapshot,
            QueryState->KqpSessionSpan.GetTraceId(), {
                .Name = "Acquire persistent snapshot",
                .Phase = "Snapshot",
                .ActorType = "TKqpSessionActor",
                .PeerActorType = "TSnapshotManagerActor",
            });
        auto timeout = QueryState->QueryDeadlines.TimeoutAt - TAppData::TimeProvider->Now();

        auto* snapMgr = CreateKqpSnapshotManager(Settings.Database, timeout);
        auto snapMgrActorId = RegisterWithSameMailbox(snapMgr);

        auto tables = BuildSnapshotTables(*QueryState->PreparedQuery, *QueryState->QueryData);
        YDB_LOG_DEBUG("Acquire persistent snapshot",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"tables", tables.size()},
            {"boundedTables", CountBoundedTables(tables)},
            {"traceId", TraceId()});
        if (QueryState->AcquireSnapshotSpan) {
            QueryState->AcquireSnapshotSpan
                .Attribute("tables", static_cast<i64>(tables.size()))
                .Attribute("bounded_tables", static_cast<i64>(CountBoundedTables(tables)));
        }
        Send(snapMgrActorId, NActors::NewEvent<TEvKqpSnapshot::TEvCreateSnapshotRequest>(
            std::move(tables), QueryId, std::move(QueryState->Orbit)), 0, 0, QueryState->AcquireSnapshotSpan.GetTraceId());

        QueryState->TxCtx->SnapshotHandle.ManagingActor = snapMgrActorId;
    }

    void DiscardPersistentSnapshot(const IKqpGateway::TKqpSnapshotHandle& handle) {
        if (handle.ManagingActor) { // persistent snapshot was acquired
            Send(handle.ManagingActor, NActors::NewEvent<TEvKqpSnapshot::TEvDiscardSnapshot>());
        }
    }

    bool NeedsHnswQuerySnapshot() const {
        const auto& txCtx = *QueryState->TxCtx;
        const auto& transactions = QueryState->PreparedQuery->GetPhysicalQuery().GetTransactions();
        if (txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_READ_STALE
                || transactions.size() < 2 || !AppData()->FeatureFlags.GetEnableHnswIndex() || txCtx.GetSnapshot().IsValid()
                || QueryState->UserRequestContext->IsStreamingQuery) {
            return false;
        }

        // A snapshot selected by a vector reader applies only to its physical
        // transaction. Share a query snapshot with table reads in other phases.
        bool hasHnswSearch = false;
        bool hasTableRead = false;
        for (const auto& tx : transactions) {
            const bool readsHnsw = HasHnswVectorSearch(tx, /* allowPrefix */ false);
            const bool readsTable = readsHnsw || AnyOf(tx.GetTables(), [](const auto& table) {
                return table.GetKind() == NKqpProto::TABLE_KIND_DS || table.GetKind() == NKqpProto::TABLE_KIND_OLAP;
            });
            if ((hasTableRead && readsHnsw) || (hasHnswSearch && readsTable)) {
                return true;
            }
            hasHnswSearch |= readsHnsw;
            hasTableRead |= readsTable;
        }
        return false;
    }

    const NKqpProto::TKqpPhyCnVectorSearch* GetHnswFollowerSnapshotSearch() const {
        const auto& flags = AppData()->FeatureFlags;
        if (!flags.GetEnableHnswIndex() || !flags.GetEnableSnapshotsLocking()
                || !QueryState->HasTxControl() || QueryState->UserRequestContext->IsStreamingQuery
                || QueryState->GetDatabase().empty()) {
            return nullptr;
        }
        const auto& control = QueryState->GetTxControl();
        if (!control.begin_tx().has_stale_read_only() && !control.has_tx_id()) {
            return nullptr;
        }
        return FindHnswSearchWithPrecomputedTarget(QueryState->PreparedQuery->GetPhysicalQuery());
    }

    void SetMinHnswFollowerSnapshotStep(const TSchemeCacheNavigate& navigate) {
        QueryState->MinHnswFollowerSnapshotStep.reset();
        const auto* search = GetHnswFollowerSnapshotSearch();
        if (!search) {
            return;
        }

        const auto& posting = search->GetPostingTable();
        const TPathId postingId(posting.GetOwnerId(), posting.GetTableId());
        bool hasPostingReplicas = false;
        ui64 minStep = 0;
        for (const auto& entry : navigate.ResultSet) {
            if (entry.Status != TSchemeCacheNavigate::EStatus::Ok || entry.Kind != TSchemeCacheNavigate::KindTable) {
                return;
            }
            if (entry.TableId.PathId == postingId) {
                hasPostingReplicas = entry.HasReadReplicas;
            }
            minStep = Max(minStep, entry.CreateStep);
        }
        if (hasPostingReplicas) {
            QueryState->MinHnswFollowerSnapshotStep = minStep;
        }
    }

    TMaybe<TRowVersion> SelectHnswFollowerSnapshot() const {
        if (const auto minStep = QueryState->MinHnswFollowerSnapshotStep) {
            // Choose one repeatable version for both the target lookup and the search.
            const ui64 step = (AppData()->TimeProvider->Now() - HnswFollowerSnapshotLag).MilliSeconds();
            if (step && step >= *minStep) {
                return TRowVersion(step, Max<ui64>());
            }
        }
        return {};
    }

    void AcquireMvccSnapshot(TMaybe<TRowVersion> requestedSnapshot = {}) {
        QueryState->AcquireSnapshotSpan = MakeQueryPhaseTraceSpan(TWilsonKqp::SessionAcquireSnapshot,
            QueryState->KqpSessionSpan.GetTraceId(), {
                .Name = "Acquire snapshot",
                .Phase = "Snapshot",
                .ActorType = "TKqpSessionActor",
                .PeerActorType = "TSnapshotManagerActor",
            });
        YDB_LOG_DEBUG("Acquire mvcc snapshot",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"traceId", TraceId()});
        auto timeout = QueryState->QueryDeadlines.TimeoutAt - TAppData::TimeProvider->Now();

        auto* snapMgr = CreateKqpSnapshotManager(Settings.Database, timeout);
        auto snapMgrActorId = RegisterWithSameMailbox(snapMgr);

        auto ev = NActors::MakeEventUnique<TEvKqpSnapshot::TEvCreateSnapshotRequest>(QueryState->GetTableIdsForSnapshot(), QueryId, std::move(QueryState->Orbit));
        ev->SessionId = SessionId;
        ev->RequestedSnapshot = requestedSnapshot;
        Send(snapMgrActorId, ev.release(), 0, 0, QueryState->AcquireSnapshotSpan.GetTraceId());
    }

    Ydb::StatusIds::StatusCode StatusForSnapshotError(NKikimrIssues::TStatusIds::EStatusCode status) {
        switch (status) {
            case NKikimrIssues::TStatusIds::SCHEME_ERROR:
                return Ydb::StatusIds::SCHEME_ERROR;
            case NKikimrIssues::TStatusIds::TIMEOUT:
                return Ydb::StatusIds::TIMEOUT;
            case NKikimrIssues::TStatusIds::OVERLOADED:
                return Ydb::StatusIds::OVERLOADED;
            default:
                // snapshot is acquired before transactions execution, so we can return UNAVAILABLE here
                return Ydb::StatusIds::UNAVAILABLE;
        }
    }

    void Handle(TEvKqpSnapshot::TEvCreateSnapshotResponse::TPtr& ev) {
        if (ev->Cookie < QueryId || CurrentStateFunc() != &TThis::ExecuteState) {
            return;
        }

        TTimerGuard timer(this);

        auto *response = ev->Get();

        if (QueryState) {
            QueryState->Orbit = std::move(response->Orbit);
        }

        YDB_LOG_TRACE("Read snapshot result",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"status", StatusForSnapshotError(response->Status)},
            {"step", response->Snapshot.Step},
            {"txId", response->Snapshot.TxId},
            {"traceId", TraceId()});
        if (response->Status != NKikimrIssues::TStatusIds::SUCCESS) {
            auto& issues = response->Issues;
            EndQueryTraceSpan(QueryState->AcquireSnapshotSpan, StatusForSnapshotError(response->Status));
            ReplyQueryError(StatusForSnapshotError(response->Status), "", MessageFromIssues(issues));
            return;
        }
        EndQueryTraceSpan(QueryState->AcquireSnapshotSpan, Ydb::StatusIds::SUCCESS);

        auto& snapshotHandle = QueryState->TxCtx->SnapshotHandle;
        snapshotHandle.Snapshot = response->Snapshot;
        snapshotHandle.Handle = std::move(response->SnapshotHandle);

        YDB_LOG_ENSURE(QueryState->UserRequestContext);
        if (QueryState->UserRequestContext->IsStreamingQuery) {
            // Streaming queries are long-running: the snapshot must not be pinned for
            // their whole lifetime. Reads at the acquired step stay valid via the
            // datashard KeepSnapshotTimeout grace window and are executed right away;
            // per-event lookups use inconsistent reads instead of a stale snapshot.
            snapshotHandle.Handle = NKqp::TSnapshotHandle();
        }

        // Can reply inside (in case of deferred-only transactions) and become ReadyState
        ExecuteOrDefer();
    }

    void BeginTx(const Ydb::Table::TransactionSettings& settings) {
        QueryState->TxId.SetValue(UlidGen.Next());
        SetQueryTraceTransactionId(QueryState->KqpSessionSpan, QueryState->TxId.GetValue().GetHumanStr());
        QueryState->TxCtx = MakeIntrusive<TKqpTransactionContext>(false, AppData()->FunctionRegistry,
            AppData()->TimeProvider, AppData()->RandomProvider);

        auto& alloc = QueryState->TxCtx->TxAlloc;
        ui64 mkqlInitialLimit = Settings.MkqlInitialMemoryLimit;

        const auto& queryLimitsProto = Settings.TableService.GetQueryLimits();
        const auto& phaseLimitsProto = queryLimitsProto.GetPhaseLimits();
        ui64 mkqlMaxLimit = phaseLimitsProto.GetComputeNodeMemoryLimitBytes();
        mkqlMaxLimit = mkqlMaxLimit ? mkqlMaxLimit : ui64(Settings.MkqlMaxMemoryLimit);

        alloc->Alloc->SetLimit(mkqlInitialLimit);
        alloc->Alloc->Ref().SetIncreaseMemoryLimitCallback([this, &alloc, mkqlMaxLimit](ui64 currentLimit, ui64 required) {
            if (required < mkqlMaxLimit) {
                YDB_LOG_DEBUG("Increase memory limit",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"currentLimit", currentLimit},
                    {"required", required},
                    {"traceId", TraceId()});
                alloc->Alloc->SetLimit(required);
            }
        });

        QueryState->QueryData = std::make_shared<TQueryData>(QueryState->TxCtx->TxAlloc);

        if (settings.tx_mode_case() == Ydb::Table::TransactionSettings::kOnlineReadOnly) {
            if (settings.online_read_only().allow_inconsistent_reads()) {
                Counters->ReportOnlineROWithInconsistentReads(Settings.DbCounters);
            } else {
                Counters->ReportOnlineRO(Settings.DbCounters);
            }
        } else if (settings.tx_mode_case() == Ydb::Table::TransactionSettings::kSnapshotReadWrite) {
            Counters->ReportSnapshotRW(Settings.DbCounters);
        }

        QueryState->TxCtx->SetIsolationLevel(settings);
        QueryState->TxCtx->TxManager->SetIsolationLevel(*QueryState->TxCtx->EffectiveIsolationLevel);
        QueryState->TxCtx->OnBeginQuery(QueryState->GetQuerySpanId(), QueryState->ExtractQueryText());

        if (QueryState->TxCtx->EffectiveIsolationLevel == NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW
                && !Settings.TableService.GetEnableSnapshotIsolationRW()) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST)
                << "Writes aren't supported for Snapshot Isolation";
        }

        if (QueryState->TxCtx->EffectiveIsolationLevel == NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE
                && !Settings.TableService.GetEnableStrictSerializableIsolation()) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST)
                << "Strict Serializable mode is disabled";
        }

        if (!Transactions.CreateNew(QueryState->TxId.GetValue(), QueryState->TxCtx)) {
            std::vector<TIssue> issues{
                YqlIssue({}, TIssuesIds::KIKIMR_TOO_MANY_TRANSACTIONS)};
            ythrow TRequestFail(Ydb::StatusIds::BAD_SESSION,
                                MessageFromIssues(issues))
                << "Too many transactions, current active: " << Transactions.Size()
                << " MaxTxPerSession: " << Transactions.MaxSize();
        }

        Counters->ReportTxCreated(Settings.DbCounters);
        Counters->ReportBeginTransaction(Settings.DbCounters, Transactions.EvictedTx, Transactions.Size(), Transactions.ToBeAbortedSize());
    }

    Ydb::Table::TransactionControl GetTxControlWithImplicitTx() {
        if (!QueryState->ImplicitTxId) {
            Ydb::Table::TransactionSettings settings;
            const auto isolation = QueryState->PreparedQuery->GetPhysicalQuery().GetDefaultTxMode() != NKqpProto::ISOLATION_LEVEL_UNDEFINED
                ? QueryState->PreparedQuery->GetPhysicalQuery().GetDefaultTxMode()
                : [&]() {
                    switch (Settings.TableService.GetDefaultTxMode()) {
                    case NKikimrConfig::TTableServiceConfig::SerializableRW:
                        return NKqpProto::ISOLATION_LEVEL_SERIALIZABLE;
                    case NKikimrConfig::TTableServiceConfig::SnapshotRW:
                        return NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW;
                    case NKikimrConfig::TTableServiceConfig::SnapshotRO:
                        return NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RO;
                    case NKikimrConfig::TTableServiceConfig::StaleRO:
                        return NKqpProto::ISOLATION_LEVEL_READ_STALE;
                    case NKikimrConfig::TTableServiceConfig::ReadCommittedRW:
                        return NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW;
                    default:
                        ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST)
                            << "Unknown DefaultTxMode";
                    }
                }();
            switch (isolation) {
                case NKqpProto::ISOLATION_LEVEL_SERIALIZABLE:
                    settings.mutable_serializable_read_write();
                    break;
                case NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE:
                    settings.mutable_strict_serializable_read_write();
                    break;
                case NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW:
                    settings.mutable_snapshot_read_write();
                    break;
                case NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RO:
                    settings.mutable_snapshot_read_only();
                    break;
                case NKqpProto::ISOLATION_LEVEL_READ_STALE:
                    settings.mutable_stale_read_only();
                    break;
                case NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW:
                    settings.mutable_read_committed_read_write();
                    break;
                default:
                    ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST)
                        << "Unknown DefaultTxMode";
            }
            BeginTx(settings);
            QueryState->ImplicitTxId = QueryState->TxId;
        }
        Ydb::Table::TransactionControl control;
        control.set_commit_tx(QueryState->ProcessingLastStatementPart());
        control.set_tx_id(QueryState->ImplicitTxId->GetValue().GetHumanStr());
        return control;
    }

    TKqpTransactionContext* GetTxContextForCompilation() {
        if (QueryState->TxCtx) {
            return QueryState->TxCtx.Get();
        }

        if (!QueryState->HasTxControl()) {
            return nullptr;
        }

        const auto& txControl = QueryState->GetTxControl();
        if (txControl.tx_selector_case() == Ydb::Table::TransactionControl::kTxId) {
            auto txId = TTxId::FromString(txControl.tx_id());
            auto txCtx = Transactions.Find(txId);
            return txCtx ? txCtx.Get() : nullptr;
        }

        return nullptr;
    }

    bool PrepareQueryTransaction() {
        const bool hasTxControl = QueryState->HasTxControl();
        if (hasTxControl || QueryState->HasImplicitTx()) {
            const auto& txControl = hasTxControl ? QueryState->GetTxControl() : GetTxControlWithImplicitTx();

            QueryState->Commit = txControl.commit_tx();
            switch (txControl.tx_selector_case()) {
                case Ydb::Table::TransactionControl::kTxId: {
                    auto txId = TTxId::FromString(txControl.tx_id());
                    auto txCtx = Transactions.Find(txId);
                    if (!txCtx) {
                        ReplyTransactionNotFound(txControl.tx_id());
                        return false;
                    }
                    QueryState->TxCtx = txCtx;
                    QueryState->QueryData = std::make_shared<TQueryData>(QueryState->TxCtx->TxAlloc);
                    if (hasTxControl && !QueryState->TxId.HasValue()) {
                        QueryState->TxId.SetValue(txId);
                        SetQueryTraceTransactionId(QueryState->KqpSessionSpan, txId.GetHumanStr());
                    }
                    break;
                }
                case Ydb::Table::TransactionControl::kBeginTx: {
                    BeginTx(txControl.begin_tx());
                    break;
                }
                case Ydb::Table::TransactionControl::TX_SELECTOR_NOT_SET:
                    ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST)
                        << "wrong TxControl: tx_selector must be set";
                    break;
            }
        } else {
            QueryState->TxCtx = MakeIntrusive<TKqpTransactionContext>(false, AppData()->FunctionRegistry,
                AppData()->TimeProvider, AppData()->RandomProvider);
            QueryState->QueryData = std::make_shared<TQueryData>(QueryState->TxCtx->TxAlloc);
            QueryState->TxCtx->EffectiveIsolationLevel = NKqpProto::ISOLATION_LEVEL_UNDEFINED;
        }

        return true;
    }

    bool ValidateMvccVersion() {
        const auto value = QueryState->RequestEv->GetMvccVersion();
        if (!value) {
            return true;
        }
        if (!QueryState->IsInternalCall()) {
            ReplyQueryError(Ydb::StatusIds::BAD_REQUEST, "x-ydb-mvcc-version is only supported for internal calls");
            return false;
        }
        const auto version = ParseMvccVersion(*value);
        if (!version) {
            ReplyQueryError(Ydb::StatusIds::BAD_REQUEST,
                "Invalid x-ydb-mvcc-version: expected <step>:<txId> with unsigned 64-bit decimal components, "
                "a finite step, and a nonzero version");
            return false;
        }
        const auto action = QueryState->GetAction();
        if (action != NKikimrKqp::QUERY_ACTION_EXECUTE && action != NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED) {
            ReplyQueryError(Ydb::StatusIds::BAD_REQUEST, "x-ydb-mvcc-version is only supported for query execution");
            return false;
        }
        switch (QueryState->GetType()) {
            case NKikimrKqp::QUERY_TYPE_SQL_DML:
            case NKikimrKqp::QUERY_TYPE_AST_DML:
            case NKikimrKqp::QUERY_TYPE_PREPARED_DML:
                if (!QueryState->HasTxControl()
                    || (QueryState->GetTxControl().has_begin_tx()
                        && !QueryState->GetTxControl().begin_tx().has_snapshot_read_only()))
                {
                    ReplyQueryError(Ydb::StatusIds::BAD_REQUEST,
                        "x-ydb-mvcc-version requires a snapshot-read-only transaction");
                    return false;
                }
                break;
            default:
                ReplyQueryError(Ydb::StatusIds::BAD_REQUEST,
                    "x-ydb-mvcc-version is only supported for Table Service data queries");
                return false;
        }
        QueryState->ExternalMvccVersion = *version;
        return true;
    }

    bool ApplyMvccVersion() {
        if (!QueryState->ExternalMvccVersion) {
            return true;
        }

        auto& txCtx = *QueryState->TxCtx;
        if (txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RO) {
            ReplyQueryError(Ydb::StatusIds::BAD_REQUEST,
                "x-ydb-mvcc-version requires a snapshot-read-only transaction");
            return false;
        }
        for (const auto& tx : QueryState->PreparedQuery->GetPhysicalQuery().GetTransactions()) {
            if (tx.GetHasEffects() || tx.GetType() == NKqpProto::TKqpPhyTx::TYPE_SCHEME) {
                ReplyQueryError(Ydb::StatusIds::BAD_REQUEST, "x-ydb-mvcc-version does not support writes");
                return false;
            }
        }

        const auto& version = *QueryState->ExternalMvccVersion;
        const IKqpGateway::TKqpSnapshot snapshot(version.Step, version.TxId);
        const bool continuing = QueryState->HasTxControl() && QueryState->GetTxControl().has_tx_id();
        if (continuing || txCtx.GetSnapshot().IsValid()) {
            if (!(txCtx.GetSnapshot() == snapshot)) {
                ReplyQueryError(Ydb::StatusIds::BAD_REQUEST,
                    "x-ydb-mvcc-version cannot change the snapshot of an existing transaction");
                return false;
            }
        } else {
            // Retention belongs to the caller; do not acquire a handle or a managing actor.
            txCtx.SnapshotHandle.Snapshot = snapshot;
        }
        return true;
    }

    void SetBackupReadHint() {
        const auto& request = *QueryState->RequestEv;
        auto& hints = QueryState->UserRequestContext->ReadHints;
        const auto backupReadHint = NKikimrTxDataShard::TEvRead::HINT_READ_BACKUP_COPY;
        hints &= ~backupReadHint;
        const auto& user = request.GetUserToken();
        if (QueryState->IsInternalCall()
            && request.GetRequestType() == NRequestTypes::ChecksumTable
            && user
            && user->GetUserSID() == BUILTIN_ACL_METADATA
            && !QueryState->ExternalMvccVersion) {
            hints |= backupReadHint;
        }
    }

    bool PrepareQueryContext() {
        YQL_ENSURE(QueryState);
        if (!PrepareQueryTransaction()) {
            return false;
        }
        if (!ApplyMvccVersion()) {
            return false;
        }

        SetBackupReadHint();
        const NKqpProto::TKqpPhyQuery& phyQuery = QueryState->PreparedQuery->GetPhysicalQuery();

        const bool collectAffectedRows = QueryState->GetCollectAffectedRows();
        if (collectAffectedRows) {
            // Reject CTAS before its first statement creates a temporary table.
            if (QueryState->IsCreateTableAs()) {
                ReplyQueryError(Ydb::StatusIds::UNSUPPORTED,
                    "CREATE TABLE AS SELECT does not support affected rows statistics (CollectAffectedRows).");
                return false;
            }
            for (const auto& tx : phyQuery.GetTransactions()) {
                if (tx.GetSchemeOperation().HasTruncateTable() || FindTableTruncateSink(tx)) {
                    ReplyQueryError(Ydb::StatusIds::UNSUPPORTED,
                        "TRUNCATE TABLE does not support affected rows statistics (CollectAffectedRows).");
                    return false;
                }
            }
        }

        const bool allowModifications = QueryState->IsInternalCall() || QueryState->IsCreateTableAs()
            || AppData()->FeatureFlags.GetEnableClientModifications();
        if (!allowModifications) {
            for (const auto& op : phyQuery.GetTableOps()) {
                if (TYdbOperation(op.GetOperation()) & KikimrModifyOps()) {
                    const TPosition pos(op.GetPosition().GetColumn(), op.GetPosition().GetRow());
                    std::vector<TIssue> issues{YqlIssue(pos, TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                        "Client data writes are disabled")};
                    ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED, "", MessageFromIssues(issues));
                    return false;
                }
            }

            // These writes are represented by physical operations outside TableOps.
            for (const auto& tx : phyQuery.GetTransactions()) {
                if (tx.GetSchemeOperation().HasPublishChecksum() || FindTableTruncateSink(tx)) {
                    ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED, "Client data writes are disabled");
                    return false;
                }
            }
        }

        auto checkSchemeTx = [&]() {
            for (const auto &tx : phyQuery.GetTransactions()) {
                if (tx.GetType() != NKqpProto::TKqpPhyTx::TYPE_SCHEME) {
                    return false;
                }
            }
            return true;
        };

        if (phyQuery.HasEnableOlapSink()) {
            if (!QueryState->TxCtx->EnableOlapSink) {
                QueryState->TxCtx->EnableOlapSink = phyQuery.GetEnableOlapSink();
            }
            if (QueryState->TxCtx->EnableOlapSink != phyQuery.GetEnableOlapSink()) {
                ReplyQueryError(Ydb::StatusIds::ABORTED,
                                "Transaction execution settings have been changed (EnableOlapSink).");
                return false;
            }
        } else {
            YDB_LOG_ENSURE(checkSchemeTx());
        }

        if (phyQuery.HasEnableHtapTx()) {
            if (!QueryState->TxCtx->EnableHtapTx) {
                QueryState->TxCtx->EnableHtapTx = phyQuery.GetEnableHtapTx();
            }
            if (QueryState->TxCtx->EnableHtapTx != phyQuery.GetEnableHtapTx()) {
                ReplyQueryError(Ydb::StatusIds::ABORTED,
                                "Transaction execution settings have been changed (EnableHtapTx).");
                return false;
            }
        } else {
            YDB_LOG_ENSURE(checkSchemeTx());
        }

        // Only modes that promise repeatable reads are aborted: the rest are documented to
        // observe newer data between statements.
        if (QueryState->TxCtx->EffectiveIsolationLevel
                && GuaranteesRepeatableReads(*QueryState->TxCtx->EffectiveIsolationLevel)) {
            const NKqpProto::TKqpTableInfo* changed = nullptr;

            auto rememberOrCompare = [&](const auto& infos) {
                for (const auto& info : infos) {
                    if (!info.GetSchemaVersion()) {
                        continue;
                    }

                    const TKqpTransactionContext::TSchemaIdentity identity{
                        .PathId = NYql::TKikimrPathId(
                            info.GetTableId().GetOwnerId(), info.GetTableId().GetTableId()),
                        .SchemaVersion = info.GetSchemaVersion(),
                    };

                    const auto [it, inserted] =
                        QueryState->TxCtx->SchemaObjects.emplace(info.GetTableName(), identity);
                    if (!inserted && it->second != identity) {
                        changed = &info;
                        return false;
                    }
                }
                return true;
            };

            // Views carry their own version and their own path, so a view redefined over an
            // untouched table has to be caught here as well.
            if (!rememberOrCompare(phyQuery.GetTableInfos()) || !rememberOrCompare(phyQuery.GetViewInfos())) {
                std::vector<TIssue> issues{YqlIssue({}, TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                    TStringBuilder() << "Scheme changed for '" << changed->GetTableName()
                        << "' during transaction execution.")};
                ReplyQueryError(Ydb::StatusIds::ABORTED, "", MessageFromIssues(issues));
                return false;
            }
        }

        const auto& access = QueryState->PreparedQuery->GetTableAccess();
        if (collectAffectedRows) {
            // Check every table in the plan, including tables accessed alongside row tables in a stage.
            const bool hasColumnShard = access.HasOlapRead || access.HasOlapWrite
                || std::ranges::any_of(phyQuery.GetTransactions(), [](const auto& tx) {
                    return std::ranges::any_of(tx.GetTables(), [](const auto& table) {
                        return table.GetKind() == NKqpProto::TABLE_KIND_OLAP;
                    });
                });
            if (hasColumnShard) {
                ReplyQueryError(Ydb::StatusIds::UNSUPPORTED,
                    "ColumnShard does not support affected rows statistics (CollectAffectedRows).");
                return false;
            }
        }
        QueryState->TxCtx->HasOlapTable |= access.HasOlapWrite || access.HasOlapRead;
        QueryState->TxCtx->HasOltpTable |= access.HasOltpWrite || access.HasOltpRead;
        QueryState->TxCtx->HasTableWrite |= access.HasOlapWrite || access.HasOltpWrite;
        QueryState->TxCtx->HasTableRead |= access.HasOlapRead || access.HasOltpRead;

        if (QueryState->TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SERIALIZABLE
                && QueryState->TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE
                && QueryState->TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RO
                && QueryState->TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW
                && QueryState->GetType() != NKikimrKqp::QUERY_TYPE_SQL_SCAN
                && QueryState->GetType() != NKikimrKqp::QUERY_TYPE_AST_SCAN
                && QueryState->GetType() != NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT
                && QueryState->TxCtx->HasOlapTable) {
            ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                            TStringBuilder()
                                << "Read from column-oriented tables is not supported in Online Read-Only or Stale Read-Only transaction modes. "
                                << "Use Serializable or Snapshot Read-Only mode instead.");
            return false;
        }

        if (QueryState->TxCtx->HasOlapTable && QueryState->TxCtx->IsSnapshotROConvertedFromOnlineRO) {
            ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                            TStringBuilder()
                                << "Read from column-oriented tables is not supported in Online Read-Only or Stale Read-Only transaction modes. "
                                << "Use Serializable or Snapshot Read-Only mode instead.");
            return false;
        }

        if (QueryState->TxCtx->HasOlapTable && QueryState->TxCtx->HasOltpTable && QueryState->TxCtx->HasTableWrite
                && !QueryState->TxCtx->EnableHtapTx.value_or(false) && !QueryState->IsSplitted()) {
            ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                            "Write transactions that use both row-oriented and column-oriented tables are disabled at current time.");
            return false;
        }

        QueryState->TxCtx->SetTempTables(QueryState->TempTablesState);
        if (phyQuery.GetForceImmediateEffectsExecution()) {
            Counters->ForcedImmediateEffectsExecution->Inc();
        }
        QueryState->TxCtx->ApplyPhysicalQuery(phyQuery, QueryState->Commit);
        auto [success, issues] = QueryState->TxCtx->ApplyTableOperations(phyQuery.GetTableOps(), phyQuery.GetTableInfos(),
            EKikimrQueryType::Dml);
        if (!success) {
            YQL_ENSURE(!issues.Empty());
            ReplyQueryError(GetYdbStatus(issues), "", MessageFromIssues(issues));
            return false;
        }

        auto action = QueryState->GetAction();
        auto type = QueryState->GetType();

        if (action == NKikimrKqp::QUERY_ACTION_EXECUTE && type == NKikimrKqp::QUERY_TYPE_SQL_DML
            || action == NKikimrKqp::QUERY_ACTION_EXECUTE && type == NKikimrKqp::QUERY_TYPE_AST_DML)
        {
            type = NKikimrKqp::QUERY_TYPE_PREPARED_DML;
            action = NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED;
        }

        switch (action) {
            case NKikimrKqp::QUERY_ACTION_EXECUTE:
                YQL_ENSURE(
                    type == NKikimrKqp::QUERY_TYPE_SQL_SCAN ||
                    type == NKikimrKqp::QUERY_TYPE_AST_SCAN ||
                    type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY ||
                    type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY ||
                    type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT
                );
                break;

            case NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED:
                YQL_ENSURE(type == NKikimrKqp::QUERY_TYPE_PREPARED_DML);
                break;

            default:
                YQL_ENSURE(false, "Unexpected query action: " << action);
        }

        try {
            const auto& parameters = QueryState->GetYdbParameters();
            QueryState->QueryData->ParseParameters(parameters);
        } catch(const yexception& ex) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << ex.what();
        } catch(const TMemoryLimitExceededException&) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << BuildMemoryLimitExceptionMessage();
        }
        return true;
    }

    void ReplyPrepareResult() {
        YQL_ENSURE(QueryState);
        QueryResponse = std::make_unique<TEvKqp::TEvQueryResponse>();
        FillCompileStatus(QueryState->CompileResult, QueryResponse->Record);

        auto ru = NRuCalc::CpuTimeToUnit(TDuration::MicroSeconds(QueryState->CompileStats.CpuTimeUs));
        auto& record = QueryResponse->Record;
        record.SetConsumedRu(ru);

        Cleanup(IsFatalError(record.GetYdbStatus()));
    }

    IKqpGateway::TExecPhysicalRequest PrepareBaseRequest(TKqpQueryState *queryState, TTxAllocatorState::TPtr alloc) {
        IKqpGateway::TExecPhysicalRequest request(alloc);

        if (queryState) {
            auto now = TAppData::TimeProvider->Now();
            request.Timeout = queryState->QueryDeadlines.TimeoutAt - now;
            if (auto cancelAt = queryState->QueryDeadlines.CancelAt) {
                request.CancelAfter = cancelAt - now;
            }

            request.StatsMode = queryState->GetStatsMode();
            request.CollectAffectedRows = queryState->GetCollectAffectedRows();
            request.ProgressStatsPeriod = queryState->GetProgressStatsPeriod();
            request.QueryType = queryState->GetType();
            request.OutputChunkMaxSize = queryState->GetOutputChunkMaxSize();
            if (Y_LIKELY(queryState->PreparedQuery)) {
                ui64 resultSetsCount = queryState->PreparedQuery->GetPhysicalQuery().ResultBindingsSize();
                request.AllowTrailingResults = (resultSetsCount == 1);
                request.AllowTrailingResults &= (QueryState->RequestEv->GetSupportsStreamTrailingResult());
                request.DisablePessimisticLocks =
                    queryState->PreparedQuery->GetPhysicalQuery().GetDisablePessimisticLocks();
            }
        }

        const auto& limits = GetQueryLimits(Settings);
        request.MaxAffectedShards = limits.PhaseLimits.AffectedShardsLimit;
        request.TotalReadSizeLimitBytes = limits.PhaseLimits.TotalReadSizeLimitBytes;
        request.MkqlMemoryLimit = limits.PhaseLimits.ComputeNodeMemoryLimitBytes;
        return request;
    }

    IKqpGateway::TExecPhysicalRequest PrepareLiteralRequest(TKqpQueryState *queryState) {
        auto request = PrepareBaseRequest(queryState, queryState->TxCtx->TxAlloc);
        request.NeedTxId = false;
        return request;
    }

    IKqpGateway::TExecPhysicalRequest PreparePhysicalRequest(TKqpQueryState *queryState,
        TTxAllocatorState::TPtr alloc)
    {
        auto request = PrepareBaseRequest(queryState, alloc);

        if (queryState) {
            request.Snapshot = queryState->TxCtx->GetSnapshot();
            request.IsolationLevel = *queryState->TxCtx->EffectiveIsolationLevel;
            request.UserTraceId = queryState->UserRequestContext->TraceId;
        } else {
            request.IsolationLevel = NKqpProto::ISOLATION_LEVEL_SERIALIZABLE;
        }

        return request;
    }

    IKqpGateway::TExecPhysicalRequest PrepareScanRequest(TKqpQueryState *queryState) {
        auto request = PrepareBaseRequest(queryState, queryState->TxCtx->TxAlloc);

        request.MaxComputeActors = Config->_KqpMaxComputeActors.Get().GetRef();
        YQL_ENSURE(queryState);
        request.Snapshot = queryState->TxCtx->GetSnapshot();

        return request;
    }

    IKqpGateway::TExecPhysicalRequest PrepareGenericRequest(TKqpQueryState *queryState) {
        auto request = PrepareBaseRequest(queryState, queryState->TxCtx->TxAlloc);

        YDB_LOG_ENSURE(queryState);
        request.Snapshot = queryState->TxCtx->GetSnapshot();
        request.IsolationLevel = *queryState->TxCtx->EffectiveIsolationLevel;

        return request;
    }

    IKqpGateway::TExecPhysicalRequest PrepareRequest(const TKqpPhyTxHolder::TConstPtr& tx, bool literal,
        TKqpQueryState *queryState)
    {
        YDB_LOG_ENSURE(queryState && QueryState);
        if (literal) {
            YQL_ENSURE(tx);
            return PrepareLiteralRequest(QueryState.get());
        }

        if (!tx) {
            return PreparePhysicalRequest(QueryState.get(), queryState->TxCtx->TxAlloc);
        }

        switch (tx->GetType()) {
            case NKqpProto::TKqpPhyTx::TYPE_COMPUTE:
                return PreparePhysicalRequest(QueryState.get(), queryState->TxCtx->TxAlloc);
            case NKqpProto::TKqpPhyTx::TYPE_DATA:
                return PreparePhysicalRequest(QueryState.get(), queryState->TxCtx->TxAlloc);
            case NKqpProto::TKqpPhyTx::TYPE_SCAN:
                return PrepareScanRequest(QueryState.get());
            case NKqpProto::TKqpPhyTx::TYPE_GENERIC:
                return PrepareGenericRequest(QueryState.get());
            default:
                YQL_ENSURE(false, "Unexpected physical tx type: " << (int)tx->GetType());
        }
    }

    bool CheckTransactionLocks(const TKqpPhyTxHolder::TConstPtr& tx) {
        const auto& txCtx = *QueryState->TxCtx;
        YDB_LOG_ENSURE(txCtx.TxManager);
        const bool broken = !!txCtx.TxManager->GetLockIssue();

        if ((txCtx.TxHasEffects() && broken) || txCtx.TxManager->BrokenLocks()) {
            EmitVictimTliLog(
                txCtx.TxManager->GetVictimQuerySpanId(),
                std::nullopt,
                txCtx.TxManager->GetBrokenLocksCount());

            if ((!txCtx.DeferredEffects.Empty() || txCtx.HasUnflushedEffectsInBuffer) && broken) {
                ReplyQueryError(Ydb::StatusIds::ABORTED, "tx has deferred effects, but locks are broken",
                    MessageFromIssues(std::vector<TIssue>{*txCtx.TxManager->GetLockIssue()}));
            } else if (txCtx.TxHasEffects() && broken) {
                ReplyQueryError(Ydb::StatusIds::ABORTED, "tx has effects, but locks are broken",
                    MessageFromIssues(std::vector<TIssue>{*txCtx.TxManager->GetLockIssue()}));
            } else {
                YDB_LOG_ENSURE(txCtx.TxManager->BrokenLocks());
                ReplyQueryError(Ydb::StatusIds::ABORTED, "transaction locks invalidated",
                    MessageFromIssues(std::vector<TIssue>{*txCtx.TxManager->GetLockIssue()}));
            }
            return false;
        }

        YDB_LOG_ENSURE(!tx || !tx->GetHasEffects() || !broken);

        return true;
    }

    bool CheckTopicOperations() {
        const auto& txCtx = *QueryState->TxCtx;

        if (txCtx.TopicOperations.IsValid()) {
            return true;
        }

        std::vector<TIssue> issues {
            YqlIssue({}, TIssuesIds::KIKIMR_BAD_REQUEST, "Incorrect offset ranges in the transaction.")
        };
        ReplyQueryError(Ydb::StatusIds::ABORTED, "incorrect offset ranges in the tx",
                        MessageFromIssues(issues));

        return false;
    }

    bool CheckScriptExecutionState() {
        if (!QueryState || !QueryState->SaveQueryPhysicalGraph) {
            return true;
        }

        YQL_ENSURE(QueryState->GetType() == NKikimrKqp::EQueryType::QUERY_TYPE_SQL_GENERIC_SCRIPT);
        YQL_ENSURE(QueryState->HasImplicitTx());
        YQL_ENSURE(QueryState->Commit, "Expected commit for implicit tx");

        if (!QueryState->PreparedQuery) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported without prepared query");
            return false;
        }

        const auto& phyQuery = QueryState->PreparedQuery->GetPhysicalQuery();
        if (QueryState->PreparedQuery->IsBatchQuery()) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for batch queries");
            return false;
        }

        if (QueryState->IsSplitted()) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for split queries");
            return false;
        }

        if (phyQuery.ResultBindingsSize()) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for queries with results");
            return false;
        }

        const auto txCount = phyQuery.TransactionsSize();
        if (!txCount) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for empty queries");
            return false;
        }

        // Ensure that the transactions before the last one are precomputes

        for (size_t i = 0; i + 1 < txCount; ++i) {
            const auto tx = QueryState->PreparedQuery->GetPhyTx(i);
            if (HasWrites(*tx)) {
                ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for queries with intermediate writes");
                return false;
            }
        }

        // Ensure that the last transaction can be saved

        const auto& txCtx = *QueryState->TxCtx;
        if (txCtx.TopicOperations.GetSize()) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for topic operations");
            return false;
        }

        if (txCtx.HasTableWrite) {
            if (txCtx.HasOlapTable && !txCtx.EnableOlapSink.value_or(false)) {
                ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for column table writes without enabled olap sink");
                return false;
            }
        }

        const auto tx = QueryState->PreparedQuery->GetPhyTx(txCount - 1);
        for (const auto& stage : tx->GetStages()) {
            for (const auto& source : stage.GetSources()) {
                // Solomon provider may use runtime listing,
                // YT provider opens read session during compilation,
                // so we can't save and restore such queries
                // NB: for S3 provider runtime listing should be explicitly disabled during compilation
                if (const auto sourceType = source.GetExternalSource().GetType(); IsIn({TStringBuf("SolomonSource"), YtProviderName}, sourceType)) {
                    ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, TStringBuilder() << "Save state of query is not supported for queries with '" << sourceType << "' sources");
                    return false;
                }
            }
        }

        if (tx->ResultsSize()) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for queries with results");
            return false;
        }

        if (tx->HasUnsafeTruncate()) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for unsafe truncate");
            return false;
        }

        if (const auto txType = tx->GetType(); !IsIn({NKqpProto::TKqpPhyTx::TYPE_DATA, NKqpProto::TKqpPhyTx::TYPE_GENERIC, NKqpProto::TKqpPhyTx::TYPE_COMPUTE}, txType)) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, TStringBuilder() << "Save state of query is not supported for this tx type: " << NKqpProto::TKqpPhyTx::EType_Name(txType));
            return false;
        }

        if (tx->IsLiteralTx()) {
            ReplyQueryError(Ydb::StatusIds::UNSUPPORTED, "Save state of query is not supported for literal tx");
            return false;
        }

        return true;
    }

    void ExecuteOrDefer() {
        bool haveWork = QueryState->PreparedQuery &&
                QueryState->CurrentTx < QueryState->PreparedQuery->GetPhysicalQuery().TransactionsSize()
                    || QueryState->Commit && !QueryState->Commited;

        if (!haveWork) {
            if (AdministrativeTerminationReason && QueryState->HasTxControl() && !QueryState->Commit
                && QueryState->TxCtx && QueryState->TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_UNDEFINED)
            {
                // Final cleanup will roll back this open transaction. Do not hide cancellation
                // behind a successful statement followed by BAD_SESSION on the client's commit.
                ReplyQueryError(Ydb::StatusIds::CANCELLED, AdministrativeTerminationReason);
                return;
            }
            ReplySuccess();
            return;
        }

        // Cancellation may be deferred by a writing executer. Do not start more work afterwards.
        if (AdministrativeTerminationReason) {
            ReplyQueryError(Ydb::StatusIds::CANCELLED, AdministrativeTerminationReason);
            return;
        }

        TKqpPhyTxHolder::TConstPtr tx;
        try {
            tx = QueryState->GetCurrentPhyTx(QueryState->TxCtx->TxAlloc->TypeEnv);
        } catch (const yexception& ex) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << ex.what();
        }

        if (!CheckTransactionLocks(tx) || !CheckTopicOperations()) {
            return;
        }

        const bool isBatchQuery = QueryState->PreparedQuery->IsBatchQuery();
        if (isBatchQuery && (!tx || !tx->IsLiteralTx())) {
            ExecutePartitioned(tx);
        } else if (QueryState->TxCtx->ShouldExecuteDeferredEffects(tx)) {
            ExecuteDeferredEffectsImmediately(tx);
        } else if (tx && tx->HasUnsafeTruncate()) {
            ExecuteUnsafeTruncate(tx);
        } else if (auto commit = QueryState->ShouldCommitWithCurrentTx(tx); commit || tx) {
            ExecutePhyTx(tx, commit);
        } else {
            ReplySuccess();
        }
    }

    void ExecutePartitioned(const TKqpPhyTxHolder::TConstPtr& tx) {
        if (QueryState->TxCtx->HasOlapTable) {
            return ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                "BATCH operations are not supported for column tables at the current time.");
        }

        if (!QueryState->HasImplicitTx()) {
            return ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                "BATCH operation can be executed only in the implicit transaction mode.");
        }

        const auto& txCtx = *QueryState->TxCtx;
        auto request = PrepareRequest(tx, false, QueryState.get());

        try {
            QueryState->QueryData->PrepareParameters(tx, QueryState->PreparedQuery, txCtx.TxAlloc->TypeEnv);
        } catch (const yexception& ex) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << ex.what();
        }

        if (tx) {
            request.Transactions.emplace_back(tx, QueryState->QueryData);
        }

        QueryState->TxCtx->OnNewExecutor(false);
        QueryState->Commited = true;

        for (const auto& effect : txCtx.DeferredEffects) {
            request.Transactions.emplace_back(effect.PhysicalTx, effect.Params, effect.QuerySpanId);
            YDB_LOG_DEBUG("TExecPhysicalRequest, add DeferredEffect to Transaction",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"transactionsSize", request.Transactions.size()},
                {"traceId", TraceId()});
        }

        SendToPartitionedExecuter(QueryState->TxCtx.Get(), std::move(request));
        QueryState->CurrentTx += 1;
    }

    void ExecuteUnsafeTruncate(const TKqpPhyTxHolder::TConstPtr& tx) {
        if (!AppData()->FeatureFlags.GetEnableUnsafeTruncateTable()) {
            return ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                "TRUNCATE TABLE ... WITH (unsafe = true) is disabled");
        }

        // Unsafe truncate runs in its own distributed transaction, applied
        // immediately and never rolled back with the surrounding user transaction.
        if (QueryState->TxCtx->Readonly) {
            return ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                "Unsafe TRUNCATE TABLE cannot be executed in a read-only transaction");
        }

        SendToUnsafeTruncateExecuter(tx);
    }

    void ExecuteDeferredEffectsImmediately(const TKqpPhyTxHolder::TConstPtr& tx) {
        auto& txCtx = *QueryState->TxCtx;
        auto request = PrepareRequest(/* tx */ nullptr, /* literal */ false, QueryState.get());
        request.FlushEffects = txCtx.ShouldFlushDeferredEffects();
        YQL_ENSURE(request.FlushEffects || (tx && !txCtx.DeferredEffects.Empty()));

        for (const auto& effect : txCtx.DeferredEffects) {
            request.Transactions.emplace_back(effect.PhysicalTx, effect.Params, effect.QuerySpanId);

            YDB_LOG_DEBUG("TExecPhysicalRequest, add DeferredEffect to Transaction",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"transactionsSize", request.Transactions.size()},
                {"traceId", TraceId()});
        }

        request.AcquireLocksTxId = txCtx.LockHandle.GetLockId();
        // For write ordering it suffices to enqueue the older writes in BufferActor before starting RETURNING.
        // Keep them visible to the next read's flush decision until they are sent to the shards.
        txCtx.HasUnflushedEffectsInBuffer = !request.FlushEffects;
        request.PerShardKeysSizeLimitBytes = Config->_CommitPerShardKeysSizeLimitBytes.Get().GetRef();

        txCtx.HasImmediateEffects = true;
        txCtx.ClearDeferredEffects();

        SendToExecuter(QueryState->TxCtx.Get(), std::move(request));
        if (!tx) {
            ++QueryState->CurrentTx;
        }
    }

    bool ExecutePhyTx(const TKqpPhyTxHolder::TConstPtr& tx, bool commit) {
        if (tx) {
            switch (tx->GetType()) {
                case NKqpProto::TKqpPhyTx::TYPE_SCHEME:
                    YQL_ENSURE(tx->StagesSize() == 0);
                    if (QueryState->HasTxControl() && !QueryState->HasImplicitTx() && QueryState->TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_UNDEFINED) {
                        ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                            "Scheme operations cannot be executed inside transaction");
                        return true;
                    }

                    SendToSchemeExecuter(tx);
                    return false;

                case NKqpProto::TKqpPhyTx::TYPE_DATA:
                case NKqpProto::TKqpPhyTx::TYPE_GENERIC:
                    if (QueryState->TxCtx->EffectiveIsolationLevel == NKqpProto::ISOLATION_LEVEL_UNDEFINED) {
                        ReplyQueryError(Ydb::StatusIds::PRECONDITION_FAILED,
                            "Data operations cannot be executed outside of transaction");
                        return true;
                    }
                    break;

                default:
                    break;
            }
        }

        auto& txCtx = *QueryState->TxCtx;
        bool literal = tx && tx->IsLiteralTx();
        const bool hasLocks = txCtx.TxManager->HasLocks();

        if (commit) {
            if (txCtx.TxHasEffects() || hasLocks || txCtx.TopicOperations.HasOperations()) {
                // Cannot perform commit in literal execution
                literal = false;
            } else if (!tx) {
                // Commit is no-op
                ReplySuccess();
                return true;
            }
        }

        auto request = PrepareRequest(tx, literal, QueryState.get());

        YDB_LOG_DEBUG("ExecutePhyTx",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"literal", literal},
            {"commit", commit},
            {"deferredEffectsSize", txCtx.DeferredEffects.Size()},
            {"tx", (uintptr_t)tx.get()},
            {"traceId", TraceId()});

        if (!CheckTopicOperations()) {
            return true;
        }

        YQL_ENSURE(tx || commit);
        if (tx) {
            switch (tx->GetType()) {
                case NKqpProto::TKqpPhyTx::TYPE_COMPUTE:
                case NKqpProto::TKqpPhyTx::TYPE_DATA:
                case NKqpProto::TKqpPhyTx::TYPE_SCAN:
                case NKqpProto::TKqpPhyTx::TYPE_GENERIC:
                    break;
                default:
                    YQL_ENSURE(false, "Unexpected physical tx type in data query: " << (ui32)tx->GetType());
            }
        }

        try {
            QueryState->QueryData->PrepareParameters(tx, QueryState->PreparedQuery, txCtx.TxAlloc->TypeEnv);
        } catch (const yexception& ex) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << ex.what();
        }

        if (tx) {
            request.Transactions.emplace_back(tx, QueryState->QueryData);
        }

        QueryState->TxCtx->OnNewExecutor(literal);

        if (literal) {
            Y_ENSURE(QueryState);
            request.Orbit = std::move(QueryState->Orbit);
            request.TraceId = QueryState->KqpSessionSpan.GetTraceId();
            auto response = ExecuteLiteral(std::move(request), RequestCounters, SelfId(), QueryState->UserRequestContext);
            ++QueryState->CurrentTx;
            ProcessExecuterResult(response.get());
            return true;
        } else if (commit) {
            QueryState->Commited = true;

            for (const auto& effect : txCtx.DeferredEffects) {
                request.Transactions.emplace_back(effect.PhysicalTx, effect.Params, effect.QuerySpanId);

                YDB_LOG_DEBUG("TExecPhysicalRequest, add DeferredEffect to Transaction",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"transactionsSize", request.Transactions.size()},
                    {"traceId", TraceId()});
            }

            if (!txCtx.DeferredEffects.Empty()) {
                request.PerShardKeysSizeLimitBytes = Config->_CommitPerShardKeysSizeLimitBytes.Get().GetRef();
            }

            if (txCtx.TxHasEffects() || hasLocks || txCtx.TopicOperations.HasOperations()) {
                request.AcquireLocksTxId = txCtx.LockHandle.GetLockId();
            }

            if (hasLocks || txCtx.TopicOperations.HasOperations()) {
                if (!request.Snapshot.IsValid() || txCtx.TxHasEffects() || txCtx.TopicOperations.HasOperations()) {
                    YDB_LOG_DEBUG("TExecPhysicalRequest, tx has commit locks",
                        {"marker", "KQPSA"},
                        {"logPrefix", LogPrefix()},
                        {"traceId", TraceId()});
                    request.LocksOp = ELocksOp::Commit;
                } else {
                    YDB_LOG_DEBUG("TExecPhysicalRequest, tx has rollback locks",
                        {"marker", "KQPSA"},
                        {"logPrefix", LogPrefix()},
                        {"traceId", TraceId()});
                    request.LocksOp = ELocksOp::Rollback;
                }
            } else if (txCtx.TxHasEffects()) {
                YDB_LOG_DEBUG("TExecPhysicalRequest, need commit locks",
                    {"marker", "KQPSA"},
                    {"logPrefix", LogPrefix()},
                    {"traceId", TraceId()});
                request.LocksOp = ELocksOp::Commit;
            }

            request.TopicOperations = std::move(txCtx.TopicOperations); // TODO: delete???
        } else if (QueryState->ShouldAcquireLocks(tx) && (!txCtx.HasOlapTable || txCtx.EnableOlapSink.value_or(false))) {
            request.AcquireLocksTxId = txCtx.LockHandle.GetLockId();

            if (!txCtx.CanDeferEffects()) {
                // Read Committed waits for each writing phase to flush before starting the next phase.
                // A read uses the same lock id to see those writes on the shards.
                request.FlushEffects = txCtx.EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW
                    || HasWrites(*tx);
            } else {
                // When CanDeferEffects() is true, GetCurrentPhyTx() defers all
                // effect-only txs (ResultsSize() == 0), so the remaining tx
                // must have results (RETURNING clause).
                YDB_LOG_ENSURE(tx->ResultsSize() > 0);
            }
        }

        if (request.FlushEffects || commit) {
            txCtx.HasUnflushedEffectsInBuffer = false;
        } else if (tx && tx->GetHasEffects()) {
            // Has unflushed effects in buffer (used for RETURNING)
            txCtx.HasUnflushedEffectsInBuffer = true;
        }

        LWTRACK(KqpSessionPhyQueryProposeTx,
            QueryState->Orbit,
            QueryState->CurrentTx,
            request.Transactions.size(),
            txCtx.TxManager->GetShardsCount(),
            request.AcquireLocksTxId.Defined());

        SendToExecuter(QueryState->TxCtx.Get(), std::move(request));
        ++QueryState->CurrentTx;
        return false;
    }

    void FillGUCSettings() {
        if (Settings.Database) {
            GUCSettings->Set("ydb_database", Settings.Database.substr(1, Settings.Database.size() - 1));
        }
        // Skip empty UserName: anonymous/builtin clients arrive with
        // Settings.UserName=Defined("") on the explicit-session path
        // (proto3 string default) and Nothing() on the implicit path.
        // Writing ydb_user="" splits TKqpQueryId across the two paths and
        // breaks compile-cache hits / warmup attribution. PG roles set
        // a real, non-empty UserName, so this is safe.
        if (Settings.UserName && !Settings.UserName->empty()) {
            GUCSettings->Set("ydb_user", *Settings.UserName);
        }
    }

    void SendToSchemeExecuter(const TKqpPhyTxHolder::TConstPtr& tx) {
        YQL_ENSURE(QueryState);

        auto userToken = QueryState->UserToken;
        const TString clientAddress = QueryState->ClientAddress;
        const TString requestType = QueryState->GetRequestType();
        const bool temporary = GetTemporaryTableInfo(tx).has_value();

        // Check if any result binding references this transaction
        const auto txIndex = QueryState->CurrentTx;
        bool expectsResult = false;
        if (QueryState->PreparedQuery) {
            const auto& phyQuery = QueryState->PreparedQuery->GetPhysicalQuery();
            for (size_t i = 0; i < phyQuery.ResultBindingsSize(); ++i) {
                if (phyQuery.GetResultBindings(i).GetTxResultBinding().GetTxIndex() == txIndex) {
                    expectsResult = true;
                    break;
                }
            }
        }

        auto executerActor = CreateKqpSchemeExecuter(
            tx, QueryState->GetType(), QueryState->QueryData, SelfId(), requestType, Settings.Database, userToken, clientAddress,
            temporary, /* createTmpDir */ temporary && !TempTablesState.NeedCleaning,
            QueryState->IsCreateTableAs(), TempTablesState.TempDirName, QueryState->UserRequestContext,
            expectsResult, expectsResult ? QueryState->QueryData->GetAllocState() : nullptr,
            KqpTempTablesAgentActor, QueryState->KqpSessionSpan.GetTraceId(), QueryState->QueryDeadlines.TimeoutAt);

        ExecuterId = RegisterWithSameMailbox(executerActor);

        ++QueryState->CurrentTx;
    }

    void SendToUnsafeTruncateExecuter(const TKqpPhyTxHolder::TConstPtr& tx) {
        YQL_ENSURE(QueryState);

        // The lock id of the user transaction, so the shards spare its locks while breaking
        // everyone else's. Zero when the truncate is the first statement and no lock exists yet.
        const ui64 userLockTxId = QueryState->TxCtx->LockHandle.GetLockId();

        auto executerActor = CreateKqpUnsafeTruncateExecuter(
            tx, SelfId(), Settings.Database, QueryState->UserToken, userLockTxId,
            QueryState->UserRequestContext->TraceId, QueryState->QueryData->GetAllocState());

        ExecuterId = RegisterWithSameMailbox(executerActor);

        ++QueryState->CurrentTx;
    }

    TIntrusivePtr<NACLib::TUserContext> CreateUserContext() {
        NACLib::TUserContextBuilder builder;

        if (QueryState != nullptr && QueryState->UserToken != nullptr && !QueryState->UserToken->GetUserSID().empty()) {
            builder.WithUserSID(QueryState->UserToken->GetUserSID());
        } else if (UserCtx != nullptr) {
            builder.WithUserSID(UserCtx->GetUserSID());
        }

        if (QueryState != nullptr && QueryState->KqpSessionSpan) {
            builder.WithUserTraceId(QueryState->KqpSessionSpan.GetTraceId());
        }
        return builder.Build();
    }

    void SendToExecuter(TKqpTransactionContext* txCtx, IKqpGateway::TExecPhysicalRequest&& request, bool isRollback = false) {
        bool allowSaveState = false;
        if (QueryState) {
            request.Orbit = std::move(QueryState->Orbit);

            if (const auto& preparedQuery = QueryState->PreparedQuery) {
                allowSaveState = !isRollback && QueryState->CurrentTx + 1 == preparedQuery->GetPhysicalQuery().TransactionsSize();
            }
        }
        request.PerRequestDataSizeLimit = RequestControls.PerRequestDataSizeLimit;
        request.MaxShardCount = RequestControls.MaxShardCount;
        request.TraceId = QueryState ? QueryState->KqpSessionSpan.GetTraceId() : NWilson::TTraceId();
        request.QuerySpanId = QueryState ? QueryState->GetQuerySpanId() : 0;
        request.CaFactory_ = CaFactory_;
        request.ResourceManager_ = ResourceManager_;
        request.SaveQueryPhysicalGraph = allowSaveState && QueryState->SaveQueryPhysicalGraph;
        request.CompiledWithPgCompatibilityDisabled = request.SaveQueryPhysicalGraph && QueryState->GetDisablePgCompatibility();
        request.QueryPhysicalGraph = allowSaveState ? QueryState->QueryPhysicalGraph : nullptr;
        YDB_LOG_DEBUG("Sending to Executer",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"spanIdSize", request.TraceId.GetSpanIdSize()},
            {"traceId", TraceId()});

        txCtx->TxManager->SetSkipTopicsConflictCheck(AppData()->FeatureFlags.GetEnableSkipConflictCheckForTopicsInTransaction());

        if (!txCtx->BufferActorId
            && (txCtx->HasTableWrite || request.TopicOperations.GetSize() != 0)) {
            txCtx->TxManager->SetTopicOperations(std::move(request.TopicOperations));
            txCtx->TxManager->AddTopicsToShards();

            auto alloc = std::make_shared<NKikimr::NMiniKQL::TScopedAlloc>(
                __LOCATION__, NKikimr::TAlignedPagePoolCounters(), false);

            const auto& queryLimitsProto = Settings.TableService.GetQueryLimits();
            const auto& bufferLimitsProto = queryLimitsProto.GetBufferLimits();
            const ui64 writeBufferMemoryLimit = bufferLimitsProto.HasWriteBufferMemoryLimitBytes()
                ? bufferLimitsProto.GetWriteBufferMemoryLimitBytes()
                : ui64(Settings.MkqlMaxMemoryLimit);
            const ui64 writeBufferInitialMemoryLimit = writeBufferMemoryLimit < ui64(Settings.MkqlInitialMemoryLimit)
                ? writeBufferMemoryLimit
                : ui64(Settings.MkqlInitialMemoryLimit);
            alloc->SetLimit(writeBufferInitialMemoryLimit);
            alloc->Ref().SetIncreaseMemoryLimitCallback([this, alloc=alloc.get(), writeBufferMemoryLimit](ui64 currentLimit, ui64 required) {
                if (required < writeBufferMemoryLimit) {
                    YDB_LOG_DEBUG("Increase memory limit",
                        {"marker", "KQPSA"},
                        {"logPrefix", LogPrefix()},
                        {"currentLimit", currentLimit},
                        {"required", required},
                        {"traceId", TraceId()});
                    alloc->SetLimit(required);
                }
            });

            TKqpBufferWriterSettings settings {
                .SessionActorId = SelfId(),
                .TxManager = txCtx->TxManager,
                .TraceId = NWilson::TTraceId(request.TraceId),
                .QuerySpanId = QueryState ? QueryState->GetQuerySpanId() : 0,
                .Counters = Counters,
                .TxProxyMon = RequestCounters->TxProxyMon,
                .Alloc = std::move(alloc)
            };

            settings.UserCtx = CreateUserContext();

            auto* actor = CreateKqpBufferWriterActor(std::move(settings));
            txCtx->BufferActorId = RegisterWithSameMailbox(actor);

            txCtx->TxManager->SetAllowVolatile(AppData()->FeatureFlags.GetEnableDataShardVolatileTransactions());
        } else if (txCtx->BufferActorId && !isRollback) {
            txCtx->TxManager->SetTopicOperations(std::move(request.TopicOperations));
            txCtx->TxManager->AddTopicsToShards();
        }

        std::optional<TLlvmSettings> llvmSettings;
        if (QueryState && QueryState->PreparedQuery && Settings.TableService.GetEnableKqpScanQueryUseLlvm()) {
            llvmSettings = QueryState->PreparedQuery->GetLlvmSettings();
        }

        // Collect tableIds for snapshot acquisition
        TVector<NKikimr::TTableId> tableIdsForSnapshot;
        if (QueryState) {
            tableIdsForSnapshot = QueryState->GetTableIdsForSnapshot();
        }

        YDB_LOG_ENSURE(txCtx->TxManager);
        auto* executerActor = CreateKqpExecuter(
            std::move(request), Settings.Database,
            QueryState ? QueryState->UserToken : TIntrusiveConstPtr<NACLib::TUserToken>(),
            QueryState ? QueryState->GetFormatsSettings() : NFormats::TFormatsSettings{},
            RequestCounters, TExecuterConfig(Settings.MutableExecuterConfig, Settings.TableService, Settings.TliConfig, CreateUserContext()),
            AsyncIoFactory, SelfId(),
            QueryState ? QueryState->UserRequestContext : MakeIntrusive<TUserRequestContext>("", Settings.Database, SessionId),
            FederatedQuerySetup,
            nullptr, TPartitionPrunerConfig{}, std::move(tableIdsForSnapshot), txCtx->ShardIdToTableInfo, txCtx->TxManager, txCtx->BufferActorId, /* batchOperationSettings */ Nothing(),
            llvmSettings, Settings.QueryService, ChannelService,
            (QueryState && QueryState->PreparedQuery)
                ? QueryState->PreparedQuery->GetUseKqpTasksGraphV2()
                : Settings.TableService.GetUseKqpTasksGraphV2()
        );

        auto exId = RegisterWithSameMailbox(executerActor);
        YDB_LOG_DEBUG("Created new KQP executer",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"executerId", exId},
            {"isRollback", isRollback},
            {"traceId", TraceId()});
        Send(MakeTxProxyID(), NActors::NewEvent<TEvTxUserProxy::TEvProposeKqpTransaction>(exId));
        if (!isRollback) {
            YQL_ENSURE(!ExecuterId);
        } else {
            FinishCurrentExecutionStats();
        }
        ExecuterId = exId;
    }

    void SendToPartitionedExecuter(TKqpTransactionContext* txCtx, IKqpGateway::TExecPhysicalRequest&& request)
    {
        if (!txCtx->DeferredEffects.Empty()) {
            request.PerShardKeysSizeLimitBytes = Config->_CommitPerShardKeysSizeLimitBytes.Get().GetRef();
        }

        if (QueryState) {
            request.Orbit = std::move(QueryState->Orbit);
        }

        request.LocksOp = ELocksOp::Commit;
        request.PerRequestDataSizeLimit = RequestControls.PerRequestDataSizeLimit;
        request.MaxShardCount = RequestControls.MaxShardCount;
        request.TraceId = QueryState ? QueryState->KqpSessionSpan.GetTraceId() : NWilson::TTraceId();
        request.CaFactory_ = CaFactory_;
        request.ResourceManager_ = ResourceManager_;

        const auto& queryLimitsProto = Settings.TableService.GetQueryLimits();
        const auto& bufferLimitsProto = queryLimitsProto.GetBufferLimits();
        const ui64 writeBufferMemoryLimit = bufferLimitsProto.HasWriteBufferMemoryLimitBytes()
            ? bufferLimitsProto.GetWriteBufferMemoryLimitBytes()
            : ui64(Settings.MkqlMaxMemoryLimit);
        const ui64 writeBufferInitialMemoryLimit = writeBufferMemoryLimit < ui64(Settings.MkqlInitialMemoryLimit)
            ? writeBufferMemoryLimit
            : ui64(Settings.MkqlInitialMemoryLimit);

        const auto executerConfig = TExecuterConfig(Settings.MutableExecuterConfig, Settings.TableService, Settings.TliConfig, CreateUserContext());
        TKqpPartitionedExecuterSettings settings{
            .Request = std::move(request),
            .SessionActorId = SelfId(),
            .FuncRegistry = AppData()->FunctionRegistry,
            .TimeProvider = AppData()->TimeProvider,
            .RandomProvider = AppData()->RandomProvider,
            .Database = Settings.Database,
            .UserToken = QueryState
                ? QueryState->UserToken
                : TIntrusiveConstPtr<NACLib::TUserToken>(),
            .RequestCounters = RequestCounters,
            .ExecuterConfig = executerConfig,
            .AsyncIoFactory = AsyncIoFactory,
            .PreparedQuery = QueryState
                ? QueryState->PreparedQuery
                : nullptr,
            .UserRequestContext = QueryState
                ? QueryState->UserRequestContext
                : MakeIntrusive<TUserRequestContext>("", Settings.Database, SessionId),
            .FederatedQuerySetup = FederatedQuerySetup,
            .GUCSettings = GUCSettings,
            .ShardIdToTableInfo = txCtx->ShardIdToTableInfo,
            .WriteBufferInitialMemoryLimit = writeBufferInitialMemoryLimit,
            .WriteBufferMemoryLimit = writeBufferMemoryLimit,
            .QuerySpanId = QueryState ? QueryState->GetQuerySpanId() : 0,
            .UserCtx =  CreateUserContext(),
        };

        auto executerActor = CreateKqpPartitionedExecuter(std::move(settings), ChannelService);

        ExecuterId = RegisterWithSameMailbox(executerActor);
        YDB_LOG_DEBUG("Created new KQP partitioned executer",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"executerId", ExecuterId},
            {"traceId", TraceId()});
    }


    template<typename T>
    void HandleNoop(T&) {
    }

    const TKqpEncodedGUC& GetEncodedGUCSettings() {
        return EncodedGUCSettings.Get(*GUCSettings);
    }

    // Encodes GUC settings only when the query needs a key.
    TMaybe<TKqpQueryId> BuildQueryId(TKqpTransactionContext* txCtx) {
        if (!QueryState->NeedQueryId()) {
            return {};
        }
        return QueryState->BuildQueryId(GetEncodedGUCSettings(), txCtx);
    }

    void InvalidateQuery() {
        if (QueryState->CompileResult) {
            auto invalidateEv = NActors::MakeEventUnique<TEvKqp::TEvCompileInvalidateRequest>(
                QueryState->CompileResult->Uid, QueryState->PublishedEntry, Settings.DbCounters);
            invalidateEv->GenericPlan = QueryState->CompileResult->GenericPlan;

            Send(MakeKqpCompileServiceID(SelfId().NodeId()), invalidateEv.release());
        }
    }

    void ScheduleCurrentQueryStatsPublish() {
        if (QueryState->RuntimeStats.SchedulePublish()) {
            Schedule(QueryState->RuntimeStats.GetNextPublishDelay(), NActors::NewEvent<TEvents::TEvWakeup>(QueryState->QueryId));
        }
    }

    void UpdateCurrentQueryStats(const TCurrentExecStatsReport& report) {
        if (QueryState->UserRequestContext->CurrentQueryStatsInterval == TDuration::Zero()) {
            return;
        }
        if (QueryState->RuntimeStats.Update(report)) {
            ScheduleCurrentQueryStatsPublish();
        }
    }

    void PublishCurrentQueryStats(TEvents::TEvWakeup::TPtr& ev) {
        if (!QueryState) {
            return;
        }
        // A timer can outlive its query and arrive during the next one.
        if (ev->Get()->Tag != QueryState->QueryId) {
            if (!ev->Get()->Tag) {
                TAutoPtr<NActors::IEventHandle> event = ev.Release();
                UnexpectedEvent(CurrentStateFuncName(), event);
            }
            return;
        }
        if (QueryState->UserRequestContext->CurrentQueryStatsInterval == TDuration::Zero()) {
            return;
        }
        if (auto publish = QueryState->RuntimeStats.Publish(AppData()->MonotonicTimeProvider->Now())) {
            Send(QueryState->Sender, NActors::NewEvent<TEvKqp::TEvCurrentQueryStats>(SessionId, QueryState->ProxyRequestId,
                publish->SequenceNo, std::move(publish->Stats)));
            if (publish->ScheduleNextPublish) {
                Schedule(QueryState->RuntimeStats.GetNextPublishDelay(), NActors::NewEvent<TEvents::TEvWakeup>(QueryState->QueryId));
            }
        }
    }

    void FinishCurrentExecutionStats() {
        if (!QueryState || QueryState->UserRequestContext->CurrentQueryStatsInterval == TDuration::Zero()) {
            return;
        }
        if (QueryState->RuntimeStats.Finish()) {
            ScheduleCurrentQueryStatsPublish();
        }
    }

    void FinishCurrentExecutionStats(const TEvKqpExecuter::TEvTxResponse& response) {
        if (response.CurrentExecutionStats) {
            UpdateCurrentQueryStats(*response.CurrentExecutionStats);
        }
        FinishCurrentExecutionStats();
    }

    void HandleExecute(TEvKqpExecuter::TEvCurrentExecutionStats::TPtr& ev) {
        if (QueryState && ExecuterId == ev->Sender) {
            UpdateCurrentQueryStats(ev->Get()->Report);
        }
    }

    void HandleExecute(TEvKqpExecuter::TEvTxResponse::TPtr& ev) {
        // outdated response from dead executer.
        // it this case we should just ignore the event.
        if (ExecuterId != ev->Sender)
            return;

        TTimerGuard timer(this);
        ProcessExecuterResult(ev->Get());
    }

    void HandleExecute(TEvKqpExecuter::TEvExecuterProgress::TPtr& ev) {
        if (QueryState && QueryState->RequestActorId) {
            if (ExecuterId != ev->Sender) {
                return;
            }

            if (QueryState->ReportStats()) {
                NKqpProto::TKqpStatsQuery& stats = *ev->Get()->Record.MutableQueryStats();
                NKqpProto::TKqpStatsQuery executionStats;
                executionStats.Swap(&stats);
                stats = QueryState->QueryStats.ToProto();
                stats.MutableExecutions()->MergeFrom(executionStats.GetExecutions());
                ev->Get()->Record.SetQueryPlan(SerializeAnalyzePlan(stats, QueryState->UserRequestContext->PoolId, Config->GetEnableCompilerOptimizations()));
                stats.SetDurationUs((TInstant::Now() - QueryState->StartTime).MicroSeconds());

                if (QueryState->GetStatsMode() >= Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL) {
                    if (const auto compileResult = QueryState->CompileResult) {
                        if (const auto preparedQuery = compileResult->PreparedQuery) {
                            if (const auto& queryAst = preparedQuery->GetPhysicalQuery().GetQueryAst()) {
                                ev->Get()->Record.SetQueryAst(queryAst);
                            }
                        }
                    }
                }
            }

            YDB_LOG_DEBUG("Forwarded TEvExecuterProgress",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"requestActorId", QueryState->RequestActorId},
                {"traceId", TraceId()});
            Send(QueryState->RequestActorId, ev->Release().Release(), 0, QueryState->ProxyRequestId);
        }
    }

    std::optional<std::pair<bool, std::pair<TString, TKqpTempTablesState::TTempTableInfo>>>
    GetTemporaryTableInfo(TKqpPhyTxHolder::TConstPtr tx) {
        if (!tx) {
            return std::nullopt;
        }

        auto optPath = tx->GetSchemeOpTempTablePath();
        if (!optPath) {
            return std::nullopt;
        }
        const auto& [isCreate, path] = *optPath;
        if (isCreate) {
            auto userToken = QueryState ? QueryState->UserToken : TIntrusiveConstPtr<NACLib::TUserToken>();
            return {{true, {JoinPath({path.first, path.second}), {path.second, path.first, userToken}}}};
        }

        auto it = TempTablesState.FindInfo(JoinPath({path.first, path.second}), true);
        if (it == TempTablesState.TempTables.end()) {
            return std::nullopt;
        }

        return {{false, {it->first, {}}}};
    }

    void UpdateTempTablesState() {
        if (!QueryState->PreparedQuery) {
            return;
        }
        auto tx = QueryState->PreparedQuery->GetPhyTxOrEmpty(QueryState->CurrentTx - 1);
        if (!tx) {
            return;
        }
        if (QueryState->IsCreateTableAs()) {
            TempTablesState.NeedCleaning = true;
            QueryState->UpdateTempTablesState(TempTablesState);
            return;
        }

        auto optInfo = GetTemporaryTableInfo(tx);
        if (optInfo) {
            auto [isCreate, info] = *optInfo;
            if (isCreate) {
                TempTablesState.NeedCleaning = true;
                TempTablesState.TempTables[info.first] = info.second;
            } else {
                TempTablesState.TempTables.erase(info.first);
            }
            QueryState->UpdateTempTablesState(TempTablesState);
        }
    }

    void FillQueryIssues(const NYql::TIssues& issues) {
        if (!QueryState) {
            YDB_LOG_WARN("Try to put issues into empty QueryState",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"issues", issues.ToOneLineString()},
                {"traceId", TraceId()});
            return;
        }

        if (!QueryState->Issues) {
            QueryState->Issues = issues;
            return;
        }

        QueryState->Issues.AddIssues(issues);
    }

    // Emit TLI breaker logs for direct lock breaks (one log per shard that broke locks).
    void EmitBreakerLogs(TEvKqpExecuter::TEvTxResponse* ev) {
        if (ev->LocksBrokenAsBreaker == 0 || !IS_INFO_LOG_ENABLED(NKikimrServices::TLI)) {
            return;
        }

        const bool isCommitAction = QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_COMMIT_TX ||
                                   QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED;

        if (!ev->BreakerQuerySpanIds.empty()) {
            TVector<NDataIntegrity::TTliLogParams::TQueryInfo> combinedQueries;
            combinedQueries = QueryState->TxCtx ? QueryState->TxCtx->QueryTextCollector.CombineQueryTexts() : TVector<NKikimr::NDataIntegrity::TTliLogParams::TQueryInfo>();
            for (ui64 breakerQuerySpanId : ev->BreakerQuerySpanIds) {
                TString breakerQueryText;
                if (QueryState->TxCtx) {
                    breakerQueryText = QueryState->TxCtx->QueryTextCollector.GetQueryTextBySpanId(breakerQuerySpanId);
                }
                if (breakerQueryText.empty()) {
                    breakerQueryText = QueryState->ExtractQueryText();
                }

                NDataIntegrity::LogTli(NDataIntegrity::TTliLogParams{
                    .Component = "SessionActor",
                    .Message = isCommitAction ? "Commit had broken other locks" : "Query had broken other locks",
                    .QueryText = breakerQueryText,
                    .AllQueries = combinedQueries,
                    .TraceId = TraceId(),
                    .BreakerQuerySpanId = breakerQuerySpanId,
                    .IsCommitAction = isCommitAction,
                }, TlsActivationContext->AsActorContext());
            }
        } else {
            // Fallback: no BreakerQuerySpanIds from DataShard, use current query
            NDataIntegrity::LogTli(NDataIntegrity::TTliLogParams{
                .Component = "SessionActor",
                .Message = isCommitAction ? "Commit had broken other locks" : "Query had broken other locks",
                .QueryText = QueryState->ExtractQueryText(),
                .AllQueries = QueryState->TxCtx ? QueryState->TxCtx->QueryTextCollector.CombineQueryTexts() : TVector<NKikimr::NDataIntegrity::TTliLogParams::TQueryInfo>(),
                .TraceId = TraceId(),
                .BreakerQuerySpanId = QueryState->GetQuerySpanId(),
                .IsCommitAction = isCommitAction,
            }, TlsActivationContext->AsActorContext());
        }
    }

    // Emit TLI breaker logs for deferred lock scenarios (lock broken between snapshot and re-read).
    void EmitDeferredBreakerLogs(TEvKqpExecuter::TEvTxResponse* ev) {
        if (ev->DeferredBreakers.empty() || !IS_INFO_LOG_ENABLED(NKikimrServices::TLI)) {
            return;
        }

        const bool isCommitAction = QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_COMMIT_TX ||
                                   QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED;
        const ui32 localNodeId = SelfId().NodeId();

        for (const auto& breaker : ev->DeferredBreakers) {
            TString breakerQueryText = NDataIntegrity::TNodeQueryTextCache::Instance().Get(breaker.QuerySpanId);

            if (!breakerQueryText.empty() || breaker.NodeId == 0 || breaker.NodeId == localNodeId) {
                TVector<NDataIntegrity::TTliLogParams::TQueryInfo> breakerQueries;
                if (!breakerQueryText.empty()) {
                    breakerQueries.push_back(NDataIntegrity::TTliLogParams::TQueryInfo{breaker.QuerySpanId, breakerQueryText});
                }

                NDataIntegrity::LogTli(NDataIntegrity::TTliLogParams{
                    .Component = "SessionActor",
                    .Message = isCommitAction ? "Commit had broken other locks (deferred)" : "Query had broken other locks (deferred)",
                    .QueryText = breakerQueryText,
                    .AllQueries = breakerQueries,
                    .TraceId = TraceId(),
                    .BreakerQuerySpanId = breaker.QuerySpanId,
                    .IsCommitAction = isCommitAction,
                }, TlsActivationContext->AsActorContext());
            } else {
                Register(new TDeferredTliLogActor(
                    breaker.QuerySpanId, breaker.NodeId, TraceId(), isCommitAction));
            }
        }
    }

    // Resolve the VictimQuerySpanId and corresponding query text for TLI logging.
    // txManagerQuerySpanId - from TxManager if available, brokenLockQuerySpanId - from DataShard event.
    std::pair<TMaybe<ui64>, TString> GetVictimQueryInfo(
        std::optional<ui64> txManagerQuerySpanId,
        std::optional<ui64> brokenLockQuerySpanId)
    {
        TMaybe<ui64> victimQuerySpanId;
        TString victimQueryText;

        if (txManagerQuerySpanId) {
            victimQuerySpanId = *txManagerQuerySpanId;
            victimQueryText = QueryState->TxCtx->QueryTextCollector.GetQueryTextBySpanId(*txManagerQuerySpanId);
        } else if (brokenLockQuerySpanId) {
            victimQuerySpanId = *brokenLockQuerySpanId;
            victimQueryText = QueryState->TxCtx->QueryTextCollector.GetQueryTextBySpanId(*brokenLockQuerySpanId);
        }

        // Fallback for query text: the lock-derived VictimQuerySpanId may differ from the
        // session-level QuerySpanId (e.g. with OLTP sink where the shard-side SpanId diverges
        // from the session's). Preserve the lock-derived SpanId for DataShard linkage but
        // resolve the text from the transaction's collected queries.
        if (victimQueryText.empty() && QueryState->TxCtx) {
            auto allSpanIds = QueryState->TxCtx->QueryTextCollector.GetAllQuerySpanIds();
            for (ui64 spanId : allSpanIds) {
                TString text = QueryState->TxCtx->QueryTextCollector.GetQueryTextBySpanId(spanId);
                if (!text.empty()) {
                    victimQueryText = text;
                    if (!victimQuerySpanId) {
                        victimQuerySpanId = spanId;
                    }
                    break;
                }
            }
            // When tracing is disabled all QuerySpanIds are 0 and GetAllQuerySpanIds
            // filters them out.  Fall back to the first collected query text which is
            // the lock-establishing query.
            if (victimQueryText.empty()) {
                victimQueryText = QueryState->TxCtx->QueryTextCollector.GetFirstQueryText();
            }
        }

        return {victimQuerySpanId, victimQueryText};
    }

    // Emit a TLI victim log entry and send victim stats.
    void EmitVictimTliLog(
        std::optional<ui64> txManagerQuerySpanId,
        std::optional<ui64> brokenLockQuerySpanId,
        ui64 locksBrokenAsVictim)
    {
        auto [victimQuerySpanId, victimQueryText] = GetVictimQueryInfo(txManagerQuerySpanId, brokenLockQuerySpanId);

        if (IS_INFO_LOG_ENABLED(NKikimrServices::TLI)) {
            const bool isCommitAction = QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_COMMIT_TX ||
                                       QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED;

            auto allQueries = QueryState->TxCtx->QueryTextCollector.CombineQueryTexts();
            if (isCommitAction) {
                const auto currentQuerySpanId = QueryState->GetQuerySpanId();
                auto it = std::find_if(begin(allQueries), end(allQueries),
                    [currentQuerySpanId](const auto& item) {
                        return item.Id == currentQuerySpanId;
                    });
                if (it == end(allQueries)) {
                    allQueries.push_back({currentQuerySpanId, "COMMIT"});
                }
            }
            NDataIntegrity::LogTli(NDataIntegrity::TTliLogParams{
                .Component = "SessionActor",
                .Message = isCommitAction ? "Commit was a victim of broken locks" : "Query was a victim of broken locks",
                .QueryText = QueryState->ExtractQueryText(),
                .AllQueries = allQueries,
                .TraceId = TraceId(),
                .VictimQuerySpanId = victimQuerySpanId,
                .VictimQueryText = victimQueryText,
                .IsCommitAction = isCommitAction,
            }, TlsActivationContext->AsActorContext());
        }

        if (locksBrokenAsVictim > 0) {
            SendVictimStats(
                TlsActivationContext->AsActorContext(),
                locksBrokenAsVictim,
                victimQueryText,
                QueryState->GetDatabase());
        }
    }

    void ProcessExecuterResult(TEvKqpExecuter::TEvTxResponse* ev) {
        FinishCurrentExecutionStats(*ev);
        QueryState->Orbit = std::move(ev->Orbit);

        auto* response = ev->Record.MutableResponse();

        YDB_LOG_DEBUG("TEvTxResponse",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"currentTx", QueryState->CurrentTx},
            {"transactionsSize", QueryState->PreparedQuery ? QueryState->PreparedQuery->GetPhysicalQuery().TransactionsSize() : 0},
            {"status", response->GetStatus()},
            {"traceId", TraceId()});

        ExecuterId = TActorId{};

        auto& executerResults = *response->MutableResult();
        if (executerResults.HasStats()) {
            QueryState->QueryStats.Executions.emplace_back();
            QueryState->QueryStats.Executions.back().Swap(executerResults.MutableStats());
        }
        if (auto& subquery = ev->SubqueryStats) {
            for (auto& execution : *subquery->MutableExecutions()) {
                QueryState->QueryStats.Executions.emplace_back().Swap(&execution);
            }
            QueryState->CpuTime += TDuration::MicroSeconds(subquery->GetWorkerCpuTimeUs());
            if (subquery->HasCompilation()) {
                const auto& compilation = subquery->GetCompilation();
                QueryState->CompileStats.FromCache &= compilation.GetFromCache();
                QueryState->CompileStats.GenericPlanHit &= compilation.GetFromCache();
                QueryState->CompileStats.DurationUs += compilation.GetDurationUs();
                QueryState->CompileStats.CpuTimeUs += compilation.GetCpuTimeUs();
            }
        }

        QueryState->QueryStats.LocksBrokenAsBreaker += ev->LocksBrokenAsBreaker;
        QueryState->QueryStats.LocksBrokenAsVictim += ev->LocksBrokenAsVictim;

        EmitBreakerLogs(ev);
        EmitDeferredBreakerLogs(ev);

        YDB_LOG_ENSURE(QueryState->TxCtx->TxManager);
        QueryState->ParticipantNodes = QueryState->TxCtx->TxManager->GetParticipantNodes();

        if (response->GetStatus() != Ydb::StatusIds::SUCCESS) {
            const auto executionType = ev->ExecutionType;

            YDB_LOG_DEBUG("TEvTxResponse has non-success status",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"currentTx", QueryState->CurrentTx},
                {"executionType", executionType},
                {"status", response->GetStatus()},
                {"traceId", TraceId()});

            auto status = response->GetStatus();
            TIssues issues;
            IssuesFromMessage(response->GetIssues(), issues);

            // Invalidate query cache on scheme/internal errors
            switch (status) {
                case Ydb::StatusIds::ABORTED: {
                    if (QueryState->TxCtx->TxManager->BrokenLocks()) {
                        auto brokenLockQuerySpanId = QueryState->TxCtx->TxManager->GetVictimQuerySpanId();
                        // Use TxManager's broken locks count as fallback when executer stats don't
                        // carry LocksBrokenAsVictim (e.g. lock invalidation detected via AddLock
                        // on STATUS_COMPLETED response where datashard TxStats lack victim count).
                        auto victimCount = ev->LocksBrokenAsVictim > 0
                            ? ev->LocksBrokenAsVictim
                            : QueryState->TxCtx->TxManager->GetBrokenLocksCount();
                        EmitVictimTliLog(brokenLockQuerySpanId, ev->BrokenLockQuerySpanId, victimCount);
                    }
                    break;
                }
                case Ydb::StatusIds::SCHEME_ERROR:
                case Ydb::StatusIds::INTERNAL_ERROR:
                    InvalidateQuery();
                    issues.AddIssue(YqlIssue(TPosition(), TIssuesIds::KIKIMR_QUERY_INVALIDATED,
                        TStringBuilder() << "Query invalidated on scheme/internal error during "
                            << executionType << " execution"));

                    // SCHEME_ERROR during execution is a soft (retriable) error, we abort query execution,
                    // invalidate query cache, and return ABORTED as retriable status.
                    if (status == Ydb::StatusIds::SCHEME_ERROR &&
                        executionType != TEvKqpExecuter::TEvTxResponse::EExecutionType::Scheme)
                    {
                        status = Ydb::StatusIds::ABORTED;
                    }

                    break;

                default:
                    break;
            }

            if (status == Ydb::StatusIds::ABORTED && QueryState->ExternalMvccVersion) {
                // A new attempt cannot restore a caller-owned snapshot that is no longer readable.
                for (const auto& issue : issues) {
                    WalkThroughIssues(issue, false, [&](const TIssue& nested, ui16) {
                        if (nested.GetCode() == TIssuesIds::KIKIMR_PRECONDITION_FAILED) {
                            status = Ydb::StatusIds::PRECONDITION_FAILED;
                        }
                    });
                }
            }

            ReplyQueryError(status, "", MessageFromIssues(issues));
            return;
        }

        YQL_ENSURE(QueryState);

        UpdateTempTablesState();

        LWTRACK(KqpSessionPhyQueryTxResponse, QueryState->Orbit, QueryState->CurrentTx, ev->ResultRowsCount);
        QueryState->QueryData->ClearPrunedParams();

        if (!ev->GetTxResults().empty()) {
            QueryState->QueryData->AddTxResults(QueryState->CurrentTx - 1, std::move(ev->GetTxResults()));
        }
        QueryState->QueryData->AddTxHolders(std::move(ev->GetTxHolders()));

        QueryState->TxCtx->AcceptIncomingSnapshot(ev->Snapshot);

        if (ev->CommitTimestamp) {
            QueryState->CommitTimestamp = std::move(ev->CommitTimestamp);
        }

        if (ev->LockHandle) {
            QueryState->TxCtx->LockHandle = std::move(ev->LockHandle);
        }

        if (!response->GetIssues().empty()){
            NYql::TIssues issues;
            NYql::IssuesFromMessage(response->GetIssues(), issues);
            FillQueryIssues(issues);
        }

        ExecuteOrDefer();
    }

    void HandleExecute(TEvKqpExecuter::TEvStreamData::TPtr& ev) {
        YQL_ENSURE(QueryState && QueryState->RequestActorId);
        YDB_LOG_DEBUG("Forwarded TEvStreamData",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"requestActorId", QueryState->RequestActorId},
            {"traceId", TraceId()});

        QueryState->QueryData->AddBuiltResultIndex(ev->Get()->Record.GetQueryResultIndex());

        TlsActivationContext->Send(ev->Forward(QueryState->RequestActorId));
    }

    void HandleExecute(TEvKqpExecuter::TEvStreamDataAck::TPtr& ev) {
        TlsActivationContext->Send(ev->Forward(ExecuterId));
    }

    void HandleExecute(TEvKqp::TEvAbortExecution::TPtr& ev) {
        auto& msg = ev->Get()->Record;

        YDB_LOG_INFO("Got TEvAbortExecution, send it to Executer",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"statusCode", NYql::NDqProto::StatusIds_StatusCode_Name(msg.GetStatusCode())},
            {"executerId", ExecuterId},
            {"traceId", TraceId()});

        auto issues = ev->Get()->GetIssues();
        TStringBuilder reason = TStringBuilder() << "Cancelling after " << (AppData()->MonotonicTimeProvider->Now() - QueryState->StartedAt).MilliSeconds() << "ms";
        if (QueryState->CompilationRunning) {
            reason << " during compilation";
        } else if (ExecuterId) {
            reason << " during execution";
        } else {
            reason << " in " << CurrentStateFuncName();
        }
        issues.AddIssue(reason);

        if (ExecuterId) {
            auto abortEv = MakeHolder<TEvKqp::TEvAbortExecution>(msg.GetStatusCode(), issues);
            Send(ExecuterId, abortEv.Release(), IEventHandle::FlagTrackDelivery);
        } else {
            ReplyQueryError(NYql::NDq::DqStatusToYdbStatus(msg.GetStatusCode()), "", MessageFromIssues(issues));
        }
    }

    void Handle(TEvKqpBuffer::TEvError::TPtr& ev) {
        auto& msg = *ev->Get();

        TString logMsg = TStringBuilder() << "got TEvKqpBuffer::TEvError in " << CurrentStateFuncName()
            << ", status: " << NYql::NDqProto::StatusIds_StatusCode_Name(msg.StatusCode) << " send to: " << ExecuterId << " from: " << ev->Sender;

        if (!QueryState || !QueryState->TxCtx || QueryState->TxCtx->BufferActorId != ev->Sender) {
            YDB_LOG_ERROR("Ignored error",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"logMsg", logMsg},
                {"traceId", TraceId()});
            return;
        } else {
            YDB_LOG_WARN("Buffer actor reported error",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"logMsg", logMsg},
                {"traceId", TraceId()});
        }

        if (ExecuterId) {
            Send(ExecuterId, NActors::NewEvent<TEvKqpBuffer::TEvError>(msg.StatusCode, std::move(msg.Issues), std::move(msg.Stats)), IEventHandle::FlagTrackDelivery);
        } else {
            // No executer to forward to; emit victim TLI stats directly since
            // ProcessExecuterResult (which normally handles this) won't be called.
            YDB_LOG_ENSURE(QueryState->TxCtx->TxManager);
            if (QueryState->TxCtx->TxManager->BrokenLocks()) {
                auto brokenLockQuerySpanId = QueryState->TxCtx->TxManager->GetVictimQuerySpanId();
                auto victimCount = QueryState->TxCtx->TxManager->GetBrokenLocksCount();
                EmitVictimTliLog(brokenLockQuerySpanId, std::nullopt, victimCount);
            }
            ReplyQueryError(NYql::NDq::DqStatusToYdbStatus(msg.StatusCode), logMsg, MessageFromIssues(msg.Issues));
        }
    }

    void HandleCleanup(TEvKqpBuffer::TEvError::TPtr& ev) {
        auto& msg = *ev->Get();

        TString logMsg = TStringBuilder() << "got TEvKqpBuffer::TEvError in " << CurrentStateFuncName()
            << ", status: " << NYql::NDqProto::StatusIds_StatusCode_Name(msg.StatusCode) << " send to: " << ExecuterId << " from: " << ev->Sender;

        if (CleanupCtx->TransactionsToBeAborted.empty()) {
            YDB_LOG_ERROR("Ignored error. TransactionsToBeAborted is empty",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"logMsg", logMsg},
                {"traceId", TraceId()});
        }

        YDB_LOG_ENSURE(ExecuterId); // ExecuterId can't be empty during cleanup if TransactionsToBeAborted is not empty.

        const auto& txCtx = CleanupCtx->TransactionsToBeAborted.front();
        YDB_LOG_ENSURE(txCtx);
        if (txCtx->BufferActorId != ev->Sender) {
            YDB_LOG_ERROR("Ignored error. Current BufferActorId is not sender",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"logMsg", logMsg},
                {"traceId", TraceId()});
            return;
        } else {
            YDB_LOG_WARN("Buffer actor reported error, forwarding to executer",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"logMsg", logMsg},
                {"traceId", TraceId()});
        }

        Send(ExecuterId, NActors::NewEvent<TEvKqpBuffer::TEvError>(msg.StatusCode, std::move(msg.Issues), std::move(msg.Stats)), IEventHandle::FlagTrackDelivery);
    }

    void CollectSystemViewQueryStats(const TKqpQueryStats* stats, TDuration queryDuration,
        const TString& database, ui64 requestUnits)
    {
        auto type = QueryState->GetType();
        switch (type) {
            case NKikimrKqp::QUERY_TYPE_SQL_DML:
            case NKikimrKqp::QUERY_TYPE_PREPARED_DML:
            case NKikimrKqp::QUERY_TYPE_SQL_SCAN:
            case NKikimrKqp::QUERY_TYPE_SQL_SCRIPT:
            case NKikimrKqp::QUERY_TYPE_SQL_SCRIPT_STREAMING:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY:
            case NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT: {
                TString text = QueryState->ExtractQueryText();
                if (!NKikimr::IsQueryWithSensitiveInfo(text)) {
                    auto userSID = QueryState->UserToken->GetUserSID();
                    CollectQueryStats(TlsActivationContext->AsActorContext(), stats, queryDuration, text,
                        userSID, QueryState->ParametersSize, database, type, requestUnits,
                        QueryState->RequestEv->GetTraceId());
                }
                break;
            }
            default:
                break;
        }
    }

    void FillSystemViewQueryStats(NKikimrKqp::TEvQueryResponse* record) {
        YQL_ENSURE(QueryState);
        auto* stats = &QueryState->QueryStats;

        stats->DurationUs = ((TInstant::Now() - QueryState->StartTime).MicroSeconds());
        stats->WorkerCpuTimeUs = (QueryState->GetCpuTime().MicroSeconds());
        stats->LocksBrokenAsBreaker = QueryState->QueryStats.LocksBrokenAsBreaker;
        stats->LocksBrokenAsVictim = QueryState->QueryStats.LocksBrokenAsVictim;
        if (const auto continueTime = QueryState->ContinueTime) {
            stats->QueuedTimeUs = (continueTime - QueryState->StartTime).MicroSeconds();
        }
        if (QueryState->CompileResult) {
            stats->Compilation.emplace();
            stats->Compilation->FromCache = QueryState->CompileStats.IsCacheHit();
            stats->Compilation->DurationUs = (QueryState->CompileStats.DurationUs);
            stats->Compilation->CpuTimeUs = (QueryState->CompileStats.CpuTimeUs);
            stats->Compilation->UsedNewRbo = QueryState->CompileResult->UsedNewRbo;
        }

        if (IsExecuteAction(QueryState->GetAction())) {
            auto ru = CalcRequestUnit(*stats);

            if (record != nullptr) {
                record->SetConsumedRu(ru);
            }

            if (!QueryState->RequestEv->ParentReportsSysViewStats) {
                CollectSystemViewQueryStats(stats, TInstant::Now() - QueryState->StartTime, QueryState->GetDatabase(), ru);
            }
        }
    }

    void FillStats(NKikimrKqp::TEvQueryResponse* record) {
        YQL_ENSURE(QueryState);
        // workaround to ensure that request was not transfered to worker.
        if (WorkerId || !QueryState->RequestEv) {
            return;
        }

        FillSystemViewQueryStats(record);

        auto *response = record->MutableResponse();
        auto requestInfo = TKqpRequestInfo(QueryState->UserRequestContext->TraceId, SessionId);

        if (IsExecuteAction(QueryState->GetAction())) {
            auto queryDuration = TDuration::MicroSeconds(QueryState->QueryStats.DurationUs);
            SlowLogQuery(TlsActivationContext->AsActorContext(), Config.Get(), requestInfo, queryDuration,
                record->GetYdbStatus(), QueryState->UserToken, QueryState->ParametersSize, record,
                [this]() { return this->QueryState->ExtractQueryText(); });
        }

        if (QueryState->ReportStats()) {
            auto stats = QueryState->QueryStats.ToProto();
            if (QueryState->GetStatsMode() >= Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL) {
                response->SetQueryPlan(SerializeAnalyzePlan(stats, QueryState->UserRequestContext->PoolId, Config->GetEnableCompilerOptimizations()));
                if (const auto compileResult = QueryState->CompileResult) {
                    if (const auto preparedQuery = compileResult->PreparedQuery) {
                        if (const auto& queryAst = preparedQuery->GetPhysicalQuery().GetQueryAst()) {
                            QueryState->QueryAst = queryAst;
                        }
                    }
                }
                response->SetQueryAst(QueryState->QueryAst);
            }
            response->MutableQueryStats()->Swap(&stats);
        }
    }


    template<class TEvRecord>
    void AddTrailingInfo(TEvRecord& record) {
        if (ShutdownState || AdministrativeTerminationReason) {
            YDB_LOG_DEBUG("Session is closing, set trailing metadata to request session shutdown",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            record.SetWorkerIsClosing(true);
        }
    }

    void FillTxInfo(NKikimrKqp::TQueryResponse* response) {
        YQL_ENSURE(QueryState);
        response->MutableTxMeta()->set_id(QueryState->TxId.GetValue().GetHumanStr());

        if (QueryState->TxCtx) {
            auto txInfo = QueryState->TxCtx->GetInfo();
            YDB_LOG_INFO("TxInfo",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"status", txInfo.Status},
                {"kind", txInfo.Kind},
                {"totalDuration", txInfo.TotalDuration.SecondsFloat()*1e3},
                {"serverDuration", txInfo.ServerDuration.SecondsFloat()*1e3},
                {"queriesCount", txInfo.QueriesCount},
                {"traceId", TraceId()});
            Counters->ReportTransaction(Settings.DbCounters, txInfo);
        }
    }

    void FillPoolId(NKikimrKqp::TQueryResponse* response) {
        YQL_ENSURE(QueryState);
        if (QueryState->UserRequestContext) {
            if (QueryState->UserRequestContext->PoolId.empty()) {
                response->SetEffectivePoolId(NResourcePool::DEFAULT_POOL_ID);
            } else {
                response->SetEffectivePoolId(QueryState->UserRequestContext->PoolId);
            }
        }
        if (!QueryState->RequestEv) {
            return;
        }
        if (auto updater = QueryState->RequestEv->GetWmSessionUpdater()) {
            const auto state = updater->GetState();
            response->SetWmState(NWorkloadManager::WmStateToProto(state));
            const auto classifiedBy = updater->GetClassifiedBy();
            if (!classifiedBy.empty()) {
                response->SetWmClassifiedBy(classifiedBy);
            }
        }
    }

    void UpdateQueryExecutionCounters() {
        auto now = TInstant::Now();
        auto queryDuration = now - QueryState->StartTime;

        Counters->ReportQueryLatency(Settings.DbCounters, QueryState->GetAction(), queryDuration);

        if (QueryState->MaxReadType == ETableReadType::FullScan) {
            Counters->ReportQueryWithFullScan(Settings.DbCounters);
        } else if (QueryState->MaxReadType == ETableReadType::Scan) {
            Counters->ReportQueryWithRangeScan(Settings.DbCounters);
        }

        auto& stats = QueryState->QueryStats;

        ui32 affectedShardsCount = 0;
        ui64 readBytesCount = 0;
        ui64 readRowsCount = 0;
        for (const auto& exec : stats.GetExecutions()) {
            for (const auto& table : exec.GetTables()) {
                affectedShardsCount = std::max(affectedShardsCount, table.GetAffectedPartitions());
                readBytesCount += table.GetReadBytes();
                readRowsCount += table.GetReadRows();
            }
        }

        Counters->ReportQueryAffectedShards(Settings.DbCounters, affectedShardsCount);
        Counters->ReportQueryReadRows(Settings.DbCounters, readRowsCount);
        Counters->ReportQueryReadBytes(Settings.DbCounters, readBytesCount);
        Counters->ReportQueryReadSets(Settings.DbCounters, stats.ReadSetsCount);
        Counters->ReportQueryMaxShardReplySize(Settings.DbCounters, stats.MaxShardReplySize);
        Counters->ReportQueryMaxShardProgramSize(Settings.DbCounters, stats.MaxShardProgramSize);
    }

    void ReplySuccess() {
        YQL_ENSURE(QueryState);
        auto resEv = std::make_unique<TEvKqp::TEvQueryResponse>();
        auto *record = &resEv->Record;
        auto *response = record->MutableResponse();

        if (QueryState->CompileResult) {
            AddQueryIssues(*response, QueryState->CompileResult->Issues);
        }

        AddQueryIssues(*response, QueryState->Issues);

        FillStats(record);

        if (QueryState->CommandTagName) {
            auto *extraInfo = response->MutableExtraInfo();
            auto* pgExtraInfo = extraInfo->MutablePgInfo();
            pgExtraInfo->SetCommandTag(*QueryState->CommandTagName);
        }

        if (QueryState->TxCtx) {
            QueryState->TxCtx->OnEndQuery();
        }

        if (QueryState->Commit) {
            TerminateBufferActor(QueryState->TxCtx);
            ResetTxState();
            Transactions.ReleaseTransaction(QueryState->TxId.GetValue());
            QueryState->TxId.Reset();
        }

        FillTxInfo(response);
        FillPoolId(response);

        if (QueryState->CommitTimestamp) {
            auto* ts = response->MutableCommitTimestamp();
            ts->set_plan_step(QueryState->CommitTimestamp->PlanStep);
            ts->set_tx_id(QueryState->CommitTimestamp->TxId);
        }

        UpdateQueryExecutionCounters();

        bool replyQueryId = false;
        bool replyQueryParameters = false;
        bool replyTopicOperations = false;

        switch (QueryState->GetAction()) {
            case NKikimrKqp::QUERY_ACTION_PREPARE:
                replyQueryId = true;
                replyQueryParameters = true;
                break;

            case NKikimrKqp::QUERY_ACTION_EXECUTE:
                replyQueryParameters = replyQueryId = QueryState->GetQueryKeepInCache();
                break;

            case NKikimrKqp::QUERY_ACTION_PARSE:
            case NKikimrKqp::QUERY_ACTION_VALIDATE:
                replyQueryParameters = true;
                break;

            case NKikimrKqp::QUERY_ACTION_TOPIC:
                replyTopicOperations = true;
                break;

            default:
                break;
        }

        if (replyQueryParameters) {
            YQL_ENSURE(QueryState->PreparedQuery);
            for (auto& param : QueryState->GetResultParams()) {
                *response->AddQueryParameters() = param;
            }
        }

        if (replyQueryId) {
            TString queryId;
            if (QueryState->CompileResult) {
                queryId = QueryState->CompileResult->Uid;
            }
            response->SetPreparedQuery(queryId);
        }

        if (replyTopicOperations) {
            if (HasTopicApiWriteOperations() && !HasKafkaApiWriteOperations()) {
                auto* w = response->MutableTopicOperations();
                auto* writeId = w->MutableWriteId();
                writeId->SetNodeId(SelfId().NodeId());
                writeId->SetKeyId(GetTopicWriteId());
            }
        }

        response->SetQueryDiagnostics(QueryState->ReplayMessage);

        // Result for scan query is sent directly to target actor.
        Y_ABORT_UNLESS(response->GetArena());
        if (QueryState->PreparedQuery) {
            auto& phyQuery = QueryState->PreparedQuery->GetPhysicalQuery();
            size_t trailingResultsCount = 0;
            for (size_t i = 0; i < phyQuery.ResultBindingsSize(); ++i) {
                if (QueryState->IsStreamResult()) {
                    if (QueryState->QueryData->HasTrailingTxResult(phyQuery.GetResultBindings(i))) {
                        auto ydbResult = QueryState->QueryData->GetYdbTxResult(
                            phyQuery.GetResultBindings(i), response->GetArena(),
                            QueryState->GetFormatsSettings(), {});

                        YQL_ENSURE(ydbResult);
                        ++trailingResultsCount;
                        YQL_ENSURE(trailingResultsCount <= 1);
                        response->AddYdbResults()->Swap(ydbResult);
                    }

                    continue;
                }

                TMaybe<ui64> effectiveRowsLimit = FillSettings.RowsLimitPerWrite;
                if (QueryState->PreparedQuery->GetResults(i).GetRowsLimit()) {
                    effectiveRowsLimit = QueryState->PreparedQuery->GetResults(i).GetRowsLimit();
                }

                auto* ydbResult = QueryState->QueryData->GetYdbTxResult(
                    phyQuery.GetResultBindings(i), response->GetArena(),
                    QueryState->GetFormatsSettings(), effectiveRowsLimit);
                response->AddYdbResults()->Swap(ydbResult);
            }
        }

        resEv->Record.SetYdbStatus(Ydb::StatusIds::SUCCESS);
        YDB_LOG_DEBUG("Create QueryResponse for action with SUCCESS status",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"action", QueryState->GetAction()},
            {"traceId", TraceId()});

        QueryResponse = std::move(resEv);


        ProcessNextStatementPart();
    }

    void ProcessNextStatementPart() {
        if (AdministrativeTerminationReason) {
            if (!QueryState->ProcessingLastStatementPart()) {
                ReplyQueryError(Ydb::StatusIds::CANCELLED, AdministrativeTerminationReason);
            } else {
                // Keep the result of a completed operation, including a committed write.
                Cleanup();
            }
            return;
        }
        if (ExecuteNextStatementPart()) {
            return;
        }

        Cleanup();
    }

    void ReplyQueryCompileError() {
        YQL_ENSURE(QueryState);
        QueryResponse = std::make_unique<TEvKqp::TEvQueryResponse>();
        FillCompileStatus(QueryState->CompileResult, QueryResponse->Record);

        auto txId = TTxId();
        if (QueryState->HasTxControl()) {
            const auto& txControl = QueryState->GetTxControl();
            if (txControl.tx_selector_case() == Ydb::Table::TransactionControl::kTxId) {
                txId = TTxId::FromString(txControl.tx_id());
            }
        }

        YDB_LOG_WARN("ReplyQueryCompileError, remove tx",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"status", QueryState->CompileResult->Status},
            {"issues", Join(", ", QueryResponse->Record.GetResponse().GetQueryIssues())},
            {"txId", txId.GetHumanStr()},
            {"traceId", TraceId()});

        if (auto ctx = Transactions.ReleaseTransaction(txId)) {
            ctx->Invalidate();
            Transactions.AddToBeAborted(std::move(ctx));
        }

        auto* record = &QueryResponse->Record;
        auto* response = record->MutableResponse();
        FillTxInfo(response);
        FillPoolId(response);
        record->SetConsumedRu(1);

        Cleanup(IsFatalError(record->GetYdbStatus()));
    }

    void ReplySplitError(TEvKqp::TEvSplitResponse* ev) {
        QueryResponse = std::make_unique<TEvKqp::TEvQueryResponse>();
        auto& record = QueryResponse->Record;

        record.SetYdbStatus(ev->Status);
        auto& response = *record.MutableResponse();
        AddQueryIssues(response, ev->Issues);

        auto txId = TTxId();
        if (auto ctx = Transactions.ReleaseTransaction(txId)) {
            ctx->Invalidate();
            Transactions.AddToBeAborted(std::move(ctx));
        }

        FillTxInfo(&response);
        FillPoolId(&response);

        Cleanup(false);
    }

    void ReplyProcessError(const TEvKqp::TEvQueryRequest::TPtr& request, Ydb::StatusIds::StatusCode ydbStatus,
            const TString& message)
    {
        ui64 proxyRequestId = request->Cookie;
        YDB_LOG_WARN("Reply query error",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"msg", message},
            {"proxyRequestId", proxyRequestId},
            {"traceId", TraceId()});
        auto response = std::make_unique<TEvKqp::TEvQueryResponse>();
        response->Record.SetYdbStatus(ydbStatus);
        if (request->TraceId) {
            response->Record.SetRejectionStage(NKikimrKqp::TEvQueryResponse::REJECTION_STAGE_SESSION);
        }
        auto issue = MakeIssue(NKikimrIssues::TIssuesIds::DEFAULT_ERROR, message);
        NYql::TIssues issues;
        issues.AddIssue(issue);
        NYql::IssuesToMessage(issues, response->Record.MutableResponse()->MutableQueryIssues());
        AddTrailingInfo(response->Record);

        NDataIntegrity::LogIntegrityTrails(
            request->Get()->GetTraceId(),
            request->Get()->GetAction(),
            request->Get()->GetType(),
            response,
            TlsActivationContext->AsActorContext()
        );

        Send(request->Sender, response.release(), 0, proxyRequestId);
    }

    void ReplyResolveError(const TEvKqpExecuter::TEvTableResolveStatus& ev) {
        QueryResponse = std::make_unique<TEvKqp::TEvQueryResponse>();
        auto& record = QueryResponse->Record;

        record.SetYdbStatus(ev.Status);
        auto& response = *record.MutableResponse();
        AddQueryIssues(response, ev.Issues);

        auto txId = TTxId();
        if (auto ctx = Transactions.ReleaseTransaction(txId)) {
            ctx->Invalidate();
            Transactions.AddToBeAborted(std::move(ctx));
        }

        FillTxInfo(&response);
        FillPoolId(&response);

        Cleanup(false);
    }

    void ReplyResolveError(const NShardResolver::TEvShardsResolveStatus& ev) {
        QueryResponse = std::make_unique<TEvKqp::TEvQueryResponse>();
        auto& record = QueryResponse->Record;

        record.SetYdbStatus(ev.Status);
        auto& response = *record.MutableResponse();
        AddQueryIssues(response, ev.Issues);

        auto txId = TTxId();
        if (auto ctx = Transactions.ReleaseTransaction(txId)) {
            ctx->Invalidate();
            Transactions.AddToBeAborted(std::move(ctx));
        }

        FillTxInfo(&response);
        FillPoolId(&response);

        Cleanup(false);
    }

    void ReplyBusy(TEvKqp::TEvQueryRequest::TPtr& ev) {
        ReplyProcessError(ev, Ydb::StatusIds::SESSION_BUSY, "Pending previous query completion");
    }

    static bool IsFatalError(const Ydb::StatusIds::StatusCode status) {
        switch (status) {
            case Ydb::StatusIds::INTERNAL_ERROR:
            case Ydb::StatusIds::BAD_SESSION:
                return true;
            default:
                return false;
        }
    }

    void Reply() {
        Y_ABORT_UNLESS(QueryState);
        YQL_ENSURE(Counters);

        auto& record = QueryResponse->Record;
        auto& response = *record.MutableResponse();
        const auto& status = record.GetYdbStatus();

        AddTrailingInfo(record);

        if (QueryState->KeepSession) {
            response.SetSessionId(SessionId);
        }

        EndQueryTraceSpan(QueryState->AdmissionSpan, status);
        EndQueryTraceSpan(QueryState->AcquireSnapshotSpan, status);
        auto& querySpan = QueryState->KqpSessionSpan;
        if (querySpan && QueryState->RequestEv) {
            AddQueryResultAttributes(querySpan, QueryState->TraceDescription, QueryState->QueryStats,
                CalcRequestUnit(QueryState->QueryStats), status,
                QueryState->GetStatsMode() >= Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL);
        }
        if (status == Ydb::StatusIds::SUCCESS) {
            if (QueryState) {
                if (QueryState->KqpSessionSpan) {
                    QueryState->KqpSessionSpan.EndOk();
                }
                LWTRACK(KqpSessionReplySuccess, QueryState->Orbit, record.GetArena() ? record.GetArena()->SpaceUsed() : 0);
            }
        } else {
            if (QueryState) {
                if (QueryState->KqpSessionSpan) {
                    QueryState->KqpSessionSpan.EndError(response.DebugString());
                }
                LWTRACK(KqpSessionReplyError, QueryState->Orbit, TStringBuilder() << status);
            }
        }

        const ui64 responseByteSize = record.ByteSize();
        Counters->ReportResponseStatus(Settings.DbCounters, responseByteSize, record.GetYdbStatus());
        for (auto& issue : record.GetResponse().GetQueryIssues()) {
            Counters->ReportIssues(Settings.DbCounters, CachedIssueCounters, issue);
        }

        NDataIntegrity::LogIntegrityTrails(
            QueryState->UserRequestContext->TraceId,
            QueryState->GetAction(),
            QueryState->GetType(),
            QueryResponse,
            TlsActivationContext->AsActorContext()
        );

        KQP_REQ_LOG(TLogQuery::Completed(*QueryState, record, responseByteSize));

        Send<ESendingType::Tail>(QueryState->Sender, QueryResponse.release(), 0, QueryState->ProxyRequestId);
        YDB_LOG_DEBUG("Sent query response back to proxy",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"proxyRequestId", QueryState->ProxyRequestId},
            {"proxyId", QueryState->Sender},
            {"traceId", TraceId()});

        if (IsFatalError(status)) {
            YDB_LOG_NOTICE("SessionActor destroyed",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"status", status},
                {"traceId", TraceId()});
            Counters->ReportSessionActorClosedError(Settings.DbCounters);
        }
    }

    void FillCompileStatus(const TKqpCompileResult::TConstPtr& compileResult,
        NKikimrKqp::TEvQueryResponse& ev)
    {
        ev.SetYdbStatus(compileResult->Status);

        auto& response = *ev.MutableResponse();
        AddQueryIssues(response, compileResult->Issues);

        if (compileResult->Status == Ydb::StatusIds::SUCCESS) {
            response.SetPreparedQuery(compileResult->Uid);

            auto& preparedQuery = compileResult->PreparedQuery;
            for (auto& param : QueryState->GetResultParams()) {
                *response.AddQueryParameters() = param;
            }

            response.SetQueryPlan(preparedQuery->GetPhysicalQuery().GetQueryPlan());
            response.SetQueryAst(preparedQuery->GetPhysicalQuery().GetQueryAst());
            response.SetQueryDiagnostics(QueryState->ReplayMessage);

            const auto& phyQuery = QueryState->PreparedQuery->GetPhysicalQuery();
            FillColumnsMeta(phyQuery, response);
        } else {
            if (compileResult->Status == Ydb::StatusIds::TIMEOUT && QueryState->QueryDeadlines.CancelAt) {
                // The compile timeout cause cancelation execution of request.
                // So in case of cancel after we can reply with canceled status
                ev.SetYdbStatus(Ydb::StatusIds::CANCELLED);
            }

            auto& preparedQuery = compileResult->PreparedQuery;
            if (preparedQuery && QueryState->ReportStats() && QueryState->GetStatsMode() >= Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL) {
                response.SetQueryAst(preparedQuery->GetPhysicalQuery().GetQueryAst());
            }
        }
    }

    void RememberAdministrativeTermination(const TEvKqp::TEvCloseSessionRequest& event) {
        const auto& request = event.Record.GetRequest();
        if (request.GetAdministrative() && !AdministrativeTerminationReason) {
            AdministrativeTerminationReason = request.GetTerminationReason();
        }
    }

    void HandleReady(TEvKqp::TEvCloseSessionRequest::TPtr& ev) {
        RememberAdministrativeTermination(*ev->Get());
        YDB_LOG_INFO("Session closed due to explicit close event",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"traceId", TraceId()});
        Counters->ReportSessionActorClosedRequest(Settings.DbCounters);
        CleanupAndPassAway();
    }

    void HandleExecute(TEvKqp::TEvCloseSessionRequest::TPtr& ev) {
        YQL_ENSURE(QueryState);
        RememberAdministrativeTermination(*ev->Get());
        QueryState->KeepSession = false;
        if (AdministrativeTerminationReason) {
            if (ExecuterId) {
                // Use the existing cancellation protocol: an irreversible write may finish first.
                Send(ExecuterId, new TEvKqp::TEvAbortExecution(
                    NYql::NDqProto::StatusIds::CANCELLED, AdministrativeTerminationReason),
                    IEventHandle::FlagTrackDelivery);
            } else {
                ReplyQueryError(Ydb::StatusIds::CANCELLED, AdministrativeTerminationReason);
            }
            return;
        }
        {
            auto abort = MakeHolder<NYql::NDq::TEvDq::TEvAbortExecution>(NYql::NDqProto::StatusIds::CANCELLED, "Query execution is cancelled because session was requested to be closed.");
            Send(SelfId(), abort.Release());
        }
    }

    void HandleCleanup(TEvKqp::TEvCloseSessionRequest::TPtr& ev) {
        RememberAdministrativeTermination(*ev->Get());
        YQL_ENSURE(CleanupCtx);
        if (!CleanupCtx->Final) {
            YQL_ENSURE(QueryState);
            QueryState->KeepSession = false;
        }
    }

    void Handle(TEvKqp::TEvInitiateSessionShutdown::TPtr& ev) {
        if (!ShutdownState) {
            YDB_LOG_NOTICE("Started session shutdown",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            ShutdownState = TSessionShutdownState(ev->Get()->SoftTimeoutMs, ev->Get()->HardTimeoutMs);
            ScheduleNextShutdownTick();
        }
    }

    void ScheduleNextShutdownTick() {
        Schedule(TDuration::MilliSeconds(ShutdownState->GetNextTickMs()), NActors::NewEvent<TEvKqp::TEvContinueShutdown>());
    }

    void Handle(TEvKqp::TEvContinueShutdown::TPtr&) {
        YQL_ENSURE(ShutdownState);
        ShutdownState->MoveToNextState();
        if (ShutdownState->HardTimeoutReached()) {
            YDB_LOG_NOTICE("Reached hard shutdown timeout",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
            Send(SelfId(), new TEvKqp::TEvCloseSessionRequest());
        } else {
            ScheduleNextShutdownTick();
            YDB_LOG_INFO("Schedule next shutdown tick",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"traceId", TraceId()});
        }
    }

    void SendRollbackRequest(TKqpTransactionContext* txCtx) {
        if (QueryState) {
            LWTRACK(KqpSessionSendRollback, QueryState->Orbit, QueryState->CurrentTx);
        }

        auto allocPtr = std::make_shared<TTxAllocatorState>(AppData()->FunctionRegistry,
            AppData()->TimeProvider, AppData()->RandomProvider);
        auto request = PreparePhysicalRequest(nullptr, allocPtr);

        request.LocksOp = ELocksOp::Rollback;
        SendToExecuter(txCtx, std::move(request), true);
    }

    void ResetTxState() {
        if (QueryState->TxCtx) {
            QueryState->TxCtx->ClearDeferredEffects();
            QueryState->TxCtx->LockHandle = NLongTxService::TLockHandle();
            QueryState->TxCtx->Finish();
            QueryState->ResetSnapshotOnCleanup = false;
        }
    }

    void CleanupAndPassAway() {
        Cleanup(true);
    }

    void Cleanup(bool isFinal = false) {
        isFinal = isFinal || QueryState && !QueryState->KeepSession;

        if (QueryState && QueryState->TxCtx) {
            auto& txCtx = QueryState->TxCtx;
            if (QueryState->ResetSnapshotOnCleanup) {
                txCtx->SnapshotHandle = {};
                QueryState->ResetSnapshotOnCleanup = false;
            } else if (isFinal) {
                // Drop snapshot handle early
                txCtx->SnapshotHandle.Handle = NKqp::TSnapshotHandle();
            }
            if (txCtx->IsInvalidated()) {
                Transactions.AddToBeAborted(txCtx);
                Transactions.ReleaseTransaction(QueryState->TxId.GetValue());
            }
            DiscardPersistentSnapshot(txCtx->SnapshotHandle);
        }

        if (isFinal)
            Counters->ReportSessionActorClosedRequest(Settings.DbCounters);

        if (isFinal) {
            // no longer intrested in any compilation responses
            CompilationCookie->store(false);
        }

        if (isFinal) {
            Transactions.FinalCleanup();
            Counters->ReportTxAborted(Settings.DbCounters, Transactions.ToBeAbortedSize());
        }

        auto workerId = WorkerId;
        if (WorkerId) {
            auto ev = std::make_unique<TEvKqp::TEvCloseSessionRequest>();
            ev->Record.MutableRequest()->SetSessionId(SessionId);
            Send(*WorkerId, ev.release());
            WorkerId.reset();

            YQL_ENSURE(!CleanupCtx);
            CleanupCtx.reset(new TKqpCleanupCtx);
            CleanupCtx->IsWaitingForWorkerToClose = true;
        }

        if (Transactions.ToBeAbortedSize()) {
            if (!CleanupCtx)
                CleanupCtx.reset(new TKqpCleanupCtx);
            CleanupCtx->Final = isFinal;
            CleanupCtx->TransactionsToBeAborted = Transactions.ReleaseToBeAborted();
            SendRollbackRequest(CleanupCtx->TransactionsToBeAborted.front().Get());
        }

        if (QueryState && QueryState->PoolHandlerActor) {
            if (!CleanupCtx) {
                CleanupCtx.reset(new TKqpCleanupCtx);
            }
            CleanupCtx->Final = isFinal;
            CleanupCtx->IsWaitingForWorkloadServiceCleanup = true;

            const auto& stats = QueryState->QueryStats;
            auto event = NActors::MakeEventUnique<NWorkloadManager::TEvCleanupRequest>(
                QueryState->UserRequestContext->DatabaseId, SessionId, QueryState->UserRequestContext->PoolId,
                TDuration::MicroSeconds(stats.DurationUs), TDuration::MicroSeconds(stats.WorkerCpuTimeUs)
            );

            auto forwardId = NWorkloadManager::MakeServiceId(SelfId().NodeId());
            Send(IEventHandle::Create(*QueryState->PoolHandlerActor, SelfId(), event.release(), IEventHandle::FlagForwardOnNondelivery, 0, &forwardId));
            QueryState->PoolHandlerActor = Nothing();
        }

        if (QueryState && QueryState->IsSingleNodeExecution()) {
            Counters->TotalSingleNodeReqCount->Inc();
            if (!QueryState->IsLocalExecution(SelfId().NodeId())) {
                Counters->NonLocalSingleNodeReqCount->Inc();
            }
        }

        YDB_LOG(QueryState && QueryState->IsWarmupCompilation_ ? PRI_DEBUG : PRI_INFO, "Cleanup start",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"isFinal", isFinal},
            {"hasCleanupCtx", bool{CleanupCtx}},
            {"transactionsToBeAbortedSize", CleanupCtx ? CleanupCtx->TransactionsToBeAborted.size() : 0},
            {"workerId", workerId ? *workerId : TActorId()},
            {"workloadServiceCleanup", CleanupCtx ? CleanupCtx->IsWaitingForWorkloadServiceCleanup : false},
            {"traceId", TraceId()});
        if (CleanupCtx) {
            CleanupCtx->Final = isFinal;
            Become(&TKqpSessionActor::CleanupState);
        } else {
            EndCleanup(isFinal);
        }
    }

    void HandleCleanup(TEvKqp::TEvCloseSessionResponse::TPtr&) {
        CleanupCtx->IsWaitingForWorkerToClose = false;
        if (CleanupCtx->CleanupFinished()) {
            EndCleanup(CleanupCtx->Final);
        }
    }

    void HandleNoop(TEvents::TEvUndelivered::TPtr& ev) {
        // outdated TEvUndelivered from another executer.
        // it this case we should just ignore the event.
        Y_ENSURE(ExecuterId != ev->Sender);
    }

    void HandleCleanup(TEvKqpExecuter::TEvTxResponse::TPtr& ev) {
        if (ev->Sender != ExecuterId) {
            return;
        }
        if (QueryState) {
            FinishCurrentExecutionStats(*ev->Get());
            QueryState->Orbit = std::move(ev->Get()->Orbit);
        }
        ExecuterId = {};

        auto& response = ev->Get()->Record.GetResponse();
        if (response.GetStatus() != Ydb::StatusIds::SUCCESS) {
            TIssues issues;
            IssuesFromMessage(response.GetIssues(), issues);
            YDB_LOG_ERROR("Failed to cleanup",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"issues", issues},
                {"traceId", TraceId()});

            for (const auto& txCtx : CleanupCtx->TransactionsToBeAborted) {
                YDB_LOG_ENSURE(txCtx);
                // Terminate BufferActors without waiting
                TerminateBufferActor(txCtx);
            }
            CleanupCtx->TransactionsToBeAborted.clear();

            EndCleanup(CleanupCtx->Final);
            return;
        }

        YQL_ENSURE(CleanupCtx);
        CleanupCtx->TransactionsToBeAborted.pop_front();
        if (CleanupCtx->TransactionsToBeAborted.size()) {
            SendRollbackRequest(CleanupCtx->TransactionsToBeAborted.front().Get());
        } else if (CleanupCtx->CleanupFinished()) {
            EndCleanup(CleanupCtx->Final);
        }
    }

    void HandleCleanup(NWorkloadManager::TEvCleanupResponse::TPtr& ev) {
        YQL_ENSURE(CleanupCtx);
        CleanupCtx->IsWaitingForWorkloadServiceCleanup = false;

        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS && ev->Get()->Status != Ydb::StatusIds::NOT_FOUND) {
            YDB_LOG_ERROR("Failed to cleanup workload service",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"status", ev->Get()->Status},
                {"issues", ev->Get()->Issues.ToOneLineString()},
                {"traceId", TraceId()});
        }

        if (CleanupCtx->CleanupFinished()) {
            EndCleanup(CleanupCtx->Final);
        }
    }

    void EndCleanup(bool isFinal) {
        YDB_LOG_DEBUG("EndCleanup",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"isFinal", isFinal},
            {"traceId", TraceId()});

        if (QueryState && !QueryResponse) {
            QueryResponse = std::make_unique<TEvKqp::TEvQueryResponse>();
            QueryResponse->Record.SetYdbStatus(Ydb::StatusIds::CANCELLED);
        }
        if (QueryResponse) {
            Reply();
        }

        if (CleanupCtx)
            Counters->ReportSessionActorCleanupLatency(Settings.DbCounters, TInstant::Now() - CleanupCtx->Start);

        if (isFinal) {
            auto userToken = QueryState ? QueryState->UserToken : TIntrusiveConstPtr<NACLib::TUserToken>();
            Become(&TKqpSessionActor::FinalCleanupState);

            YDB_LOG_DEBUG("Cleanup temp tables",
                {"marker", "KQPSA"},
                {"logPrefix", LogPrefix()},
                {"tempTablesSize", TempTablesState.TempTables.size()},
                {"traceId", TraceId()});
            auto tempTablesManager = CreateKqpTempTablesManager(
                std::move(TempTablesState), std::move(userToken), SelfId(), Settings.Database);

            RegisterWithSameMailbox(tempTablesManager);
            return;
        } else {
            CleanupCtx.reset();
            ExecuterId = TActorId{};
            bool doNotKeepSession = QueryState && !QueryState->KeepSession;
            QueryState.reset();
            QueryClassifier.reset();
            if (doNotKeepSession) {
                // TEvCloseSessionRequest was received in final=false CleanupState, so actor should rerun Cleanup with final=true
                CleanupAndPassAway();
            } else {
                Become(&TKqpSessionActor::ReadyState);
            }
        }
    }

    template<class T>
    static google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage> MessageFromIssues(const T& issues) {
        google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage> issueMessage;
        for (const auto& i : issues) {
            IssueToMessage(i, issueMessage.Add());
        }
        return issueMessage;
    }

    void ReplyQueryError(Ydb::StatusIds::StatusCode ydbStatus,
        const TString& message, std::optional<google::protobuf::RepeatedPtrField<Ydb::Issue::IssueMessage>> issues = {})
    {
        // DEBUG, not WARN: the [REQ_JSON] completed envelope already carries
        // status/issues/trace_id at WARN on failure (see kqp_log_query.cpp).
        YDB_LOG_DEBUG("Create QueryResponse for error on request",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"msg", message},
            {"status", ydbStatus},
            {"issues", issues ? Join(", ", *issues) : TString()},
            {"traceId", TraceId()});
        QueryResponse = std::make_unique<TEvKqp::TEvQueryResponse>();
        QueryResponse->Record.SetYdbStatus(ydbStatus);

        auto* response = QueryResponse->Record.MutableResponse();

        Y_ENSURE(QueryState);
        if (QueryState->CompileResult) {
            AddQueryIssues(*response, QueryState->CompileResult->Issues);
        }

        FillStats(&QueryResponse->Record);

        if (issues) {
            for (auto& i : *issues) {
                response->AddQueryIssues()->Swap(&i);
            }
        }

        if (message) {
            IssueToMessage(TIssue{message}, response->AddQueryIssues());
        }

        if (QueryState->TxCtx) {
            QueryState->TxCtx->OnEndQuery();
            QueryState->TxCtx->Invalidate();
        }

        FillTxInfo(response);
        FillPoolId(response);

        FinishCurrentExecutionStats();
        ExecuterId = TActorId{};
        Cleanup(IsFatalError(ydbStatus));
    }

    void Handle(TEvKqp::TEvCancelQueryRequest::TPtr& ev) {
        {
            auto abort = MakeHolder<NYql::NDq::TEvDq::TEvAbortExecution>(NYql::NDqProto::StatusIds::CANCELLED, "Request was canceled");
            Send(SelfId(), abort.Release());
        }

        {
            auto resp = MakeHolder<TEvKqp::TEvCancelQueryResponse>();
            resp->Record.SetStatus(Ydb::StatusIds::SUCCESS);
            Send(ev->Sender, resp.Release(), 0, ev->Cookie);
        }
    }

    void HandleFinalCleanup(TEvents::TEvGone::TPtr&) {
        auto lifeSpan = TInstant::Now() - CreationTime;
        Counters->ReportSessionActorFinished(Settings.DbCounters, lifeSpan);
        Counters->ReportQueriesPerSessionActor(Settings.DbCounters, QueryId);

        auto closeEv = std::make_unique<TEvKqp::TEvCloseSessionResponse>();
        closeEv->Record.SetStatus(Ydb::StatusIds::SUCCESS);
        closeEv->Record.MutableResponse()->SetSessionId(SessionId);
        closeEv->Record.MutableResponse()->SetClosed(true);
        Send(Owner, closeEv.release());

        YDB_LOG_DEBUG("Session actor destroyed",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"traceId", TraceId()});
        PassAway();
    }

    void HandleFinalCleanup(TEvKqp::TEvQueryRequest::TPtr& ev) {
        if (AdministrativeTerminationReason) {
            ReplyProcessError(ev, Ydb::StatusIds::CANCELLED, AdministrativeTerminationReason);
        } else {
            ReplyProcessError(ev, Ydb::StatusIds::BAD_SESSION, "Session is under shutdown");
        }
    }

    void HandleFinalCleanup(TEvKqp::TEvCloseSessionRequest::TPtr& ev) {
        RememberAdministrativeTermination(*ev->Get());
    }

    STFUNC(ReadyState) {
        try {
            switch (ev->GetTypeRewrite()) {
                // common event handles for all states.
                hFunc(TEvents::TEvWakeup, PublishCurrentQueryStats);
                hFunc(TEvKqp::TEvInitiateSessionShutdown, Handle);
                hFunc(TEvKqp::TEvContinueShutdown, Handle);
                hFunc(TEvKqpSnapshot::TEvCreateSnapshotResponse, Handle);
                hFunc(TEvKqp::TEvQueryRequest, Handle);

                hFunc(TEvKqp::TEvCloseSessionRequest, HandleReady);
                hFunc(TEvKqp::TEvCancelQueryRequest, Handle);

                // forgotten messages from previous aborted request
                hFunc(TEvKqp::TEvCompileResponse, HandleNoop);
                hFunc(TEvKqp::TEvSplitResponse, HandleNoop);
                hFunc(TEvKqpExecuter::TEvTxResponse, HandleNoop);
                hFunc(TEvKqpExecuter::TEvExecuterProgress, HandleNoop)
                hFunc(TEvKqpExecuter::TEvCurrentExecutionStats, HandleNoop);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleNoop);
                hFunc(TEvents::TEvUndelivered, HandleNoop);
                hFunc(NWorkloadManager::TEvContinueRequest, HandleNoop);
                // message from KQP proxy in case of our reply just after kqp proxy timer tick
                hFunc(NYql::NDq::TEvDq::TEvAbortExecution, HandleNoop);
                // A finished request's client may be lost after we already replied and
                // returned to ReadyState. There is nothing to cancel anymore, so ignore it
                // instead of treating it as an internal error (which would needlessly tear
                // down an otherwise healthy long session). CleanupState ignores it likewise.
                hFunc(NGRpcService::TEvClientLost, HandleNoop);
                hFunc(TEvKqpBuffer::TEvError, Handle);
                hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, HandleNoop);

            default:
                UnexpectedEvent("ReadyState", ev);
            }
        } catch (const TRequestFail& ex) {
            ReplyQueryError(ex.Status, ex.what(), ex.Issues);
        } catch (const yexception& ex) {
            InternalError(ex.what());
        } catch (const TMemoryLimitExceededException&) {
            ReplyQueryError(Ydb::StatusIds::INTERNAL_ERROR,
                BuildMemoryLimitExceptionMessage());
        }
    }

    STATEFN(ExecuteState) {
        try {
            switch (ev->GetTypeRewrite()) {
                // common event handles for all states.
                hFunc(TEvents::TEvWakeup, PublishCurrentQueryStats);
                hFunc(TEvKqp::TEvInitiateSessionShutdown, Handle);
                hFunc(TEvKqp::TEvContinueShutdown, Handle);
                hFunc(TEvKqpSnapshot::TEvCreateSnapshotResponse, Handle);
                hFunc(TEvKqp::TEvQueryRequest, Handle);
                hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, Handle);

                hFunc(TEvents::TEvUndelivered, Handle);
                hFunc(NWorkloadManager::TEvContinueRequest, Handle);
                hFunc(TEvKqpExecuter::TEvTxResponse, HandleExecute);
                hFunc(TEvKqpExecuter::TEvExecuterProgress, HandleExecute)
                hFunc(TEvKqpExecuter::TEvCurrentExecutionStats, HandleExecute);

                hFunc(TEvKqpExecuter::TEvStreamData, HandleExecute);
                hFunc(TEvKqpExecuter::TEvStreamDataAck, HandleExecute);

                hFunc(NYql::NDq::TEvDq::TEvAbortExecution, HandleExecute);
                hFunc(TEvKqpBuffer::TEvError, Handle);

                hFunc(TEvKqp::TEvCloseSessionRequest, HandleExecute);
                hFunc(NGRpcService::TEvClientLost, HandleClientLost);
                hFunc(TEvKqp::TEvCancelQueryRequest, Handle);

                // forgotten messages from previous aborted request
                hFunc(TEvKqp::TEvCompileResponse, Handle);
                hFunc(TEvKqp::TEvSplitResponse, Handle);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);

                // always come from WorkerActor
                hFunc(TEvKqp::TEvQueryResponse, ForwardResponse);
            default:
                UnexpectedEvent("ExecuteState", ev);
            }
        } catch (const TRequestFail& ex) {
            ReplyQueryError(ex.Status, ex.what(), ex.Issues);
        } catch (const yexception& ex) {
            InternalError(ex.what());
        } catch (const TMemoryLimitExceededException&) {
            ReplyQueryError(Ydb::StatusIds::UNDETERMINED,
                BuildMemoryLimitExceptionMessage());
        }
    }

    // optional -- only if there were any TransactionsToBeAborted
    STATEFN(CleanupState) {
        try {
            switch (ev->GetTypeRewrite()) {
                // common event handles for all states.
                hFunc(TEvents::TEvWakeup, PublishCurrentQueryStats);
                hFunc(TEvKqp::TEvInitiateSessionShutdown, Handle);
                hFunc(TEvKqp::TEvContinueShutdown, Handle);
                hFunc(TEvKqpSnapshot::TEvCreateSnapshotResponse, Handle);
                hFunc(TEvKqp::TEvQueryRequest, Handle);

                hFunc(TEvKqpExecuter::TEvTxResponse, HandleCleanup);
                hFunc(NWorkloadManager::TEvCleanupResponse, HandleCleanup);

                hFunc(TEvKqp::TEvCloseSessionRequest, HandleCleanup);
                hFunc(NGRpcService::TEvClientLost, HandleNoop);
                hFunc(TEvKqp::TEvCancelQueryRequest, HandleNoop);

                // forgotten messages from previous aborted request
                hFunc(TEvKqp::TEvCompileResponse, HandleNoop);
                hFunc(TEvKqp::TEvSplitResponse, HandleNoop);
                hFunc(NYql::NDq::TEvDq::TEvAbortExecution, HandleNoop);
                hFunc(TEvKqpBuffer::TEvError, HandleCleanup);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleNoop);
                hFunc(TEvents::TEvUndelivered, HandleNoop);
                hFunc(TEvTxUserProxy::TEvAllocateTxIdResult, HandleNoop);
                hFunc(TEvKqpExecuter::TEvStreamData, HandleNoop);
                hFunc(NWorkloadManager::TEvContinueRequest, HandleNoop);

                // always come from WorkerActor
                hFunc(TEvKqp::TEvCloseSessionResponse, HandleCleanup);
                hFunc(TEvKqp::TEvQueryResponse, HandleNoop);
                hFunc(TEvKqpExecuter::TEvExecuterProgress, HandleNoop)
                hFunc(TEvKqpExecuter::TEvCurrentExecutionStats, HandleExecute);
            default:
                UnexpectedEvent("CleanupState", ev);
            }
        } catch (const yexception& ex) {
            InternalError(ex.what());
        } catch (const TMemoryLimitExceededException&) {
            ReplyQueryError(Ydb::StatusIds::INTERNAL_ERROR,
                BuildMemoryLimitExceptionMessage());
        }
    }

    STATEFN(FinalCleanupState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvents::TEvGone, HandleFinalCleanup);
                hFunc(TEvents::TEvUndelivered, HandleNoop);
                hFunc(TEvKqpSnapshot::TEvCreateSnapshotResponse, Handle);
                hFunc(NWorkloadManager::TEvContinueRequest, HandleNoop);
                hFunc(TEvKqp::TEvQueryRequest, HandleFinalCleanup);
                hFunc(TEvKqp::TEvCloseSessionRequest, HandleFinalCleanup);
            }
        } catch (const yexception& ex) {
            InternalError(ex.what());
        } catch (const TMemoryLimitExceededException&) {
            ReplyQueryError(Ydb::StatusIds::INTERNAL_ERROR,
                BuildMemoryLimitExceptionMessage());
        }
    }

private:

    TString CurrentStateFuncName() const {
        const auto& func = CurrentStateFunc();
        if (func == &TThis::ReadyState) {
            return "ReadyState";
        } else if (func == &TThis::ExecuteState) {
            return "ExecuteState";
        } else if (func == &TThis::CleanupState) {
            return "CleanupState";
        } else if (func == &TThis::FinalCleanupState) {
            return "FinalCleanupState";
        } else {
            return "unknown state";
        }
    }

    void UnexpectedEvent(const TString& state, TAutoPtr<NActors::IEventHandle>& ev) {
        InternalError(TStringBuilder() << "TKqpSessionActor in state " << state << " received unexpected event " <<
                ev->GetTypeName() << Sprintf("(0x%08" PRIx32 ")", ev->GetTypeRewrite()) << " sender: " << ev->Sender);
    }

    void InternalError(const TString& message) {
        YDB_LOG_ERROR("Internal error",
            {"marker", "KQPSA"},
            {"logPrefix", LogPrefix()},
            {"message", message},
            {"traceId", TraceId()});
        if (QueryState) {
            ReplyQueryError(Ydb::StatusIds::INTERNAL_ERROR, message);
        } else {
            CleanupAndPassAway();
        }
    }

    TString BuildMemoryLimitExceptionMessage() const {
        if (QueryState && QueryState->TxCtx) {
            return TStringBuilder() << "Memory limit exception at " << CurrentStateFuncName()
                << ", current limit is " << QueryState->TxCtx->TxAlloc->Alloc->GetLimit() << " bytes.";
        } else {
            return TStringBuilder() << "Memory limit exception at " << CurrentStateFuncName();
        }
    }

    void ProcessTopicOps(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        YQL_ENSURE(ev->Get()->Request);
        if (ev->Get()->Request->Cookie < QueryId) {
            return;
        }

        NSchemeCache::TSchemeCacheNavigate* response = ev->Get()->Request.Get();

        Ydb::StatusIds_StatusCode status;
        TString message;

        if (QueryState->IsAccessDenied(*response, message)) {
            ythrow TRequestFail(Ydb::StatusIds::UNAUTHORIZED) << message;
        }
        if (QueryState->HasErrors(*response, message)) {
            ythrow TRequestFail(Ydb::StatusIds::SCHEME_ERROR) << message;
        }

        QueryState->TopicOperations.ProcessSchemeCacheNavigate(response->ResultSet, status, message);
        if (status != Ydb::StatusIds::SUCCESS) {
            ythrow TRequestFail(status) << message;
        }

        if (!QueryState->TryMergeTopicOffsets(QueryState->TopicOperations, message)) {
            ythrow TRequestFail(Ydb::StatusIds::BAD_REQUEST) << message;
        }

        QueryState->TxCtx->TopicOperations.CacheSchemeCacheNavigate(response->ResultSet);

        if (HasTopicWriteOperations() && !HasTopicApiWriteOperations() && !HasKafkaApiWriteOperations()
            && !HasDeferredPublicationOperations()) {
            Send(MakeTxProxyID(), NActors::NewEvent<TEvTxUserProxy::TEvAllocateTxId>(), 0, QueryState->QueryId);
            return;
        }

        ReplySuccess();
    }

    void Handle(TEvTxUserProxy::TEvAllocateTxIdResult::TPtr& ev) {
        if (CurrentStateFunc() != &TThis::ExecuteState || ev->Cookie < QueryId) {
            return;
        }

        YQL_ENSURE(QueryState);
        YQL_ENSURE(QueryState->GetAction() == NKikimrKqp::QUERY_ACTION_TOPIC);

        SetTopicWriteId(NLongTxService::TLockHandle(ev->Get()->TxId, TActivationContext::ActorSystem()));

        ReplySuccess();
    }

    bool HasTopicWriteOperations() const {
        return QueryState->TxCtx->TopicOperations.HasWriteOperations();
    }

    bool HasKafkaApiWriteOperations() const {
        return QueryState->TxCtx->TopicOperations.HasKafkaOperations() && QueryState->TxCtx->TopicOperations.HasWriteOperations();
    }

    bool HasTopicApiWriteOperations() const {
        return QueryState->TxCtx->TopicOperations.HasWriteId();
    }

    bool HasDeferredPublicationOperations() const {
        return QueryState->TxCtx->TopicOperations.HasDeferredPublicationOperations();
    }

    ui64 GetTopicWriteId() const {
        return QueryState->TxCtx->TopicOperations.GetWriteId();
    }

    void SetTopicWriteId(NLongTxService::TLockHandle handle) {
        QueryState->TxCtx->TopicOperations.SetWriteId(std::move(handle));
    }

    void TerminateBufferActor(TIntrusivePtr<TKqpTransactionContext> ctx) {
        if (ctx && ctx->BufferActorId) {
            Send(ctx->BufferActorId, NActors::NewEvent<TEvKqpBuffer::TEvTerminate>());
            ctx->BufferActorId = {};
        }
    }

    bool OnUnhandledException(const std::exception_ptr& exception) override {
        try {
            if (exception) {
                std::rethrow_exception(exception);
            }
        } catch (const TRequestFail& ex) {
            ReplyQueryError(ex.Status, ex.what(), ex.Issues);
            return true;
        } catch (const yexception& ex) {
            InternalError(ex.what());
            return true;
        } catch (const TMemoryLimitExceededException&) {
            ReplyQueryError(Ydb::StatusIds::UNDETERMINED,
                BuildMemoryLimitExceptionMessage());
            return true;
        }

        return false;
    }

    bool OnUnhandledException(const std::exception&) override {
        return false;
    }

private:
    TActorId Owner;
    TKqpQueryCachePtr QueryCache;
    const bool CountPlanUsageInSession;
    TString SessionId;

    std::shared_ptr<NKikimr::NKqp::NRm::IKqpResourceManager> ResourceManager_;
    std::shared_ptr<NKikimr::NKqp::NComputeActor::IKqpNodeComputeActorFactory> CaFactory_;
    // cached lookups to issue counters
    THashMap<ui32, ::NMonitoring::TDynamicCounters::TCounterPtr> CachedIssueCounters;
    TInstant CreationTime;
    TIntrusivePtr<TKqpCounters> Counters;
    TIntrusivePtr<TKqpRequestCounters> RequestCounters;
    TKqpWorkerSettings Settings;
    NYql::NDq::IDqAsyncIoFactory::TPtr AsyncIoFactory;
    TIntrusivePtr<TModuleResolverState> ModuleResolverState;
    std::optional<TKqpFederatedQuerySetup> FederatedQuerySetup;
    TKqpSettings::TConstPtr KqpSettings;
    std::optional<TActorId> WorkerId;
    Ydb::Table::QueryStatsCollection::Mode WorkerStatsMode = Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE;
    TActorId ExecuterId;

    std::shared_ptr<TKqpQueryState> QueryState;
    NWorkloadManager::IQueryClassifierPtr QueryClassifier;
    std::unique_ptr<TKqpCleanupCtx> CleanupCtx;
    ui32 QueryId = 0;
    ui64 LastAcceptedWmAdmissionQueryId = 0;
    TIntrusiveConstPtr<TKikimrConfiguration> Config;
    IDataProvider::TFillSettings FillSettings;
    TTransactionsCache Transactions;
    std::unique_ptr<TEvKqp::TEvQueryResponse> QueryResponse;
    std::optional<TSessionShutdownState> ShutdownState;
    TString AdministrativeTerminationReason;
    TULIDGenerator UlidGen;
    NTxProxy::TRequestControls RequestControls;

    TKqpTempTablesState TempTablesState;

    TActorId KqpTempTablesAgentActor;
    std::shared_ptr<std::atomic<bool>> CompilationCookie;

    TGUCSettings::TPtr GUCSettings;
    TKqpEncodedGUCSettings EncodedGUCSettings;
    std::shared_ptr<NYql::NDq::IDqChannelService> ChannelService;
    TIntrusivePtr<NACLib::TUserContext> UserCtx;
};

} // namespace

IActor* CreateKqpSessionActor(const TActorId& owner,
    TKqpQueryCachePtr queryCache,
    std::shared_ptr<NKikimr::NKqp::NRm::IKqpResourceManager> resourceManager,
    std::shared_ptr<NKikimr::NKqp::NComputeActor::IKqpNodeComputeActorFactory> caFactory, const TString& sessionId,
    TIntrusiveConstPtr<NYql::TKikimrConfiguration> kqpConfig,
    const TKqpSettings::TConstPtr& kqpSettings, const TKqpWorkerSettings& workerSettings,
    std::optional<TKqpFederatedQuerySetup> federatedQuerySetup,
    NYql::NDq::IDqAsyncIoFactory::TPtr asyncIoFactory,
    TIntrusivePtr<TModuleResolverState> moduleResolverState, TIntrusivePtr<TKqpCounters> counters,
    const TActorId& kqpTempTablesAgentActor,
    std::shared_ptr<NYql::NDq::IDqChannelService> channelService,
    TIntrusivePtr<NACLib::TUserContext> userCtx)
{
    return new TKqpSessionActor(
        owner, std::move(queryCache),
        std::move(resourceManager), std::move(caFactory), sessionId, std::move(kqpConfig),
                                kqpSettings, workerSettings, federatedQuerySetup,
                                std::move(asyncIoFactory),  std::move(moduleResolverState), counters,
                                kqpTempTablesAgentActor, channelService, userCtx);
}

}
}
