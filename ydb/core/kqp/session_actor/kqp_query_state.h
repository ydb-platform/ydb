#pragma once

#include <ydb/core/kqp/tracing/kqp_query_rendering.h>

#include "kqp_query_stats.h"
#include <ydb/core/kqp/common/simple/current_query_stats.h>
#include "kqp_worker_common.h"

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/wilson/wilson_span.h>
#include <ydb/library/actors/wilson/wilson_trace.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/cputime.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/kqp/common/kqp_resolve.h>
#include <ydb/core/kqp/common/kqp_timeouts.h>
#include <ydb/core/kqp/common/kqp_tx.h>
#include <ydb/core/kqp/common/buffer/events.h>
#include <ydb/core/kqp/common/simple/user_request_context.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/kqp/common/simple/temp_tables.h>
#include <ydb/core/kqp/compile_service/kqp_compile_service.h>

#include <ydb/library/actors/core/monotonic_provider.h>

#include <util/generic/noncopyable.h>
#include <util/generic/string.h>
#include <util/random/random.h>

#include <map>
#include <memory>

namespace NKikimr {

namespace NKqp {

class TKqpQueryCache;

// basically it's a state that holds all the context
// about the specific query execution.
// it holds the unique pointer to the query request, which may include
// the context of user RPC (if session is on the same node with user RPC, which is the most
// common case).
class TKqpQueryState : public TNonCopyable {
public:
    class TQueryTxId {
    public:
        TQueryTxId() = default;
        TQueryTxId(const TQueryTxId& other);
        TQueryTxId& operator=(const TQueryTxId& id);

        void SetValue(const TTxId& id);
        TTxId GetValue();
        bool HasValue() const {
            return Id.Defined();
        }

        void Reset();

    private:
        TMaybe<TTxId> Id;
    };

    TKqpQueryState(TEvKqp::TEvQueryRequest::TPtr& ev, ui64 queryId, const TString& database, const TMaybe<TString>& applicationName,
        const TString& cluster, TKqpDbCountersPtr dbCounters, bool longSession, const NKikimrConfig::TTableServiceConfig& tableServiceConfig,
        const NKikimrConfig::TQueryServiceConfig& queryServiceConfig, const TString& sessionId, TMonotonic startedAt, i32 runtimeParameterSizeLimit)
        : QueryId(queryId)
        , Database(database)
        , ApplicationName(applicationName)
        , Cluster(cluster)
        , DbCounters(dbCounters)
        , Sender(ev->Sender)
        , ProxyRequestId(ev->Cookie)
        , ParametersSize(ev->Get()->GetParametersSize())
        , QueryPhysicalGraph(ev->Get()->GetQueryPhysicalGraph())
        , RequestActorId(ev->Get()->GetRequestActorId())
        , IsDocumentApiRestricted_(IsDocumentApiRestricted(ev->Get()->GetRequestType()))
        , IsWarmupCompilation_(ev->Get()->GetIsWarmupCompilation())
        , DisablePgCompatibility_(ev->Get()->DisablePgCompatibility.value_or(
            AppData()->FeatureFlags.GetDisablePgCompatibility()
            && !(ev->Get()->IsInternalCall()
                && ev->Get()->GetType() == NKikimrKqp::QUERY_TYPE_SQL_SCAN
                && IsAnalyzeRequest(ev->Get()->GetRequestType()))))
        , StartTime(TInstant::Now())
        , RuntimeStats(startedAt, ev->Get()->GetUserRequestContext()->CurrentQueryStatsInterval)
        , KeepSession(ev->Get()->GetKeepSession() || longSession)
        , UserToken(ev->Get()->GetUserToken())
        , UserTraceId((ev->Get()->GetUserCtx() != nullptr && ev->Get()->GetUserCtx()->GetUserTraceId()) ? ev->Get()->GetUserCtx()->GetUserTraceId().Clone() : NWilson::TTraceId())
        , ClientAddress(ev->Get()->GetClientAddress())
        , StartedAt(startedAt)
        , FormatsSettings(ev->Get()->GetResultSetFormat(), ev->Get()->GetSchemaInclusionMode(), ev->Get()->GetArrowFormatSettings())
        , RuntimeParameterSizeLimit(runtimeParameterSizeLimit)
        , RuntimeParameterSizeLimitSatisfied(runtimeParameterSizeLimit > 0)
    {
        RequestEv.reset(ev->Release().Release());

        if (!RequestEv->GetYdbParameters().empty()) {
            auto queryParameterTypes = std::make_shared<std::map<TString, Ydb::Type>>();

            for (const auto& [name, typedValue] : RequestEv->GetYdbParameters()) {
                queryParameterTypes->insert({name, typedValue.Gettype()});

                if ((typedValue.type().has_list_type() || typedValue.type().has_tuple_type()) &&
                    typedValue.value().items().size() > static_cast<i32>(runtimeParameterSizeLimit))
                {
                    RuntimeParameterSizeLimitSatisfied = false;
                }
            }

            QueryParameterTypes = std::move(queryParameterTypes);
        }

        YQL_ENSURE(RequestEv->HasAction());
        QueryAction = RequestEv->GetAction();
        QueryType = RequestEv->GetType();

        SetQueryDeadlines(tableServiceConfig, queryServiceConfig);
        KqpSessionSpan = NWilson::TSpan(
            TWilsonKqp::KqpSession, std::move(ev->TraceId),
            QueryTraceSpanName(QueryAction), NWilson::EFlags::AUTO_END);
        AddQueryTraceAttributes(KqpSessionSpan, QueryType, QueryAction,
            Database ? Database : AppData()->TenantName, RequestEv->GetQuery());
        AddQuerySessionTraceAttributes(KqpSessionSpan, sessionId,
            RequestEv->HasTxControl() ? &RequestEv->GetTxControl() : nullptr);
        KqpSessionSpan.Attribute("ydb.actor.type", TString("TKqpSessionActor"));
        if (KqpSessionSpan) {
            const auto fallback = FallbackQueryTraceName(QueryType, QueryAction);
            TraceDescription = {fallback, fallback};
        }
        if (IS_INFO_LOG_ENABLED(NKikimrServices::TLI)) {
            if (KqpSessionSpan) {
                QuerySpanId = *reinterpret_cast<const ui64*>(KqpSessionSpan.GetTraceId().GetSpanIdPtr());
            } else {
                while (QuerySpanId == 0) { // avoid 0 as query span id
                    QuerySpanId = RandomNumber<ui64>();
                }
            }
        }
        if (RequestEv->GetUserRequestContext()) {
            UserRequestContext = RequestEv->GetUserRequestContext();
        } else {
            UserRequestContext = MakeIntrusive<TUserRequestContext>(RequestEv->GetTraceId(), Database, sessionId);
        }
        UserRequestContext->PoolId = RequestEv->GetPoolId();
        UserRequestContext->PoolConfig = RequestEv->GetPoolConfig();
        UserRequestContext->DatabaseId = RequestEv->GetDatabaseId();
        UserRequestContext->UseBatchPool = IsAnalyzeRequest(RequestEv->GetRequestType())
            || (RequestEv->IsInternalCall()
                && RequestEv->GetRequestType() == NRequestTypes::ChecksumTable
                && (QueryType == NKikimrKqp::QUERY_TYPE_SQL_DML
                    || QueryType == NKikimrKqp::QUERY_TYPE_PREPARED_DML
                    || QueryType == NKikimrKqp::QUERY_TYPE_AST_DML));

        if (RequestEv->GetSaveQueryPhysicalGraph() && !QueryPhysicalGraph) {
            YQL_ENSURE(QueryType == NKikimrKqp::EQueryType::QUERY_TYPE_SQL_GENERIC_SCRIPT);
            YQL_ENSURE(QueryAction == NKikimrKqp::EQueryAction::QUERY_ACTION_EXECUTE);
            YQL_ENSURE(HasImplicitTx());
            SaveQueryPhysicalGraph = true;
        }
    }

    // the monotonously growing counter, the ordinal number of the query,
    // executed by the session.
    // this counter may be used as a cookie by a session actor to reject events
    // with cookie less than current QueryId.
    ui64 QueryId = 0;
    TMaybe<TRowVersion> ExternalMvccVersion;
    ui64 QuerySpanId = 0;
    TString Database;
    TMaybe<TString> ApplicationName;
    TString Cluster;
    TKqpDbCountersPtr DbCounters;
    TActorId Sender;
    ui64 ProxyRequestId = 0;
    std::unique_ptr<TEvKqp::TEvQueryRequest> RequestEv;
    ui64 ParametersSize = 0;
    TPreparedQueryHolder::TConstPtr PreparedQuery;
    TString QueryTextForLogging;
    TKqpCompileResult::TConstPtr CompileResult;
    TQueryCacheEntryToken PublishedEntry;
    TVector<NKikimrKqp::TParameterDescription> ResultParams;
    TKqpStatsCompile CompileStats;
    TIntrusivePtr<TKqpTransactionContext> TxCtx;
    TQueryData::TPtr QueryData;
    NKikimrKqp::EQueryAction QueryAction;
    NKikimrKqp::EQueryType QueryType;
    bool SaveQueryPhysicalGraph = false;
    std::shared_ptr<const NKikimrKqp::TQueryPhysicalGraph> QueryPhysicalGraph;

    TActorId RequestActorId;

    ui64 CurrentTx = 0;
    TIntrusivePtr<TUserRequestContext> UserRequestContext;
    bool IsDocumentApiRestricted_ = false;
    bool IsWarmupCompilation_ = false;
    const bool DisablePgCompatibility_;

    TInstant StartTime;
    TInstant ContinueTime;
    NYql::TKikimrQueryDeadlines QueryDeadlines;
    TKqpQueryStats QueryStats;
    TCurrentQueryStatsPublisher RuntimeStats;
    TString QueryAst;
    bool KeepSession = false;
    TIntrusiveConstPtr<NACLib::TUserToken> UserToken;
    NWilson::TTraceId UserTraceId;
    TString ClientAddress;
    NActors::TMonotonic StartedAt;
    bool CompilationRunning = false;

    THashMap<NKikimr::TTableId, ui64> TableVersions;

    NLWTrace::TOrbit Orbit;
    NWilson::TSpan KqpSessionSpan;
    NWilson::TSpan AdmissionSpan;
    NWilson::TSpan AcquireSnapshotSpan;
    TQueryTraceDescription TraceDescription;
    ETableReadType MaxReadType = ETableReadType::Other;

    TQueryTxId TxId; // User tx
    bool Commit = false;
    bool Commited = false;

    std::optional<TCommitTimestamp> CommitTimestamp;

    NTopic::TTopicOperations TopicOperations;
    TDuration CpuTime;
    std::optional<NCpuTime::TCpuTimer> CurrentTimer;

    std::shared_ptr<const std::map<TString, Ydb::Type>> QueryParameterTypes;

    TKqpTempTablesState::TConstPtr TempTablesState;
    TMaybe<TActorId> PoolHandlerActor;

    std::shared_ptr<NYql::TExprContext> SplittedCtx;
    TVector<NYql::TExprNode::TPtr> SplittedExprs;
    NYql::TExprNode::TPtr SplittedWorld;
    int NextSplittedExpr = 0;

    TString ReplayMessage;

    NYql::TIssues Issues;

    TMaybe<TQueryTxId> ImplicitTxId = {}; // Implicit tx for the query

    TMaybe<TString> CommandTagName;
    THashSet<ui32> ParticipantNodes;

    NFormats::TFormatsSettings FormatsSettings;

    i32 RuntimeParameterSizeLimit = 0;
    bool RuntimeParameterSizeLimitSatisfied = false;


    bool GetDisablePgCompatibility() const {
        return DisablePgCompatibility_;
    }

    bool IsLocalExecution(ui32 nodeId) const {
        if (RequestEv->GetRequestCtx() == nullptr) {
            return false;
        }
        if (IsSingleNodeExecution()) {
            return *ParticipantNodes.begin() == nodeId;
        }
        return false;
    }

    bool IsSingleNodeExecution() const {
        return ParticipantNodes.size() == 1;
    }

    NKikimrKqp::EQueryAction GetAction() const {
        return QueryAction;
    }

    bool GetKeepSession() const {
        return RequestEv->GetKeepSession();
    }

    const TString& GetQuery() const {
        return RequestEv->GetQuery();
    }

    bool UsedNewRbo() const {
        return CompileResult && CompileResult->UsedNewRbo;
    }

    const TString& GetPreparedQuery() const {
        return RequestEv->GetPreparedQuery();
    }

    NKikimrKqp::EQueryType GetType() const {
        return QueryType;
    }

    Ydb::Query::Syntax GetSyntax() const {
        return RequestEv->GetSyntax();
    }

    const TString& GetRequestType() const {
        return RequestEv->GetRequestType();
    }

    std::shared_ptr<const std::map<TString, Ydb::Type>> GetQueryParameterTypes() const {
        return QueryParameterTypes;
    }

    TVector<NKikimrKqp::TParameterDescription> GetResultParams() const {
        return ResultParams;
    }

    bool GetUsePublicResponseDataFormat() const {
        return RequestEv->GetUsePublicResponseDataFormat();
    }

    ui64 GetOutputChunkMaxSize() const {
        return RequestEv->GetOutputChunkMaxSize();
    }

    void UpdateTempTablesState(const TKqpTempTablesState& tempTablesState) {
        TempTablesState = std::make_shared<const TKqpTempTablesState>(tempTablesState);
    }

    void SetQueryDeadlines(const NKikimrConfig::TTableServiceConfig& tableService, const NKikimrConfig::TQueryServiceConfig& queryService) {
        auto now = TAppData::TimeProvider->Now();
        auto cancelAfter = RequestEv->GetCancelAfter();
        auto timeout = RequestEv->GetOperationTimeout();
        if (cancelAfter.MilliSeconds() > 0) {
            QueryDeadlines.CancelAt = now + cancelAfter;
        }

        auto timeoutDuration = GetQueryTimeout(GetType(), timeout.MilliSeconds(), tableService, queryService, RequestEv->GetDisableDefaultTimeout());
        QueryDeadlines.TimeoutAt = now + timeoutDuration;
    }

    bool HasTopicOperations() const {
        return RequestEv->HasTopicOperations();
    }

    bool HasKafkaApiOperations() const {
        return RequestEv->HasKafkaApiOperations();
    }

    bool HasDeferredPublication() const {
        return RequestEv->HasDeferredPublication();
    }

    bool GetQueryKeepInCache() const {
        return RequestEv->GetQueryKeepInCache();
    }

    const TString& GetDatabase() const {
        return RequestEv->GetDatabase();
    }

    bool IsSplitted() const {
        return !SplittedExprs.empty();
    }

    bool IsCreateTableAs() const {
        return IsSplitted();
    }

    const NFormats::TFormatsSettings& GetFormatsSettings() const {
        return FormatsSettings;
    }

    ui64 GetQuerySpanId() const {
        return QuerySpanId;
    }

    // todo: gvit
    // fill this hash set only once on query compilation.
    void FillTables(const NKqpProto::TKqpPhyTx& phyTx, THashSet<NKikimr::TTableId>& serviceConnections) {
        auto addTable = [&](const NKqpProto::TKqpPhyTableId& table) {
            NKikimr::TTableId tableId(table.GetOwnerId(), table.GetTableId());
            auto it = TableVersions.find(tableId);
            if (it != TableVersions.end()) {
                Y_ENSURE(it->second == table.GetVersion());
            } else {
                TableVersions.emplace(tableId, table.GetVersion());
            }
        };
        for (const auto& stage : phyTx.GetStages()) {
            for (const auto& tableOp : stage.GetTableOps()) {
                addTable(tableOp.GetTable());
            }

            for (const auto& input : stage.GetInputs()) {
                if (input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kStreamLookup) {
                    addTable(input.GetStreamLookup().GetTable());
                }

                if (input.GetTypeCase() == NKqpProto::TKqpPhyConnection::kSequencer) {
                    addTable(input.GetSequencer().GetTable());
                }

                if (input.HasVectorSearch()) {
                    const auto& vectorSearch = input.GetVectorSearch();
                    addTable(vectorSearch.GetTable());
                    addTable(vectorSearch.GetLevelTable());
                    addTable(vectorSearch.GetPostingTable());
                }
            }

            for (const auto& source : stage.GetSources()) {
                if (source.GetTypeCase() == NKqpProto::TKqpSource::kReadRangesSource) {
                    addTable(source.GetReadRangesSource().GetTable());
                }

                if (source.GetTypeCase() == NKqpProto::TKqpSource::kFullTextSource) {
                    const auto& fullText = source.GetFullTextSource();
                    addTable(fullText.GetTable());
                    // The compiled plan also pins each index impl table's (dict/docs/stats/posting)
                    // schema version, and those advance independently of the main table (e.g. on
                    // build finalize). Track them too, otherwise a cached plan with a stale impl-table
                    // version is never invalidated and every read fails with SCHEME_ERROR until the
                    // plan is evicted.
                    for (const auto& indexTable : fullText.GetIndexTables()) {
                        addTable(indexTable.GetTable());
                    }
                    // In rowid mode the plan also pins the schema version of the unique secondary
                    // index impl table used to resolve __ydb_row_id -> PK (see TUniqueIndexReader).
                    // It is not part of the fulltext index's own impl tables, and it advances
                    // independently, so track it as well.
                    if (fullText.HasUniqueIndexImplTable()) {
                        addTable(fullText.GetUniqueIndexImplTable().GetTable());
                    }
                }
            }

            auto fillFromSink = [&addTable](const NKqpProto::TKqpInternalSink& sink) {
                if (sink.HasTableTruncateSettings()) {
                    const auto& truncate = sink.GetTableTruncateSettings();
                    if (truncate.HasTable()) {
                        addTable(truncate.GetTable());
                    }
                    return;
                }
                YQL_ENSURE(sink.HasTableSinkSettings());
                const auto& settings = sink.GetTableSinkSettings();
                addTable(settings.GetTable());
                for (const auto& index : settings.GetIndexes()) {
                    addTable(index.GetTable());
                }
            };

            for (const auto& sink : stage.GetSinks()) {
                if (sink.GetTypeCase() == NKqpProto::TKqpSink::kInternalSink) {
                    fillFromSink(sink.GetInternalSink());
                }
            }

            for (const auto& transform : stage.GetOutputTransforms()) {
                if (transform.GetTypeCase() == NKqpProto::TKqpOutputTransform::kInternalSink) {
                    fillFromSink(transform.GetInternalSink());
                } else if (transform.HasExternalTransform()) {
                    const auto& connection = transform.GetExternalTransform().GetConnection();
                    addTable(connection);
                    serviceConnections.emplace(connection.GetOwnerId(), connection.GetTableId());
                }
            }
        }

        for (const auto& table : phyTx.GetTables()) {
            if (table.GetKind() == NKqpProto::EKqpPhyTableKind::TABLE_KIND_EXTERNAL) {
                addTable(table.GetId());
            }
        }
    }

    void FiilTablesAndViews(const google::protobuf::RepeatedPtrField< ::NKqpProto::TKqpTableInfo>& infos);

    bool NeedCheckTableVersions() const {
        return CompileStats.FromCache;
    }

    TString ExtractQueryText() const {
        if (CompileResult) {
            if (CompileResult->Query) {
                return CompileResult->Query->Text();
            }
            return {};
        }
        return RequestEv->GetQuery();
    }

    const ::NKikimrKqp::TTopicOperationsRequest& GetTopicOperationsFromRequest() const {
        return RequestEv->GetTopicOperations();
    }

    const ::NKikimrKqp::TKafkaApiOperationsRequest& GetKafkaApiOperationsFromRequest() const {
        return RequestEv->GetKafkaApiOperations();
    }

    const ::NKikimrKqp::TTopicDeferredPublicationRequest& GetDeferredPublicationFromRequest() const {
        return RequestEv->GetDeferredPublication();
    }

    bool NeedPersistentSnapshot() const {
        auto type = GetType();
        return (
            type == NKikimrKqp::QUERY_TYPE_SQL_SCAN ||
            type == NKikimrKqp::QUERY_TYPE_AST_SCAN
        );
    }

    bool NeedSnapshot(const NYql::TKikimrConfiguration& config) const {
        return ::NKikimr::NKqp::NeedSnapshot(*TxCtx, config, /*rollback*/ false, Commit, PreparedQuery->GetPhysicalQuery());
    }

    TVector<NKikimr::TTableId> GetTableIdsForSnapshot() const {
        if (!Commit) {
            return {};
        }
        TVector<NKikimr::TTableId> tableIds;
        for (const auto& [tableId, _] : TableVersions) {
            tableIds.push_back(tableId);
        }
        return tableIds;
    }

    bool ShouldCommitWithCurrentTx(const TKqpPhyTxHolder::TConstPtr& tx) {
        const auto& phyQuery = PreparedQuery->GetPhysicalQuery();
        if (!Commit) {
            return false;
        }

        if (CurrentTx + 1 < phyQuery.TransactionsSize()) {
            // commit can only be applied to the last transaction or perform separately at the end
            return false;
        }

        if (!tx) {
            // no physical transactions left, perform commit
            return true;
        }

        if (TxCtx->EffectiveIsolationLevel == NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW) {
            // Read Committed transactions can't be committed with changes
            return false;
        }

        if (TxCtx->HasOlapTable) {
            // Olap sink results can't be committed with changes
            return false;
        }

        if (TxCtx->NeedUncommittedChangesFlush || AppData()->FeatureFlags.GetEnableForceImmediateEffectsExecution()) {
            if (tx && tx->GetHasEffects()) {
                // commit can be applied to the last transaction with effects
                return CurrentTx + 1 == phyQuery.TransactionsSize();
            }

            return false;
        }

        // we can merge commit with last tx only for read-only transactions
        return !TxCtx->TxHasEffects();
    }

    bool ShouldAcquireLocks(const TKqpPhyTxHolder::TConstPtr& tx) {
        Y_UNUSED(tx);
        YDB_LOG_ENSURE(UserRequestContext);
        if (UserRequestContext->IsStreamingQuery) {
            // Streaming queries are long-running: held-open read locks would be
            // broken by any concurrent write and abort the query.
            return false;
        }
        if (*TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SERIALIZABLE &&
                *TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_STRICT_SERIALIZABLE &&
                *TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_SNAPSHOT_RW &&
                *TxCtx->EffectiveIsolationLevel != NKqpProto::ISOLATION_LEVEL_READ_COMMITTED_RW) {
            return false;
        }

        // Inconsistent writes (CTAS) don't require locks.
        if (IsSplitted()) {
            return false;
        }

        YDB_LOG_ENSURE(!TxCtx->TxManager->BrokenLocks());
        if (TxCtx->LockHandle.GetLockId() && !TxCtx->TxManager->GetLockIssue()) {
            return true;  // Continue to acquire locks
        }

        if (TxCtx->TxManager->GetLockIssue()) {
            YQL_ENSURE(TxCtx->GetSnapshot().IsValid() && !TxCtx->TxHasEffects());
            return false;  // Do not acquire locks after first lock issue
        }

        if (TxCtx->TxHasEffects()) {
            return true; // Acquire locks in read write tx
        }

        const auto& query = PreparedQuery->GetPhysicalQuery();
        for (auto& tx : query.GetTransactions()) {
            if (tx.GetHasEffects()) {
                return true; // Acquire locks in read write tx
            }
        }

        if (!Commit) {
            return true; // Is not a commit tx
        }

        if (TxCtx->GetSnapshot().IsValid()) {
            return false; // It is a read only tx with snapshot, no need to acquire locks
        }

        return true;
    }

    TKqpPhyTxHolder::TConstPtr GetCurrentPhyTx(NMiniKQL::TTypeEnvironment& txTypeEnv) {
        const auto& phyQuery = PreparedQuery->GetPhysicalQuery();
        auto tx = PreparedQuery->GetPhyTxOrEmpty(CurrentTx);

        if (TxCtx->CanDeferEffects()) {
            // Olap sinks require separate tnx with commit.
            while (tx && tx->GetHasEffects() && !TxCtx->HasOlapTable && tx->ResultsSize() == 0) {
                QueryData->PrepareParameters(tx, PreparedQuery, txTypeEnv);
                bool success = TxCtx->AddDeferredEffect(tx, QueryData, GetQuerySpanId());
                YQL_ENSURE(success);
                if (CurrentTx + 1 < phyQuery.TransactionsSize()) {
                    ++CurrentTx;
                    tx = PreparedQuery->GetPhyTx(CurrentTx);
                } else {
                    tx = nullptr;
                }
            }
        }
        TxCtx->HasImmediateEffects |= tx && tx->GetHasEffects();

        return tx;
    }

    bool HasTxControl() const {
        return RequestEv->HasTxControl();
    }

    bool HasImplicitTx() const; // (only for QueryService API) user has not specified TxControl in the request. In this case we behave like Begin/Commit was specified.

    const ::Ydb::Table::TransactionControl& GetTxControl() const {
        return RequestEv->GetTxControl();
    }

    NKqpProto::EIsolationLevel GetIsolationLevel(TKqpTransactionContext* txCtx = nullptr) const;
    bool UsePessimisticLocks(TKqpTransactionContext* txCtx) const;

    // validate the compiled query response and ensure that all table versions are not
    // changed since the last compilation.
     bool EnsureTableVersions(const TEvTxProxySchemeCache::TEvNavigateKeySetResult& response);
    // builds a request to navigate schema of all tables, that participate in query
    // execution.
    std::unique_ptr<TEvTxProxySchemeCache::TEvNavigateKeySet> BuildNavigateKeySet();
    // same the context of the compiled query to the query state.
    bool SaveAndCheckCompileResult(TKqpCompileResult::TConstPtr compileResult);
    bool SaveAndCheckCompileResult(TEvKqp::TEvCompileResponse* ev);
    bool SaveAndCheckSplitResult(TEvKqp::TEvSplitResponse* ev);

    // A physical graph and a prepared query are served without a key.
    bool NeedQueryId() const;
    TMaybe<TKqpQueryId> BuildQueryId(const TKqpEncodedGUC& encodedGUCSettings, TKqpTransactionContext* txCtx) const;

    struct TCacheLookup {
        TMaybe<TString> Uid;
        bool KeepInCache = false;
    };
    TCacheLookup GetCacheLookup(const TMaybe<TKqpQueryId>& query) const;

    bool TryGetFromCache(
        TKqpQueryCache& cache,
        TMaybe<TKqpQueryId>& query,
        TIntrusivePtr<TKqpCounters>& counters,
        const TActorId& sender,
        EWarmupAttributionMode warmupAttribution = EWarmupAttributionMode::None);

    // build the compilation request.
    std::unique_ptr<TEvKqp::TEvCompileRequest> BuildCompileRequest(std::shared_ptr<std::atomic<bool>> cookie,
        const TGUCSettings::TPtr& gUCSettingsPtr, TMaybe<TKqpQueryId> query, TKqpTransactionContext* txCtx = nullptr);
    // TODO(gvit): get rid of code duplication in these requests,
    // use only one of these requests.
    std::unique_ptr<TEvKqp::TEvRecompileRequest> BuildReCompileRequest(std::shared_ptr<std::atomic<bool>> cookie, const TGUCSettings::TPtr& gUCSettingsPtr, TMaybe<TKqpQueryId> query, TKqpTransactionContext* txCtx = nullptr);

    std::unique_ptr<TEvKqp::TEvCompileRequest> BuildSplitRequest(std::shared_ptr<std::atomic<bool>> cookie, const TGUCSettings::TPtr& gUCSettingsPtr, const TKqpEncodedGUC& encodedGUCSettings);
    std::unique_ptr<TEvKqp::TEvCompileRequest> BuildCompileSplittedRequest(std::shared_ptr<std::atomic<bool>> cookie, const TGUCSettings::TPtr& gUCSettingsPtr, const TKqpEncodedGUC& encodedGUCSettings, TKqpTransactionContext* txCtx = nullptr);

    bool ProcessingLastStatementPart();
    bool PrepareNextStatementPart();

    const ::google::protobuf::Map<TProtoStringType, ::Ydb::TypedValue>& GetYdbParameters() const {
        return RequestEv->GetYdbParameters();
    }

    Ydb::Table::QueryStatsCollection::Mode GetStatsMode() const {
        if (!RequestEv->HasCollectStats()) {
            return Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE;
        }

        auto cStats = RequestEv->GetCollectStats();
        if (cStats == Ydb::Table::QueryStatsCollection::STATS_COLLECTION_UNSPECIFIED) {
            return Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE;
        }

        return cStats;
    }

    bool GetCollectAffectedRows() const {
        // Ignore the flag when stats are not collected at all: shards would
        // pay the extra precharge/RowExists overhead for a discarded result.
        return RequestEv->GetCollectAffectedRows()
            && GetStatsMode() != Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE;
    }

    bool ReportStats() const {
        return GetStatsMode() != Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE
            // always report stats for scripting subrequests
            || GetType() == NKikimrKqp::QUERY_TYPE_AST_DML
            || GetType() == NKikimrKqp::QUERY_TYPE_AST_SCAN
        ;
    }

    bool HasPreparedQuery() const {
        return RequestEv->HasPreparedQuery();
    }

    bool IsStreamResult() const {
        auto type = GetType();
        return (
            type == NKikimrKqp::QUERY_TYPE_AST_SCAN ||
            type == NKikimrKqp::QUERY_TYPE_SQL_SCAN ||
            type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY ||
            type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY ||
            type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_SCRIPT
        );
    }

    bool IsInternalCall() const {
        return RequestEv->IsInternalCall();
    }

    void ResetTimer() {
        if (CurrentTimer) {
            CpuTime += CurrentTimer->GetTime();
            CurrentTimer.reset();
        }
    }

    TDuration GetCpuTime() {
        ResetTimer();
        return CpuTime;
    }

    bool GetCollectDiagnostics() {
        return RequestEv->GetCollectDiagnostics();
    }

    TDuration GetProgressStatsPeriod() {
        return RequestEv->GetProgressStatsPeriod();
    }

    //// Topic ops ////
    void FillTopicOperations();
    void FillDeferredPublicationOperations();
    bool TryMergeTopicOffsets(const NTopic::TTopicOperations &operations, TString& message);
    std::unique_ptr<NSchemeCache::TSchemeCacheNavigate> BuildSchemeCacheNavigate();
    bool IsAccessDenied(const NSchemeCache::TSchemeCacheNavigate& response, TString& message);
    bool HasErrors(const NSchemeCache::TSchemeCacheNavigate& response, TString& message);

    bool HasUserToken() const;

};

} //namespace NKqp

} //namespace NKikimr
