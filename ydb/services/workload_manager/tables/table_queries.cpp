#include "table_queries.h"

#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/simple/services.h>

#include <ydb/library/query_actor/query_actor.h>
#include <ydb/library/table_creator/table_creator.h>
#include <ydb/services/workload_manager/common/events.h>
#include <ydb/services/workload_manager/common/helpers.h>
#include <ydb/services/workload_manager/common/service_id.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_WORKLOAD_SERVICE

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NActors;

class TQueryBase: public NKikimr::TQueryBase {
    using TBase = NKikimr::TQueryBase;

public:
    TQueryBase(const TString& operationName, const TString& traceId, NMonitoring::TDynamicCounterPtr counters)
        : TBase(NKikimrServices::KQP_WORKLOAD_SERVICE)
    {
        SetOperationInfo(operationName, traceId, counters);
    }

    TQueryBase(const TString& operationName, const TString& traceId, const TString& databaseId, const TRequestKey& requestKey,
        NMonitoring::TDynamicCounterPtr counters)
        : TQueryBase(operationName, ComposeTraceId(traceId, databaseId, requestKey), counters)
    {
    }

    void UpdateLogInfo(const TString& traceId, const TString& databaseId, const TRequestKey& requestKey) {
        SetOperationInfo(OperationName, ComposeTraceId(traceId, databaseId, requestKey), nullptr);
    }

private:
    static TString ComposeTraceId(const TString& traceId, const TString& databaseId, const TRequestKey& requestKey) {
        return TStringBuilder() << traceId << ", RequestDatabase: " << databaseId << ", RequestKey: " << requestKey.ToString();
    }
};

class TTablesCreator: public NTableCreator::TMultiTableCreator {
    using TBase = NTableCreator::TMultiTableCreator;

    static constexpr TDuration DEADLINE_OFFSET = TDuration::Minutes(20);
    static constexpr TDuration BRO_RUN_INTERVAL = TDuration::Minutes(60);

    inline static const TVector<TString> PathPrefix = { ".metadata", "workload_manager" };
    static constexpr char DelayedRequests[] = "delayed_requests";
    static constexpr char RunningRequests[] = "running_requests";

public:
    explicit TTablesCreator()
        : TBase({ GetDelayedRequestsCreator(), GetRunningRequestsCreator() })
    {
    }

    static TVector<TVector<TString>> GetTablePaths() {
        return { GetTablePath(DelayedRequests), GetTablePath(RunningRequests) };
    }

    static TString GetDelayedRequestsPath() {
        return JoinPath(GetTablePath(DelayedRequests));
    }

    static TString GetRunningRequestsPath() {
        return JoinPath(GetTablePath(RunningRequests));
    }

private:
    static TVector<TString> GetTablePath(const char* tableName) {
        auto path = PathPrefix;
        path.emplace_back(tableName);
        return path;
    }

    static IActor* GetDelayedRequestsCreator() {
        return CreateTableCreator(GetTablePath(DelayedRequests),
            {
                Col("database", NScheme::NTypeIds::Text), Col("pool_id", NScheme::NTypeIds::Text),
                Col("start_time", NScheme::NTypeIds::Timestamp), Col("session_id", NScheme::NTypeIds::Text),
                Col("node_id", NScheme::NTypeIds::Uint32), Col("wait_deadline", NScheme::NTypeIds::Timestamp),
                Col("lease_deadline", NScheme::NTypeIds::Timestamp), Col("placement_id", NScheme::NTypeIds::Uint64),
            },
            { "database", "pool_id", "node_id", "start_time", "session_id" }, NKikimrServices::KQP_WORKLOAD_SERVICE,
            TtlCol("lease_deadline", DEADLINE_OFFSET, BRO_RUN_INTERVAL));
    }

    static IActor* GetRunningRequestsCreator() {
        return CreateTableCreator(GetTablePath(RunningRequests),
            {
                Col("database", NScheme::NTypeIds::Text), Col("pool_id", NScheme::NTypeIds::Text), Col("session_id", NScheme::NTypeIds::Text),
                Col("node_id", NScheme::NTypeIds::Uint32), Col("lease_deadline", NScheme::NTypeIds::Timestamp),
                Col("placement_id", NScheme::NTypeIds::Uint64),
            },
            { "database", "pool_id", "node_id", "session_id" }, NKikimrServices::KQP_WORKLOAD_SERVICE,
            TtlCol("lease_deadline", DEADLINE_OFFSET, BRO_RUN_INTERVAL));
    }

    void OnTablesCreated(bool success, NYql::TIssues issues) override {
        Send(Owner, new TEvPrivate::TEvTablesCreationFinished(success, std::move(issues)));
    }
};

class TCleanupTablesQuery: public TQueryBase, public TQueryRetryActorMixin<TCleanupTablesQuery, TEvPrivate::TEvCleanupTableResponse> {
public:
    explicit TCleanupTablesQuery(const TString& path)
        : TQueryBase(__func__, path, nullptr)
        , Path(path)
    {
    }

    void OnRunQuery() override {
        TString sql = TStringBuilder() << R"(
            -- TCleanupTablesQuery::OnRunQuery
            DECLARE $node_id AS Uint32;

            DELETE FROM `)" << Path << R"(`
            WHERE node_id = $node_id;
        )";

        NYdb::TParamsBuilder params;
        params.AddParam("$node_id").Uint32(SelfId().NodeId()).Build();

        RunDataQuery(sql, &params);
    }

    void OnQueryResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Send(Owner, new TEvPrivate::TEvCleanupTableResponse(status, Path, std::move(issues)));
    }

private:
    const TString Path;
};

class TCleanupTablesActor: public TSchemeActorBase<TCleanupTablesActor> {
public:
    TCleanupTablesActor()
        : TablePathsToCheck(TTablesCreator::GetTablePaths())
    {
    }

    void DoBootstrap() {
        Become(&TCleanupTablesActor::StateFunc);
    }

    void Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& results = ev->Get()->Request->ResultSet;
        if (results.size() != TablePathsToCheck.size()) {
            OnFatalError(Ydb::StatusIds::INTERNAL_ERROR, NYql::TIssue("Unexpected scheme cache response"));
            return;
        }

        TablePathsToCheck.clear();
        for (const auto& result : results) {
            const TString& fullPath = CanonizePath(result.Path);
            YDB_LOG_DEBUG("[WorkloadService] Describe table status",
                {"logPrefix", LogPrefix()},
                {"fullPath", fullPath},
                {"status", result.Status});

            std::pair<TString, TString> pathPair;
            if (TString error; !TrySplitPathByDb(fullPath, AppData()->TenantName, pathPair, error)) {
                TablesReady = false;
                AddError(TStringBuilder() << "Failed to describe table path " << fullPath << ", " << error);
                continue;
            }

            switch (result.Status) {
                case EStatus::Unknown:
                case EStatus::PathNotTable:
                case EStatus::PathNotPath:
                case EStatus::AccessDenied:
                case EStatus::RedirectLookupError:
                    TablesReady = false;
                    AddError(TStringBuilder() << "Failed to describe table path " << fullPath << ", " << result.Status);
                    break;
                case EStatus::LookupError:
                    RetryPathCheck(pathPair.second, result.Status);
                    break;
                case EStatus::RootUnknown:
                case EStatus::PathErrorUnknown:
                case EStatus::TableCreationNotComplete:
                    TablesReady = false;
                    break;
                case EStatus::Ok:
                    // Existing tables from older nodes need an additive schema upgrade before use.
                    TablesReady &= std::any_of(result.Columns.begin(), result.Columns.end(), [](const auto& column) {
                        return column.second.Name == "placement_id";
                    });
                    YDB_LOG_DEBUG("[WorkloadService] Start cleanup for table",
                        {"logPrefix", LogPrefix()},
                        {"fullPath", fullPath});
                    CleanupQueriesInFlight++;
                    Register(TCleanupTablesQuery::MakeRetry(SelfId(), fullPath));
                    break;
            }
        }
        TryFinish();
    }

    void Handle(TEvPrivate::TEvCleanupTableResponse::TPtr& ev) {
        Y_ABORT_UNLESS(CleanupQueriesInFlight);
        CleanupQueriesInFlight--;

        YDB_LOG_DEBUG("[WorkloadService] Cleanup finished for table",
            {"logPrefix", LogPrefix()},
            {"path", ev->Get()->Path},
            {"status", ev->Get()->Status},
            {"issues", ev->Get()->Issues.ToOneLineString()});

        if (ev->Get()->Status != Ydb::StatusIds::SUCCESS) {
            AddError(
                GroupIssues(ev->Get()->Issues, TStringBuilder() << "Cleanup table " << ev->Get()->Path << " failed, " << ev->Get()->Status));
        }
        TryFinish();
    }

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, Handle);
            hFunc(TEvPrivate::TEvCleanupTableResponse, Handle);
            default:
                StateFuncBase(ev);
        }
    }

protected:
    void StartRequest() override {
        YDB_LOG_DEBUG("[WorkloadService] Start check tables existence",
            {"logPrefix", LogPrefix()},
            {"pathsCount", TablePathsToCheck.size()});
        Send(MakeSchemeCacheID(),
            new TEvTxProxySchemeCache::TEvNavigateKeySet(NTableCreator::BuildSchemeCacheNavigateRequest(TablePathsToCheck).Release()),
            IEventHandle::FlagTrackDelivery);
    }

    void OnFatalError(Ydb::StatusIds::StatusCode status, NYql::TIssue issue) override {
        Y_UNUSED(status);

        TablesReady = false;
        AddError(issue);
        TablePathsToCheck.clear();
        TryFinish();
    }

    TString LogPrefix() const override {
        return TStringBuilder() << "[TCleanupTablesActor] ActorId: " << SelfId() << ", ";
    }

private:
    void RetryPathCheck(const TString& path, EStatus status) {
        if (TablePathsToCheck.empty() && !ScheduleRetry(TStringBuilder() << "Retry " << status << " for table " << path)) {
            TablesReady = false;
            AddError(TStringBuilder() << "Retry limit exceeded for table " << path << ", " << status);
            return;
        }

        TablePathsToCheck.emplace_back(SplitPath(path));
    }

    template <typename TMessage>
    void AddError(const TMessage& message) {
        Success = false;
        Issues.AddIssue(message);
    }

    template <>
    void AddError(const NYql::TIssues& issues) {
        Success = false;
        Issues.AddIssues(issues);
    }

    void TryFinish() {
        if (!TablePathsToCheck.empty() || CleanupQueriesInFlight) {
            return;
        }

        if (Success) {
            YDB_LOG_DEBUG("[WorkloadService] Successfully finished",
                {"logPrefix", LogPrefix()});
        } else {
            YDB_LOG_ERROR("[WorkloadService] Failed",
                {"logPrefix", LogPrefix()},
                {"issues", Issues.ToOneLineString()});
        }

        Send(NWorkloadManager::MakeServiceId(SelfId().NodeId()),
            new TEvPrivate::TEvCleanupTablesFinished(Success, TablesReady, std::move(Issues)));
        PassAway();
    }

private:
    TVector<TVector<TString>> TablePathsToCheck;
    size_t CleanupQueriesInFlight = 0;

    bool Success = true;
    bool TablesReady = true;
};

class TRefreshPoolStateQuery: public TQueryBase, public TQueryRetryActorMixin<TRefreshPoolStateQuery, TEvPrivate::TEvRefreshPoolStateResponse> {
public:
    TRefreshPoolStateQuery(const TString& databaseId, const TString& poolId, TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters)
        : TQueryBase(__func__, poolId, databaseId, {}, counters)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , LeaseDuration(leaseDuration)
    {
    }

    void OnRunQuery() override {
        if (!LeaseDuration) {
            OnLeaseUpdated();
            return;
        }

        TString sql = TStringBuilder() << R"(
            -- TRefreshPoolStateQuery::OnRunQuery
            DECLARE $database_id AS Text;
            DECLARE $pool_id AS Text;
            DECLARE $node_id AS Uint32;
            DECLARE $lease_duration AS Interval;

            UPDATE `)" << TTablesCreator::GetDelayedRequestsPath()
                                       << R"(`
            SET lease_deadline = CurrentUtcTimestamp() + $lease_duration
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND node_id = $node_id
              AND (wait_deadline IS NULL OR wait_deadline >= CurrentUtcTimestamp())
              AND lease_deadline >= CurrentUtcTimestamp();

            UPDATE `)" << TTablesCreator::GetRunningRequestsPath()
                                       << R"(`
            SET lease_deadline = CurrentUtcTimestamp() + $lease_duration
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND node_id = $node_id
              AND lease_deadline >= CurrentUtcTimestamp();
        )";

        NYdb::TParamsBuilder params;
        // clang-format off
        params
            .AddParam("$database_id")
                .Utf8(DatabaseId)
                .Build()
            .AddParam("$pool_id")
                .Utf8(PoolId)
                .Build()
            .AddParam("$node_id")
                .Uint32(SelfId().NodeId())
                .Build()
            .AddParam("$lease_duration")
                .Interval(static_cast<i64>(LeaseDuration.MicroSeconds()))
                .Build();
        // clang-format on

        RunDataQuery(sql, &params);
        SetQueryResultHandler(&TRefreshPoolStateQuery::OnLeaseUpdated, "Update lease");
    }

    void OnLeaseUpdated() {
        TString sql = TStringBuilder() << R"(
            -- TRefreshPoolStateQuery::OnLeaseUpdated
            DECLARE $database_id AS Text;
            DECLARE $pool_id AS Text;

            SELECT COUNT(*) AS delayed_requests
            FROM `)" << TTablesCreator::GetDelayedRequestsPath()
                                       << R"(`
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND (wait_deadline IS NULL OR wait_deadline >= CurrentUtcTimestamp())
              AND lease_deadline >= CurrentUtcTimestamp();

            SELECT COUNT(*) AS running_requests
            FROM `)" << TTablesCreator::GetRunningRequestsPath()
                                       << R"(`
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND lease_deadline >= CurrentUtcTimestamp();
        )";

        NYdb::TParamsBuilder params;
        params.AddParam("$database_id").Utf8(DatabaseId).Build() .AddParam("$pool_id").Utf8(PoolId).Build();

        RunDataQuery(sql, &params, TTxControl::BeginAndCommitTx(true));
        SetQueryResultHandler(&TRefreshPoolStateQuery::OnQueryResult, "Describe pool");
    }

    void OnQueryResult() override {
        if (ResultSets.size() != 2) {
            Finish(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected database response");
            return;
        }

        {   // Requests queue
            NYdb::TResultSetParser result(ResultSets[0]);
            if (!result.TryNextRow()) {
                Finish(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected database response");
                return;
            }

            PoolState.DelayedRequests = result.ColumnParser("delayed_requests").GetUint64();
        }

        {   // Running requests
            NYdb::TResultSetParser result(ResultSets[1]);
            if (!result.TryNextRow()) {
                Finish(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected database response");
                return;
            }

            PoolState.RunningRequests = result.ColumnParser("running_requests").GetUint64();
        }

        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Send(Owner, new TEvPrivate::TEvRefreshPoolStateResponse(status, PoolState, std::move(issues)));
    }

private:
    const TString DatabaseId;
    const TString PoolId;
    const TDuration LeaseDuration;

    TPoolStateDescription PoolState;
};

class TDelayRequestQuery: public TQueryBase, public TQueryRetryActorMixin<TDelayRequestQuery, TEvPrivate::TEvDelayRequestResponse> {
public:
    TDelayRequestQuery(const TString& databaseId, const TString& poolId, const TRequestKey& requestKey, TInstant startTime,
        std::optional<TInstant> waitDeadline, TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters, ui64 cookie)
        : TQueryBase(__func__, poolId, databaseId, requestKey, counters)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , RequestKey(requestKey)
        , StartTime(startTime)
        , WaitDeadline(waitDeadline)
        , LeaseDuration(leaseDuration)
        , ReplyCookie(cookie)
    {
    }

    void OnRunQuery() override {
        TString sql = TStringBuilder() << R"(
            -- TDelayRequestQuery::OnRunQuery
            DECLARE $database_id AS Text;
            DECLARE $pool_id AS Text;
            DECLARE $start_time AS Timestamp;
            DECLARE $session_id AS Text;
            DECLARE $placement_id AS Uint64;
            DECLARE $node_id AS Uint32;
            DECLARE $wait_deadline AS Optional<Timestamp>;
            DECLARE $lease_duration AS Interval;

            UPSERT INTO `)" << TTablesCreator::GetDelayedRequestsPath()
                                       << R"(`
                (database, pool_id, start_time, session_id, placement_id, node_id, wait_deadline, lease_deadline)
            VALUES (
                $database_id, $pool_id, $start_time, $session_id, $placement_id, $node_id, $wait_deadline,
                CurrentUtcTimestamp() + $lease_duration
            );
        )";

        NYdb::TParamsBuilder params;
        // clang-format off
        params
            .AddParam("$database_id")
                .Utf8(DatabaseId)
                .Build()
            .AddParam("$pool_id")
                .Utf8(PoolId)
                .Build()
            .AddParam("$start_time")
                .Timestamp(StartTime)
                .Build()
            .AddParam("$session_id")
                .Utf8(RequestKey.SessionId)
                .Build()
            .AddParam("$placement_id")
                .Uint64(RequestKey.PlacementId)
                .Build()
            .AddParam("$node_id")
                .Uint32(SelfId().NodeId())
                .Build()
            .AddParam("$wait_deadline")
                .OptionalTimestamp(WaitDeadline)
                .Build()
            .AddParam("$lease_duration")
                .Interval(static_cast<i64>(LeaseDuration.MicroSeconds()))
                .Build();
        // clang-format on

        RunDataQuery(sql, &params);
    }

    void OnQueryResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Send(Owner, new TEvPrivate::TEvDelayRequestResponse(status, RequestKey, std::move(issues)), 0, ReplyCookie);
    }

private:
    const TString DatabaseId;
    const TString PoolId;
    const TRequestKey RequestKey;
    const TInstant StartTime;
    const std::optional<TInstant> WaitDeadline;
    const TDuration LeaseDuration;
    const ui64 ReplyCookie;
};

class TStartFirstDelayedRequestQuery: public TQueryBase,
                                      public TQueryRetryActorMixin<TStartFirstDelayedRequestQuery, TEvPrivate::TEvStartRequestResponse> {
public:
    TStartFirstDelayedRequestQuery(
        const TString& databaseId, const TString& poolId, TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters, ui64 cookie)
        : TQueryBase(__func__, poolId, databaseId, {}, counters)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , LeaseDuration(leaseDuration)
        , ReplyCookie(cookie)
    {
    }

    void OnRunQuery() override {
        RequestNodeId = SelfId().NodeId();

        TString sql = TStringBuilder() << R"(
            -- TStartFirstDelayedRequestQuery::OnRunQuery
            DECLARE $database_id AS Text;
            DECLARE $pool_id AS Text;

            SELECT database, pool_id, start_time, session_id, placement_id, node_id
            FROM `)" << TTablesCreator::GetDelayedRequestsPath()
                                       << R"(`
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND (wait_deadline IS NULL OR wait_deadline >= CurrentUtcTimestamp())
              AND lease_deadline >= CurrentUtcTimestamp()
            ORDER BY database, pool_id, start_time
            LIMIT 1;
        )";

        NYdb::TParamsBuilder params;
        params.AddParam("$database_id").Utf8(DatabaseId).Build() .AddParam("$pool_id").Utf8(PoolId).Build();

        RunDataQuery(sql, &params, TTxControl::BeginAndCommitTx(true));
        SetQueryResultHandler(&TStartFirstDelayedRequestQuery::OnGetPoolInfo, "Describe pool");
    }

    void OnGetPoolInfo() {
        if (ResultSets.size() != 1) {
            Finish(Ydb::StatusIds::INTERNAL_ERROR, "Unexpected database response");
            return;
        }

        NYdb::TResultSetParser result(ResultSets[0]);
        if (!result.TryNextRow()) {
            Finish();
            return;
        }

        std::optional<ui32> nodeId = result.ColumnParser("node_id").GetOptionalUint32();
        if (!nodeId) {
            Finish(Ydb::StatusIds::INTERNAL_ERROR, "Node id is not specified for delayed request");
            return;
        }

        RequestNodeId = *nodeId;
        if (RequestNodeId != SelfId().NodeId()) {
            Finish();
            return;
        }

        const auto sessionId = result.ColumnParser("session_id").GetOptionalUtf8();
        if (!sessionId) {
            Finish(Ydb::StatusIds::INTERNAL_ERROR, "Session id is not specified for delayed request");
            return;
        }

        RequestKey.SessionId = *sessionId;
        // Legacy rows have NULL placement_id. New placements start at one.
        RequestKey.PlacementId = result.ColumnParser("placement_id").GetOptionalUint64().value_or(0);
        UpdateLogInfo(PoolId, DatabaseId, RequestKey);

        std::optional<TInstant> startTime = result.ColumnParser("start_time").GetOptionalTimestamp();
        if (!startTime) {
            Finish(Ydb::StatusIds::INTERNAL_ERROR, "Start time is not specified for delayed request");
            return;
        }

        RequestStartTime = *startTime;
        StartQueuedRequest();
    }

    void StartQueuedRequest() {
        TString sql = TStringBuilder() << R"(
            -- TStartFirstDelayedRequestQuery::StartQueuedRequest
            DECLARE $database_id AS Text;
            DECLARE $pool_id AS Text;
            DECLARE $start_time AS Timestamp;
            DECLARE $session_id AS Text;
            DECLARE $placement_id AS Uint64;
            DECLARE $node_id AS Uint32;
            DECLARE $lease_duration AS Interval;

            DELETE FROM `)" << TTablesCreator::GetDelayedRequestsPath()
                                       << R"(`
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND node_id = $node_id
              AND start_time = $start_time
              AND session_id = $session_id
              AND (placement_id ?? 0ul) = $placement_id;

            UPSERT INTO `)" << TTablesCreator::GetRunningRequestsPath()
                                       << R"(`
                (database, pool_id, session_id, placement_id, node_id, lease_deadline)
            VALUES (
                $database_id, $pool_id, $session_id, $placement_id, $node_id,
                CurrentUtcTimestamp() + $lease_duration
            );
        )";

        NYdb::TParamsBuilder params;
        // clang-format off
        params
            .AddParam("$database_id")
                .Utf8(DatabaseId)
                .Build()
            .AddParam("$pool_id")
                .Utf8(PoolId)
                .Build()
            .AddParam("$start_time")
                .Timestamp(RequestStartTime)
                .Build()
            .AddParam("$session_id")
                .Utf8(RequestKey.SessionId)
                .Build()
            .AddParam("$placement_id")
                .Uint64(RequestKey.PlacementId)
                .Build()
            .AddParam("$node_id")
                .Uint32(SelfId().NodeId())
                .Build()
            .AddParam("$lease_duration")
                .Interval(static_cast<i64>(LeaseDuration.MicroSeconds()))
                .Build();
        // clang-format on

        RunDataQuery(sql, &params);
        SetQueryResultHandler(&TStartFirstDelayedRequestQuery::OnQueryResult, "Start request");
    }

    void OnQueryResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Send(Owner, new TEvPrivate::TEvStartRequestResponse(status, RequestNodeId, RequestKey, std::move(issues)), 0, ReplyCookie);
    }

private:
    const TString DatabaseId;
    const TString PoolId;
    const TDuration LeaseDuration;
    const ui64 ReplyCookie;

    ui32 RequestNodeId = 0;
    TRequestKey RequestKey;
    TInstant RequestStartTime;
};

class TStartRequestQuery: public TQueryBase, public TQueryRetryActorMixin<TStartRequestQuery, TEvPrivate::TEvStartRequestResponse> {
public:
    TStartRequestQuery(const TString& databaseId, const TString& poolId, const TRequestKey& requestKey, TDuration leaseDuration,
        NMonitoring::TDynamicCounterPtr counters, ui64 cookie)
        : TQueryBase(__func__, poolId, databaseId, requestKey, counters)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , RequestKey(requestKey)
        , LeaseDuration(leaseDuration)
        , ReplyCookie(cookie)
    {
    }

    void OnRunQuery() override {
        TString sql = TStringBuilder() << R"(
            -- TStartRequestQuery::OnRunQuery
            DECLARE $database_id AS Text;
            DECLARE $pool_id AS Text;
            DECLARE $session_id AS Text;
            DECLARE $placement_id AS Uint64;
            DECLARE $node_id AS Uint32;
            DECLARE $lease_duration AS Interval;

            UPSERT INTO `)" << TTablesCreator::GetRunningRequestsPath()
                                       << R"(`
                (database, pool_id, session_id, placement_id, node_id, lease_deadline)
            VALUES (
                $database_id, $pool_id, $session_id, $placement_id, $node_id,
                CurrentUtcTimestamp() + $lease_duration
            );
        )";

        NYdb::TParamsBuilder params;
        // clang-format off
        params
            .AddParam("$database_id")
                .Utf8(DatabaseId)
                .Build()
            .AddParam("$pool_id")
                .Utf8(PoolId)
                .Build()
            .AddParam("$session_id")
                .Utf8(RequestKey.SessionId)
                .Build()
            .AddParam("$placement_id")
                .Uint64(RequestKey.PlacementId)
                .Build()
            .AddParam("$node_id")
                .Uint32(SelfId().NodeId())
                .Build()
            .AddParam("$lease_duration")
                .Interval(static_cast<i64>(LeaseDuration.MicroSeconds()))
                .Build();
        // clang-format on

        RunDataQuery(sql, &params);
    }

    void OnQueryResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Send(Owner, new TEvPrivate::TEvStartRequestResponse(status, SelfId().NodeId(), RequestKey, std::move(issues)), 0, ReplyCookie);
    }

private:
    const TString DatabaseId;
    const TString PoolId;
    const TRequestKey RequestKey;
    const TDuration LeaseDuration;
    const ui64 ReplyCookie;
};

class TStartRequestActor: public TActorBootstrapped<TStartRequestActor> {
public:
    TStartRequestActor(const TActorId& replyActorId, const TString& databaseId, const TString& poolId,
        const std::optional<TRequestKey>& requestKey, TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters, ui64 cookie)
        : ReplyActorId(replyActorId)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , RequestKey(requestKey)
        , LeaseDuration(leaseDuration)
        , ReplyCookie(cookie)
        , Counters(counters)
    {
    }

    void Bootstrap() {
        Become(&TStartRequestActor::StateFunc);

        if (!RequestKey) {
            Register(TStartFirstDelayedRequestQuery::MakeRetry(SelfId(), DatabaseId, PoolId, LeaseDuration, Counters, ReplyCookie));
        } else {
            Register(TStartRequestQuery::MakeRetry(SelfId(), DatabaseId, PoolId, *RequestKey, LeaseDuration, Counters, ReplyCookie));
        }
    }

    void Handle(TEvPrivate::TEvStartRequestResponse::TPtr& ev) {
        Send(ev->Forward(ReplyActorId));
    }

    STRICT_STFUNC(StateFunc,
        hFunc(TEvPrivate::TEvStartRequestResponse, Handle);
    )

private:
    const TActorId ReplyActorId;
    const TString DatabaseId;
    const TString PoolId;
    const std::optional<TRequestKey> RequestKey;
    const TDuration LeaseDuration;
    const ui64 ReplyCookie;
    const NMonitoring::TDynamicCounterPtr Counters;
};

class TCleanupRequestsQuery: public TQueryBase, public TQueryRetryActorMixin<TCleanupRequestsQuery, TEvPrivate::TEvCleanupRequestsResponse> {
public:
    TCleanupRequestsQuery(
        const TString& databaseId, const TString& poolId, const std::vector<TRequestKey>& requestKeys, NMonitoring::TDynamicCounterPtr counters)
        : TQueryBase(__func__, poolId, databaseId, {}, counters)
        , DatabaseId(databaseId)
        , PoolId(poolId)
        , RequestKeys(requestKeys)
    {
    }

    void OnRunQuery() override {
        TString sql = TStringBuilder() << R"(
            -- TCleanupRequestsQuery::OnRunQuery
            PRAGMA AnsiInForEmptyOrNullableItemsCollections;

            DECLARE $database_id AS Text;
            DECLARE $pool_id AS Text;
            DECLARE $node_id AS Uint32;
            DECLARE $requests AS List<Tuple<Text, Uint64>>;

            DELETE FROM `)" << TTablesCreator::GetDelayedRequestsPath()
                                       << R"(`
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND node_id = $node_id
              AND (session_id, placement_id ?? 0ul) IN $requests;

            DELETE FROM `)" << TTablesCreator::GetRunningRequestsPath()
                                       << R"(`
            WHERE database = $database_id
              AND pool_id = $pool_id
              AND node_id = $node_id
              AND (session_id, placement_id ?? 0ul) IN $requests;
        )";

        NYdb::TParamsBuilder params;
        // clang-format off
        params
            .AddParam("$database_id")
                .Utf8(DatabaseId)
                .Build()
            .AddParam("$pool_id")
                .Utf8(PoolId)
                .Build()
            .AddParam("$node_id")
                .Uint32(SelfId().NodeId())
                .Build();
        // clang-format on

        auto& param = params.AddParam("$requests").BeginList();
        for (const TRequestKey& requestKey : RequestKeys) {
            YDB_LOG_TRACE("[WorkloadService] Cleanup request with session",
                {"logPrefix", LogPrefix()},
                {"id", requestKey.ToString()});
            param.AddListItem().BeginTuple().AddElement().Utf8(requestKey.SessionId).AddElement().Uint64(requestKey.PlacementId).EndTuple();
        }
        param.EndList().Build();

        RunDataQuery(sql, &params);
    }

    void OnQueryResult() override {
        Finish();
    }

    void OnFinish(Ydb::StatusIds::StatusCode status, NYql::TIssues&& issues) override {
        Send(Owner, new TEvPrivate::TEvCleanupRequestsResponse(status, RequestKeys, std::move(issues)));
    }

private:
    TString LogPrefix() const {
        return TStringBuilder() << "[TCleanupRequestsQuery] ActorId: " << SelfId() << ", DatabaseId: " << DatabaseId << ", PoolId: " << PoolId
                                << ", ";
    }

private:
    const TString DatabaseId;
    const TString PoolId;
    const std::vector<TRequestKey> RequestKeys;
};

}   // anonymous namespace

IActor* CreateTablesCreator() {
    return new TTablesCreator();
}

IActor* CreateCleanupTablesActor() {
    return new TCleanupTablesActor();
}

IActor* CreateRefreshPoolStateActor(const TActorId& replyActorId, const TString& databaseId, const TString& poolId, TDuration leaseDuration,
    NMonitoring::TDynamicCounterPtr counters) {
    return TRefreshPoolStateQuery::MakeRetry(replyActorId, databaseId, poolId, leaseDuration, counters);
}

IActor* CreateDelayRequestActor(const TActorId& replyActorId, const TString& databaseId, const TString& poolId, const TRequestKey& requestKey,
    TInstant startTime, std::optional<TInstant> waitDeadline, TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters, ui64 cookie) {
    return TDelayRequestQuery::MakeRetry(replyActorId, databaseId, poolId, requestKey, startTime, waitDeadline, leaseDuration, counters, cookie);
}

IActor* CreateStartRequestActor(const TActorId& replyActorId, const TString& databaseId, const TString& poolId,
    const std::optional<TRequestKey>& requestKey, TDuration leaseDuration, NMonitoring::TDynamicCounterPtr counters, ui64 cookie) {
    return new TStartRequestActor(replyActorId, databaseId, poolId, requestKey, leaseDuration, counters, cookie);
}

IActor* CreateCleanupRequestsActor(const TActorId& replyActorId, const TString& databaseId, const TString& poolId,
    const std::vector<TRequestKey>& requestKeys, NMonitoring::TDynamicCounterPtr counters) {
    return TCleanupRequestsQuery::MakeRetry(replyActorId, databaseId, poolId, requestKeys, counters);
}

}   // namespace NKikimr::NWorkloadManager
