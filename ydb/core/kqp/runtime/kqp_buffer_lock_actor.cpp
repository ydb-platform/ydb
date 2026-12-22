#include "kqp_buffer_lock_actor.h"

#include "kqp_write_stats.h"
#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include "kqp_buffer_lookup_actor.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/kqp/common/kqp_locks_tli_helpers.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/runtime/kqp_read_iterator_common.h>
#include <ydb/core/kqp/runtime/kqp_stream_lock_worker.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_log.h>
#include <yql/essentials/public/issue/yql_issue_message.h>

#include <unordered_set>
#include <utility>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE


namespace NKikimr {
namespace NKqp {

namespace {

class TKqpBufferLockActor : public NActors::TActorBootstrapped<TKqpBufferLockActor>, public IKqpBufferTableLock {
private:
    struct TEvPrivate {
        enum EEv {
            EvRetryLock = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
        };

        struct TEvRetryLock : public TEventLocal<TEvRetryLock, EvRetryLock> {
            explicit TEvRetryLock(ui64 requestId)
                : RequestId(requestId) {
            }

            const ui64 RequestId;
        };
    };

    struct TLockState {
        std::unique_ptr<TKqpStreamLockWorker> Worker;
        ui64 LocksInflight = 0;
        bool CollectRows = false;
        std::vector<std::pair<TOwnedCellVec, bool>> CollectedRows;

        NWilson::TSpan Span;

        bool IsAllLocksFinished() const {
            return LocksInflight == 0;
        }
    };

    struct TShardState {
        bool HasPipe = false;
        std::unordered_set<ui64> PendingRequests;
    };

    struct TRequestState {
        const ui64 LockCookie;
        const ui64 ShardId;
        bool Blocked = false;
        ui64 RetryAttempts = 0;
    };

public:
    TKqpBufferLockActor(TKqpBufferLockSettings&& settings)
        : Settings(std::move(settings))
        , Partitioning(Settings.TxManager->GetTableMeta(Settings.TableId).InitialPartitioning)
        , LogPrefix(TStringBuilder() << "Table: `" << Settings.TablePath << "` (" << Settings.TableId << "), "
            << "SessionActorId: " << Settings.SessionActorId) {
    }

    void Bootstrap() {
        YDB_LOG_DEBUG("Starting buffer lock actor",
            {"logPrefix", this->LogPrefix});

        Settings.Counters->StreamLookupActorsCount->Inc();
        Become(&TKqpBufferLockActor::StateFunc);
    }

    static constexpr char ActorName[] = "KQP_BUFFER_LOCK_ACTOR";

    void PassAway() final {
        for (auto& [_, state] : CookieToLockState) {
            EndQueryTraceSpan(state.Span, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        }
        EndQueryTraceSpan(LockActorSpan, Ydb::StatusIds::STATUS_CODE_UNSPECIFIED);
        Settings.Counters->StreamLookupActorsCount->Dec();

        if (!LockSendTime.empty()) {
            TInstant now = AppData()->TimeProvider->Now();
            TDuration maxInFlightTime = TDuration::Zero();
            for (const auto& [requestId, sendTime] : LockSendTime) {
                TDuration elapsed = now - sendTime;
                if (elapsed > maxInFlightTime) {
                    maxInFlightTime = elapsed;
                }
            }
            Settings.Counters->MaxInFlightLockTimeOnExit->Collect(maxInFlightTime.MilliSeconds());
        }

        YDB_LOG_ENSURE(Settings.Alloc);
        {
            TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Settings.Alloc);
            CookieToLockState.clear();
        }

        for (const auto& [requestId, state] : LockIdToState) {
            Settings.Counters->SentIteratorCancels->Inc();
            auto cancel = MakeHolder<NEvents::TDataEvents::TEvLockRowsCancel>();
            cancel->Record.SetRequestId(requestId);
            Send(PipeCacheId, NActors::NewEvent<TEvPipeCache::TEvForward>(cancel.Release(), state.ShardId, false));
        }
        LockIdToState.clear();

        Unlink();

        TActorBootstrapped<TKqpBufferLockActor>::PassAway();
    }

    void Terminate() override {
        PassAway();
    }

    void Unlink() override {
        YDB_LOG_ENSURE(LockIdToState.empty());
        EndQueryTraceSpan(LockActorSpan, Ydb::StatusIds::SUCCESS);

        if (!std::exchange(LinkedPipeCache, false)) {
            return;
        }
        ShardToState = {};
        Send(PipeCacheId, NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
    }

    STFUNC(StateFunc) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, Handle);
                hFunc(NEvents::TDataEvents::TEvLockRowsResult, Handle);
                hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
                hFunc(TEvPrivate::TEvRetryLock, Handle);
            default:
                RuntimeError(
                    NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                    NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                    TStringBuilder() << "Unexpected event: " << ev->GetTypeRewrite());
            }
        } catch (const NKikimr::TMemoryLimitExceededException& e) {
            RuntimeError(
                NYql::NDqProto::StatusIds::PRECONDITION_FAILED,
                NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED,
                "Memory limit exceeded at stream lock");
        } catch (const yexception& e) {
            RuntimeError(
                NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                e.what());
        }
    }

    void SetLockSettings(
            ui64 cookie,
            TConstArrayRef<NKikimrKqp::TKqpColumnMetadataProto> keyColumns,
            bool skipAbsent,
            const NKikimrDataEvents::TMvccSnapshot& mvccSnapshot,
            const NWilson::TTraceId& traceId) override
    {
        if (!LockActorSpan) {
            LockActorSpan = NWilson::TSpan(TWilsonKqp::LockActor, NWilson::TTraceId(traceId), "Buffer lock actor");
        }
        YDB_LOG_ENSURE(mvccSnapshot.GetStep() || mvccSnapshot.GetTxId()); // Snapshot must be set for the operation.
        TKqpStreamLockSettings lockSettings(Settings.HolderFactory);
        lockSettings.Table.SetOwnerId(Settings.TableId.PathId.OwnerId);
        lockSettings.Table.SetTableId(Settings.TableId.PathId.LocalPathId);
        lockSettings.Table.SetVersion(Settings.TableId.SchemaVersion);

        for (const auto& keyColumn : keyColumns) {
            lockSettings.KeyColumns.push_back(keyColumn);
            lockSettings.Columns.push_back(keyColumn);
        }

        lockSettings.LockTxId = Settings.LockTxId;
        lockSettings.LockNodeId = Settings.LockNodeId;
        lockSettings.LockMode = Settings.LockMode;
        lockSettings.SkipAbsent = skipAbsent;
        lockSettings.QuerySpanId = Settings.QuerySpanId;
        lockSettings.Database = Settings.Database;
        lockSettings.Snapshot = mvccSnapshot;

        if (KeyColumnTypes.empty()) {
            for (const auto& keyColumn : keyColumns) {
                NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(keyColumn.GetTypeId(), keyColumn.GetTypeInfo());
                KeyColumnTypes.push_back(typeInfo);
            }
        } else {
            YDB_LOG_ENSURE(KeyColumnTypes.size() == keyColumns.size());
        }

        YDB_LOG_ENSURE(CookieToLockState.emplace(
                cookie,
                TLockState{
                    .Worker = CreateStreamLockWorker(std::move(lockSettings)),
                    .LocksInflight = 0,
                }
            ).second);
    }

    void AddLockTask(ui64 cookie, const std::vector<TConstArrayRef<TCell>>& rows, bool collectRows) override {
        auto& state = CookieToLockState.at(cookie);
        auto& worker = state.Worker;

        YDB_LOG_ENSURE(state.LocksInflight == 0 && state.CollectedRows.empty());
        state.CollectRows = collectRows;

        for (const auto& row : rows) {
            worker->AddInputRow(row);
        }

        if (!Partitioning) {
            if (!worker->AllRowsProcessed()) {
                PendingResolves.insert(cookie);
            }
            return;
        }

        StartLockTask(cookie, state);
    }

    void StartLockTask(ui64 cookie, TLockState& state) {
        auto& worker = state.Worker;
        worker->BuildLockRequests(Partitioning.GetPartitioning(), LockRequestId);

        while (true) {
            auto [shardId, lockRequest] = worker->PopNextLockRequest();
            if (!lockRequest) {
                break;
            }
            // A re-resolve continues the same batch, even when no requests remain in flight.
            if (!state.LocksInflight && !state.Span) {
                state.Span = LockActorSpan.CreateChild(TWilsonKqp::LockActor, "Lock rows");
            }
            ++state.LocksInflight;
            StartLockRequest(cookie, shardId, std::move(lockRequest), state.Span);
        }
    }

    void FinishTask(ui64 cookie) override {
        YDB_LOG_ENSURE(IsFinished(cookie) && CookieToLockState.at(cookie).CollectedRows.empty());
        TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Settings.Alloc);
        YDB_LOG_ENSURE(CookieToLockState.erase(cookie) == 1);
    }

    bool IsFinished(ui64 cookie) override {
        return !PendingResolves.contains(cookie) && CookieToLockState.at(cookie).LocksInflight == 0;
    }

    void ExtractResult(ui64 cookie, std::function<void(const TOwnedCellVec& row, bool modified)>&& callback) override {
        YDB_LOG_ENSURE(IsFinished(cookie));
        auto& state = CookieToLockState.at(cookie);

        for (const auto& [row, modified] : state.CollectedRows) {
            callback(row, modified);
        }

        // A unique-index lock can protect an absent key. Only rows returned to the
        // write task count as reads; the index lookup accounts for its own rows.
        LockRowsCount += state.CollectedRows.size();
        state.CollectedRows.clear();
    }

    TTableId GetTableId() const override {
        return Settings.TableId;
    }

    const TVector<NScheme::TTypeInfo>& GetKeyColumnTypes() const override {
        return KeyColumnTypes;
    }

    void StartLockRequest(ui64 cookie, ui64 shardId, THolder<NEvents::TDataEvents::TEvLockRows> request,
            const NWilson::TSpan& span) {
        Settings.Counters->SentLocks->Inc();
        auto& record = request->Record;

        YDB_LOG_DEBUG("Starting row lock request",
            {"logPrefix", this->LogPrefix},
            {"table", Settings.TablePath},
            {"requestId", record.GetRequestId()},
            {"shardId", shardId});

        auto& shardState = ShardToState[shardId];
        const bool needToCreatePipe = !shardState.HasPipe;

        const ui64 requestId = record.GetRequestId();

        Send(PipeCacheId,
            NActors::NewEvent<TEvPipeCache::TEvForward>(
                request.Release(),
                shardId,
                TEvPipeCache::TEvForwardOptions{
                    .AutoConnect = needToCreatePipe,
                    .Subscribe = needToCreatePipe,
                }),
            IEventHandle::FlagTrackDelivery,
            0,
            span.GetTraceId());

        shardState.HasPipe = true;
        LinkedPipeCache = true;
        HasTableAccess = true;

        if (Settings.CollectShardMetas && !ShardMetas.contains(shardId)) {
            YDB_LOG_ENSURE(Partitioning);
            ShardMetas[shardId] = MakeShardMeta(Settings.TableId.PathId, Partitioning, shardId, KeyColumnTypes.size());
        }

        YDB_LOG_ENSURE(shardState.PendingRequests.insert(requestId).second);
        YDB_LOG_ENSURE(LockIdToState.emplace(
            requestId,
            TRequestState {
                .LockCookie = cookie,
                .ShardId = shardId,
                .Blocked = false,
            }).second);

        LockSendTime[requestId] = AppData()->TimeProvider->Now();
    }

    void Handle(NEvents::TDataEvents::TEvLockRowsResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        auto requestIt = LockIdToState.find(record.GetRequestId());
        if (requestIt == LockIdToState.end() || requestIt->second.Blocked) {
            YDB_LOG_DEBUG("Dropping lock request because it is already completed or blocked",
                {"logPrefix", this->LogPrefix},
                {"requestId", record.GetRequestId()});
            return;
        }

        auto& requestState = requestIt->second;
        const auto shardId = requestState.ShardId;
        const auto cookie = requestState.LockCookie;

        if (Settings.CollectShardMetas) {
            Settings.TxManager->AddShard(shardId, false, Settings.TablePath, Settings.TableId.PathId, ShardMetas.at(shardId));
        } else {
            Settings.TxManager->AddShard(shardId, false, Settings.TablePath);
        }
        Settings.TxManager->AddParticipantNode(ev->Sender.NodeId());

        auto& lockState = CookieToLockState.at(cookie);
        YDB_LOG_ENSURE(lockState.Worker);
        YDB_LOG_ENSURE(lockState.LocksInflight > 0);

        YDB_LOG_DEBUG("Received TEvLockRowsResult for buffer lock",
            {"logPrefix", this->LogPrefix},
            {"shardID", shardId},
            {"tablePath", Settings.TablePath},
            {"requestId", record.GetRequestId()},
            {"status", NKikimrDataEvents::TEvLockRowsResult::EStatus_Name(record.GetStatus())});

        ui64 requestId = record.GetRequestId();

        if (auto it = LockSendTime.find(requestId); it != LockSendTime.end()) {
            Settings.Counters->LockLatencyHistogram->Collect((AppData()->TimeProvider->Now() - it->second).MilliSeconds());
            LockSendTime.erase(it);
        }

        auto getIssues = [&record]() {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(record.GetIssues(), issues);
            return issues;
        };

        switch (record.GetStatus()) {
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_SUCCESS:
                break;
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_LOCKS_BROKEN: {
                YDB_LOG_DEBUG("Received STATUS_LOCKS_BROKEN from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"shard", shardId});
                BrokenLocksCount += record.GetLocks().size();
                Settings.TxManager->SetError(shardId);
                RuntimeError(NYql::NDqProto::StatusIds::ABORTED,
                    NYql::TIssuesIds::KIKIMR_LOCKS_INVALIDATED,
                    MakeLockInvalidatedMessage(Settings.TxManager, Settings.TablePath));
                return;
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_OVERLOADED: {
                YDB_LOG_DEBUG("Received STATUS_OVERLOADED from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"shard", shardId});
                if (!RetryLockRequest(record.GetRequestId(), false)) {
                    return RuntimeError(
                        NYql::NDqProto::StatusIds::OVERLOADED,
                        NYql::TIssuesIds::KIKIMR_OVERLOADED,
                        TStringBuilder() << "Table: `" << Settings.TablePath << "` retry limit exceeded.",
                        getIssues());
                }
                return;
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_DEADLOCK: {
                YDB_LOG_DEBUG("Received STATUS_DEADLOCK from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"shard", shardId});
                return RuntimeError(
                    NYql::NDqProto::StatusIds::ABORTED,
                    NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
                    "Deadlock detected",
                    getIssues());
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_SCHEME_ERROR:
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_SCHEME_CHANGED: {
                return RuntimeError(
                    NYql::NDqProto::StatusIds::SCHEME_ERROR,
                    NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                    "Scheme error",
                    getIssues());
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_INTERNAL_ERROR: {
                YDB_LOG_DEBUG("Received STATUS_INTERNAL_ERROR from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"shard", shardId});
                if (!RetryLockRequest(record.GetRequestId(), false)) {
                    return RuntimeError(
                        NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                        NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                        TStringBuilder() << "Table: `" << Settings.TablePath << "` retry limit exceeded.",
                        getIssues());
                }
                return;
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_BAD_REQUEST:{
                return RuntimeError(
                    NYql::NDqProto::StatusIds::BAD_REQUEST,
                    NYql::TIssuesIds::KIKIMR_BAD_REQUEST,
                    "Bad request",
                    getIssues());
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_WRONG_SHARD_STATE: {
                YDB_LOG_DEBUG("Received STATUS_WRONG_SHARD_STATE from datashard",
                    {"logPrefix", this->LogPrefix},
                    {"shard", shardId});
                if (!RetryLockRequest(record.GetRequestId(), false)) {
                    return RuntimeError(
                        NYql::NDqProto::StatusIds::UNAVAILABLE,
                        NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                        TStringBuilder() << "Table: `" << Settings.TablePath << "` retry limit exceeded.",
                        getIssues());
                }
                return;
            }
            default: {
                return RuntimeError(
                    NYql::NDqProto::StatusIds::ABORTED,
                    NYql::TIssuesIds::KIKIMR_OPERATION_ABORTED,
                    "Lock request aborted",
                    getIssues());
            }
        }

        Settings.Counters->ModifiedRowsCount->Add(record.ModifiedKeysSize());
        Settings.Counters->LockedRowsCount->Add(record.LockedKeysSize());

        // The shard is a pessimistic-lock commit participant only when it
        // actually holds locks: a success result with no taken locks (e.g. all
        // rows were absent and skipped) must not make it participate, or the
        // commit would wait forever for a prepare that is never sent to it.
        if (!record.GetLocks().empty()) {
            Settings.TxManager->AddAction(shardId, IKqpTransactionManager::EAction::PESSIMISTIC_LOCK, Settings.QuerySpanId);
        }

        for (const auto& lock : record.GetLocks()) {
            YDB_LOG_ENSURE(Settings.TxManager->AddLock(shardId, lock, Settings.QuerySpanId));
        }

        lockState.Worker->AddLockResult(record.GetRequestId(), ev->Get());

        lockState.Worker->ProcessRowsByLockResult(record.GetRequestId(),
            [&](const TOwnedCellVec& row, bool locked, bool modified) {
                if (locked) {
                    if (lockState.CollectRows) {
                        lockState.CollectedRows.emplace_back(row, modified);
                    }
                } else {
                    // skipped absent row
                    YDB_LOG_ENSURE(!modified);
                }
            });

        --lockState.LocksInflight;
        YDB_LOG_ENSURE(ShardToState.at(shardId).PendingRequests.erase(requestIt->first) == 1);
        LockIdToState.erase(requestIt);

        if (lockState.LocksInflight == 0 && !PendingResolves.contains(cookie)) {
            EndQueryTraceSpan(lockState.Span, Ydb::StatusIds::SUCCESS);
            lockState.Span = {};
            Settings.Callbacks->OnLookupTaskFinished(cookie, Settings.TableId.PathId);
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvDeliveryProblem from datashard",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});
        auto* shard = ShardToState.FindPtr(ev->Get()->TabletId);
        if (!shard) {
            // A delivery notification can arrive after the statement unlinked this pipe.
            return;
        }
        shard->HasPipe = false;
        // An immediate retry may register a new request on the same pipe.
        const TVector<ui64> toRetry(shard->PendingRequests.begin(), shard->PendingRequests.end());
        for (const auto requestId : toRetry) {
            Settings.Counters->IteratorDeliveryProblems->Inc();
            if (!RetryLockRequest(requestId, true)) {
                return RuntimeError(
                    NYql::NDqProto::StatusIds::UNAVAILABLE,
                    NYql::TIssuesIds::KIKIMR_TEMPORARILY_UNAVAILABLE,
                    TStringBuilder() << "Table: `" << Settings.TablePath << "` retry limit exceeded.",
                    {});
            }
        }
    }

    void Handle(TEvPrivate::TEvRetryLock::TPtr& ev) {
        const ui64 failedRequestId = ev->Get()->RequestId;
        auto requestIt = LockIdToState.find(failedRequestId);
        if (requestIt == LockIdToState.end()) {
            YDB_LOG_DEBUG("Received retry request for already finished/non-existing request",
                {"logPrefix", this->LogPrefix},
                {"requestId", failedRequestId});
            return;
        }

        auto& failedRequest = requestIt->second;
        auto& lockState = CookieToLockState.at(failedRequest.LockCookie);
        DoRetryLockRequest(failedRequestId, lockState, failedRequest);
    }

    bool RetryLockRequest(const ui64 failedRequestId, bool allowInstantRetry) {
        auto& failedRequest = LockIdToState.at(failedRequestId);
        auto& lockState = CookieToLockState.at(failedRequest.LockCookie);
        YDB_LOG_DEBUG("Retrying row lock request",
            {"logPrefix", this->LogPrefix},
            {"table", Settings.TablePath},
            {"failedRequestId", failedRequestId},
            {"shardId", failedRequest.ShardId});
        YDB_LOG_ENSURE(ShardToState.at(failedRequest.ShardId).PendingRequests.erase(failedRequestId) == 1);
        failedRequest.Blocked = true;

        if (failedRequest.RetryAttempts >= MaxShardRetries()) {
            YDB_LOG_DEBUG("Retry limit exceeded, resolving table shards",
                {"logPrefix", this->LogPrefix},
                {"table", Settings.TablePath},
                {"failedRequestId", failedRequestId},
                {"shardId", failedRequest.ShardId});
            return HandleLockRetryExceeded(failedRequestId, lockState);
        }

        ++failedRequest.RetryAttempts;
        auto delay = CalcDelay(failedRequest.RetryAttempts, allowInstantRetry);
        if (delay == TDuration::Zero()) {
            DoRetryLockRequest(failedRequestId, lockState, failedRequest);
        } else {
            TlsActivationContext->Schedule(
                delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvRetryLock>(failedRequestId))
            );
        }

        return true;
    }

    void DoRetryLockRequest(const ui64 failedRequestId, TLockState& lockState, TRequestState& failedRequest) {
        YDB_LOG_ENSURE(failedRequest.Blocked);
        --lockState.LocksInflight;
        const auto guard = Settings.TypeEnv.BindAllocator();
        lockState.Worker->RebuildLockRequest(failedRequestId, LockRequestId);
        while (true) {
            auto [shardId, lockRequest] = lockState.Worker->PopNextLockRequest();
            if (!lockRequest) {
                break;
            }
            const ui64 newRequestId = lockRequest->Record.GetRequestId();
            ++lockState.LocksInflight;
            StartLockRequest(failedRequest.LockCookie, failedRequest.ShardId, std::move(lockRequest), lockState.Span);
            LockIdToState.at(newRequestId).RetryAttempts = failedRequest.RetryAttempts;
        }
        LockIdToState.erase(failedRequestId);
        LockSendTime.erase(failedRequestId);
    }

    bool HandleLockRetryExceeded(ui64 failedRequestId, TLockState& lockState) {
        --lockState.LocksInflight;
        const auto guard = Settings.TypeEnv.BindAllocator();
        lockState.Worker->ResetLockRowsProcessing(failedRequestId);
        PendingResolves.insert(LockIdToState.at(failedRequestId).LockCookie);
        LockIdToState.erase(failedRequestId);
        LockSendTime.erase(failedRequestId);
        return ResolveTableShards(lockState.Span);
    }

    bool ResolveTableShards(const NWilson::TSpan& span) {
        if (ResolveShardsInProgress) {
            return true;
        }

        if (++TotalResolveShardsAttempts > MaxShardResolves()) {
            return false;
        }

        YDB_LOG_DEBUG("Resolve table shards",
            {"logPrefix", this->LogPrefix},
            {"table", Settings.TablePath});
        ResolveShardsInProgress = true;

        Partitioning.Reset();

        auto request = MakeHolder<NSchemeCache::TSchemeCacheRequest>();
        request->DatabaseName = Settings.Database;

        TVector<TCell> minusInf(KeyColumnTypes.size());
        TVector<TCell> plusInf;
        TTableRange range(minusInf, true, plusInf, true, false);

        request->ResultSet.emplace_back(MakeHolder<TKeyDesc>(Settings.TableId, range, TKeyDesc::ERowOperation::Read,
            KeyColumnTypes, TVector<TKeyDesc::TColumnOp>{}));

        Settings.Counters->IteratorsShardResolve->Inc();

        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(request), 0, 0, span.GetTraceId());
        return true;
    }

    void Handle(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvResolveKeySetResult",
            {"logPrefix", this->LogPrefix},
            {"table", Settings.TablePath});
        if (!ResolveShardsInProgress) {
            return;
        }
        ResolveShardsInProgress = false;
        if (ev->Get()->Request->ErrorCount > 0) {
            TString errorMsg = TStringBuilder() << "Failed to get partitioning for table: " << Settings.TablePath;
            return RuntimeError(
                NYql::NDqProto::StatusIds::SCHEME_ERROR,
                NYql::TIssuesIds::KIKIMR_SCHEME_MISMATCH,
                errorMsg);
        }

        auto& resultSet = ev->Get()->Request->ResultSet;
        YQL_ENSURE(resultSet.size() == 1, "Expected one result for range [NULL, +inf)");
        Partitioning = TShardPartitionIndex(resultSet[0].KeyDescription->Partitioning);

        ProcessResolveResult();
    }

    void ProcessResolveResult() {
        for (ui64 cookie : std::exchange(PendingResolves, {})) {
            auto& state = CookieToLockState.at(cookie);
            const auto guard = Settings.TypeEnv.BindAllocator();
            StartLockTask(cookie, state);

            if (state.LocksInflight == 0) {
                RuntimeError(
                    NYql::NDqProto::StatusIds::INTERNAL_ERROR,
                    NYql::TIssuesIds::KIKIMR_INTERNAL_ERROR,
                    TStringBuilder() << "Table: `" << Settings.TablePath
                        << "` re-resolve dispatched no lock requests.");
                return;
            }
        }
    }

    void RuntimeError(
            NYql::NDqProto::StatusIds::StatusCode statusCode,
            NYql::EYqlIssueCode id,
            const TString& message,
            const NYql::TIssues& subIssues = {}) {
        for (auto& [_, state] : CookieToLockState) {
            if (state.Span) {
                state.Span.EndError(message);
            }
        }
        if (LockActorSpan) {
            LockActorSpan.EndError(message);
        }
        Settings.Callbacks->OnLookupError(statusCode, id, message, subIssues);
    }

    void FillStats(TWriteStatsAccumulator& stats) override {
        // SkipAbsent can filter every key, but the report still needs the table for affected_rows=0.
        if (std::exchange(HasTableAccess, false)) {
            auto& table = stats.Table(Settings.TablePath);
            table.SetReadRows(table.GetReadRows() + std::exchange(LockRowsCount, 0));
        }
        if (BrokenLocksCount) {
            auto& locks = stats.LockStats();
            locks.SetBrokenAsVictim(locks.GetBrokenAsVictim() + std::exchange(BrokenLocksCount, 0));
        }
    }

private:
    TKqpBufferLockSettings Settings;
    TShardPartitionIndex Partitioning;
    THashMap<ui64, TShardMeta> ShardMetas;
    const TString LogPrefix;
    TVector<NScheme::TTypeInfo> KeyColumnTypes;

    // A disconnected shard may still have a subscription to release at the statement boundary.
    bool LinkedPipeCache = false;
    const TActorId PipeCacheId = NKikimr::MakePipePerNodeCacheID(false);

    THashMap<ui64, TLockState> CookieToLockState;
    THashMap<ui64, TShardState> ShardToState;
    THashSet<ui64> PendingResolves;
    THashMap<ui64, TRequestState> LockIdToState;

    ui64 LockRequestId = 0;

    ui64 TotalResolveShardsAttempts = 0;
    bool ResolveShardsInProgress = false;

    bool HasTableAccess = false;
    ui64 LockRowsCount = 0;
    ui64 BrokenLocksCount = 0;

    THashMap<ui64, TInstant> LockSendTime;

    NWilson::TSpan LockActorSpan;
};

}

std::pair<IKqpBufferTableLock*, NActors::IActor*> CreateKqpBufferTableLock(TKqpBufferLockSettings&& settings) {
    auto* ptr = new TKqpBufferLockActor(std::move(settings));
    return {ptr, ptr};
}

}
}
