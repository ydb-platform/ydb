#include "kqp_stream_lookup_actor.h"

#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/kqp/tracing/kqp_shard_rendering.h>
#include <ydb/core/kqp/tracing/kqp_task_rendering.h>
#include <ydb/core/actorlib_impl/long_timer.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/engine/minikql/minikql_engine_host.h>
#include <ydb/core/kqp/common/kqp_resolve.h>
#include <ydb/core/kqp/common/kqp_event_ids.h>
#include <ydb/core/kqp/common/kqp_shard_meta.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/runtime/kqp_scan_data.h>
#include <ydb/core/kqp/runtime/kqp_read_iterator_common.h>
#include <ydb/core/kqp/runtime/kqp_stream_lookup_worker.h>
#include <ydb/core/kqp/runtime/kqp_stream_lock_worker.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/data_events/events.h>

#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/wilson/wilson_event_budget.h>
#include <optional>
#include <yql/essentials/public/issue/yql_issue_message.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_impl.h>
#include <ydb/library/yql/dq/runtime/streaming/dq_compute_actor_watermarks.h>
#include <ydb/library/wilson_ids/wilson.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace NKikimr {
namespace NKqp {

namespace {

static constexpr TDuration SCHEME_CACHE_REQUEST_TIMEOUT = TDuration::Seconds(10);
NActors::TActorId MainPipeCacheId = NKikimr::MakePipePerNodeCacheID(false);
NActors::TActorId FollowersPipeCacheId = NKikimr::MakePipePerNodeCacheID(true);

TKqpStreamLockSettings BuildStreamLockSettings(
    const NMiniKQL::THolderFactory& holderFactory,
    const NKikimrKqp::TKqpStreamLookupSettings& settings,
    TMaybe<ui64> lockTxId,
    TMaybe<ui32> nodeLockId,
    NKqpProto::EIsolationLevel isolationLevel,
    TMaybe<NKikimrDataEvents::ELockMode> lockMode,
    const TString& database,
    ui64 querySpanId)
{
    YDB_LOG_ENSURE(isolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_READ_COMMITTED_RW);
    YDB_LOG_ENSURE(lockMode);
    YDB_LOG_ENSURE(*lockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE);

    TKqpStreamLockSettings lockSettings(holderFactory);
    lockSettings.Table = settings.GetTable();
    for (const auto& col : settings.GetKeyColumns()) {
        lockSettings.KeyColumns.push_back(col);
    }
    for (const auto& col : settings.GetColumns()) {
        lockSettings.Columns.push_back(col);
    }
    lockSettings.LockTxId = lockTxId ? *lockTxId : 0;
    lockSettings.LockNodeId = nodeLockId ? *nodeLockId : 0;
    lockSettings.LockMode = (isolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_READ_COMMITTED_RW)
        ? NKikimrDataEvents::ELockMode::PESSIMISTIC_EXCLUSIVE
        : *lockMode;
    lockSettings.Database = database;
    lockSettings.Snapshot.SetStep(settings.GetSnapshot().GetStep());
    lockSettings.Snapshot.SetTxId(settings.GetSnapshot().GetTxId());
    lockSettings.SkipAbsent = true; // For UPDATE/DELETE WHERE and SELECT FOR UPDATE
    lockSettings.QuerySpanId = querySpanId;
    return lockSettings;
}

class TKqpStreamLookupActor : public NActors::TActorBootstrapped<TKqpStreamLookupActor>, public NYql::NDq::IDqComputeActorAsyncInput {
public:
    TKqpStreamLookupActor(NYql::NDq::IDqAsyncIoFactory::TInputTransformArguments&& args, NKikimrKqp::TKqpStreamLookupSettings&& settings,
        TIntrusivePtr<TKqpCounters> counters, TIntrusivePtr<TVectorIndexLevelsCache> vectorIndexLevelsCache)
        : LogPrefix(TStringBuilder() << "StreamLookupActor, inputIndex: " << args.InputIndex << ", CA Id " << args.ComputeActorId)
        , InputIndex(args.InputIndex)
        , Input(args.TransformInput)
        , ComputeActorId(args.ComputeActorId)
        , TypeEnv(args.TypeEnv)
        , Alloc(args.Alloc)
        , Snapshot(settings.GetSnapshot().GetStep(), settings.GetSnapshot().GetTxId())
        , AllowInconsistentReads(settings.GetAllowInconsistentReads())
        , UseFollowers(settings.GetAllowUseFollowers())
        , IsTableImmutable(settings.GetIsTableImmutable())
        , HasVectorTopK(settings.HasVectorTopK())
        , PipeCacheId(UseFollowers ? FollowersPipeCacheId : MainPipeCacheId)
        , LockTxId(settings.HasLockTxId() ? settings.GetLockTxId() : TMaybe<ui64>())
        , NodeLockId(settings.HasLockNodeId() ? settings.GetLockNodeId() : TMaybe<ui32>())
        , LockMode(settings.HasLockMode() ? settings.GetLockMode() : TMaybe<NKikimrDataEvents::ELockMode>())
        , QuerySpanId(settings.HasQuerySpanId() ? settings.GetQuerySpanId() : 0)
        , MaxRowsProcessingOverride(settings.GetMaxRowsProcessing())
        , WatermarksTracker(args.WatermarksTracker)
        , SchemeCacheRequestTimeout(SCHEME_CACHE_REQUEST_TIMEOUT)
        , LookupStrategy(settings.GetLookupStrategy())
        , IsolationLevel(settings.GetIsolationLevel())
        , Database(settings.GetDatabase())
        , StreamLockWorker(
            LookupStrategy == NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP
                ? CreateStreamLockWorker(BuildStreamLockSettings(
                    args.HolderFactory, settings, LockTxId, NodeLockId,
                    IsolationLevel, LockMode, Database, QuerySpanId))
                : nullptr)
        , StreamLookupWorker(CreateStreamLookupWorker(
            std::move(settings),
            args.TaskId,
            args.TypeEnv,
            args.HolderFactory,
            args.InputDesc, vectorIndexLevelsCache))
        , LookupTablePath(StreamLookupWorker ? TString(StreamLookupWorker->GetTablePath()) : TString())
        , MaxTotalBytesQuota(MaxTotalBytesQuotaStreamLookup())
        , MaxRowsProcessing(MaxRowsProcessingStreamLookup())
        , MaxInFlightReads(MaxInFlightReadsStreamLookup())
        , MaxBytesPerFetch(MaxBytesPerFetchStreamLookup())
        , MaxInFlightLocks(MaxInFlightLocksStreamLookup())
        , Counters(counters)
        , CollectShardMetas(
            // The only consumer of the registered partitioning metadata is the
            // split/merge handling, enabled only under the WriteSeqNum
            // protocol (pessimistic ReadCommitted locks only): reuse the same
            // feature flag as the write actor's AttachWriteSeqNum.
            LockMode && *LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE
            && AppData()->FeatureFlags.GetEnableDataShardUncommittedWriteSeqNum())
        , VectorIndexLevelsCache(std::move(vectorIndexLevelsCache))
        , LookupActorSpan(TWilsonKqp::LookupActor, std::move(args.TraceId), "Lookup rows")
    {
        IngressStats.Level = args.StatsLevel;
        if (MaxRowsProcessingOverride) {
            MaxRowsProcessing = MaxRowsProcessingOverride;
        }
    }

    virtual ~TKqpStreamLookupActor() {
        if (Alloc) {
            TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
            Input.Clear();
            if (StreamLookupWorker) {
                StreamLookupWorker->ClearResults(Alloc->Ref());
            }
            StreamLookupWorker.reset();
            StreamLockWorker.reset();
        }
    }

    void Bootstrap() {
        YDB_LOG_DEBUG("Stream lookup actor started",
            {"logPrefix", this->LogPrefix});

        Counters->StreamLookupActorsCount->Inc();
        ResolveTableShards();
        Become(&TKqpStreamLookupActor::StateFunc);
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_STREAM_LOOKUP_ACTOR;
    }

    void FillExtraStats(NYql::NDqProto::TDqTaskStats* stats , bool last, const NYql::NDq::TDqMeteringStats* mstats) override {
        AddReadTraceStats(LookupActorSpan, *stats, TotalRetryAttempts);
        if (last) {
            NYql::NDqProto::TDqTableStats* tableStats = nullptr;
            for (auto& table : *stats->MutableTables()) {
                if (table.GetTablePath() == StreamLookupWorker->GetTablePath()) {
                    tableStats = &table;
                }
            }

            if (!tableStats) {
                tableStats = stats->AddTables();
                tableStats->SetTablePath(StreamLookupWorker->GetTablePath());
            }

            ui64 rowsReadEstimate = ReadRowsCount;
            ui64 bytesReadEstimate = ReadBytesCount;

            if (mstats && !HasVectorTopK) {
                switch(LookupStrategy) {
                    case NKqpProto::EStreamLookupStrategy::LOOKUP:
                    case NKqpProto::EStreamLookupStrategy::UNIQUE:
                    case NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP: {
                        // in lookup case without top-K pushdown we return as result actual data, that we read from the datashard.
                        rowsReadEstimate = mstats->Inputs[InputIndex]->RowsConsumed;
                        bytesReadEstimate = mstats->Inputs[InputIndex]->BytesConsumed;
                        break;
                    }
                    default:
                        ;
                }
            }

            auto affectedShards = Reads.AffectedShards();
            // TODO: use evread statistics after KIKIMR-16924
            tableStats->SetReadRows(tableStats->GetReadRows() + rowsReadEstimate);
            tableStats->SetReadBytes(tableStats->GetReadBytes() + bytesReadEstimate);
            tableStats->SetAffectedPartitions(tableStats->GetAffectedPartitions() + affectedShards.size());

            NKqpProto::TKqpTableExtraStats tableExtraStats;
            auto readActorTableAggrExtraStats = tableExtraStats.MutableReadActorTableAggrExtraStats();
            for (const auto& shardId : affectedShards) {
                readActorTableAggrExtraStats->AddAffectedShards(shardId);
            }

            tableStats->MutableExtra()->PackFrom(tableExtraStats);

            LockInfo.FillExtraStats(stats);
        }
    }

private:
    enum class EReadState {
        Initial,
        Running,
        Blocked, // Read can't accept new data, but not finished yet
        Finished,
    };

    std::string_view ReadStateToString(EReadState state) {
        switch (state) {
            case EReadState::Initial: return "Initial"sv;
            case EReadState::Running: return "Running"sv;
            case EReadState::Blocked: return "Blocked"sv;
            case EReadState::Finished: return "Finished"sv;
        }
    }

    struct TReadState {
        TReadState(ui64 id, ui64 shardId)
            : Id(id)
            , ShardId(shardId)
            , State(EReadState::Initial) {}

        bool Finished() const {
            return (State == EReadState::Finished);
        }

        void SetBlocked() {
            State = EReadState::Blocked;
        }

        const ui64 Id;
        const ui64 ShardId;
        EReadState State;
        ui64 LastSeqNo = 0;
    };

    struct TLockState {
        enum class EState {
            Initial,
            Running,
            Blocked,
            Finished,
        };

        TLockState(ui64 id, ui64 shardId)
            : Id(id)
            , ShardId(shardId) {}

        bool Finished() const {
            return (State == EState::Finished);
        }

        void SetBlocked() {
            State = EState::Blocked;
        }

        const ui64 Id;
        const ui64 ShardId;
        EState State = EState::Initial;
    };

    struct TShardState {
        ui64 RetryAttempts = 0;
        std::unordered_set<ui64> Reads;
        std::unordered_set<ui64> Locks;
        bool HasPipe = false;
    };

    struct TReads {
        std::unordered_map<ui64, TReadState> Reads;
        std::unordered_map<ui64, TLockState> Locks;
        std::unordered_map<ui64, TShardState> ShardsState;

        std::unordered_map<ui64, TReadState>::iterator begin() { return Reads.begin(); }

        std::unordered_map<ui64, TReadState>::iterator end() { return Reads.end(); }

        std::unordered_map<ui64, TReadState>::iterator find(ui64 readId) {
            return Reads.find(readId);
        }

        std::unordered_map<ui64, TLockState>::iterator findLock(ui64 lockId) {
            return Locks.find(lockId);
        }

        std::unordered_map<ui64, TLockState>::iterator endLocks() { return Locks.end(); }

        void insertRead(ui64 readId, TReadState&& read) {
            const auto [readIt, succeeded] = Reads.insert({readId, std::move(read)});
            YQL_ENSURE(succeeded);
            ShardsState[readIt->second.ShardId].Reads.emplace(readIt->second.Id);
        }

        size_t InFlightReads() const {
            return Reads.size();
        }

        size_t InFlightLocks() const {
            return Locks.size();
        }

        std::vector<ui64> AffectedShards() const {
            std::vector<ui64> result;
            result.reserve(ShardsState.size());
            for(const auto& [shard, _]: ShardsState) {
                result.push_back(shard);
            }
            return result;
        }

        bool CheckShardRetriesExceeded(TReadState& failedRead) {
            return CheckShardRetriesExceededImpl(failedRead.ShardId);
        }

        bool CheckShardRetriesExceededImpl(ui64 shardId) {
            const auto& shardState = ShardsState[shardId];
            return shardState.RetryAttempts + 1 > MaxShardRetries();
        }

        bool CheckShardRetriesExceededLock(const TLockState& failedLock) {
            return CheckShardRetriesExceededImpl(failedLock.ShardId);
        }

        TDuration CalcDelayForShardImpl(ui64 shardId, bool allowInstantRetry) {
            auto& shardState = ShardsState[shardId];
            ++shardState.RetryAttempts;
            return CalcDelay(shardState.RetryAttempts, allowInstantRetry);
        }

        TDuration CalcDelayForShard(TReadState& failedRead, bool allowInstantRetry) {
            return CalcDelayForShardImpl(failedRead.ShardId, allowInstantRetry);
        }

        TDuration CalcDelayForShardLock(const TLockState& failedLock, bool allowInstantRetry) {
            return CalcDelayForShardImpl(failedLock.ShardId, allowInstantRetry);
        }

        void eraseRead(TReadState& read) {
            ShardsState[read.ShardId].Reads.erase(read.Id);
            Reads.erase(read.Id);
        }

        std::vector<TReadState*> GetShardReads(ui64 shardId) {
            auto it = ShardsState.find(shardId);
            std::vector<TReadState*> result;
            if (it == ShardsState.end()) {
                return result;
            }

            for(ui64 readId: it->second.Reads) {
                auto it = Reads.find(readId);
                YQL_ENSURE(it != Reads.end());
                result.push_back(&it->second);
            }

            return result;
        }

        bool NeedToCreatePipe(ui64 shardId) {
            return !ShardsState[shardId].HasPipe;
        }

        void SetPipeCreated(ui64 shardId) {
            ShardsState[shardId].HasPipe = true;
        }

        void SetPipeDestroyed(ui64 shardId) {
            ShardsState[shardId].HasPipe = false;
        }

        void insertLock(ui64 lockId, TLockState&& lock) {
            const auto [lockIt, succeeded] = Locks.insert({lockId, std::move(lock)});
            YQL_ENSURE(succeeded);
            ShardsState[lockIt->second.ShardId].Locks.emplace(lockIt->second.Id);
        }

        void eraseLock(const TLockState& lock) {
            ShardsState[lock.ShardId].Locks.erase(lock.Id);
            Locks.erase(lock.Id);
        }

        std::vector<TLockState*> GetShardLocks(ui64 shardId) {
            auto it = ShardsState.find(shardId);
            std::vector<TLockState*> result;
            if (it == ShardsState.end()) {
                return result;
            }

            for(ui64 lockId: it->second.Locks) {
                auto it = Locks.find(lockId);
                YQL_ENSURE(it != Locks.end());
                result.push_back(&it->second);
            }

            return result;
        }
    };

    struct TEvPrivate {
        enum EEv {
            EvRetryRead = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
            EvRetryLock,
            EvSchemeCacheRequestTimeout
        };

        struct TEvSchemeCacheRequestTimeout : public TEventLocal<TEvSchemeCacheRequestTimeout, EvSchemeCacheRequestTimeout> {
        };

        struct TEvRetryRead : public TEventLocal<TEvRetryRead, EvRetryRead> {
            explicit TEvRetryRead(ui64 readId, ui64 lastSeqNo, bool instantStart = false)
                : ReadId(readId)
                , LastSeqNo(lastSeqNo)
                , InstantStart(instantStart) {
            }

            const ui64 ReadId;
            const ui64 LastSeqNo;
            const bool InstantStart;
        };

        struct TEvRetryLock : public TEventLocal<TEvRetryLock, EvRetryLock> {
            explicit TEvRetryLock(ui64 lockId, bool instantStart = false)
                : LockId(lockId)
                , InstantStart(instantStart) {
            }

            const ui64 LockId;
            const bool InstantStart;
        };
    };

private:
    void SaveState(const NYql::NDqProto::TCheckpoint&, NYql::NDq::TSourceState&) final {}
    void LoadState(const NYql::NDq::TSourceState&) final {}
    void CommitState(const NYql::NDqProto::TCheckpoint&) final {}

    ui64 GetInputIndex() const final {
        return InputIndex;
    }

    const NYql::NDq::TDqAsyncStats& GetIngressStats() const final {
        return IngressStats;
    }

    void PassAway() final {
        TraceLookupSummary("pass_away");
        ShardReadTrace.Finish(LookupActorSpan);
        Counters->StreamLookupActorsCount->Dec();

        if (!LockSendTime.empty()) {
            TInstant now = AppData()->TimeProvider->Now();
            TDuration maxInFlightTime = TDuration::Zero();
            for (const auto& [requestId, sendTime] : LockSendTime) {
                TDuration elapsed = now - sendTime;
                if (elapsed > maxInFlightTime) {
                    maxInFlightTime = elapsed;
                }
            }
            Counters->MaxInFlightLockTimeOnExit->Collect(maxInFlightTime.MilliSeconds());
        }

        for (const auto& [lockId, lockState] : Reads.Locks) {
            ReleaseLockQuota(lockId);
        }

        {
            auto alloc = BindAllocator();
            Input.Clear();
            if (StreamLookupWorker) {
                StreamLookupWorker->ClearResults(Alloc->Ref());
            }
            StreamLookupWorker.reset();
            StreamLockWorker.reset();
            for (auto& [id, state] : Reads) {
                Counters->SentIteratorCancels->Inc();
                auto cancel = MakeHolder<TEvDataShard::TEvReadCancel>();
                cancel->Record.SetReadId(id);
                Send(PipeCacheId, new TEvPipeCache::TEvForward(cancel.Release(), state.ShardId, false));
            }
        }

        Send(PipeCacheId, NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
        if (LookupActorSpan) {
            AddReadTraceAttributes(LookupActorSpan, LookupTablePath, ReadRowsCount, TotalRetryAttempts);
            LookupActorSpan.End();
        }
        TActorBootstrapped<TKqpStreamLookupActor>::PassAway();
    }

    i64 GetAsyncInputData(NKikimr::NMiniKQL::TUnboxedValueBatch& batch, TMaybe<TInstant>& maybeWatermark, bool& finished, i64 freeSpace) final {
        YQL_ENSURE(!batch.IsWide(), "Wide stream is not supported");
        SentResultsAvailable = false;
        ++TracePollCalls;
        PollPerformedFetch = false;

        if (ResolveShardsInProgress) {
            finished = false;
            TraceLookupState("lookup poll resolving", freeSpace, 0, false);
            return 0;
        }

        auto replyResultStats = StreamLookupWorker->ReplyResult(batch, freeSpace);
        ReadRowsCount += replyResultStats.ReadRowsCount;
        ReadBytesCount += replyResultStats.ReadBytesCount;

        while (!UnmodifiedOutputRows.empty() && (i64)replyResultStats.ResultBytesCount <= freeSpace) {
            auto row = std::move(UnmodifiedOutputRows.front());
            UnmodifiedOutputRows.pop_front();
            i64 rowSize = 0;
            const auto& columnTypes = StreamLockWorker->GetColumnTypes();
            for (size_t colIdx = 0; colIdx < columnTypes.size(); ++colIdx) {
                auto elem = row.GetElement(colIdx);
                rowSize += NMiniKQL::GetUnboxedValueSize(elem, columnTypes[colIdx]).AllocatedBytes;
            }
            batch.push_back(std::move(row));
            replyResultStats.ResultRowsCount += 1;
            replyResultStats.ResultBytesCount += rowSize;
        }

        // Fetch input rows if we have less than max in flight reads in the scheduled queue.
        if (StreamLookupWorker->ScheduledRequestsCount() < MaxInFlightReads && !IsLockWorkerOverloaded()) {
            FetchInputRows();
        }

        if (Partitioning) {
            ProcessInputRows();
        }

        const bool inputRowsFinished = LastFetchStatus == NUdf::EFetchStatus::Finish;
        const bool allReadsFinished = AllReadsFinished();
        const bool allRowsProcessed = StreamLookupWorker->AllRowsProcessed() && (!StreamLockWorker || StreamLockWorker->AllRowsProcessed()) && UnmodifiedOutputRows.empty();
        const bool hasPendingResults = StreamLookupWorker->HasPendingResults();
        bool inputUnpaused = false;

        if (allReadsFinished && allRowsProcessed && !hasPendingResults) {
            if (LastFetchStatus == NUdf::EFetchStatus::Yield) {
                if (WatermarksTracker && WatermarksTracker->HasPendingWatermark()) {
                    // No unprocessed data: pop and send watermark
                    maybeWatermark = WatermarksTracker->GetPendingWatermark();
                    WatermarksTracker->PopPendingWatermark();
                    inputUnpaused = true; // we unpaused input, so we should try fetching more data
                }
            }
        } else {
            if (batch.empty()) {
                // Checkpointing special case: nothing to return yet, but in-flight requests exists
                // Return 1 to indicate this condition (it will propagate by TComputeActorAsyncInputHelper::PollAsyncInput -> TComputeActorAsyncInputHelperSync::AsyncDataPush -> TDqAsyncInputBuffer::Push -> TDqAsyncInputBuffer::IsPending -> TDqSyncComputeActorBase::ReadyToCheckpoint)
                replyResultStats.ResultBytesCount++;
            }
        }

        // If we have no new reads, no pending results and lock worker is not overloaded,
        // we can fetch input rows again.
        bool noNewReads = (
            Partitioning && Reads.InFlightReads() + StreamLookupWorker->ScheduledRequestsCount() == 0
            && LastFetchStatus == NUdf::EFetchStatus::Ok);
        if (hasPendingResults || (noNewReads && !IsLockWorkerOverloaded()) || inputUnpaused) {
            // has more results
            if (!SentResultsAvailable) {
                Send(ComputeActorId, NActors::NewEvent<TEvNewAsyncInputDataArrived>(InputIndex));
                SentResultsAvailable = true;
            }
        }

        finished = inputRowsFinished && allReadsFinished && allRowsProcessed;
        TraceLookupState("lookup poll returned", freeSpace, replyResultStats.ResultRowsCount, finished);
        if (finished && !TraceFinishedReported) {
            TraceFinishedReported = true;
            LookupEvents.Event(LookupActorSpan, 10, "lookup finished reported", NWilson::TSpanEventBudget::EKind::Terminal);
        }

        YDB_LOG_DEBUG("Returned lookup results",
            {"logPrefix", this->LogPrefix},
            {"resultBytesCount", replyResultStats.ResultBytesCount},
            {"resultRowsCount", replyResultStats.ResultRowsCount},
            {"finished", finished});

        return replyResultStats.ResultBytesCount;
    }

    TMaybe<google::protobuf::Any> ExtraData() override {
        auto info = LockInfo.GetExtraData();
        for (const auto& [shardId, meta] : ShardMetas) {
            // The borders identify the lock's creation range even when the scheme cache supplies version zero.
            FillShardPartitioningInfo(*info.AddShardPartitioningInfo(), shardId, meta, StreamLookupWorker->GetTableId().SchemaVersion);
        }
        google::protobuf::Any result;
        result.PackFrom(info);
        return result;
    }

    STFUNC(StateFunc) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, Handle);
                hFunc(TEvDataShard::TEvReadResult, Handle);
                hFunc(TEvPipeCache::TEvDeliveryProblem, Handle);
                hFunc(TEvPrivate::TEvSchemeCacheRequestTimeout, Handle);
                hFunc(TEvPrivate::TEvRetryRead, Handle);
                hFunc(TEvPrivate::TEvRetryLock, Handle);
                hFunc(NEvents::TDataEvents::TEvLockRowsResult, Handle);
                IgnoreFunc(TEvTxProxySchemeCache::TEvInvalidateTableResult);
                default:
                    RuntimeError(TStringBuilder() << "Unexpected event: " << ev->GetTypeRewrite(),
                        NYql::NDqProto::StatusIds::INTERNAL_ERROR);
            }
        } catch (const NKikimr::TMemoryLimitExceededException& e) {
            RuntimeError("Memory limit exceeded at stream lookup", NYql::NDqProto::StatusIds::PRECONDITION_FAILED);
        } catch (const yexception& e) {
            RuntimeError(e.what(), NYql::NDqProto::StatusIds::INTERNAL_ERROR);
        }
    }

    void Handle(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvResolveKeySetResult",
            {"logPrefix", this->LogPrefix},
            {"table", StreamLookupWorker->GetTablePath()});
        if (!ResolveShardsInProgress) {
            return;
        }
        ResolveShardsInProgress = false;
        if (ev->Get()->Request->ErrorCount > 0) {
            TString errorMsg = TStringBuilder() << "Failed to get partitioning for table: "
                << StreamLookupWorker->GetTablePath();
            LookupActorStateSpan.EndError(errorMsg);

            return RuntimeError(errorMsg, NYql::NDqProto::StatusIds::SCHEME_ERROR);
        }

        if (IsolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_SNAPSHOT_RO) {
            YQL_ENSURE(!LockTxId, "SnapshotReadOnly should not take locks");
        }
        if (LockTxId && IsolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_SNAPSHOT_RW && LookupStrategy == NKqpProto::EStreamLookupStrategy::UNIQUE) {
            YQL_ENSURE(LockMode == NKikimrDataEvents::OPTIMISTIC);
        } else if (LockTxId && IsolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_SNAPSHOT_RW) {
            YQL_ENSURE(LockMode == NKikimrDataEvents::OPTIMISTIC_SNAPSHOT_ISOLATION);
        } else if (LockTxId && (IsolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_SERIALIZABLE || IsolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_STRICT_SERIALIZABLE)) {
            YQL_ENSURE(LockMode == NKikimrDataEvents::OPTIMISTIC);
        } else if (LockTxId && IsolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_READ_COMMITTED_RW) {
            YQL_ENSURE(LockMode == NKikimrDataEvents::PESSIMISTIC_NONE);
        }
        LookupActorStateSpan.EndOk();

        auto& resultSet = ev->Get()->Request->ResultSet;
        YQL_ENSURE(resultSet.size() == 1, "Expected one result for range [NULL, +inf)");
        Partitioning = TShardPartitionIndex(resultSet[0].KeyDescription->Partitioning);

        ProcessInputRows();

        if (!SentResultsAvailable) {
            Send(ComputeActorId, NActors::NewEvent<TEvNewAsyncInputDataArrived>(InputIndex));
            SentResultsAvailable = true;
        }
    }

    void Handle(TEvDataShard::TEvReadResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        auto readIt = Reads.find(record.GetReadId());
        if (readIt == Reads.end() || readIt->second.State != EReadState::Running) {
            YDB_LOG_DEBUG("Dropped read: already completed or blocked",
                {"logPrefix", this->LogPrefix},
                {"readId", record.GetReadId()});
            return;
        }

        auto& read = readIt->second;
        ShardReadTrace.ReadResult(LookupActorSpan, read.ShardId, ev->Sender.NodeId(),
            record.GetReadId(), record.GetRowCount(), record.GetStatus().GetCode(), record.GetFinished());
        LookupEvents.Event(LookupActorSpan, 12, "lookup read result handled", [&] {
            NWilson::TKeyValueList attributes;
            attributes["read_id"] = static_cast<i64>(record.GetReadId());
            attributes["shard_id"] = static_cast<i64>(read.ShardId);
            attributes["rows"] = static_cast<i64>(record.GetRowCount());
            attributes["finished"] = record.GetFinished();
            attributes["status"] = static_cast<i64>(record.GetStatus().GetCode());
            return attributes;
        });
        ui64 shardId = read.ShardId;

        TStringBuilder txLocks;
        for (const auto& lock : record.GetTxLocks()) {
            txLocks << lock.ShortDebugString();
        }
        TStringBuilder brokenTxLocks;
        for (const auto& lock : record.GetBrokenTxLocks()) {
            brokenTxLocks << lock.ShortDebugString();
        }

        YDB_LOG_DEBUG("Received TEvReadResult from table shard",
            {"logPrefix", this->LogPrefix},
            {"shardId", read.ShardId},
            {"tablePath", StreamLookupWorker->GetTablePath()},
            {"readId", record.GetReadId()},
            {"operationId", OperationId},
            {"seqNo", record.GetSeqNo()},
            {"status", Ydb::StatusIds::StatusCode_Name(record.GetStatus().GetCode())},
            {"finished", record.GetFinished()},
            {"rowCount", record.GetRowCount()},
            {"locks", txLocks},
            {"brokenTxLocks", brokenTxLocks});

        LockInfo.Add(record);

        if (UseFollowers) {
            YQL_ENSURE(LockInfo.Locks.empty());
            if (!record.GetFinished() && !IsTableImmutable) {
                RuntimeError("read from follower returned partial data.", NYql::NDqProto::StatusIds::INTERNAL_ERROR);
                return;
            }
        }

        TotalBytesQuota -= MaxBytesDefaultQuota;
        Counters->StreamLookupIteratorTotalQuotaBytesInFlight->Sub(MaxBytesDefaultQuota);

        if (!Snapshot.IsValid() && LookupStrategy != NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP) {
            Snapshot = IKqpGateway::TKqpSnapshot(record.GetSnapshot().GetStep(), record.GetSnapshot().GetTxId());
        }

        Counters->DataShardIteratorMessages->Inc();
        if (record.GetStatus().GetCode() != Ydb::StatusIds::SUCCESS) {
            Counters->DataShardIteratorFails->Inc();
        }

        auto getIssues = [&record]() {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(record.GetStatus().GetIssues(), issues);
            return issues;
        };

        auto replyError = [&](auto message, auto status) {
            const auto issueCode = record.GetStatus().GetCode() == Ydb::StatusIds::PRECONDITION_FAILED
                ? NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED : 0;
            return RuntimeError(message, status, getIssues(), issueCode);
        };

        switch (record.GetStatus().GetCode()) {
            case Ydb::StatusIds::SUCCESS:
                break;
            case Ydb::StatusIds::NOT_FOUND:
            {
                StreamLookupWorker->ResetRowsProcessing(read.Id);
                YDB_LOG_DEBUG("Received NOT_FOUND status",
                    {"logPrefix", this->LogPrefix},
                    {"tablet", read.ShardId},
                    {"issues", getIssues().ToOneLineString()});
                ShardReadTrace.Retry(LookupActorSpan, read.ShardId, read.Id);
                Reads.eraseRead(read);
                return ResolveTableShards();
            }
            case Ydb::StatusIds::OVERLOADED: {
                const std::optional<TDuration> throttleDelay = record.HasThrottleDelayMs()
                    ? std::make_optional(TDuration::MilliSeconds(record.GetThrottleDelayMs()))
                    : std::nullopt;
                if (!throttleDelay && (CheckTotalRetriesExceeded() || Reads.CheckShardRetriesExceeded(read))) {
                    return replyError(
                        TStringBuilder() << "Table '" << StreamLookupWorker->GetTablePath() << "' retry limit exceeded.",
                        NYql::NDqProto::StatusIds::OVERLOADED);
                }
                YDB_LOG_DEBUG("Received OVERLOADED status",
                    {"logPrefix", this->LogPrefix},
                    {"tablet", read.ShardId},
                    {"issues", getIssues().ToOneLineString()});
                read.SetBlocked();
                return RetryTableRead(read, /*allowInstantRetry = */false, throttleDelay);
            }
            case Ydb::StatusIds::INTERNAL_ERROR: {
                if (CheckTotalRetriesExceeded() || Reads.CheckShardRetriesExceeded(read)) {
                    return replyError(
                        TStringBuilder() << "Table '" << StreamLookupWorker->GetTablePath() << "' retry limit exceeded.",
                        NYql::NDqProto::StatusIds::INTERNAL_ERROR);
                }
                YDB_LOG_DEBUG("Received INTERNAL_ERROR status",
                    {"logPrefix", this->LogPrefix},
                    {"tablet", read.ShardId},
                    {"issues", getIssues().ToOneLineString()});
                read.SetBlocked();
                return RetryTableRead(read);
            }
            default: {
                return replyError("Read request aborted", NYql::NDqProto::StatusIds::ABORTED);
            }
        }


        YQL_ENSURE(read.LastSeqNo < record.GetSeqNo());
        read.LastSeqNo = record.GetSeqNo();

        if (record.GetFinished()) {
            Reads.eraseRead(read);
        } else {
            Counters->SentIteratorAcks->Inc();
            THolder<TEvDataShard::TEvReadAck> request(new TEvDataShard::TEvReadAck());
            request->Record.SetReadId(record.GetReadId());
            request->Record.SetSeqNo(record.GetSeqNo());

            auto defaultSettings = GetDefaultReadAckSettings()->Record;
            request->Record.SetMaxRows(MaxRowsDefaultQuota);
            request->Record.SetMaxBytes(MaxBytesDefaultQuota);

            TotalBytesQuota += MaxBytesDefaultQuota;
            Counters->StreamLookupIteratorTotalQuotaBytesInFlight->Add(MaxBytesDefaultQuota);
            if (TotalBytesQuota > MaxTotalBytesQuota) {
                Counters->StreamLookupIteratorTotalQuotaBytesExceeded->Inc();
            }

            const bool needToCreatePipe = Reads.NeedToCreatePipe(read.ShardId);

            Send(PipeCacheId,
                new TEvPipeCache::TEvForward(
                    request.Release(), read.ShardId, TEvPipeCache::TEvForwardOptions{
                        .AutoConnect = needToCreatePipe,
                        .Subscribe = needToCreatePipe,
                    }),
                IEventHandle::FlagTrackDelivery);

            Reads.SetPipeCreated(read.ShardId);

            YDB_LOG_DEBUG("TEvReadAck sent",
                {"logPrefix", this->LogPrefix},
                {"shard", read.ShardId});

            if (auto delay = ShardTimeout()) {
                TlsActivationContext->Schedule(
                    *delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvRetryRead>(read.Id, read.LastSeqNo))
                );
            }
        }

        auto guard = BindAllocator();
        StreamLookupWorker->AddResult(TStreamLookupShardReadResult(
            shardId, THolder<TEventHandle<TEvDataShard::TEvReadResult>>(ev.Release()),
            &guard.GetMutex()->Ref()
        ));
        if (!SentResultsAvailable) {
            Send(ComputeActorId, NActors::NewEvent<TEvNewAsyncInputDataArrived>(InputIndex));
            SentResultsAvailable = true;
        }
    }

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvDeliveryProblem",
            {"logPrefix", this->LogPrefix},
            {"tablet", ev->Get()->TabletId});

        const auto& tabletId = ev->Get()->TabletId;

        Reads.SetPipeDestroyed(tabletId);

        TVector<TReadState*> toRetryReads;
        for (auto* read : Reads.GetShardReads(tabletId)) {
            if (read->State == EReadState::Running) {
                Counters->IteratorDeliveryProblems->Inc();
                toRetryReads.push_back(read);
            }
        }
        for (auto* read : toRetryReads) {
            read->SetBlocked();
            RetryTableRead(*read);
        }

        TVector<TLockState*> toRetryLocks;
        for (auto* lock : Reads.GetShardLocks(tabletId)) {
            if (lock->State == TLockState::EState::Running) {
                toRetryLocks.push_back(lock);
            }
        }
        for (auto* lock : toRetryLocks) {
            lock->SetBlocked();
            RetryLock(*lock);
        }
    }

    void Handle(TEvPrivate::TEvSchemeCacheRequestTimeout::TPtr&) {
        YDB_LOG_DEBUG("Scheme cache request timed out while resolving table shards",
            {"logPrefix", this->LogPrefix},
            {"tablePath", StreamLookupWorker->GetTablePath()},
            {"resolved", !!Partitioning});

        if (!Partitioning) {
            LookupActorStateSpan.EndError("timeout exceeded");
            YDB_LOG_DEBUG("Retry attempt to resolve shards",
                {"logPrefix", this->LogPrefix},
                {"table", StreamLookupWorker->GetTablePath()});
            ResolveShardsInProgress = false;
            ResolveTableShards();
        }
    }

    void Handle(TEvPrivate::TEvRetryRead::TPtr& ev) {
        auto readIt = Reads.find(ev->Get()->ReadId);
        if (readIt == Reads.end()) {
            YDB_LOG_DEBUG("Received retry request for already finished/non-existing read",
                {"logPrefix", this->LogPrefix},
                {"readId", ev->Get()->ReadId});
            return;
        }

        auto& read = readIt->second;

        YQL_ENSURE(read.State != EReadState::Blocked || read.LastSeqNo <= ev->Get()->LastSeqNo);

        if ((read.State == EReadState::Running && read.LastSeqNo <= ev->Get()->LastSeqNo) || read.State == EReadState::Blocked) {
            if (ev->Get()->InstantStart) {
                auto guard = BindAllocator();
                StreamLookupWorker->RebuildRequest(read.ShardId, read.Id, OperationId);
                ShardReadTrace.Retry(LookupActorSpan, read.ShardId, read.Id);
                Reads.eraseRead(read);
                ScheduleNextReads();
            } else {
                RetryTableRead(read);
            }
        }
    }

    void Handle(TEvPrivate::TEvRetryLock::TPtr& ev) {
        auto lockIt = Reads.findLock(ev->Get()->LockId);
        if (lockIt == Reads.endLocks()) {
            YDB_LOG_DEBUG("Received retry request for already finished/non-existing lock",
                {"logPrefix", this->LogPrefix},
                {"lockId", ev->Get()->LockId});
            return;
        }

        auto& lock = lockIt->second;

        if (lock.State == TLockState::EState::Running || lock.State == TLockState::EState::Blocked) {
            if (ev->Get()->InstantStart) {
                auto guard = BindAllocator();
                ReleaseLockQuota(lock.Id);
                StreamLockWorker->RebuildLockRequest(lock.Id, OperationId);
                Reads.eraseLock(lock);
                DrainPendingLocks();
            } else {
                RetryLock(lock);
            }
        }
    }

    void FetchInputRows() {
        auto guard = BindAllocator();

        NUdf::TUnboxedValue row;
        auto allocState = &guard.GetMutex()->Ref();

        YQL_ENSURE(!Input.IsInvalid());
        if (Input.IsFinish() || !Input.HasValue()) {
            LastFetchStatus = NUdf::EFetchStatus::Finish;
            TraceUpstreamEofObserved = true;
            TraceLookupState("lookup terminal input observed", std::nullopt, 0, false);
            return;
        }

        size_t fetchCount = 0;
        PollPerformedFetch = true;
        ++TraceFreshFetchCalls;
        i64 bytesBefore = allocState->GetAllocated();
        while ((LastFetchStatus = Input.Fetch(row)) == NUdf::EFetchStatus::Ok) {
            if (StreamLockWorker) {
                YDB_LOG_ENSURE(LockMode && (*LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_EXCLUSIVE
                    || *LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE));
                StreamLockWorker->AddInputRow(std::move(row));
            } else {
                StreamLookupWorker->AddInputRow(std::move(row));
            }

            ++fetchCount;
            // Avoid fetching too many rows at once: limit both the number of rows and
            // the allocator growth since the start of this fetch loop. GetAllocated()
            // is only a heuristic for memory pressure here, not a precise retained-memory metric.
            if (fetchCount >= MaxRowsProcessing || static_cast<i64>(allocState->GetAllocated()) - bytesBefore > static_cast<i64>(MaxBytesPerFetch)) {
                break;
            }
        }

        // A small per-lookup batch lets a limit stop the input early. When few fetched rows pass the filter,
        // doubling it after each full batch bounds the extra fetch rounds by log2 of the input size.
        if (MaxRowsProcessingOverride && fetchCount >= MaxRowsProcessing) {
            const size_t cap = std::max<size_t>(MaxRowsProcessingStreamLookup(), MaxRowsProcessingOverride);
            MaxRowsProcessing = std::min(MaxRowsProcessing * 2, cap);
        }
        TraceUpstreamEofObserved = TraceUpstreamEofObserved || LastFetchStatus == NUdf::EFetchStatus::Finish;
        TraceLookupState("lookup input fetch returned", std::nullopt, fetchCount, false);
    }

    void TraceLookupState(const char* name, std::optional<i64> freeSpace, ui64 rows, bool finished) {
        LookupEvents.Event(LookupActorSpan, 10, name, [&] {
            NWilson::TKeyValueList attributes;
            if (freeSpace) {
                attributes["downstream_free_bytes"] = *freeSpace;
            }
            attributes["rows"] = static_cast<i64>(rows);
            attributes["fetch_performed_this_poll"] = PollPerformedFetch;
            attributes["last_observed_fetch_status"] = static_cast<i64>(LastFetchStatus);
            attributes["in_flight_reads"] = static_cast<i64>(Reads.InFlightReads());
            attributes["in_flight_locks"] = static_cast<i64>(Reads.InFlightLocks());
            attributes["scheduled_requests"] = static_cast<i64>(StreamLookupWorker->ScheduledRequestsCount());
            attributes["pending_results"] = StreamLookupWorker->HasPendingResults();
            attributes["all_rows_processed"] = StreamLookupWorker->AllRowsProcessed();
            attributes["unmodified_rows"] = static_cast<i64>(UnmodifiedOutputRows.size());
            attributes["resolving"] = ResolveShardsInProgress;
            attributes["finished_reported"] = finished;
            return attributes;
        });
    }

    void TraceLookupSummary(const char* outcome) {
        if (LookupActorSpan) {
            LookupActorSpan.Attribute("ydb.lookup.termination", TString(outcome));
            LookupActorSpan.Attribute("ydb.lookup.poll_calls", static_cast<i64>(TracePollCalls));
            LookupActorSpan.Attribute("ydb.lookup.fresh_fetch_calls", static_cast<i64>(TraceFreshFetchCalls));
            LookupActorSpan.Attribute("ydb.lookup.upstream_eof_observed", TraceUpstreamEofObserved);
            LookupActorSpan.Attribute("ydb.lookup.finished_reported", TraceFinishedReported);
            LookupActorSpan.Attribute("ydb.lookup.reads_at_termination", static_cast<i64>(Reads.InFlightReads()));
            LookupActorSpan.Attribute("ydb.lookup.locks_at_termination", static_cast<i64>(Reads.InFlightLocks()));
            LookupEvents.Event(LookupActorSpan, 10, "lookup termination", NWilson::TSpanEventBudget::EKind::Terminal);
            LookupActorSpan.Attribute("ydb.trace.event_budget.scope", TString("lookup_lifecycle"));
            LookupEvents.Annotate(LookupActorSpan);
        }
    }

    void ProcessInputRows() {
        YQL_ENSURE(Partitioning, "Table partitioning should be initialized before lookup keys processing");

        auto guard = BindAllocator();

        StreamLookupWorker->BuildRequests(Partitioning.GetPartitioning(), OperationId);
        ScheduleNextReads();
    }

    void ScheduleNextReads() {
        while(Reads.InFlightReads() < MaxInFlightReads) {
            auto [shardId, request] = StreamLookupWorker->PopNextRequest();
            if (!request) {
                break;
            }

            StartTableRead(shardId, std::move(request));
        }

        if (StreamLockWorker) {
            YDB_LOG_ENSURE(LockMode
                && *LockMode == NKikimrDataEvents::ELockMode::PESSIMISTIC_NONE
                && IsolationLevel == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_READ_COMMITTED_RW);

            const auto shardIds = StreamLockWorker->BuildLockRequests(Partitioning.GetPartitioning(), OperationId);
            if (CollectShardMetas) {
                // A queued request may first be sent during a re-resolve. Use the partitioning that routed it.
                for (const ui64 shardId : shardIds) {
                    if (ShardMetas.contains(shardId)) {
                        continue;
                    }
                    auto meta = MakeShardMeta(StreamLookupWorker->GetTableId().PathId, Partitioning, shardId,
                        StreamLookupWorker->GetKeyColumnTypes().size());
                    YDB_LOG_ENSURE(!meta.Borders.From.empty(), {"shardId", shardId});
                    ShardMetas.emplace(shardId, std::move(meta));
                }
            }
            DrainPendingLocks();
        }
    }

    void DrainPendingLocks() {
        while (!IsLockWorkerOverloaded()) {
            auto [shardId, request] = StreamLockWorker->PopNextLockRequest();
            if (!request) {
                break;
            }
            SendLockRequest(shardId, std::move(request));
        }
    }

    void ReleaseLockQuota(ui64 lockId) {
        auto bytes = StreamLockWorker ? StreamLockWorker->GetBatchBytes(lockId) : std::nullopt;
        if (bytes) {
            const size_t clamped = Min(TotalBytesQuota, *bytes);
            TotalBytesQuota -= clamped;
            Counters->StreamLookupLockTotalQuotaBytesInFlight->Sub(clamped);
        }
    }

    bool IsLockWorkerOverloaded() const {
        if (!StreamLockWorker) {
            return false;
        }
        return Reads.InFlightLocks() >= MaxInFlightLocks;
    }

    void SendLockRequest(ui64 shardId, THolder<NEvents::TDataEvents::TEvLockRows> request) {
        YDB_LOG_DEBUG("Send lock request",
            {"logPrefix", this->LogPrefix},
            {"shard", shardId});
        Counters->SentLocks->Inc();

        ui64 requestId = request->Record.GetRequestId();

        size_t requestBytes = StreamLockWorker ? StreamLockWorker->GetBatchBytes(requestId).value_or(0) : 0;
        TotalBytesQuota += requestBytes;
        Counters->StreamLookupLockTotalQuotaBytesInFlight->Add(requestBytes);
        if (TotalBytesQuota > MaxTotalBytesQuota) {
            Counters->StreamLookupLockTotalQuotaBytesExceeded->Inc();
        }

        const bool needToCreatePipe = Reads.NeedToCreatePipe(shardId);

        Send(PipeCacheId,
            new TEvPipeCache::TEvForward(
                request.Release(),
                shardId,
                TEvPipeCache::TEvForwardOptions{
                    .AutoConnect = needToCreatePipe,
                    .Subscribe = needToCreatePipe,
                }),
            IEventHandle::FlagTrackDelivery, 0, LookupActorSpan.GetTraceId());

        Reads.SetPipeCreated(shardId);
        auto lockState = TLockState(requestId, shardId);
        lockState.State = TLockState::EState::Running;
        Reads.insertLock(requestId, std::move(lockState));

        LockSendTime[requestId] = AppData()->TimeProvider->Now();
    }

    void Handle(NEvents::TDataEvents::TEvLockRowsResult::TPtr& ev) {
        const auto& record = ev->Get()->Record;

        YDB_LOG_DEBUG("Received lock result",
            {"logPrefix", this->LogPrefix},
            {"requestId", record.GetRequestId()},
            {"status", record.GetStatus()});

        ui64 requestId = record.GetRequestId();

        if (auto it = LockSendTime.find(requestId); it != LockSendTime.end()) {
            Counters->LockLatencyHistogram->Collect((AppData()->TimeProvider->Now() - it->second).MilliSeconds());
            LockSendTime.erase(it);
        }

        auto lockIt = Reads.findLock(requestId);
        if (lockIt == Reads.endLocks() || lockIt->second.State != TLockState::EState::Running) {
            YDB_LOG_DEBUG("Dropped result for stale/blocked lock request",
                {"logPrefix", this->LogPrefix},
                {"requestId", requestId},
                {"status", record.GetStatus()});
            return;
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
                YDB_LOG_DEBUG("Lock request returned STATUS_LOCKS_BROKEN",
                    {"logPrefix", this->LogPrefix},
                    {"shard", record.GetTabletId()});
                return RuntimeError(
                    TStringBuilder() << "Table: `" << StreamLookupWorker->GetTablePath() << "`. Locks Invalidated.",
                    NYql::NDqProto::StatusIds::ABORTED,
                    getIssues());
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_OVERLOADED: {
                YDB_LOG_DEBUG("Lock request returned STATUS_OVERLOADED",
                    {"logPrefix", this->LogPrefix},
                    {"shard", record.GetTabletId()});
                return RetryLock(lockIt->second, false);
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_DEADLOCK: {
                YDB_LOG_DEBUG("Lock request returned STATUS_DEADLOCK",
                    {"logPrefix", this->LogPrefix},
                    {"shard", record.GetTabletId()});
                return RuntimeError(
                    TStringBuilder() << "Table: `" << StreamLookupWorker->GetTablePath() << "`. " << "Deadlock detected",
                    NYql::NDqProto::StatusIds::ABORTED,
                    getIssues());
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_SCHEME_ERROR:
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_SCHEME_CHANGED: {
                return RuntimeError(
                    TStringBuilder() << "Table: `" << StreamLookupWorker->GetTablePath() << "`. " << "Scheme error",
                    NYql::NDqProto::StatusIds::SCHEME_ERROR,
                    getIssues());
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_INTERNAL_ERROR: {
                YDB_LOG_DEBUG("Lock request returned STATUS_INTERNAL_ERROR",
                    {"logPrefix", this->LogPrefix},
                    {"shard", record.GetTabletId()});
                return RetryLock(lockIt->second, false, NYql::NDqProto::StatusIds::INTERNAL_ERROR);
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_BAD_REQUEST: {
                return RuntimeError(
                    TStringBuilder() << "Table: `" << StreamLookupWorker->GetTablePath() << "`. " << "Bad request",
                    NYql::NDqProto::StatusIds::BAD_REQUEST,
                    getIssues());
            }
            case NKikimrDataEvents::TEvLockRowsResult::STATUS_WRONG_SHARD_STATE: {
                YDB_LOG_DEBUG("Lock request returned STATUS_WRONG_SHARD_STATE",
                    {"logPrefix", this->LogPrefix},
                    {"shard", record.GetTabletId()});
                return RetryLock(lockIt->second, false);
            }
            default: {
                return RuntimeError(
                    TStringBuilder() << "Table: `" << StreamLookupWorker->GetTablePath() << "`. " << "Lock request aborted",
                    NYql::NDqProto::StatusIds::ABORTED,
                    getIssues());
            }
        }

        Counters->ModifiedRowsCount->Add(record.ModifiedKeysSize());
        Counters->LockedRowsCount->Add(record.LockedKeysSize());

        for (const auto& lock : record.GetLocks()) {
            YDB_LOG_ENSURE(lock.GetCounter() != NKikimr::TSysTables::TLocksTable::TLock::ErrorAlreadyBroken
                    && lock.GetCounter() != NKikimr::TSysTables::TLocksTable::TLock::ErrorBroken);
            LockInfo.Locks.push_back(lock);
        }

        StreamLockWorker->AddLockResult(requestId, ev->Get());

        ReleaseLockQuota(requestId);

        Reads.eraseLock(lockIt->second);

        bool hasModifiedRows = false;
        bool hasUnmodifiedRows = false;
        bool hasSkippedRows = false;
        {
            TGuard<NKikimr::NMiniKQL::TScopedAlloc> allocGuard = BindAllocator();
            StreamLockWorker->ProcessRowsByLockResult(requestId,
                [&](NUdf::TUnboxedValue row, bool locked, bool modified) {
                    if (locked && modified) {
                        StreamLookupWorker->AddInputRow(std::move(row));
                        hasModifiedRows = true;
                    } else if (locked) {
                        UnmodifiedOutputRows.emplace_back(std::move(row));
                        hasUnmodifiedRows = true;
                    } else {
                        // skipped absent row
                        YDB_LOG_ENSURE(!modified);
                        hasSkippedRows = true;
                    }
                });
        }

        if (hasModifiedRows) {
            ProcessInputRows();
        }
        DrainPendingLocks();

        if (hasUnmodifiedRows || hasSkippedRows) {
            Send(ComputeActorId, NActors::NewEvent<TEvNewAsyncInputDataArrived>(InputIndex));
        }
    }

    void StartTableRead(ui64 shardId, THolder<TEvDataShard::TEvRead> request) {
        Counters->CreatedIterators->Inc();
        auto& record = request->Record;

        YDB_LOG_DEBUG("Started table read",
            {"logPrefix", this->LogPrefix},
            {"table", StreamLookupWorker->GetTablePath()},
            {"readId", record.GetReadId()},
            {"shardId", shardId});

        TReadState read(record.GetReadId(), shardId);

        if (Snapshot.IsValid() && LookupStrategy != NKqpProto::EStreamLookupStrategy::LOCK_AND_LOOKUP) {
            record.MutableSnapshot()->SetStep(Snapshot.Step);
            record.MutableSnapshot()->SetTxId(Snapshot.TxId);
        } else {
            YQL_ENSURE(AllowInconsistentReads, "Expected valid snapshot or enabled inconsistent read mode");
        }

        if (LockTxId && LockInfo.BrokenLocks.empty()) {
            record.SetLockTxId(*LockTxId);
            if (LockMode) {
                record.SetLockMode(*LockMode);
            }
        }

        if (NodeLockId) {
            record.SetLockNodeId(*NodeLockId);
        }

        if (QuerySpanId) {
            record.SetQuerySpanId(QuerySpanId);
        }

        auto defaultSettings = GetDefaultReadSettings()->Record;
        if (!MaxRowsDefaultQuota || !MaxBytesDefaultQuota) {
            MaxRowsDefaultQuota = defaultSettings.GetMaxRows();
            MaxBytesDefaultQuota = defaultSettings.GetMaxBytes();
        }

        record.SetMaxRows(MaxRowsDefaultQuota);
        record.SetMaxBytes(MaxBytesDefaultQuota);
        record.SetResultFormat(NKikimrDataEvents::FORMAT_CELLVEC);

        TotalBytesQuota += MaxBytesDefaultQuota;
        Counters->StreamLookupIteratorTotalQuotaBytesInFlight->Add(MaxBytesDefaultQuota);

        if (TotalBytesQuota > MaxTotalBytesQuota) {
            Counters->StreamLookupIteratorTotalQuotaBytesExceeded->Inc();
        }

        YDB_LOG_DEBUG("Sent EvRead to shard",
            {"logPrefix", this->LogPrefix},
            {"shardId", shardId},
            {"readId", record.GetReadId()},
            {"tablePath", StreamLookupWorker->GetTablePath()},
            {"snapshotTxId", record.GetSnapshot().GetTxId()},
            {"step", record.GetSnapshot().GetStep()},
            {"lockTxId", record.GetLockTxId()},
            {"lockNodeId", record.GetLockNodeId()},
            {"lockMode", record.GetLockMode()});

        const bool needToCreatePipe = Reads.NeedToCreatePipe(read.ShardId);

        Send(PipeCacheId,
            new TEvPipeCache::TEvForward(
                request.Release(),
                shardId,
                TEvPipeCache::TEvForwardOptions{
                    .AutoConnect = needToCreatePipe,
                    .Subscribe = needToCreatePipe,
                }),
            IEventHandle::FlagTrackDelivery,
            0,
            ShardReadTrace.Start(LookupActorSpan, shardId, read.Id));

        Reads.SetPipeCreated(read.ShardId);

        read.State = EReadState::Running;

        auto readId = read.Id;
        auto lastSeqNo = read.LastSeqNo;
        Reads.insertRead(readId, std::move(read));

        if (auto delay = ShardTimeout()) {
            TlsActivationContext->Schedule(
                *delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvRetryRead>(readId, lastSeqNo))
            );
        }
    }

    bool CheckTotalRetriesExceeded() {
        const auto limit = MaxTotalRetries();
        return limit && TotalRetryAttempts + 1 > *limit;
    }

    void RetryTableRead(TReadState& failedRead, bool allowInstantRetry = true, std::optional<TDuration> throttleDelay = std::nullopt) {
        YDB_LOG_DEBUG("Retrying table read",
            {"logPrefix", this->LogPrefix},
            {"table", StreamLookupWorker->GetTablePath()},
            {"readId", failedRead.Id},
            {"shardId", failedRead.ShardId});

        TDuration delay;
        if (!throttleDelay) {
            if (CheckTotalRetriesExceeded()) {
                return RuntimeError(TStringBuilder() << "Table '" << StreamLookupWorker->GetTablePath() << "' retry limit exceeded",
                    NYql::NDqProto::StatusIds::UNAVAILABLE);
            }
            ++TotalRetryAttempts;

            if (Reads.CheckShardRetriesExceeded(failedRead)) {
                StreamLookupWorker->ResetRowsProcessing(failedRead.Id);
                ShardReadTrace.Retry(LookupActorSpan, failedRead.ShardId, failedRead.Id);
                Reads.eraseRead(failedRead);
                return ResolveTableShards();
            }

            delay = Reads.CalcDelayForShard(failedRead, allowInstantRetry);
        } else {
            delay = *throttleDelay;
        }


        if (delay == TDuration::Zero()) {
            auto guard = BindAllocator();
            StreamLookupWorker->RebuildRequest(failedRead.ShardId, failedRead.Id, OperationId);
            ShardReadTrace.Retry(LookupActorSpan, failedRead.ShardId, failedRead.Id);
            Reads.eraseRead(failedRead);
            ScheduleNextReads();
        } else {
            YDB_LOG_DEBUG("Scheduled read retry",
                {"logPrefix", this->LogPrefix},
                {"readId", failedRead.Id},
                {"delay", delay});
            TlsActivationContext->Schedule(
                delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvRetryRead>(failedRead.Id, failedRead.LastSeqNo, /*instantStart = */ true))
            );
        }
    }

    void RetryLock(TLockState& failedLock, bool allowInstantRetry = true,
        NYql::NDqProto::StatusIds::StatusCode terminalStatus = NYql::NDqProto::StatusIds::UNAVAILABLE) {
        YDB_LOG_DEBUG("Retry locking",
            {"logPrefix", this->LogPrefix},
            {"shard", failedLock.ShardId},
            {"lockId", failedLock.Id});

        if (CheckTotalRetriesExceeded()) {
            return RuntimeError(TStringBuilder() << "Table '" << StreamLookupWorker->GetTablePath() << "' lock retry limit exceeded",
                terminalStatus);
        }
        ++TotalRetryAttempts;

        if (Reads.CheckShardRetriesExceededLock(failedLock)) {
            ReleaseLockQuota(failedLock.Id);
            StreamLockWorker->ResetLockRowsProcessing(failedLock.Id);
            LockSendTime.erase(failedLock.Id);
            Reads.eraseLock(failedLock);
            return ResolveTableShards();
        }

        auto delay = Reads.CalcDelayForShardLock(failedLock, allowInstantRetry);
        if (delay == TDuration::Zero()) {
            auto guard = BindAllocator();
            ReleaseLockQuota(failedLock.Id);
            StreamLockWorker->RebuildLockRequest(failedLock.Id, OperationId);
            Reads.eraseLock(failedLock);
            DrainPendingLocks();
        } else {
            YDB_LOG_DEBUG("Scheduled lock retry",
                {"logPrefix", this->LogPrefix},
                {"lockId", failedLock.Id},
                {"delay", delay});
            TlsActivationContext->Schedule(
                delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvRetryLock>(failedLock.Id, /*instantStart = */ true))
            );
        }
    }

    void ResolveTableShards() {
        if (ResolveShardsInProgress) {
            return;
        }

        if (++TotalResolveShardsAttempts > MaxShardResolves()) {
            return RuntimeError(TStringBuilder() << "Table '" << StreamLookupWorker->GetTablePath() << "' resolve attempts limit exceeded",
                NYql::NDqProto::StatusIds::UNAVAILABLE);
        }

        YDB_LOG_DEBUG("Resolve shards",
            {"logPrefix", this->LogPrefix},
            {"table", StreamLookupWorker->GetTablePath()});
        ResolveShardsInProgress = true;

        Partitioning.Reset();

        auto request = MakeHolder<NSchemeCache::TSchemeCacheRequest>();
        request->DatabaseName = Database;

        auto keyColumnTypes = StreamLookupWorker->GetKeyColumnTypes();

        TVector<TCell> minusInf(keyColumnTypes.size());
        TVector<TCell> plusInf;
        TTableRange range(minusInf, true, plusInf, true, false);

        request->ResultSet.emplace_back(MakeHolder<TKeyDesc>(StreamLookupWorker->GetTableId(), range, TKeyDesc::ERowOperation::Read,
            keyColumnTypes, TVector<TKeyDesc::TColumnOp>{}));

        Counters->IteratorsShardResolve->Inc();
        LookupActorStateSpan = NWilson::TSpan(TWilsonKqp::LookupActorShardsResolve, LookupActorSpan.GetTraceId(),
            "Locate shards", NWilson::EFlags::AUTO_END);

        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(request), 0, 0, LookupActorStateSpan.GetTraceId());

        SchemeCacheRequestTimeoutTimer = CreateLongTimer(TlsActivationContext->AsActorContext(), SchemeCacheRequestTimeout,
            IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvPrivate::TEvSchemeCacheRequestTimeout>()));
    }

    bool AllReadsFinished() const {
        return Reads.InFlightReads() == 0 && Reads.InFlightLocks() == 0;
    }

    TGuard<NKikimr::NMiniKQL::TScopedAlloc> BindAllocator() {
        return TypeEnv.BindAllocator();
    }

    void RuntimeError(const TString& message, NYql::NDqProto::StatusIds::StatusCode statusCode, const NYql::TIssues& subIssues = {},
        NYql::TIssueCode issueCode = 0)
    {
        NYql::TIssue issue(message);
        issue.SetCode(issueCode, NYql::TSeverityIds::S_ERROR);
        for (const auto& i : subIssues) {
            issue.AddSubIssue(MakeIntrusive<NYql::TIssue>(i));
        }

        NYql::TIssues issues;
        issues.AddIssue(std::move(issue));

        TraceLookupSummary("runtime_error");
        ShardReadTrace.Finish(LookupActorSpan);
        if (LookupActorSpan) {
            AddReadTraceAttributes(LookupActorSpan, LookupTablePath, ReadRowsCount, TotalRetryAttempts);
            LookupActorSpan.EndError(issues.ToOneLineString());
        }

        Send(ComputeActorId, NActors::NewEvent<TEvAsyncInputError>(InputIndex, std::move(issues), statusCode));
    }

private:
    const TString LogPrefix;
    const ui64 InputIndex;
    NYql::NDq::TDqAsyncStats IngressStats;
    NUdf::TUnboxedValue Input;
    const NActors::TActorId ComputeActorId;
    const NMiniKQL::TTypeEnvironment& TypeEnv;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;
    IKqpGateway::TKqpSnapshot Snapshot;
    const bool AllowInconsistentReads;
    const bool UseFollowers;
    const bool IsTableImmutable;
    const bool HasVectorTopK;
    const TActorId PipeCacheId;
    const TMaybe<ui64> LockTxId;
    const TMaybe<ui32> NodeLockId;
    const TMaybe<NKikimrDataEvents::ELockMode> LockMode;
    const ui64 QuerySpanId;
    // Read before `settings` moves into the worker, so it is declared before StreamLookupWorker.
    const ui64 MaxRowsProcessingOverride;
    TReads Reads;
    bool SentResultsAvailable = false;
    THashMap<ui64, TString> CacheKeys;
    NUdf::EFetchStatus LastFetchStatus = NUdf::EFetchStatus::Yield;
    NYql::NDq::TDqComputeActorWatermarks* WatermarksTracker;
    TShardPartitionIndex Partitioning;
    const TDuration SchemeCacheRequestTimeout;
    NActors::TActorId SchemeCacheRequestTimeoutTimer;
    TReadLockInfo LockInfo;
    // Partitioning metadata of every shard selected for a pessimistic (ReadCommitted)
    // lock request, shipped to the executer together with the collected locks via
    // ExtraData(). Optimistic locks ride inside EvRead requests and are registered
    // without metas: repartitioning is not verified for optimistic transactions
    // (not currently supported). Collected only when CollectShardMetas is set (the
    // metadata is consumed only by the WriteSeqNum split/merge handling).
    THashMap<ui64, TShardMeta> ShardMetas;
    NKqpProto::EStreamLookupStrategy LookupStrategy;
    std::deque<NUdf::TUnboxedValue> UnmodifiedOutputRows;
    ui64 OperationId = 0;
    size_t TotalRetryAttempts = 0;
    size_t TotalResolveShardsAttempts = 0;
    bool ResolveShardsInProgress = false;
    NKqpProto::EIsolationLevel IsolationLevel;
    const TString Database;
    std::unique_ptr<TKqpStreamLockWorker> StreamLockWorker;
    std::unique_ptr<TKqpStreamLookupWorker> StreamLookupWorker;
    const TString LookupTablePath;

    // stats
    ui64 ReadRowsCount = 0;
    ui64 ReadBytesCount = 0;

    size_t TotalBytesQuota = 0;
    ui64 MaxTotalBytesQuota = 0;
    size_t MaxRowsProcessing = 0;
    ui64 MaxInFlightReads = 50;
    ui64 MaxBytesPerFetch = 256_MB;
    size_t MaxBytesDefaultQuota = 0;
    size_t MaxRowsDefaultQuota = 0;
    ui64 MaxInFlightLocks = 50;

    TIntrusivePtr<TKqpCounters> Counters;
    const bool CollectShardMetas;
    TIntrusivePtr<TVectorIndexLevelsCache> VectorIndexLevelsCache;

    TShardReadTrace ShardReadTrace;
    NWilson::TSpan LookupActorSpan;
    NWilson::TSpanEventBudget LookupEvents;
    ui64 TracePollCalls = 0;
    ui64 TraceFreshFetchCalls = 0;
    bool PollPerformedFetch = false;
    bool TraceUpstreamEofObserved = false;
    bool TraceFinishedReported = false;
    NWilson::TSpan LookupActorStateSpan;

    THashMap<ui64, TInstant> LockSendTime;
};

} // namespace

std::pair<NYql::NDq::IDqComputeActorAsyncInput*, NActors::IActor*> CreateStreamLookupActor(NYql::NDq::IDqAsyncIoFactory::TInputTransformArguments&& args,
    NKikimrKqp::TKqpStreamLookupSettings&& settings, TIntrusivePtr<TKqpCounters> counters,
    TIntrusivePtr<TVectorIndexLevelsCache> vectorIndexLevelsCache) {
    auto actor = new TKqpStreamLookupActor(std::move(args), std::move(settings), counters, std::move(vectorIndexLevelsCache));
    return {actor, actor};
}

void InterceptStreamLookupActorPipeCache(NActors::TActorId id) {
    MainPipeCacheId = id;
}

} // namespace NKqp
} // namespace NKikimr
