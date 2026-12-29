#include "kqp_read_actor.h"
#include "kqp_lock_logging.h"

#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/kqp/tracing/kqp_shard_rendering.h>
#include <ydb/core/kqp/tracing/kqp_task_rendering.h>
#include <ydb/core/kqp/runtime/kqp_read_iterator_common.h>
#include <ydb/core/kqp/runtime/kqp_scan_data.h>
#include <ydb/core/base/kmeans_clusters.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/base/tablet_vector_read_pipecache.h>
#include <ydb/core/engine/minikql/minikql_engine_host.h>

#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/common/kqp_yql.h>
#include <ydb/core/protos/tx_datashard.pb.h>
#include <ydb/core/protos/query_stats.pb.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/range_ops.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/actorlib_impl/long_timer.h>

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_impl.h>
#include <ydb/library/yql/dq/actors/dq.h>

#include <library/cpp/threading/hot_swap/hot_swap.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/wilson_ids/wilson.h>

#include <util/generic/intrlist.h>
#include <util/generic/scope.h>
#include <util/string/vector.h>

#include <limits>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::KQP_COMPUTE

namespace {

bool IsDebugLogEnabled(const NActors::TActorSystem* actorSystem, NActors::NLog::EComponent component) {
    auto* settings = actorSystem->LoggerSettings();
    return settings && settings->Satisfies(NActors::NLog::EPriority::PRI_DEBUG, component);
}

NActors::TActorId MainPipeCacheId = NKikimr::MakePipePerNodeCacheID(false);
NActors::TActorId FollowersPipeCacheId =  NKikimr::MakePipePerNodeCacheID(true);

}


namespace NKikimr {
namespace NKqp {

using namespace NYql;
using namespace NYql::NDq;
using namespace NKikimr;
using namespace NKikimr::NDataShard;

class TKqpReadActor : public TActorBootstrapped<TKqpReadActor>, public NYql::NDq::IDqComputeActorAsyncInput {
    using TBase = TActorBootstrapped<TKqpReadActor>;
public:
    struct TResult {
        ui64 ShardId;
        THolder<TEventHandle<TEvDataShard::TEvReadResult>> ReadResult;
        TMaybe<NKikimr::NMiniKQL::TUnboxedValueVector> Batch;
        size_t ProcessedRows = 0;
        size_t PackedRows = 0;
        ui64 ReadId;
        ui64 SeqNo;

        TResult(ui64 shardId, THolder<TEventHandle<TEvDataShard::TEvReadResult>> readResult, ui64 readId, ui64 seqNo)
            : ShardId(shardId)
            , ReadResult(std::move(readResult))
            , ReadId(readId)
            , SeqNo(seqNo)
        {
        }
    };

    struct TShardState : public TIntrusiveListItem<TShardState> {

        TOwnedCellVec LastKey;
        TMaybe<NKikimrTxDataShard::TReadSamplingContinuation> SamplingContinuation;
        TMaybe<ui32> FirstUnprocessedRequest;
        TMaybe<ui32> ReadId;
        ui64 TabletId;
        IKqpGateway::TKqpSnapshot FollowerSnapshot;

        TVector<Ydb::Issue::IssueMessage> Issues;

        size_t ResolveAttempt = 0;
        size_t RetryAttempt = 0;
        size_t SuccessBatches = 0;

        TMaybe<ui32> NodeId;
        bool IsFirst = false;
        bool IsFake = false;
        bool ReadFromLeader = false;


        TShardState(ui64 tabletId)
            : TabletId(tabletId)
        {
        }

        bool ResumeInclusive() const {
            return SamplingContinuation && SamplingContinuation->GetLastProcessedKeyInclusive();
        }

        TTableRange GetBounds(bool reverse) {
            if (Ranges.empty()) {
                YQL_ENSURE(!Points.empty());
                if (reverse) {
                    return TTableRange(
                        Points.front().GetCells(), true,
                        Points[FirstUnprocessedRequest.GetOrElse(Points.size() - 1)].GetCells(), true);
                } else {
                    return TTableRange(
                        Points[FirstUnprocessedRequest.GetOrElse(0)].GetCells(), true,
                        Points.back().GetCells(), true);
                }
            } else {
                if (reverse) {
                    if (LastKey.empty()) {
                        size_t last = FirstUnprocessedRequest.GetOrElse(Ranges.size() - 1);
                        return TTableRange(
                            Ranges.front().From.GetCells(), Ranges.front().FromInclusive,
                            Ranges[last].To.GetCells(), Ranges[last].ToInclusive);
                    } else {
                        return TTableRange(
                            Ranges.front().From.GetCells(), Ranges.front().FromInclusive,
                            LastKey, false);
                    }
                } else {
                    if (LastKey.empty()) {
                        size_t first = FirstUnprocessedRequest.GetOrElse(0);
                        return TTableRange(
                            Ranges[first].From.GetCells(), Ranges[first].FromInclusive,
                            Ranges.back().To.GetCells(), Ranges.back().ToInclusive);
                    } else {
                        return TTableRange(
                            LastKey, ResumeInclusive(),
                            Ranges.back().To.GetCells(), Ranges.back().ToInclusive);
                    }
                }
            }
        }

        static void MakePrefixRange(TSerializedTableRange& range, size_t keyColumns) {
            if (keyColumns == 0) {
                return;
            }
            bool fromInclusive = range.FromInclusive;
            TConstArrayRef<TCell> from = range.From.GetCells();

            bool toInclusive = range.ToInclusive;
            TConstArrayRef<TCell> to = range.To.GetCells();

            bool noop = true;
            // Recognize and remove padding made here https://a.yandex-team.ru/arcadia/ydb/core/kqp/executer/kqp_partition_helper.cpp?rev=r10109549#L284

            // Absent cells mean infinity. So in prefix notation `From` should be exclusive.
            // For example x >= (Key1, Key2, +infinity) is equivalent to x > (Key1, Key2) where x is arbitrary tuple
            if (from.size() < keyColumns) {
                noop = range.FromInclusive;
                fromInclusive = false;
            } else if (fromInclusive) {
                // Nulls are minimum values so we should remove null padding.
                // x >= (Key1, Key2, null) is equivalent to x >= (Key1, Key2)
                ssize_t i = from.size();
                while (i > 0 && from[i - 1].IsNull()) {
                    --i;
                    noop = false;
                }
                from = from.subspan(0, i);
            }

            // Absent cells mean infinity. So in prefix notation `To` should be inclusive.
            // For example x < (Key1, Key2, +infinity) is equivalent to x <= (Key1, Key2) where x is arbitrary tuple
            if (to.size() < keyColumns) {
                toInclusive = true;
                noop = noop && range.ToInclusive;
            } else if (!range.ToInclusive) {
                // Nulls are minimum values so we should remove null padding.
                // For example x < (Key1, Key2, null) is equivalent to x < (Key1, Key2)
                ssize_t i = to.size();
                while (i > 0 && to[i - 1].IsNull()) {
                    --i;
                    noop = false;
                }
                to = to.subspan(0, i);
            }

            if (noop) {
                return;
            }

            range = TSerializedTableRange(from, fromInclusive, to, toInclusive);
        }

        void FillUnprocessedRanges(
            TVector<TSerializedTableRange>& result,
            TConstArrayRef<NScheme::TTypeInfo> keyTypes,
            bool reverse) const
        {
            // Form new vector. Skip ranges already read.
            bool lastKeyEmpty = LastKey.DataSize() == 0;

            if (!lastKeyEmpty) {
                YQL_ENSURE(keyTypes.size() == LastKey.size(), "Key columns size != last key");
            }

            if (reverse) {
                auto rangeIt = Ranges.begin() + FirstUnprocessedRequest.GetOrElse(Ranges.size() - 1);

                if (!lastKeyEmpty) {
                    // It is range, where read was interrupted. Restart operation from last read key.
                    result.emplace_back(std::move(TSerializedTableRange(
                        rangeIt->From.GetBuffer(), TSerializedCellVec::Serialize(LastKey), rangeIt->ToInclusive, false
                        )));
                } else {
                    ++rangeIt;
                }

                result.insert(result.begin(), Ranges.begin(), rangeIt);
            } else {
                auto rangeIt = Ranges.begin() + FirstUnprocessedRequest.GetOrElse(0);

                if (!lastKeyEmpty) {
                    // It is range, where read was interrupted. Restart operation from last read key.
                    result.emplace_back(std::move(TSerializedTableRange(
                        TSerializedCellVec::Serialize(LastKey), rangeIt->To.GetBuffer(), ResumeInclusive(), rangeIt->ToInclusive
                        )));
                    ++rangeIt;
                }

                // And push all others
                result.insert(result.end(), rangeIt, Ranges.end());
            }
        }

        void FillUnprocessedPoints(TVector<TSerializedCellVec>& result, bool reverse) const {
            if (reverse) {
                auto it = FirstUnprocessedRequest ? Points.begin() + *FirstUnprocessedRequest + 1 : Points.end();
                result.insert(result.begin(), Points.begin(), it);
            } else {
                auto it = FirstUnprocessedRequest ? Points.begin() + *FirstUnprocessedRequest : Points.begin();
                result.insert(result.begin(), it, Points.end());
            }
        }

        void FillEvRead(TEvDataShard::TEvRead& ev, TConstArrayRef<NScheme::TTypeInfo> keyTypes, bool reversed) {
            if (Ranges.empty()) {
                FillUnprocessedPoints(ev.Keys, reversed);
            } else {
                FillUnprocessedRanges(ev.Ranges, keyTypes, reversed);
                if (ev.Record.HasSampling()) {
                    // Subsequent tokens index the ranges of this request, not
                    // the original request before any checkpoint handovers.
                    Ranges = ev.Ranges;
                    LastKey = {};
                    FirstUnprocessedRequest.Clear();
                    if (SamplingContinuation) {
                        *ev.Record.MutableSampling()->MutableContinuation() = *SamplingContinuation;
                    }
                }
                for (auto& range : ev.Ranges) {
                    MakePrefixRange(range, keyTypes.size());
                }
            }
        }

        TString ToString(TConstArrayRef<NScheme::TTypeInfo> keyTypes) const {
            TStringBuilder sb;
            sb << "TShardState{ TabletId: " << TabletId << ", Last Key " << PrintLastKey(keyTypes)
                << ", Ranges: [";
            for (size_t i = 0; i < Ranges.size(); ++i) {
                sb << "#" << i << ": " << DebugPrintRange(keyTypes, Ranges[i].ToTableRange(), *AppData()->TypeRegistry);
                if (i + 1 != Ranges.size()) {
                    sb << ", ";
                }
            }
            sb << "], Points: [";
            for(size_t i = 0; i < Points.size(); ++i) {
                sb << "# " << i << ": " << DebugPrintPoint(keyTypes, Points[i].GetCells(), *AppData()->TypeRegistry);
            }
            sb << "], RetryAttempt: " << RetryAttempt << ", ResolveAttempt: " << ResolveAttempt << " }";
            return sb;
        }

        TString PrintLastKey(TConstArrayRef<NScheme::TTypeInfo> keyTypes) const {
            if (LastKey.empty()) {
                return "<none>";
            }
            return DebugPrintPoint(keyTypes, LastKey, *AppData()->TypeRegistry);
        }

        bool HasRanges() {
            return !Ranges.empty();
        }

        bool HasPoints() {
            return !Points.empty();
        }

        void AddRange(TSerializedTableRange&& range) {
            Ranges.push_back(std::move(range));
        }

        void AddPoint(TSerializedCellVec&& point) {
            Points.push_back(std::move(point));
        }

        void ReservePoints(size_t count) {
            Points.reserve(count);
        }

    private:
        TSmallVec<TSerializedTableRange> Ranges;
        TSmallVec<TSerializedCellVec> Points;
    };

    using TShardQueue = TIntrusiveListWithAutoDelete<TShardState, TDelete>;

    struct TReadState {
        TShardState* Shard = nullptr;
        bool Finished = false;
        ui64 LastSeqNo;
        bool SamplingCheckpoint = false;
        TMaybe<TString> SerializedContinuationToken;

        void RegisterMessage(const TEvDataShard::TEvReadResult& result) {
            LastSeqNo = result.Record.GetSeqNo();
            Finished = result.Record.GetFinished();
        }

        bool IsLastMessage(const TEvDataShard::TEvReadResult& result) {
            return result.Record.GetFinished() || (Finished && result.Record.GetSeqNo() == LastSeqNo);
        }

        operator bool () {
            return Shard;
        }

        void Reset() {
            Shard = nullptr;
            Finished = true;
        }
    };

    enum EEv {
        EvRetryShard = EventSpaceBegin(TKikimrEvents::ES_PRIVATE),
    };

    struct TEvRetryShard: public TEventLocal<TEvRetryShard, EvRetryShard> {
    public:
        explicit TEvRetryShard(const ui64 readId, const ui64 maxSeqNo)
            : ReadId(readId)
            , MaxSeqNo(maxSeqNo)
        {
        }
    public:
        ui64 ReadId = 0;
        ui64 MaxSeqNo = 0;
    };

public:
    TKqpReadActor(
        const NKikimrTxDataShard::TKqpReadRangesSourceSettings* settings,
        TIntrusivePtr<NActors::TProtoArenaHolder> arena, // Arena for settings
        const NActors::TActorId& computeActorId,
        ui64 inputIndex,
        NYql::NDq::TCollectStatsLevel statsLevel,
        NYql::NDq::TTxId txId,
        ui64 taskId,
        const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
        const NKikimr::NMiniKQL::THolderFactory& holderFactory,
        std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
        const NWilson::TTraceId& traceId,
        TIntrusivePtr<TKqpCounters> counters,
        TVector<TSerializedCellVec> keyPoints, bool expandToFullShards)
        : Settings(settings)
        , Arena(arena)
        , DirectKeyPoints(std::move(keyPoints))
        , ExpandToFullShards(expandToFullShards)
        , LogPrefix(TStringBuilder() << "TxId: " << txId << ", task: " << taskId << ", CA Id " << computeActorId << ". ")
        , ComputeActorId(computeActorId)
        , InputIndex(inputIndex)
        , TypeEnv(typeEnv)
        , HolderFactory(holderFactory)
        , Alloc(alloc)
        , Counters(counters)
        , UseFollowers(false)
        , PipeCacheId(MainPipeCacheId)
        , ReadActorSpan(TWilsonKqp::ReadActor, NWilson::TTraceId(traceId), "Read table")
    {
        Y_ABORT_UNLESS(Arena);
        Y_ABORT_UNLESS(settings->GetArena() == Arena->Get());

        IngressStats.Level = statsLevel;

        TableId = TTableId(
            Settings->GetTable().GetTableId().GetOwnerId(),
            Settings->GetTable().GetTableId().GetTableId(),
            Settings->GetTable().GetSysViewInfo(),
            Settings->GetTable().GetTableId().GetSchemaVersion()
        );

        Snapshot = IKqpGateway::TKqpSnapshot(Settings->GetSnapshot().GetStep(), Settings->GetSnapshot().GetTxId());

        if (Settings->GetUseFollowers() && !Snapshot.IsValid()) {
            // reading from followers is allowed only of snapshot is not specified and
            // specific flag is set. otherwise we always read from main replicas.
            PipeCacheId = FollowersPipeCacheId;
            UseFollowers = true;
        }

        InitResultColumns();

        KeyColumnTypes.reserve(Settings->GetKeyColumnTypes().size());
        for (size_t i = 0; i < Settings->KeyColumnTypesSize(); ++i) {
            NScheme::TTypeId typeId = Settings->GetKeyColumnTypes(i);
            NScheme::TTypeInfo typeInfo = NScheme::TypeInfoFromProto(typeId, Settings->GetKeyColumnTypeInfos(i));
            KeyColumnTypes.push_back(typeInfo);
        }
        Counters->ReadActorsCount->Inc();

        if (Settings->HasMaxInFlightShards()) {
            MaxInFlight = Settings->GetMaxInFlightShards();
        }
    }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::KQP_SOURCE_READ_ACTOR;
    }

    virtual ~TKqpReadActor() {
        if (!Results.empty() && Alloc) {
            TGuard<NMiniKQL::TScopedAlloc> allocGuard(*Alloc);
            Results.clear();
        }
    }

    STFUNC(ReadyState) {
        try {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvDataShard::TEvReadResult, HandleRead);
                hFunc(TEvTxProxySchemeCache::TEvResolveKeySetResult, HandleResolve);
                hFunc(TEvTxProxySchemeCache::TEvNavigateKeySetResult, HandleSnapshotDatabase);
                hFunc(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult, HandleReadSnapshot);
                hFunc(TEvPipeCache::TEvDeliveryProblem, HandleError);
                hFunc(TEvRetryShard, HandleRetry);
                IgnoreFunc(TEvInterconnect::TEvNodeConnected);
                IgnoreFunc(TEvTxProxySchemeCache::TEvInvalidateTableResult);
                cFunc(TEvents::TEvPoison::EventType, PassAway);
            }
        } catch (const yexception& e) {
            RuntimeError(e.what(), NYql::NDqProto::StatusIds::INTERNAL_ERROR);
        }
    }

    void Bootstrap() {
        LogPrefix = TStringBuilder() << "SelfId: " << this->SelfId() << ", " << LogPrefix;
    }

    IKqpGateway::TKqpSnapshot& GetReadSnapshot(TShardState& shard) {
        return UsePerShardFollowerSnapshots ? shard.FollowerSnapshot : Snapshot;
    }

    TActorId GetReadPipeCache(const TShardState& shard) const {
        return shard.ReadFromLeader ? MainPipeCacheId : PipeCacheId;
    }

    TEvPipeCache::TEvForwardOptions GetReadPipeOptions(const TShardState& shard) {
        auto& pipes = shard.ReadFromLeader ? EstablishedLeaderPipes : HasEstablishedPipe;
        const bool connect = pipes.insert(shard.TabletId).second;
        return {.AutoConnect = connect, .Subscribe = connect, .SubscribeCookie = shard.ReadFromLeader};
    }

    void UseLeaderSnapshot() {
        Send(PipeCacheId, new TEvPipeCache::TEvUnlink(0));
        HasEstablishedPipe.clear();
        PipeCacheId = MainPipeCacheId;
        UseFollowers = false;
        UsePerShardFollowerSnapshots = false;
        UseSharedHnswFollowerSnapshot = false;
    }

    void StartTableScan() {
        ScanStarted = true;
        if (UseFollowers && Settings->HasVectorTopK() && Settings->GetVectorTopK().HasHnswIndexId()
                && Settings->GetVectorTopK().HasHnswEfSearch()
                && AppData()->FeatureFlags.GetEnableHnswIndex()) {
            // Each cache keeps its own pipe to the tablet. Keep this selection
            // for retries, ACKs and cleanup of the same read.
            PipeCacheId = MakeVectorReadFollowerPipeCacheID(SelfId().Hash() % VectorReadFollowerPipeCacheCount);
            // Only these HNSW reads keep a separate follower snapshot per shard.
            UsePerShardFollowerSnapshots = true;
        }
        THolder<TShardState> stateHolder = MakeHolder<TShardState>(Settings->GetShardIdHint());
        PendingShards.PushBack(stateHolder.Get());
        auto& state = *stateHolder.Release();

        if (ExpandToFullShards) {
            YQL_ENSURE(Settings->HasVectorTopK() && Settings->HasRanges() && !Settings->HasFullRange()
                && Settings->GetRanges().KeyRangesSize() > 0
                && Settings->GetRanges().KeyPointsSize() == 0
                && DirectKeyPoints.empty() && !Settings->HasShardIdHint()
                && !Settings->HasSampling());
            // Resolve the complete layout to obtain both borders of every
            // selected shard. Keep the original cluster ranges for selection;
            // retries retain the selected shard's complete range and use the
            // ordinary split/re-resolution path below.
            const TVector<TCell> from(KeyColumnTypes.size());
            state.AddRange(TSerializedTableRange(from, true, {}, false));
        } else if (!DirectKeyPoints.empty()) {
            // Points handed over pre-parsed by an in-process parent actor; consume
            // them as-is instead of copying and re-parsing the settings' KeyPoints.
            YQL_ENSURE(!Settings->HasFullRange() && !Settings->HasRanges());
            state.ReservePoints(DirectKeyPoints.size());
            for (auto& point : DirectKeyPoints) {
                state.AddPoint(std::move(point));
            }
            DirectKeyPoints.clear();
        } else if (Settings->HasFullRange()) {
            state.AddRange(TSerializedTableRange(Settings->GetFullRange()));
        } else {
            YQL_ENSURE(Settings->HasRanges());
            if (Settings->GetRanges().KeyRangesSize() > 0) {
                YQL_ENSURE(Settings->GetRanges().KeyPointsSize() == 0);
                for (const auto& range : Settings->GetRanges().GetKeyRanges()) {
                    state.AddRange(TSerializedTableRange(range));
                }
            } else {
                YQL_ENSURE(Settings->GetRanges().KeyPointsSize() > 0);
                state.ReservePoints(Settings->GetRanges().KeyPointsSize());
                for (const auto& point : Settings->GetRanges().GetKeyPoints()) {
                    state.AddPoint(TSerializedCellVec(point));
                }
            }
        }

        YDB_LOG_DEBUG("Started table scan with initial shard state",
            {"logPrefix", this->LogPrefix},
            {"state", state.ToString(KeyColumnTypes)});

        if (!Settings->HasShardIdHint()) {
            state.IsFake = true;
            InFlightShards.PushBack(&state);
            ResolveShard(&state);
        } else {
            StartShards();
        }
        Become(&TKqpReadActor::ReadyState);
    }

    bool StartShards() {
        if (WaitingForSnapshot) {
            return true;
        }
        const ui32 maxAllowedInFlight = Settings->GetSorted() || Settings->GetIsBatch() ? 1 : MaxInFlight;
        YDB_LOG_DEBUG("Computed effective max in-flight shard count",
            {"logPrefix", this->LogPrefix},
            {"maxAllowedInFlight", maxAllowedInFlight},
            {"sorted", Settings->GetSorted()});
        bool isFirst = true;
        while (!PendingShards.Empty() && RunningReads() + 1 <= maxAllowedInFlight) {
            if (isFirst) {
                YDB_LOG_DEBUG("Starting next batch of shard reads",
                    {"logPrefix", this->LogPrefix},
                    {"event", "startShardsBefore"},
                    {"pendingShardsBefore", PendingShards.Size()},
                    {"runningReads", RunningReads()});
                isFirst = false;
            }
            if (Settings->GetReverse()) {
                auto state = THolder<TShardState>(PendingShards.PopBack());
                InFlightShards.PushBack(state.Get());
                StartRead(state.Release());
            } else {
                auto state = THolder<TShardState>(PendingShards.PopFront());
                InFlightShards.PushFront(state.Get());
                StartRead(state.Release());
            }
        }
        if (!isFirst) {
            YDB_LOG_DEBUG("Finished starting batch of shard reads",
                {"logPrefix", this->LogPrefix},
                {"event", "startShardsAfter"},
                {"pendingShardsAfter", PendingShards.Size()},
                {"runningReads", RunningReads()});
        }

        YDB_LOG_DEBUG("Scheduled table scans across shards",
            {"logPrefix", this->LogPrefix},
            {"runningReads", RunningReads()},
            {"pendingShards", PendingShards.Size()});

        return RunningReads() > 0 || !PendingShards.Empty();
    }

    void ResolveShard(TShardState* state) {
        if (state->ResolveAttempt >= MaxShardResolves()) {
            RuntimeError(TStringBuilder() << "Table '" << Settings->GetTable().GetTablePath() << "' resolve limit exceeded",
                NDqProto::StatusIds::UNAVAILABLE);
            return;
        }

        Counters->IteratorsShardResolve->Inc();
        state->ResolveAttempt++;

        auto range = state->GetBounds(Settings->GetReverse());
        TVector<TKeyDesc::TColumnOp> columns;
        columns.reserve(ResultColumns.size());
        for (const auto& column : ResultColumns) {
            TKeyDesc::TColumnOp op;
            op.Column = column.Tag;
            op.Operation = TKeyDesc::EColumnOperation::Read;
            op.ExpectedType = column.TypeInfo;
            columns.emplace_back(std::move(op));
        }

        auto keyDesc = MakeHolder<TKeyDesc>(TableId, range, TKeyDesc::ERowOperation::Read,
            KeyColumnTypes, columns);

        YDB_LOG_DEBUG("Sending TEvResolveKeySet to scheme cache",
            {"logPrefix", this->LogPrefix},
            {"tablePath", Settings->GetTable().GetTablePath()},
            {"range", DebugPrintRange(KeyColumnTypes, range, *AppData()->TypeRegistry)},
            {"resolveAttempt", state->ResolveAttempt});

        auto request = MakeHolder<NSchemeCache::TSchemeCacheRequest>();
        request->DatabaseName = Settings->GetDatabase();
        request->ResultSet.emplace_back(std::move(keyDesc));

        request->ResultSet.front().UserData = ResolveShardId;
        ResolveShards[ResolveShardId] = state;
        ResolveShardId += 1;

        ReadActorStateSpan = NWilson::TSpan(TWilsonKqp::ReadActorShardsResolve, ReadActorSpan.GetTraceId(),
            "Locate shards", NWilson::EFlags::AUTO_END);

        Send(MakeSchemeCacheID(), NActors::NewEvent<TEvTxProxySchemeCache::TEvResolveKeySet>(request), 0, 0, ReadActorStateSpan.GetTraceId());
    }

    void HandleResolve(TEvTxProxySchemeCache::TEvResolveKeySetResult::TPtr& ev) {
        YDB_LOG_DEBUG("Received TEvResolveKeySetResult from scheme cache",
            {"logPrefix", this->LogPrefix},
            {"tablePath", Settings->GetTable().GetTablePath()});

        auto* request = ev->Get()->Request.Get();
        THolder<TShardState> state;
        if (!request->ResultSet.empty()) {
            if (auto ptr = ResolveShards[request->ResultSet[0].UserData]) {
                state = THolder<TShardState>(ptr);
                ResolveShards.erase(request->ResultSet[0].UserData);
            }
        }

        if (request->ErrorCount > 0 || !state) {
            YDB_LOG_ERROR("Shard resolve request failed",
                {"logPrefix", this->LogPrefix},
                {"tablePath", Settings->GetTable().GetTablePath()},
                {"errorCount", request->ErrorCount});

            auto statusCode = NDqProto::StatusIds::UNAVAILABLE;
            TString error;

            for (const auto& x : request->ResultSet) {
                if ((ui32)x.Status < (ui32)NSchemeCache::TSchemeCacheRequest::EStatus::OkScheme) {
                    switch (x.Status) {
                        case NSchemeCache::TSchemeCacheRequest::EStatus::PathErrorNotExist:
                            statusCode = NDqProto::StatusIds::SCHEME_ERROR;
                            error = TStringBuilder() << "Table '" << Settings->GetTable().GetTablePath() << "' not exists.";
                            break;
                        case NSchemeCache::TSchemeCacheRequest::EStatus::TypeCheckError:
                            statusCode = NDqProto::StatusIds::SCHEME_ERROR;
                            error = TStringBuilder() << "Table '" << Settings->GetTable().GetTablePath() << "' scheme changed.";
                            break;
                        case NSchemeCache::TSchemeCacheRequest::EStatus::LookupError:
                            statusCode = NDqProto::StatusIds::UNAVAILABLE;
                            error = TStringBuilder() << "Failed to resolve table '" << Settings->GetTable().GetTablePath() << "'.";
                            break;
                        default:
                            statusCode = NDqProto::StatusIds::SCHEME_ERROR;
                            error = TStringBuilder() << "Unresolved table '" << Settings->GetTable().GetTablePath() << "'. Status: " << x.Status;
                            break;
                    }
                }
            }

            ReadActorStateSpan.EndError(error);

            return RuntimeError(error, statusCode);
        }

        ReadActorStateSpan.EndOk();

        auto keyDesc = std::move(request->ResultSet[0].KeyDescription);
        const bool useSnapshotForHnswFanout = UseFollowers && Settings->HasVectorTopK()
            && Settings->GetVectorTopK().HasHnswEfSearch() && !Settings->GetAllowInconsistentReads();

        if (keyDesc->GetPartitions().empty()) {
            TString error = TStringBuilder() << "No partitions to read from '" << Settings->GetTable().GetTablePath() << "'";
            YDB_LOG_ERROR("No partitions found for resolved table",
                {"logPrefix", this->LogPrefix},
                {"error", error});
            return RuntimeError(error, NDqProto::StatusIds::SCHEME_ERROR);
        } else if (keyDesc->GetPartitions().size() == 1) {
            auto& partition = keyDesc->GetPartitions()[0];
            if (partition.ShardId == state->TabletId) {
                // we re-resolved the same shard
                NYql::TIssues issues;
                Ydb::Issue::IssueMessage lastIssue;
                for (auto& issue : state->Issues) {
                    // avoid add duplicate messages
                    if (lastIssue.message() != issue.message() || lastIssue.issue_code() != issue.issue_code()) {
                        issues.AddIssue(issue.message());
                    }
                    lastIssue = issue;
                }
                RuntimeError(TStringBuilder() << "Too many retries for shard " << state->TabletId, NDqProto::StatusIds::StatusIds::UNAVAILABLE, issues);
                PendingShards.PushBack(state.Release());
                return;
            }
        } else if (!useSnapshotForHnswFanout && !GetReadSnapshot(*state).IsValid()
                && !Settings->HasLockTxId() && !Settings->GetAllowInconsistentReads()) {
            return RuntimeError("Inconsistent reads without locks", NDqProto::StatusIds::UNAVAILABLE);
        }
        if (Settings->GetIsolationLevel() == NKqpProto::EIsolationLevel::ISOLATION_LEVEL_SNAPSHOT_RO) {
            YQL_ENSURE(!Settings->HasLockTxId(), "SnapshotReadOnly should not take locks");
        }

        const auto& tr = *AppData()->TypeRegistry;

        TVector<THolder<TShardState>> newShards;
        newShards.reserve(keyDesc->GetPartitions().size());

        auto bounds = state->GetBounds(Settings->GetReverse());
        size_t pointIndex = 0;
        size_t rangeIndex = 0;
        TVector<TSerializedTableRange> ranges;
        if (state->HasRanges()) {
            state->FillUnprocessedRanges(ranges, KeyColumnTypes, Settings->GetReverse());
        }

        TVector<TSerializedCellVec> points;
        if (state->HasPoints()) {
            state->FillUnprocessedPoints(points, Settings->GetReverse());
        }

        const bool routeHnswShards = state->IsFake && ExpandToFullShards;
        TVector<TSerializedTableRange> hnswRoutingRanges;
        if (routeHnswShards) {
            for (const auto& range : Settings->GetRanges().GetKeyRanges()) {
                const TSerializedTableRange clusterRange(range);
                const auto parent = clusterRange.To.GetCells();
                YQL_ENSURE(parent.size() == 1 && !parent.front().IsNull()
                    && clusterRange.ToInclusive && KeyColumnTypes.size() > 1);
                // The scan's (parent-1, parent] prefix range is correct for
                // rows, but its empty gap before (parent, NULL, ...) also
                // intersects the preceding partition's conservative bounds.
                // Start at the selected parent's actual minimum key when
                // choosing complete graphs. NULL is the minimum of every
                // suffix key type, including nullable and composite keys.
                TVector<TCell> from(KeyColumnTypes.size());
                from.front() = parent.front();
                hnswRoutingRanges.emplace_back(from, true, parent, true);
            }
        }

        for (ui64 idx = 0; idx < keyDesc->GetPartitions().size(); ++idx) {
            const auto& partition = keyDesc->GetPartitions()[idx];

            TTableRange partitionRange{
                idx == 0 ? bounds.From : keyDesc->GetPartitions()[idx - 1].Range->EndKeyPrefix.GetCells(),
                idx == 0 ? bounds.InclusiveFrom : !keyDesc->GetPartitions()[idx - 1].Range->IsInclusive,
                keyDesc->GetPartitions()[idx].Range->EndKeyPrefix.GetCells(),
                keyDesc->GetPartitions()[idx].Range->IsInclusive
            };

            YDB_LOG_DEBUG("Processing resolved partition for shard split",
                {"logPrefix", this->LogPrefix},
                {"shardId", partition.ShardId},
                {"range", DebugPrintRange(KeyColumnTypes, partitionRange, tr)},
                {"rangeIndex", rangeIndex},
                {"rangesCount", ranges.size()},
                {"pointsCount", points.size()});

            if (routeHnswShards) {
                // Both partitions and centroid ranges are sorted by key.
                for (; rangeIndex < hnswRoutingRanges.size(); ++rangeIndex) {
                    const auto& clusterRange = hnswRoutingRanges[rangeIndex];
                    if (partitionRange.From.size() == 1
                            && CompareTypedCells(partitionRange.From.front(), clusterRange.To.GetCells().front(),
                                KeyColumnTypes.front()) == 0) {
                        // This short lower bound is after the entire parent subtree.
                        continue;
                    }
                    const int comparison = CompareRanges(partitionRange, clusterRange.ToTableRange(), KeyColumnTypes);
                    if (comparison > 0) {
                        continue;
                    }
                    if (comparison == 0) {
                        auto newShard = MakeHolder<TShardState>(partition.ShardId);
                        newShard->FollowerSnapshot = state->FollowerSnapshot;
                        newShard->AddRange(TSerializedTableRange(partitionRange));
                        newShards.push_back(std::move(newShard));
                    }
                    break;
                }
                continue;
            }

            auto newShard = MakeHolder<TShardState>(partition.ShardId);
            // A split continues the original range at its own snapshot.
            newShard->FollowerSnapshot = state->FollowerSnapshot;

            if (state->HasRanges()) {
                for (ui64 j = rangeIndex; j < ranges.size(); ++j) {
                    auto comparison = CompareRanges(partitionRange, ranges[j].ToTableRange(), KeyColumnTypes);
                    YDB_LOG_DEBUG("Comparing read range with partition range",
                        {"logPrefix", this->LogPrefix},
                        {"rangeIndex", j},
                        {"range", DebugPrintRange(KeyColumnTypes, ranges[j].ToTableRange(), tr)},
                        {"partitionRange", DebugPrintRange(KeyColumnTypes, partitionRange, tr)},
                        {"comparison", comparison});

                    if (comparison > 0) {
                        continue;
                    } else if (comparison == 0) {
                        auto intersection = Intersect(KeyColumnTypes, partitionRange, ranges[j].ToTableRange());
                        YDB_LOG_DEBUG("Adding intersected range to new shard",
                            {"logPrefix", this->LogPrefix},
                            {"shardId", partition.ShardId},
                            {"range", DebugPrintRange(KeyColumnTypes, intersection, tr)});

                        newShard->AddRange(TSerializedTableRange(intersection));
                        if (j == 0 && state->SamplingContinuation) {
                            // Only the first remaining range inherits the pending
                            // selection. DataShard clips it to the child's range.
                            newShard->SamplingContinuation = state->SamplingContinuation;
                            newShard->SamplingContinuation->SetLastProcessedKeyInclusive(intersection.InclusiveFrom);
                        }
                    } else {
                        break;
                    }
                    rangeIndex = j;
                }

                if (newShard->HasRanges()) {
                    newShards.push_back(std::move(newShard));
                }
            } else if (state->HasPoints()) {
                while (pointIndex < points.size()) {
                    int intersection = ComparePointAndRange(
                        points[pointIndex].GetCells(),
                        partitionRange,
                        KeyColumnTypes,
                        KeyColumnTypes);

                    if (intersection == 0) {
                        newShard->AddPoint(std::move(points[pointIndex]));
                        YDB_LOG_DEBUG("Adding point to new shard",
                            {"logPrefix", this->LogPrefix},
                            {"shardId", partition.ShardId});
                    } else {
                        YQL_ENSURE(intersection > 0, "Missed intersection of point and partition ranges.");
                        break;
                    }
                    pointIndex += 1;
                }
                if (newShard->HasPoints()) {
                    newShards.push_back(std::move(newShard));
                }
            }
        }

        if (newShards.empty()) {
            NotifyCA();
            return;
        }

        if (useSnapshotForHnswFanout && newShards.size() > 1 && !UseSharedHnswFollowerSnapshot) {
            // Posting rows can move between shards. Even when using replicas,
            // all shards must read the same version.
            Snapshot = GetReadSnapshot(*state);
            UsePerShardFollowerSnapshots = false;
            const auto& flags = AppData()->FeatureFlags;
            UseSharedHnswFollowerSnapshot = state->IsFake && !Snapshot.IsValid()
                && ExpandToFullShards && Settings->GetVectorTopK().GetOmitVectorPayload()
                && request->ResultSet.front().HasReadReplicas
                && flags.GetEnableHnswIndex() && flags.GetEnableSnapshotsLocking();
            if (!UseSharedHnswFollowerSnapshot) {
                UseLeaderSnapshot();
            }
            if (!Snapshot.IsValid()) {
                ResolveSnapshotDatabase(request->ResultSet.front().DomainInfo);
            }
        }

        YQL_ENSURE(!newShards.empty());
        if (!state->IsFake) {
            Counters->IteratorsReadSplits->Add(newShards.size() - 1);
            for (auto& shard : newShards) {
                shard->ReadFromLeader = state->ReadFromLeader;
            }
        }
        if (Settings->GetReverse()) {
            for (size_t i = 0; i < newShards.size(); ++i) {
                PendingShards.PushBack(newShards[i].Release());
            }
        } else {
            for (int i = newShards.ysize() - 1; i >= 0; --i) {
                PendingShards.PushFront(newShards[i].Release());
            }
        }

        if (IsDebugLogEnabled(TlsActivationContext->ActorSystem(), NKikimrServices::KQP_COMPUTE)
            && PendingShards.Size() + RunningReads() > 0)
        {
            TStringBuilder sb;
            if (!PendingShards.Empty()) {
                sb << "Pending shards States: ";
                for (auto& st : PendingShards) {
                    sb << st.ToString(KeyColumnTypes) << "; ";
                }
            }

            if (!InFlightShards.Empty()) {
                sb << "In Flight shards States: ";
                for (auto& st : InFlightShards) {
                    sb << st.ToString(KeyColumnTypes) << "; ";
                }
            }
            YDB_LOG_DEBUG("Shard queue state after resolve",
                {"logPrefix", this->LogPrefix},
                {"event", "shardQueueAfterResolve"},
                {"shardStates", sb});
        }
        StartShards();
    }

    void ResolveSnapshotDatabase(const NSchemeCache::TDomainInfo::TPtr& domainInfo) {
        WaitingForSnapshot = true;
        if (Settings->GetDatabase()) {
            AcquireReadSnapshot(Settings->GetDatabase());
            return;
        }
        // Legacy requests can omit the database even for tables in a subdomain.
        if (!domainInfo) {
            RuntimeError("Cannot determine the database for the HNSW posting read",
                NDqProto::StatusIds::SCHEME_ERROR);
            return;
        }
        auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
        request->DatabaseName = AppData()->DomainsInfo->GetDomain()->Name;
        auto& entry = request->ResultSet.emplace_back();
        entry.TableId = TTableId(domainInfo->DomainKey);
        entry.RequestType = NSchemeCache::TSchemeCacheNavigate::TEntry::ERequestType::ByTableId;
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpPath;
        entry.RedirectRequired = false;
        Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release()));
    }

    void HandleSnapshotDatabase(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev) {
        const auto& request = *ev->Get()->Request;
        if (request.ErrorCount || request.ResultSet.empty() || request.ResultSet.front().Path.empty()) {
            RuntimeError("Cannot resolve the database for the HNSW posting read",
                NDqProto::StatusIds::SCHEME_ERROR);
            return;
        }
        AcquireReadSnapshot(CanonizePath(request.ResultSet.front().Path));
    }

    void AcquireReadSnapshot(const TString& database) {
        auto request = MakeHolder<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>(
            database, TVector<TTableId>{TableId});
        if (UseSharedHnswFollowerSnapshot) {
            // Leave time for the repeatable read edge to reach the replicas.
            const auto staleStep = (AppData()->TimeProvider->Now() - HnswFollowerSnapshotLag).MilliSeconds();
            if (staleStep) {
                request->Snapshot = TRowVersion(staleStep, Max<ui64>());
                SnapshotDatabase = database;
            } else {
                UseLeaderSnapshot();
            }
        }
        Send(NLongTxService::MakeLongTxServiceID(SelfId().NodeId()), request.Release());
    }

    void HandleReadSnapshot(NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult::TPtr& ev) {
        auto& result = *ev->Get();
        if (result.Status != Ydb::StatusIds::SUCCESS) {
            if (UseSharedHnswFollowerSnapshot && (result.Status == Ydb::StatusIds::PRECONDITION_FAILED
                    || result.Status == Ydb::StatusIds::UNSUPPORTED)) {
                UseLeaderSnapshot();
                AcquireReadSnapshot(SnapshotDatabase);
                return;
            }
            RuntimeError("Cannot acquire a snapshot for the HNSW posting read",
                NYql::NDq::YdbStatusToDqStatus(result.Status), result.Issues);
            return;
        }
        Snapshot = IKqpGateway::TKqpSnapshot(result.Snapshot.Step, result.Snapshot.TxId);
        SnapshotHandle = std::move(result.SnapshotHandle);
        WaitingForSnapshot = false;
        SnapshotDatabase.clear();
        StartShards();
    }

    void HandleRetry(TEvRetryShard::TPtr& ev) {
        auto& read = Reads[ev->Get()->ReadId];
        if (read.LastSeqNo <= ev->Get()->MaxSeqNo) {
            DoRetryRead(ev->Get()->ReadId);
        }
    }

    bool CheckTotalRetriesExceeded() {
        const auto limit = MaxTotalRetries();
        return limit && TotalRetries + 1 > *limit;
    }

    bool CheckShardRetriesExceeded(ui64 id) {
        if (!Reads[id] || Reads[id].Finished) {
            return false;
        }

        const auto& state = Reads[id].Shard;
        return state->RetryAttempt + 1 > MaxShardRetries();
    }

    void RetryRead(ui64 id, bool allowInstantRetry = true, std::optional<TDuration> throttleDelay = std::nullopt) {
        if (!Reads[id] || Reads[id].Finished) {
            return;
        }
        if (Settings->HasSampling() && !Reads[id].SamplingCheckpoint) {
            return RuntimeError("Sampled reader lost without a sampling checkpoint", NDqProto::StatusIds::ABORTED);
        }

        auto* state = Reads[id].Shard;

        TDuration delay;
        if (!throttleDelay) {
            if (CheckTotalRetriesExceeded()) {
                return RuntimeError(TStringBuilder() << "Table '" << Settings->GetTable().GetTablePath() << "' retry limit exceeded",
                    NDqProto::StatusIds::UNAVAILABLE);
            }
            ++TotalRetries;

            if (CheckShardRetriesExceeded(id)) {
                ShardReadTrace.Retry(ReadActorSpan, state->TabletId, id);
                ResetRead(id);
                return ResolveShard(state);
            }
            ++state->RetryAttempt;
            delay = CalcDelay(state->RetryAttempt, allowInstantRetry);
        } else {
            delay = *throttleDelay;
        }

        if (delay == TDuration::Zero()) {
            return DoRetryRead(id);
        }

        YDB_LOG_DEBUG("Scheduled read retry after delay",
            {"logPrefix", this->LogPrefix},
            {"readId", id},
            {"delay", delay});
        TlsActivationContext->Schedule(delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvRetryShard>(id, Reads[id].LastSeqNo)));
    }

    void DoRetryRead(ui64 id) {
        if (!Reads[id] || Reads[id].Finished) {
            return;
        }
        if (Settings->HasSampling() && !Reads[id].SamplingCheckpoint) {
            return RuntimeError("Sampled reader lost without a sampling checkpoint", NDqProto::StatusIds::ABORTED);
        }

        auto state = Reads[id].Shard;
        YDB_LOG_DEBUG("Retrying read",
            {"logPrefix", this->LogPrefix},
            {"readId", id});

        ShardReadTrace.Retry(ReadActorSpan, state->TabletId, id);
        ResetRead(id);

        if (Reads[id].SerializedContinuationToken) {
            NKikimrTxDataShard::TReadContinuationToken token;
            Y_ABORT_UNLESS(token.ParseFromString(*(Reads[id].SerializedContinuationToken)), "Failed to parse continuation token");
            state->FirstUnprocessedRequest = token.GetFirstUnprocessedQuery();

            if (token.GetLastProcessedKey()) {
                TSerializedCellVec vec(token.GetLastProcessedKey());
                state->LastKey = TOwnedCellVec(vec.GetCells());
            }
        }

        Counters->ReadActorRetries->Inc();
        StartRead(state);
    }

    void StartRead(TShardState* state) {
        TMaybe<ui64> limit;
        if (Settings->GetItemsLimit()) {
            limit = Settings->GetItemsLimit() - Min(Settings->GetItemsLimit(), ReceivedRowCount);

            if (*limit == 0) {
                return;
            }
        }

        auto ev = GetDefaultReadSettings();
        auto& record = ev->Record;

        if (Settings->HasSampling()) {
            *record.MutableSampling() = Settings->GetSampling();
            if (!state->HasRanges()) {
                return RuntimeError("Sampling does not support key lookups", NDqProto::StatusIds::BAD_REQUEST);
            }
        }

        state->FillEvRead(*ev, KeyColumnTypes, Settings->GetReverse());

        BatchOperationReadColumns.clear();

        auto columnsSize = static_cast<size_t>(Settings->GetColumns().size());
        size_t notSystemColumnsIndex = 0;
        for (size_t i = 0; i < columnsSize; ++i) {
            const auto& column = Settings->GetColumns()[i];
            if (!IsSystemColumn(column.GetId())) {
                record.AddColumns(column.GetId());

                if (Settings->GetIsBatch() && column.GetIsPrimary()) {
                    BatchOperationReadColumns.emplace_back(notSystemColumnsIndex, column.GetId());
                }
                notSystemColumnsIndex++;
            }
        }

        YQL_ENSURE(!Settings->GetIsBatch() || BatchOperationReadColumns.size() == KeyColumnTypes.size());

        const auto& snapshot = GetReadSnapshot(*state);
        if (snapshot.IsValid()) {
            record.MutableSnapshot()->SetTxId(snapshot.TxId);
            record.MutableSnapshot()->SetStep(snapshot.Step);
        }

        //if (RuntimeSettings.Timeout) {
        //    ev->Record.SetTimeoutMs(RuntimeSettings.Timeout.Get()->MilliSeconds());
        //}
        //ev->Record.SetStatsMode(RuntimeSettings.StatsMode);
        //ev->Record.SetTxId(std::get<ui64>(TxId));

        auto id = ReadId++;
        Reads.resize(ReadId);
        Reads[id].Shard = state;
        state->ReadId = id;

        record.SetReadId(id);

        record.MutableTableId()->SetOwnerId(Settings->GetTable().GetTableId().GetOwnerId());
        record.MutableTableId()->SetTableId(Settings->GetTable().GetTableId().GetTableId());
        record.MutableTableId()->SetSchemaVersion(Settings->GetTable().GetSchemaVersion());

        if (Settings->HasOptionalSorting()) {
            record.SetReverse(Settings->GetOptionalSorting() == (ui32)ERequestSorting::DESC);
        } else {
            record.SetReverse(Settings->GetReverse());
        }
        if (limit) {
            record.SetMaxRows(*limit);
            record.SetTotalRowsLimit(*limit);
        }
        record.SetMaxBytes(Min<ui64>(record.GetMaxBytes(), BufSize));

        record.SetResultFormat(Settings->GetDataFormat());
        if (Settings->GetReadHints()) {
            record.SetHints(Settings->GetReadHints());
        }

        if (Settings->HasLockTxId() && LockInfo.BrokenLocks.empty()) {
            record.SetLockTxId(Settings->GetLockTxId());
            if (Settings->HasLockMode()) {
                ev->Record.SetLockMode(Settings->GetLockMode());
            }
        }

        if (Settings->HasLockNodeId()) {
            record.SetLockNodeId(Settings->GetLockNodeId());
        }

        if (Settings->HasQuerySpanId()) {
            record.SetQuerySpanId(Settings->GetQuerySpanId());
        }

        if (Settings->HasVectorTopK()) {
            *record.MutableVectorTopK() = Settings->GetVectorTopK();
        }

        if (Settings->HasPoolId()) {
            record.SetDatabaseId(Settings->GetDatabase());
            record.SetPoolId(Settings->GetPoolId());
        }

        YDB_LOG_DEBUG("Sending TEvRead to data shard",
            {"logPrefix", this->LogPrefix},
            {"shardId", state->TabletId},
            {"tablePath", Settings->GetTable().GetTablePath()},
            {"ranges", DebugPrintRanges(KeyColumnTypes, ev->Ranges, *AppData()->TypeRegistry)},
            {"limit", limit},
            {"readId", id},
            {"reverse", record.GetReverse()},
            {"snapshotTxId", snapshot.TxId},
            {"snapshotStep", snapshot.Step},
            {"lockTxId", Settings->GetLockTxId()},
            {"lockNodeId", Settings->GetLockNodeId()},
            {"lockMode", Settings->GetLockMode()});

        Counters->CreatedIterators->Inc();
        ReadIdByTabletId[state->TabletId].push_back(id);

        Send(GetReadPipeCache(*state), new TEvPipeCache::TEvForward(
            ev.Release(), state->TabletId, GetReadPipeOptions(*state)),
            IEventHandle::FlagTrackDelivery, 0, ShardReadTrace.Start(ReadActorSpan, state->TabletId, id));

        if (!FirstShardStarted) {
            state->IsFirst = true;
        }
        FirstShardStarted = true;

        if (auto delay = ShardTimeout()) {
            TlsActivationContext->Schedule(*delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvRetryShard>(id, Reads[id].LastSeqNo)));
        }
    }

    void NotifyCA() {
        Send(ComputeActorId, NActors::NewEvent<TEvNewAsyncInputDataArrived>(InputIndex));
    }

    TString DebugPrintContinuationToken(TString s) {
        NKikimrTxDataShard::TReadContinuationToken token;
        Y_ABORT_UNLESS(token.ParseFromString(s));
        TString lastKey = "(empty)";
        if (!token.GetLastProcessedKey().empty()) {
            TStringBuilder builder;
            TSerializedCellVec row(token.GetLastProcessedKey());

            lastKey = DebugPrintPoint(KeyColumnTypes, row.GetCells(), *AppData()->TypeRegistry);
        }
        return TStringBuilder() << "first request = " << token.GetFirstUnprocessedQuery() << " lastkey = " << lastKey;
    }

    void ReportNullValue(const THolder<TEventHandle<TEvDataShard::TEvReadResult>>& result, size_t columnIndex) {
        YDB_LOG_DEBUG("Read validation failed: NULL value in NOT NULL column",
            {"logPrefix", this->LogPrefix},
            {"seqNo", result->Get()->Record.GetSeqNo()},
            {"finished", result->Get()->Record.GetFinished()});
        NYql::TIssue issue;
        issue.SetCode(NYql::TIssuesIds::KIKIMR_CONSTRAINT_VIOLATION, NYql::TSeverityIds::S_FATAL);
        issue.SetMessage(TStringBuilder()
            << "Read from column index " << columnIndex << ": got NULL from NOT NULL column");
        NYql::TIssues issues;
        issues.AddIssue(std::move(issue));
        Send(ComputeActorId, NActors::NewEvent<TEvAsyncInputError>(InputIndex, std::move(issues), NYql::NDqProto::StatusIds::INTERNAL_ERROR));
    }

    void HandleRead(TEvDataShard::TEvReadResult::TPtr ev) {
        auto& msg = *ev->Get();
        const auto& record = msg.Record;
        auto id = record.GetReadId();
        if (!Reads[id] || Reads[id].Finished) {
            // dropped read
            return;
        }

        ShardReadTrace.ReadResult(ReadActorSpan, Reads[id].Shard->TabletId,
            ev->Sender.NodeId(), id, msg.GetRowsCount(), record.GetStatus().GetCode(), record.GetFinished());

        YDB_LOG_DEBUG("Received TEvReadResult from data shard",
            {"logPrefix", this->LogPrefix},
            {"shardId", Reads[id].Shard->TabletId},
            {"readId", id},
            {"status", Ydb::StatusIds::StatusCode_Name(record.GetStatus().GetCode())},
            {"finished", record.GetFinished()},
            {"rowCount", record.GetRowCount()},
            {"txLocks", FormatLocksForLog(record.GetTxLocks())},
            {"brokenTxLocks", FormatLocksForLog(record.GetBrokenTxLocks())});

        if (!record.HasNodeId()) {
            Counters->ReadActorAbsentNodeId->Inc();
        } else if (record.GetNodeId() != SelfId().NodeId()) {
            auto* state = Reads[id].Shard;
            if (!state->NodeId) {
                state->NodeId = record.GetNodeId();
                YDB_LOG_DEBUG("Detected node mismatch for tablet read",
                    {"logPrefix", this->LogPrefix},
                    {"tabletId", state->TabletId},
                    {"nodeId", *state->NodeId},
                    {"selfNodeId", SelfId().NodeId()});
                if (state->IsFirst) {
                    Counters->ReadActorRemoteFirstFetch->Inc();
                }
                Counters->ReadActorRemoteFetch->Inc();
            }
        } else {
            YDB_LOG_TRACE("Node matches local node for tablet read",
                {"logPrefix", this->LogPrefix},
                {"tabletId", Reads[id].Shard->TabletId});
        }

        Counters->DataShardIteratorMessages->Inc();
        if (record.GetStatus().GetCode() != Ydb::StatusIds::SUCCESS) {
            Counters->DataShardIteratorFails->Inc();
        }

        for (auto& issue : record.GetStatus().GetIssues()) {
            YDB_LOG_DEBUG("Read result contains issue",
                {"logPrefix", this->LogPrefix},
                {"readId", id},
                {"issueMessage", issue.Getmessage()});
            Reads[id].Shard->Issues.push_back(issue);
        }

        auto replyError = [&](auto message, auto status) {
            NYql::TIssues issues;
            NYql::IssuesFromMessage(record.GetStatus().GetIssues(), issues);
            // Preserve the reason so explicit-snapshot queries can fail without retrying the same lost snapshot.
            const auto issueCode = record.GetStatus().GetCode() == Ydb::StatusIds::PRECONDITION_FAILED
                ? NYql::TIssuesIds::KIKIMR_PRECONDITION_FAILED : 0;
            return RuntimeError(message, status, issues, issueCode);
        };

        // Preserve schema errors so the session can invalidate a stale query plan.
        if (Settings->HasSampling() && record.GetStatus().GetCode() != Ydb::StatusIds::SCHEME_ERROR) {
            const auto status = record.GetStatus().GetCode();
            NKikimrTxDataShard::TReadContinuationToken token;
            const bool hasSamplingState = record.HasContinuationToken()
                && token.ParseFromString(record.GetContinuationToken()) && token.HasSampling();
            if (record.GetSeqNo() != Reads[id].LastSeqNo + 1) {
                return replyError("Sampled reader lost a result before its sampling checkpoint", NDqProto::StatusIds::ABORTED);
            }
            if (status == Ydb::StatusIds::SUCCESS) {
                // Older shards may ignore Sampling and finish a full read in
                // one response, without ever returning a continuation token.
                if (!record.HasSamplingStats()) {
                    return replyError("DataShard did not confirm sampling support", NDqProto::StatusIds::ABORTED);
                }
                if (!record.GetFinished() && !hasSamplingState) {
                    return replyError("Sampled read returned no sampling continuation", NDqProto::StatusIds::ABORTED);
                }
            } else {
                // Only a terminal checkpoint from the reader proves that no
                // unpublished decision remains. An earlier successful result
                // is not sufficient to restart a lost reader.
                if (!hasSamplingState || (status != Ydb::StatusIds::OVERLOADED && status != Ydb::StatusIds::NOT_FOUND)) {
                    return replyError("Sampled reader lost without a sampling checkpoint", NDqProto::StatusIds::ABORTED);
                }
                Reads[id].SamplingCheckpoint = true;
                Reads[id].SerializedContinuationToken = record.GetContinuationToken();
                auto* shard = Reads[id].Shard;
                shard->FirstUnprocessedRequest = token.GetFirstUnprocessedQuery();
                shard->LastKey = TOwnedCellVec(TSerializedCellVec(token.GetLastProcessedKey()).GetCells());
                shard->SamplingContinuation = token.GetSampling();
            }
        }

        if (record.GetStatus().GetCode() == Ydb::StatusIds::PRECONDITION_FAILED && RetryHnswReadOnLeader(id)) {
            return;
        }

        if (UseFollowers && !Reads[id].Shard->ReadFromLeader
                && record.GetStatus().GetCode() != Ydb::StatusIds::SUCCESS && Reads[id].Shard->SuccessBatches > 0) {
            // read from follower is interrupted with error after several successful responses.
            // in this case read is not safe because we can return inconsistent data.
            return replyError("Failed to read from follower", NYql::NDqProto::StatusIds::UNAVAILABLE);
        }

        switch (record.GetStatus().GetCode()) {
            case Ydb::StatusIds::SUCCESS: {
                Reads[id].Shard->SuccessBatches++;
                break;
            }
            case Ydb::StatusIds::OVERLOADED: {
                const std::optional<TDuration> throttleDelay = record.HasThrottleDelayMs()
                    ? std::make_optional(TDuration::MilliSeconds(record.GetThrottleDelayMs()))
                    : std::nullopt;
                if (!throttleDelay && (CheckTotalRetriesExceeded() || CheckShardRetriesExceeded(id))) {
                    return replyError(
                        TStringBuilder() << "Table '" << Settings->GetTable().GetTablePath() << "' retry limit exceeded.",
                        NYql::NDqProto::StatusIds::OVERLOADED);
                }
                return RetryRead(id, false, throttleDelay);
            }
            case Ydb::StatusIds::INTERNAL_ERROR: {
                if (CheckTotalRetriesExceeded() || CheckShardRetriesExceeded(id)) {
                    return replyError(
                        TStringBuilder() << "Table '" << Settings->GetTable().GetTablePath() << "' retry limit exceeded.",
                        NYql::NDqProto::StatusIds::INTERNAL_ERROR);
                }
                return RetryRead(id);
            }
            case Ydb::StatusIds::NOT_FOUND: {
                if (CheckTotalRetriesExceeded() || CheckShardRetriesExceeded(id)) {
                    return replyError(
                        TStringBuilder() << "Table '" << Settings->GetTable().GetTablePath() << "' retry limit exceeded.",
                        NYql::NDqProto::StatusIds::UNAVAILABLE);
                }
                auto shard = Reads[id].Shard;
                ShardReadTrace.Retry(ReadActorSpan, shard->TabletId, id);
                ResetRead(id);
                return ResolveShard(shard);
            }
            case Ydb::StatusIds::SCHEME_ERROR: {
                // Let the session invalidate cached query plans before retrying a schema change.
                return replyError("Read schema error", NYql::NDqProto::StatusIds::SCHEME_ERROR);
            }
            case Ydb::StatusIds::PRECONDITION_FAILED:
                if (Settings->GetReadHints() & NKikimrTxDataShard::TEvRead::HINT_READ_BACKUP_COPY) {
                    return replyError("Backup table read failed", NYql::NDqProto::StatusIds::PRECONDITION_FAILED);
                }
                [[fallthrough]];
            default: {
                return replyError("Read request aborted", NYql::NDqProto::StatusIds::ABORTED);
            }
        }

        auto& snapshot = GetReadSnapshot(*Reads[id].Shard);
        if (!snapshot.IsValid() && record.HasSnapshot()) {
            snapshot = IKqpGateway::TKqpSnapshot(record.GetSnapshot().GetStep(), record.GetSnapshot().GetTxId());
        }

        LockInfo.Add(record);

        if (UseFollowers) {
            YQL_ENSURE(LockInfo.Locks.empty());
        }

        YDB_LOG_DEBUG("Collected transaction locks from read result",
            {"logPrefix", this->LogPrefix},
            {"locksCount", LockInfo.Locks.size()});
        Reads[id].SerializedContinuationToken = record.GetContinuationToken();

        ui64 seqNo = record.GetSeqNo();
        Reads[id].RegisterMessage(msg);

        if (Settings->GetIsBatch() && msg.GetRowsCount() > 0 && BatchOperationMaxRow.GetCells().empty()) {
            auto cells = msg.GetCells(msg.GetRowsCount() - 1);
            BatchOperationMaxRow = TSerializedCellVec{cells};
        }

        ReceivedRowCount += msg.GetRowsCount();

        YDB_LOG_DEBUG("Queued new read result batch",
            {"logPrefix", this->LogPrefix},
            {"readId", id},
            {"seqNo", seqNo},
            {"finished", record.GetFinished()});
        YDB_LOG_TRACE("Read result pushed with continuation token",
            {"logPrefix", this->LogPrefix},
            {"readId", id},
            {"cells", DebugPrintCells(&msg)},
            {"continuationToken", DebugPrintContinuationToken(record.GetContinuationToken())});

        Results.push({Reads[id].Shard->TabletId, THolder<TEventHandle<TEvDataShard::TEvReadResult>>(ev.Release()), id, seqNo});
        NotifyCA();
    }

    bool RetryHnswReadOnLeader(ui64 id) {
        auto* shard = Reads[id].Shard;
        if (!UseSharedHnswFollowerSnapshot || shard->ReadFromLeader || shard->SuccessBatches) {
            return false;
        }
        ShardReadTrace.Retry(ReadActorSpan, shard->TabletId, id);
        ResetRead(id);
        shard->ReadFromLeader = true;
        UsedLeaderFallback = true;
        Counters->ReadActorRetries->Inc();
        StartRead(shard);
        return true;
    }

    void HandleError(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
        auto& msg = *ev->Get();

        const bool leaderFallback = ev->Cookie != 0;
        auto& pipes = leaderFallback ? EstablishedLeaderPipes : HasEstablishedPipe;
        pipes.erase(msg.TabletId);
        TVector<ui32> reads;
        reads = ReadIdByTabletId[msg.TabletId];
        YDB_LOG_WARN("Received TEvDeliveryProblem from pipe cache",
            {"logPrefix", this->LogPrefix},
            {"tabletId", msg.TabletId},
            {"notDelivered", msg.NotDelivered});
        for (auto read : reads) {
            if (Reads[read] && !Reads[read].Finished && Reads[read].Shard->ReadFromLeader == leaderFallback) {
                Counters->IteratorDeliveryProblems->Inc();
                if (!RetryHnswReadOnLeader(read)) {
                    RetryRead(read);
                }
            }
        }
    }

    size_t RunningReads() const {
        return Reads.size() - ResetReads;
    }

    void ResetRead(size_t id) {
        ShardReadTrace.Stop(id);
        if (Reads[id]) {
            Counters->SentIteratorCancels->Inc();
            auto* state = Reads[id].Shard;
            auto cancel = MakeHolder<TEvDataShard::TEvReadCancel>();
            cancel->Record.SetReadId(id);
            Send(GetReadPipeCache(*state), new TEvPipeCache::TEvForward(cancel.Release(), state->TabletId, false));

            Reads[id].Reset();
            ResetReads++;
        }
    }

    ui64 GetInputIndex() const override {
        return InputIndex;
    }

    const NYql::NDq::TDqAsyncStats& GetIngressStats() const override {
        return IngressStats;
    }

    NMiniKQL::TBytesStatistics GetRowSize(const NUdf::TUnboxedValue* row) {
        NMiniKQL::TBytesStatistics rowStats{0, 0};
        size_t columnIndex = 0;
        for (const auto& column : ResultColumns) {
            if (column.IsSystem) {
                rowStats.AllocatedBytes += sizeof(NUdf::TUnboxedValue);
            } else {
                rowStats.AddStatistics(NMiniKQL::GetUnboxedValueSize(row[columnIndex], column.TypeInfo));
                columnIndex += 1;
            }
        }
        if (ResultColumns.empty()) {
            rowStats.AddStatistics({sizeof(ui64), sizeof(ui64)});
        }
        const auto& top = Settings->GetVectorTopK();
        if (top.GetReturnScores() || top.GetReturnCosineSimilarity()) {
            rowStats.AddStatistics({sizeof(NUdf::TUnboxedValue), sizeof(float)});
        }
        if (top.GetReturnCosineSimilarity()) {
            rowStats.AddStatistics({sizeof(NUdf::TUnboxedValue), sizeof(double)});
        }
        return rowStats;
    }

    TGuard<NKikimr::NMiniKQL::TScopedAlloc> BindAllocator() {
        return TypeEnv.BindAllocator();
    }

    NMiniKQL::TBytesStatistics PackArrow(TResult& handle, i64& freeSpace) {
        auto& [shardId, result, batch, _, packed, readId, seqNo] = handle;
        NMiniKQL::TBytesStatistics stats;
        bool hasResultColumns = false;
        if (result->Get()->GetRowsCount() == 0) {
            return {};
        }
        YQL_ENSURE(packed == 0);
        if (Settings->ColumnsSize() == 0) {
            batch->resize(result->Get()->GetRowsCount(), HolderFactory.GetEmptyContainerLazy());
        } else {
            TVector<NUdf::TUnboxedValue*> editAccessors(result->Get()->GetRowsCount());
            batch->reserve(result->Get()->GetRowsCount());

            for (ui64 rowIndex = 0; rowIndex < result->Get()->GetRowsCount(); ++rowIndex) {
                batch->emplace_back(HolderFactory.CreateDirectArrayHolder(
                    Settings->columns_size(),
                    editAccessors[rowIndex])
                );
            }

            size_t columnIndex = 0;
            for (size_t resultColumnIndex = 0; resultColumnIndex < ResultColumns.size(); ++resultColumnIndex) {
                const auto& column = ResultColumns[resultColumnIndex];
                if (column.IsSystem) {
                    for (ui64 rowIndex = 0; rowIndex < result->Get()->GetRowsCount(); ++rowIndex) {
                        NMiniKQL::FillSystemColumn(editAccessors[rowIndex][resultColumnIndex], shardId, column.Tag, column.TypeInfo);
                        stats.AllocatedBytes += sizeof(NUdf::TUnboxedValue);
                    }
                } else {
                    hasResultColumns = true;
                    stats.AddStatistics(
                        // TODO: what block tracking mode to use here?
                        NMiniKQL::WriteColumnValuesFromArrow(editAccessors, NMiniKQL::TBatchDataAccessor(result->Get()->GetArrowBatch(), NKikimrConfig::TTableServiceConfig::BLOCK_TRACKING_NONE), columnIndex, resultColumnIndex, column.TypeInfo)
                    );
                    if (column.NotNull) {
                        std::shared_ptr<arrow::Array> columnSharedPtr = result->Get()->GetArrowBatch()->column(columnIndex);
                        bool gotNullValue = false;
                        for (ui64 rowIndex = 0; rowIndex < result->Get()->GetRowsCount(); ++rowIndex) {
                            if (columnSharedPtr->IsNull(rowIndex)) {
                                gotNullValue = true;
                                break;
                            }
                        }
                        if (gotNullValue) {
                            ReportNullValue(result, columnIndex);
                            return stats;
                        }
                    }
                    columnIndex += 1;
                }
            }
        }

        if (!hasResultColumns) {
            auto rowsCnt = result->Get()->GetRowsCount();
            stats.AddStatistics({sizeof(ui64) * rowsCnt, sizeof(ui64) * rowsCnt});
        }
        freeSpace -= static_cast<i64>(stats.AllocatedBytes);
        packed = result->Get()->GetRowsCount();
        return stats;
    }

    TString DebugPrintCells(const TEvDataShard::TEvReadResult* result) {
        if (result->Record.GetResultFormat() == NKikimrDataEvents::FORMAT_ARROW) {
            return "{ARROW}";
        }
        TStringBuilder builder;
        TVector<NScheme::TTypeInfo> types;
        for (auto& column : Settings->GetColumns()) {
            if (!IsSystemColumn(column.GetId())) {
                types.push_back(MakeTypeInfo(column));
            }
        }

        for (size_t rowIndex = 0; rowIndex < result->GetRowsCount(); ++rowIndex) {
            const auto& row = result->GetCells(rowIndex);
            builder << "|" << DebugPrintPoint(types, row, *AppData()->TypeRegistry);
        }
        return builder;
    }

    NMiniKQL::TBytesStatistics PackCells(TResult& handle, i64& freeSpace) {
        auto& [shardId, result, batch, processedRows, packed, readId, seqNo] = handle;
        NMiniKQL::TBytesStatistics stats;
        const auto& top = Settings->GetVectorTopK();
        const auto& record = result->Get()->Record;
        const bool returnCosineSimilarity = top.GetReturnCosineSimilarity();
        const bool returnScores = top.GetReturnScores() || returnCosineSimilarity;
        const bool hasScores = returnScores && record.VectorScoresSize() != 0;
        const size_t scorePosition = Settings->ColumnsSize();
        const size_t rowColumns = scorePosition + returnScores + returnCosineSimilarity;
        if (hasScores) {
            YQL_ENSURE(record.VectorScoresSize() == result->Get()->GetRowsCount(), "Invalid vector score count");
            YQL_ENSURE(!returnCosineSimilarity || record.VectorCosineSimilaritiesSize() == record.VectorScoresSize(),
                "Invalid cosine similarity count");
        }
        ui64 scoreRows = 0;
        ui64 scoreVectorBytes = 0;
        ui64 omittedScoreRows = 0;
        Y_DEFER {
            if (scoreRows) {
                Counters->VectorScoreRows->Add(scoreRows);
                Counters->VectorScoreEmbeddingPayloadBytes->Add(scoreVectorBytes);
                Counters->VectorScoreOmittedRows->Add(omittedScoreRows);
            }
        };
        batch->reserve(batch->size());
        YDB_LOG_DEBUG("Entering PackCells for read result",
            {"logPrefix", this->LogPrefix},
            {"shardId", shardId},
            {"processedRows", processedRows},
            {"packedRows", packed},
            {"freeSpace", freeSpace});

        for (size_t rowIndex = packed; rowIndex < result->Get()->GetRowsCount(); ++rowIndex) {
            const auto& row = result->Get()->GetCells(rowIndex);
            NUdf::TUnboxedValue* rowItems = nullptr;
            batch->emplace_back(HolderFactory.CreateDirectArrayHolder(rowColumns, rowItems));

            i64 rowSize = 0;
            size_t columnIndex = 0;
            for (const auto& column : ResultColumns) {
                if (!column.IsSystem) {
                    rowSize += row[columnIndex].Size();
                    columnIndex += 1;
                }
            }
            // min row size according to datashard
            rowSize = std::max(rowSize, (i64)8);

            columnIndex = 0;
            for (size_t resultColumnIndex = 0; resultColumnIndex < ResultColumns.size(); ++resultColumnIndex) {
                const auto& column = ResultColumns[resultColumnIndex];
                if (column.IsSystem) {
                    NMiniKQL::FillSystemColumn(rowItems[resultColumnIndex], shardId, column.Tag, column.TypeInfo);
                } else {
                    const bool scoreVector = returnScores && resultColumnIndex == top.GetColumn();
                    const bool omittedVector = scoreVector && top.GetOmitVectorPayload() && hasScores;
                    if (scoreVector) {
                        scoreVectorBytes += row[columnIndex].Size();
                        omittedScoreRows += omittedVector && row[columnIndex].IsNull();
                    }
                    if (column.NotNull && row[columnIndex].IsNull() && !omittedVector) {
                        ReportNullValue(result, columnIndex);
                        return stats;
                    }
                    rowItems[resultColumnIndex] = NMiniKQL::GetCellValue(row[columnIndex], column.TypeInfo);
                    columnIndex += 1;
                }
            }

            if (returnScores) {
                ++scoreRows;
                const auto& embedding = rowItems[top.GetColumn()];
                double distance;
                if (hasScores) {
                    distance = record.GetVectorScores(rowIndex);
                } else {
                    if (!VectorScoreClusters) {
                        TString error;
                        auto distanceSettings = NKMeans::MakeDistanceSettings(top.GetSettings());
                        VectorScoreClusters = distanceSettings.vector_dimension()
                            ? NKMeans::CreateClusters(distanceSettings, 0, error)
                            : NKMeans::CreateClustersAutoDetect(std::move(distanceSettings), top.GetTargetVector(), 0, error);
                        YQL_ENSURE(VectorScoreClusters, "Invalid vector score settings: " << error);
                    }
                    distance = embedding
                        ? VectorScoreClusters->CalcDistance(embedding.AsStringRef(), top.GetTargetVector())
                        : std::numeric_limits<double>::infinity();
                }
                rowSize += sizeof(double);
                if (returnCosineSimilarity) {
                    float similarity = -std::numeric_limits<float>::infinity();
                    if (hasScores) {
                        similarity = record.GetVectorCosineSimilarities(rowIndex);
                    } else if (embedding) {
                        similarity = NKMeans::CalcCosineSimilarity(embedding.AsStringRef(), top.GetTargetVector());
                    }
                    rowItems[scorePosition] = NUdf::TUnboxedValuePod(similarity);
                    rowItems[scorePosition + 1] = NUdf::TUnboxedValuePod(distance);
                    rowSize += sizeof(float);
                } else {
                    const bool innerProduct = top.GetSettings().metric() == Ydb::Table::VectorIndexSettings::SIMILARITY_INNER_PRODUCT;
                    rowItems[scorePosition] = NUdf::TUnboxedValuePod(static_cast<float>(innerProduct ? -distance : distance));
                }
            }
            stats.DataBytes += rowSize;
            stats.AllocatedBytes += GetRowSize(rowItems).AllocatedBytes;
            freeSpace -= rowSize;
            packed = rowIndex + 1;

            if (freeSpace <= 0) {
                if (packed < result->Get()->GetRowsCount()) {
                    // The buffered rows need another poll even if the shard has finished.
                    NotifyCA();
                }
                break;
            }
        }

        YDB_LOG_DEBUG("Exiting PackCells for read result",
            {"logPrefix", this->LogPrefix},
            {"shardId", shardId},
            {"processedRows", processedRows},
            {"packedRows", packed},
            {"freeSpace", freeSpace});
        return stats;
    }

    bool LimitReached() const {
        return Settings->GetItemsLimit() && ProcessedRowCount >= Settings->GetItemsLimit();
    }

    i64 GetAsyncInputData(
        NKikimr::NMiniKQL::TUnboxedValueBatch& resultBatch,
        TMaybe<TInstant>&,
        bool& finished,
        i64 freeSpace) override
    {
        if (!ScanStarted) {
            BufSize = freeSpace;
            StartTableScan();
            return 0;
        }

        YQL_ENSURE(!resultBatch.IsWide(), "Wide stream is not supported");

        YDB_LOG_DEBUG("Entering GetAsyncInputData",
            {"logPrefix", this->LogPrefix},
            {"resultsCount", Results.size()},
            {"freeSpace", freeSpace});

        ui64 bytes = 0;
        while (!Results.empty()) {
            auto& result = Results.front();

            auto& batch = result.Batch;
            auto& msg = *result.ReadResult->Get();
            if (!batch.Defined()) {
                batch.ConstructInPlace();
            }

            switch (msg.Record.GetResultFormat()) {
                case NKikimrDataEvents::FORMAT_ARROW:
                    BytesStats.AddStatistics(PackArrow(result, freeSpace));
                    break;
                case NKikimrDataEvents::FORMAT_UNSPECIFIED:
                case NKikimrDataEvents::FORMAT_CELLVEC:
                    BytesStats.AddStatistics(PackCells(result, freeSpace));
            }

            auto id = result.ReadResult->Get()->Record.GetReadId();
            // For VectorTopK pushdown, accumulate actual scanned rows from datashard stats
            if (result.ProcessedRows == 0 && Settings->HasVectorTopK() && msg.Record.HasStats()) {
                ScannedRowCount += msg.Record.GetStats().GetRows();
                ScannedBytesCount += msg.Record.GetStats().GetBytes();
            }

            for (; result.ProcessedRows < result.PackedRows; ++result.ProcessedRows) {
                NMiniKQL::TBytesStatistics rowSize = GetRowSize((*batch)[result.ProcessedRows].GetElements());
                resultBatch.push_back(std::move((*batch)[result.ProcessedRows]));
                ProcessedRowCount += 1;
                bytes += rowSize.AllocatedBytes;
                if (ProcessedRowCount == Settings->GetItemsLimit()) {
                    finished = true;
                    YDB_LOG_DEBUG("Returned async data because limit reached",
                        {"logPrefix", this->LogPrefix});
                    return bytes;
                }
            }
            YDB_LOG_DEBUG("Returned rows from result batch",
                {"logPrefix", this->LogPrefix},
                {"resultBatchRowCount", resultBatch.RowCount()},
                {"processedRowCount", ProcessedRowCount});

            size_t rowCount = result.ReadResult.Get()->Get()->GetRowsCount();
            if (rowCount == result.ProcessedRows) {
                auto& record = msg.Record;
                if (!Reads[id].Finished && (!Settings->HasSampling() || !Reads[id].SamplingCheckpoint)) {
                    TMaybe<ui64> limit;
                    if (Settings->GetItemsLimit()) {
                        limit = Settings->GetItemsLimit() - Min(Settings->GetItemsLimit(), ReceivedRowCount);
                    }

                    if (!limit || *limit > 0) {
                        auto request = GetDefaultReadAckSettings();
                        request->Record.SetReadId(record.GetReadId());
                        request->Record.SetSeqNo(record.GetSeqNo());
                        request->Record.SetMaxBytes(Min<ui64>(request->Record.GetMaxBytes(), BufSize));
                        if (limit) {
                            request->Record.SetMaxRows(*limit);
                        }
                        Counters->SentIteratorAcks->Inc();
                        YDB_LOG_DEBUG("Sending TEvReadAck to data shard",
                            {"logPrefix", this->LogPrefix},
                            {"readId", id},
                            {"limit", limit},
                            {"seqNo", record.GetSeqNo()});
                        const auto& shard = *Reads[id].Shard;
                        Send(GetReadPipeCache(shard), new TEvPipeCache::TEvForward(
                            request.Release(), shard.TabletId, GetReadPipeOptions(shard)),
                            IEventHandle::FlagTrackDelivery);

                        if (auto delay = ShardTimeout()) {
                            TlsActivationContext->Schedule(*delay, IEventHandle::Create(SelfId(), SelfId(), NActors::NewEvent<TEvRetryShard>(id, Reads[id].LastSeqNo)));
                        }
                    } else {
                        Reads[id].Finished = true;
                    }
                }

                if (Reads[id].IsLastMessage(msg)) {
                    ResetRead(id);
                }

                Results.pop();
                YDB_LOG_DEBUG("Dropped processed read result batch",
                    {"logPrefix", this->LogPrefix},
                    {"readId", id});

                if (LimitReached()) {
                    finished = true;
                    break;
                }

                StartShards();
            } else {
                break;
            }
        }

        if (ScanStarted && RunningReads() == 0 && PendingShards.Empty() && ResolveShards.empty()) {
            finished = true;
        }

        YDB_LOG_DEBUG("Returning async input data to compute actor",
            {"logPrefix", this->LogPrefix},
            {"processedRowCount", ProcessedRowCount},
            {"freeSpace", freeSpace},
            {"receivedRowCount", ReceivedRowCount},
            {"runningReads", RunningReads()},
            {"pendingShardsCount", PendingShards.Size()},
            {"finished", finished},
            {"hasItemsLimit", (Settings->GetItemsLimit() != 0)},
            {"limitReached", LimitReached()});

        return bytes;
    }

    void FillExtraStats(NDqProto::TDqTaskStats* stats, bool last, const NYql::NDq::TDqMeteringStats* mstats) override {
        AddReadTraceStats(ReadActorSpan, *stats, TotalRetries);
        if (last) {
            NDqProto::TDqTableStats* tableStats = nullptr;
            for (size_t i = 0; i < stats->TablesSize(); ++i) {
                auto* table = stats->MutableTables(i);
                if (table->GetTablePath() == Settings->GetTable().GetTablePath()) {
                    tableStats = table;
                }
            }
            if (!tableStats) {
                tableStats = stats->AddTables();
                tableStats->SetTablePath(Settings->GetTable().GetTablePath());

            }

            //FIXME: use real rows count
            auto consumedRows = mstats ? mstats->Inputs[InputIndex]->RowsConsumed : ReceivedRowCount;
            auto consumedBytes = mstats ? mstats->Inputs[InputIndex]->BytesConsumed : BytesStats.DataBytes;

            // For VectorTopK pushdown, use actual scanned rows from datashard stats
            if (Settings->HasVectorTopK()) {
                consumedRows = ScannedRowCount;
                consumedBytes = ScannedBytesCount;
            }

            tableStats->SetReadRows(tableStats->GetReadRows() + consumedRows);
            tableStats->SetReadBytes(tableStats->GetReadBytes() + consumedBytes);
            tableStats->SetAffectedPartitions(tableStats->GetAffectedPartitions() + InFlightShards.Size());

            //FIXME: use evread statistics after KIKIMR-16924
            //tableStats->SetReadRows(tableStats->GetReadRows() + ReceivedRowCount);
            //tableStats->SetReadBytes(tableStats->GetReadBytes() + BytesStats.DataBytes);
            //tableStats->SetAffectedPartitions(tableStats->GetAffectedPartitions() + InFlightShards.Size());

            LockInfo.FillExtraStats(stats);
        }
    }


    void SaveState(const NYql::NDqProto::TCheckpoint&, NYql::NDq::TSourceState&) override {}
    void CommitState(const NYql::NDqProto::TCheckpoint&) override {}
    void LoadState(const NYql::NDq::TSourceState&) override {}

    void PassAway() override {
        ShardReadTrace.Finish(ReadActorSpan);
        Counters->ReadActorsCount->Dec();
        {
            auto guard = BindAllocator();
            Results.clear();
            for (size_t i = 0; i < Reads.size(); ++i) {
                ResetRead(i);
            }
            Send(PipeCacheId, NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
            if (UsedLeaderFallback) {
                Send(MainPipeCacheId, NActors::NewEvent<TEvPipeCache::TEvUnlink>(0));
            }
        }
        if (ReadActorSpan) {
            AddReadTraceAttributes(ReadActorSpan, Settings->GetTable().GetTablePath(), ReceivedRowCount, TotalRetries);
            ReadActorSpan.End();
        }
        TBase::PassAway();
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

        ShardReadTrace.Finish(ReadActorSpan);
        if (ReadActorSpan) {
            AddReadTraceAttributes(ReadActorSpan, Settings->GetTable().GetTablePath(), ReceivedRowCount, TotalRetries);
            ReadActorSpan.EndError(issues.ToOneLineString());
        }

        Send(ComputeActorId, NActors::NewEvent<TEvAsyncInputError>(InputIndex, std::move(issues), statusCode));
    }

    TMaybe<google::protobuf::Any> ExtraData() override {
        google::protobuf::Any result;
        auto resultInfo = LockInfo.GetExtraData();
        if (Settings->GetIsBatch() && !BatchOperationMaxRow.GetCells().empty()) {
            std::vector<TCell> keyRow;
            auto cells = BatchOperationMaxRow.GetCells();

            for (const auto& meta : BatchOperationReadColumns) {
                keyRow.push_back(cells[meta.ReadIndex]);
                resultInfo.AddBatchOperationKeyIds(meta.ColumnId);
            }

            if (!keyRow.empty()) {
                YQL_ENSURE(keyRow.size() == KeyColumnTypes.size());
                resultInfo.SetBatchOperationMaxKey(TSerializedCellVec::Serialize(keyRow));
            }
        }

        result.PackFrom(resultInfo);
        return result;
    }

private:
    NScheme::TTypeInfo MakeTypeInfo(const NKikimrTxDataShard::TKqpTransaction_TColumnMeta& info) {
        NScheme::TTypeId typeId = info.GetType();
        return NScheme::TypeInfoFromProto(typeId, info.GetTypeInfo());
    }

    void InitResultColumns() {
        ResultColumns.reserve(Settings->ColumnsSize());
        for (size_t resultColumnIndex = 0; resultColumnIndex < Settings->ColumnsSize(); ++resultColumnIndex) {
            const auto& srcColumn = Settings->GetColumns(resultColumnIndex);
            TResultColumn column;
            column.Tag = srcColumn.GetId();
            column.TypeInfo = MakeTypeInfo(srcColumn);
            column.IsSystem = IsSystemColumn(column.Tag);
            column.NotNull = srcColumn.GetNotNull();
            ResultColumns.push_back(column);
        }
    }

private:
    struct TResultColumn {
        bool IsSystem = false;
        ui32 Tag = 0;
        NScheme::TTypeInfo TypeInfo;
        bool NotNull;
    };

    const NKikimrTxDataShard::TKqpReadRangesSourceSettings* Settings;
    TIntrusivePtr<NActors::TProtoArenaHolder> Arena;
    // Pre-parsed point lookups passed in-process (see CreateKqpReadActor); moved
    // into the initial shard state by StartTableScan, empty afterwards.
    TVector<TSerializedCellVec> DirectKeyPoints;
    const bool ExpandToFullShards;

    TVector<TResultColumn> ResultColumns;
    TVector<NScheme::TTypeInfo> KeyColumnTypes;

    NMiniKQL::TBytesStatistics BytesStats;
    ui64 ReceivedRowCount = 0;
    std::unique_ptr<NKMeans::IClusters> VectorScoreClusters;
    ui64 ScannedRowCount = 0;  // Actual rows scanned (for VectorTopK, may differ from ReceivedRowCount)
    ui64 ScannedBytesCount = 0;
    ui64 ProcessedRowCount = 0;
    ui64 ResetReads = 0;
    ui64 ReadId = 0;
    TVector<TReadState> Reads;
    THashMap<ui64, TVector<ui32>> ReadIdByTabletId;

    THashMap<ui64, TShardState*> ResolveShards;
    ui64 ResolveShardId = 0;

    TShardQueue InFlightShards;
    TShardQueue PendingShards;

    TQueue<TResult> Results;

    TReadLockInfo LockInfo;

    IKqpGateway::TKqpSnapshot Snapshot;
    TSnapshotHandle SnapshotHandle;
    bool WaitingForSnapshot = false;
    TString SnapshotDatabase;

    ui32 MaxInFlight = 1024;
    TString LogPrefix;
    TTableId TableId;

    bool ScanStarted = false;
    size_t BufSize = 0;

    const TActorId ComputeActorId;
    const ui64 InputIndex;
    NYql::NDq::TDqAsyncStats IngressStats;
    const NMiniKQL::TTypeEnvironment& TypeEnv;
    const NMiniKQL::THolderFactory& HolderFactory;
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> Alloc;

    TIntrusivePtr<TKqpCounters> Counters;
    bool UseFollowers;
    bool UsePerShardFollowerSnapshots = false;
    bool UseSharedHnswFollowerSnapshot = false;
    bool UsedLeaderFallback = false;
    NActors::TActorId PipeCacheId;

    size_t TotalRetries = 0;

    bool FirstShardStarted = false;

    TShardReadTrace ShardReadTrace;
    NWilson::TSpan ReadActorSpan;
    NWilson::TSpan ReadActorStateSpan;

    THashSet<ui64> HasEstablishedPipe;
    THashSet<ui64> EstablishedLeaderPipes;

    struct TBatchOperationColumnMeta {
        size_t ReadIndex;
        ui32 ColumnId;
    };

    // For BATCH operations only
    TVector<TBatchOperationColumnMeta> BatchOperationReadColumns;
    TSerializedCellVec BatchOperationMaxRow;
};

std::pair<NYql::NDq::IDqComputeActorAsyncInput*, IActor*> CreateKqpReadActor(const NKikimrTxDataShard::TKqpReadRangesSourceSettings* settings,
    TIntrusivePtr<NActors::TProtoArenaHolder> arena, // Arena for settings
    const NActors::TActorId& computeActorId,
    ui64 inputIndex,
    NYql::NDq::TCollectStatsLevel statsLevel,
    NYql::NDq::TTxId txId,
    ui64 taskId,
    const NKikimr::NMiniKQL::TTypeEnvironment& typeEnv,
    const NKikimr::NMiniKQL::THolderFactory& holderFactory,
    std::shared_ptr<NKikimr::NMiniKQL::TScopedAlloc> alloc,
    const NWilson::TTraceId& traceId,
    TIntrusivePtr<TKqpCounters> counters,
    TVector<TSerializedCellVec> keyPoints, bool expandToFullShards) {
    auto* actor = new TKqpReadActor(settings, arena, computeActorId, inputIndex, statsLevel, txId, taskId, typeEnv, holderFactory, alloc, traceId, counters, std::move(keyPoints), expandToFullShards);
    return std::make_pair<NYql::NDq::IDqComputeActorAsyncInput*, IActor*>(actor, actor);
}

void RegisterKqpReadActor(NYql::NDq::TDqAsyncIoFactory& factory, TIntrusivePtr<TKqpCounters> counters) {
    factory.RegisterSource<NKikimrTxDataShard::TKqpReadRangesSourceSettings>(
        TString(NYql::KqpReadRangesSourceName),
        [counters] (const NKikimrTxDataShard::TKqpReadRangesSourceSettings* settings, NYql::NDq::TDqAsyncIoFactory::TSourceArguments&& args) {
            return CreateKqpReadActor(settings, args.Arena, args.ComputeActorId, args.InputIndex, args.StatsLevel,
        args.TxId, args.TaskId, args.TypeEnv, args.HolderFactory, args.Alloc, args.TraceId, counters);
        });
}

void InterceptReadActorPipeCache(NActors::TActorId id) {
    ::MainPipeCacheId = id;
}

} // namespace NKqp
} // namespace NKikimr
