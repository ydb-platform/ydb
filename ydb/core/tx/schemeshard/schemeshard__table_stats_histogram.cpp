#include "schemeshard_impl.h"
#include "index/index_build_info.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/table_stats.pb.h>
#include <ydb/core/tablet_flat/flat_stat_table.h>
#include <ydb/core/split/split.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr {
namespace NSchemeShard {

TSerializedCellVec ChooseSplitKeyByHistogram(const NKikimrTableStats::THistogram& histogram, const TConstArrayRef<NScheme::TTypeInfo> &keyColumnTypes, ui64 totalSize) {
    const auto &buckets = histogram.GetBuckets();

    NTable::THistogram hist;
    hist.reserve(buckets.size());
    for (const auto& bucket : buckets) {
        hist.emplace_back(bucket.GetKey(), bucket.GetValue());
    }

    return NSplitMerge::SelectShortestMedianKeyPrefix(hist, totalSize, keyColumnTypes);
}

TSerializedCellVec ChooseSplitKeyByKeySample(const NKikimrTableStats::THistogram& keySample, const TConstArrayRef<NScheme::TTypeInfo>& keyColumnTypes, bool sortHistogram) {
    const auto &buckets = keySample.GetBuckets();

    TVector<std::pair<TSerializedCellVec, ui64>> hist;
    hist.reserve(buckets.size());
    for (const auto& bucket : buckets) {
        hist.emplace_back(TSerializedCellVec(bucket.GetKey()), bucket.GetValue());
    }
    if (sortHistogram) {
        NSplitMerge::MakeKeyAccessHistogram(hist, keyColumnTypes);
    }
    NSplitMerge::ConvertToCumulativeHistogram(hist);

    return NSplitMerge::SelectShortestMedianKeyPrefix(hist, keyColumnTypes);
}

// Version 0: KeyAccessSample (if present) contains unsorted, repeated keys with unit (in practice) weights.
// SplitByLoadSuggestedKey is never present.
// Then: Schemeshard must sort, accumulate and build cumulative histogram from KeyAccessSample
// and select split boundary/key prefix from it.
//
// Version 1: KeyAccessSample (if present) contains already sorted and deduplicated array with accumulated weights (but not turned into cumulative).
// SplitByLoadSuggestedKey is never present.
// Then: Schemeshard must build cumulative histogram directly from KeyAccessSample
// and select split boundary/key prefix from it.
//
// Version 2: KeyAccessSample is irrelevant. SplitByLoadSuggestedKey (if present) contains split boundary/key prefix already selected by a datashard.
// Then: Schemeshard must directly use suggested split boundary.
//
// Version 3: KeyAccessSample is never present. SplitByLoadSuggestedKey (if present) contains split boundary/key prefix already selected by a datashard.
// Then: Schemeshard must directly use suggested split boundary.
//
// Version 4+: Unknown version. Can't suggest that stats contain anything useful.
//
TSerializedCellVec GetSplitBoundaryByLoad(const NKikimrTableStats::TTableStats& inputStats, const TConstArrayRef<NScheme::TTypeInfo> &keyColumnTypes) {
    const ui32 protocolVersion = inputStats.GetSplitProtocolVersion();

    switch (protocolVersion) {
        case 0:
        case 1:
            if (inputStats.HasKeyAccessSample()) {
                const bool sortHistogram = (protocolVersion == 0);
                return ChooseSplitKeyByKeySample(inputStats.GetKeyAccessSample(), keyColumnTypes, sortHistogram);
            }
            break;
        case 2:
        case 3:
            if (inputStats.HasSplitByLoadSuggestedKey()) {
                return TSerializedCellVec(inputStats.GetSplitByLoadSuggestedKey());
            }
            break;
        default:
            // unknown version: can't use anything from the stats
            break;
    }

    return {};
}
bool HasDataForSplitByLoad(const NKikimrTableStats::TTableStats& inputStats) {
    const ui32 protocolVersion = inputStats.GetSplitProtocolVersion();
    switch (protocolVersion) {
        case 0:
        case 1:
            return inputStats.HasKeyAccessSample();
        case 2:
        case 3:
            return inputStats.HasSplitByLoadSuggestedKey();
        default:
            return false;
    }
}

// Version 0 and 1: DataSizeHistogram may be present, SplitBySizeSuggestedKey is never present.
// Then: Schemeshard must select split boundary/key prefix from DataSizeHistogram.
//
// Version 2: DataSizeHistogram is irrelevant, SplitBySizeSuggestedKey (if present) contains split boundary/key prefix already selected by a datashard.
// Then: Schemeshard must directly use suggested split boundary.
//
// Version 3: DataSizeHistogram is never present, SplitBySizeSuggestedKey (if present) contains split boundary/key prefix already selected by a datashard.
// Then: Schemeshard must directly use suggested split boundary.
//
// Version 4+: Unknown version. Can't suggest that stats contain anything useful.
//
TSerializedCellVec GetSplitBoundaryBySize(const NKikimrTableStats::TTableStats& inputStats, const TConstArrayRef<NScheme::TTypeInfo> &keyColumnTypes) {
    const ui32 protocolVersion = inputStats.GetSplitProtocolVersion();

    switch (protocolVersion) {
        case 0:
        case 1:
            if (inputStats.HasDataSizeHistogram()) {
                //NOTE: Selecting multiple split boundaries is unsafe — no guarantee that
                // resulting parts will have meaningful sizes (SST split may be unpredictable).
                return ChooseSplitKeyByHistogram(inputStats.GetDataSizeHistogram(), keyColumnTypes, inputStats.GetDataSize());
            }
            break;
        case 2:
        case 3:
            if (inputStats.HasSplitBySizeSuggestedKey()) {
                return TSerializedCellVec(inputStats.GetSplitBySizeSuggestedKey());
            }
            break;
        default:
            // unknown version: can't use anything from the stats
            break;
    }

    return {};
}
bool HasDataForSplitBySize(const NKikimrTableStats::TTableStats& inputStats) {
    const ui32 protocolVersion = inputStats.GetSplitProtocolVersion();
    switch (protocolVersion) {
        case 0:
        case 1:
            return inputStats.HasDataSizeHistogram();
        case 2:
        case 3:
            return inputStats.HasSplitBySizeSuggestedKey();
        default:
            return false;
    }
}

enum struct ESplitReason {
    NO_SPLIT = 0,
    SPLIT_BY_SIZE,
    SPLIT_BY_LOAD
};

const char* ToString(ESplitReason splitReason) {
    switch (splitReason) {
    case ESplitReason::NO_SPLIT:
        return "No split";
    case ESplitReason::SPLIT_BY_SIZE:
        return "Split by size";
    case ESplitReason::SPLIT_BY_LOAD:
        return "Split by load";
    default:
        Y_DEBUG_ABORT_UNLESS(!"Unexpected enum value");
        return "Unexpected enum value";
    }
}

class TTxPartitionHistogram: public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TEvDataShard::TEvGetTableStatsResult::TPtr Ev;
    const TIndexBuildId HnswBuildId;

    TSideEffects SplitOpSideEffects;

public:
    TTxPartitionHistogram(TSelf* self, TEvDataShard::TEvGetTableStatsResult::TPtr& ev, TIndexBuildId hnswBuildId)
        : TBase(self)
        , Ev(ev)
        , HnswBuildId(hnswBuildId)
        , DemandTracking(AppData()->FeatureFlags.GetEnableSplitMergeDemandTracking())
    {
    }

    virtual ~TTxPartitionHistogram() = default;

    TTxType GetTxType() const override {
        return TXTYPE_PARTITION_HISTOGRAM;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override;
    void Complete(const TActorContext& ctx) override;

private:
    bool RecordHnswBuildStatus();

    // Tx-level snapshot of the EnableSplitMergeDemandTracking feature flag.
    const bool DemandTracking;

}; // TTxStorePartitionStats


void TSchemeShard::Handle(TEvDataShard::TEvGetTableStatsResult::TPtr& ev, const TActorContext& ctx) {
    auto* msg = ev->Get();
    const auto& rec = msg->Record;
    const auto* buildId = HnswProbeAliases.FindPtr(ev->Recipient);
    if (!buildId && (rec.HasHnswIndexBuildId() || rec.HasHnswProbeRound())) {
        return;
    }

    TabletCounters->Percentile()[COUNTER_GET_TABLE_STATS_RESULT_ARENA_SPACE_USED].IncrementFor(msg->Arena->Get()->SpaceUsed());

    auto datashardId = TTabletId(rec.GetDatashardId());
    ui64 dataSize = rec.GetTableStats().GetDataSize();
    ui64 rowCount = rec.GetTableStats().GetRowCount();

    YDB_LOG_NOTICE_CTX(ctx, "Got partition histogram",
        {"datashard", datashardId},
        {"datashardState", DatashardStateName(rec.GetShardState())},
        {"dataSize", dataSize},
        {"rowCount", rowCount},
        {"dataSizeBucketCount", rec.GetTableStats().GetDataSizeHistogram().BucketsSize()},
        {"fullStatsReady", rec.GetFullStatsReady()},
        {"schemeshard", TabletID()},
    );

    Execute(new TTxPartitionHistogram(this, ev, buildId ? *buildId : InvalidIndexBuildId), ctx);
}


TSmallVec<NScheme::TTypeInfo> GetKeyColumnTypes(const TTableInfo& tableInfo) {
    TSmallVec<NScheme::TTypeInfo> keyColumnTypes(tableInfo.KeyColumnIds.size());
    for (size_t ki = 0; ki < tableInfo.KeyColumnIds.size(); ++ki) {
        keyColumnTypes[ki] = tableInfo.Columns.FindPtr(tableInfo.KeyColumnIds[ki])->PType;
    }
    return keyColumnTypes;
}

THolder<TEvSchemeShard::TEvModifySchemeTransaction> SplitRequest(
    TSchemeShard* ss, TTxId& txId, const TPathId& pathId, TTabletId datashardId, const TString& keyBuff,
    bool loadSplitLineage)
{
    auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(ui64(txId), ui64(ss->SelfTabletId()));
    auto& record = request->Record;

    TPath tablePath = TPath::Init(pathId, ss);

    auto& propose = *record.AddTransaction();
    propose.SetFailOnExist(false);
    propose.SetOperationType(NKikimrSchemeOp::ESchemeOpSplitMergeTablePartitions);
    propose.SetInternal(true);

    propose.SetWorkingDir(tablePath.Parent().PathString());

    auto& split = *propose.MutableSplitMergeTablePartitions();
    split.SetTablePath(tablePath.PathString());
    split.SetSchemeshardId(ss->TabletID());

    split.AddSourceTabletId(ui64(datashardId));
    split.AddSplitBoundary()->SetSerializedKeyPrefix(keyBuff);
    // Travels with the op (persisted in TxInFlightV2 with the tx state) so ApplySplitMerge,
    // run at op completion, knows whether to deepen the by-load split lineage -- no fire-time stamping.
    split.SetLoadSplitLineage(loadSplitLineage);

    return request;
}

bool TTxPartitionHistogram::RecordHnswBuildStatus() {
    const auto* build = Self->IndexBuilds.FindPtr(HnswBuildId);
    if (!build) {
        return false;
    }
    auto& buildInfo = **build;
    const auto& rec = Ev->Get()->Record;
    const bool legacy = !rec.HasHnswIndexBuildId() && !rec.HasHnswProbeRound();
    if (buildInfo.HnswProbeReplyTo != Ev->Recipient
            || (!legacy && (rec.GetHnswIndexBuildId() != ui64(HnswBuildId) || rec.GetHnswProbeRound() != buildInfo.HnswProbeRound))
            || rec.GetFollowerId() || !buildInfo.HnswProbeTablets.contains(rec.GetDatashardId())
            || buildInfo.HnswPostingPathId != TPathId(rec.GetTableOwnerId(), rec.GetTableLocalId())) {
        return false;
    }

    auto& status = buildInfo.HnswBuildStatuses[rec.GetDatashardId()];
    // Legacy tablets omit the shard state until their first statistics refresh.
    status.ShardReady = rec.GetShardState() == NKikimrTxDataShard::Ready || (legacy && !rec.HasShardState());
    status.StatisticsReady = legacy || rec.GetHnswStatisticsDisabled() || (rec.GetFullStatsReady() && rec.GetHnswStatsFresh());
    status.Building = rec.GetHnswBuildInProgress();
    status.Finished = rec.HasHnswBuildFinished() ? rec.GetHnswBuildFinished() : !status.Building;
    status.Released = !rec.HasHnswBuildReleased() || rec.GetHnswBuildReleased();
    status.FallbackReason = legacy ? "DataShard does not support coordinated HNSW construction" : rec.GetHnswFallbackReason();
    return status.ShardReady && (legacy || rec.GetHnswStatsFresh());
}

bool TTxPartitionHistogram::Execute(TTransactionContext& txc, const TActorContext& ctx) {
    const auto& rec = Ev->Get()->Record;

    // Record the reply in the transaction that admits its split. Before the coordinator
    // can advance, any accepted split is visible in the table's in-flight operations.
    if (HnswBuildId != InvalidIndexBuildId && !RecordHnswBuildStatus()) {
        return true;
    }

    // NOTE: EvGetTableStatsResult must contain data for split-by-size or split-by-load decisions.
    //
    // Split-by-size: data size histogram or preselected split boundary (leader only)
    // Split-by-load: key access sample or preselected split boundary (leader or followers)
    bool trySplitBySize = (
        (rec.GetFollowerId() == 0) &&
        (rec.GetFullStatsReady()) &&
        HasDataForSplitBySize(rec.GetTableStats())
    );

    bool trySplitByLoad = HasDataForSplitByLoad(rec.GetTableStats());

    if (!trySplitBySize && !trySplitByLoad) {
        return true;
    }

    const TTabletId datashardId = TTabletId(rec.GetDatashardId());
    const TPathId tableId = (rec.HasTableOwnerId())
        ? TPathId(TOwnerId(rec.GetTableOwnerId()), TLocalPathId(rec.GetTableLocalId()))
        : Self->MakeLocalId(TLocalPathId(rec.GetTableLocalId()));

    // The histogram may have been requested before the schema fence was installed.
    if (Self->IsDatabaseReadOnlyBlocking(tableId)) {
        return true;
    }

    // Save CPU resources when potential split will certainly be immediately rejected by Self->IgniteOperation()
    TString inflightLimitErrStr;
    if (!Self->CheckInFlightLimit(TTxState::ETxType::TxSplitTablePartition, inflightLimitErrStr)) {
        YDB_LOG_DEBUG_CTX(ctx, "TTxPartitionHistogram Do not process detailed partition statistics",
            {"error", inflightLimitErrStr},
            {"datashard", datashardId},
            {"followerId", rec.GetFollowerId()},
            {"pathId", tableId},
            {"datashardState", DatashardStateName(rec.GetShardState())},
            {"dataSizeBucketCount", rec.GetTableStats().GetDataSizeHistogram().GetBuckets().size()},
            {"keyAccessBucketCount", rec.GetTableStats().GetKeyAccessSample().GetBuckets().size()},
            {"schemeshard", Self->TabletID()},
        );
        // Slot limit exhausted at the histogram stage too: this partition is a deferred split
        // candidate (histogram data only drives splits, so the direction is known here) --
        // record it for the fair scheduler (resolve its shard/table locally first).
        Self->NoteSplitMergeDeferral();
        if (DemandTracking) {
            const auto shardIt = Self->TabletIdToShardIdx.find(datashardId);
            if (auto* table = Self->Tables.FindPtr(tableId); table && shardIt != Self->TabletIdToShardIdx.end()) {
                Self->RecordSplitDeferral(tableId, **table, shardIt->second,
                    TPartitionSplitMergeState::EDeferralReason::InFlightLimit, ctx.Now(), DemandTracking);
            }
        }
        return true;
    }

    YDB_LOG_INFO_CTX(ctx, "TTxPartitionHistogram Process detailed partition statistics",
        {"schemeshard", Self->TabletID()},
        {"datashard", datashardId},
        {"followerId", rec.GetFollowerId()},
        {"pathId", tableId},
        {"datashardState", DatashardStateName(rec.GetShardState())},
        {"dataSizeBucketCount", rec.GetTableStats().GetDataSizeHistogram().GetBuckets().size()},
        {"keyAccessBucketCount", rec.GetTableStats().GetKeyAccessSample().GetBuckets().size()},
    );

    const TTableInfo::TPtr tableInfo = Self->Tables.Value(tableId, nullptr);

    if (!tableInfo) {
        YDB_LOG_DEBUG_CTX(ctx, "TTxPartitionHistogram Unknown table",
            {"tableId", tableId},
            {"tablet", datashardId},
        );
        return true;
    }

    const auto shardIt = Self->TabletIdToShardIdx.find(datashardId);

    if (shardIt == Self->TabletIdToShardIdx.end()) {
        YDB_LOG_DEBUG_CTX(ctx, "TTxPartitionHistogram Unknown tablet",
            {"tablet", datashardId},
        );
        return true;
    }

    const auto& shardIdx = shardIt->second;

    // Don't split/merge backup tables
    if (tableInfo->IsBackup) {
        YDB_LOG_NOTICE_CTX(ctx, "TTxPartitionHistogram Skip backup table",
            {"datashard", datashardId},
        );
        return true;
    }

    const auto path = TPath::Init(tableId, Self);

    if (path.IsLocked()) {
        YDB_LOG_NOTICE_CTX(ctx, "TTxPartitionHistogram Skip locked table",
            {"datashard", datashardId},
            {"lockedBy", path.LockedBy()},
        );
        return true;
    }

    // The first priority is split-by-size
    ESplitReason splitReason = ESplitReason::NO_SPLIT;
    TString splitReasonMsg;

    if (trySplitBySize) {
        if (tableInfo->ShouldSplitBySize(
            rec.GetTableStats().GetDataSize(),
            Self->SplitSettings.GetForceShardSplitSettings(),
            splitReasonMsg
        )) {
            splitReason = ESplitReason::SPLIT_BY_SIZE;
        }
    }

    // The second priority is split-by-load
    if ((splitReason == ESplitReason::NO_SPLIT) && trySplitByLoad) {
        // Prefer keyed CPU from the most recent response. Older datashards do
        // not report it, so preserve the previous fallback to their total CPU.
        // If neither is present, use the cached split CPU from periodic stats.
        ui64 currentCpuUsage = 0;
        if (rec.GetTableStats().HasCPUWithKeys()) {
            currentCpuUsage = rec.GetTableStats().GetCPUWithKeys();
        } else if (rec.GetTabletMetrics().HasCPU()) {
            currentCpuUsage = rec.GetTabletMetrics().GetCPU();
        } else {
            const auto* stats = tableInfo->GetStats().PartitionStats.FindPtr(shardIdx);

            if (!stats) {
                YDB_LOG_DEBUG_CTX(ctx, "TTxPartitionHistogram Unknown shard index",
                    {"shardIdx", shardIdx},
                    {"datashard", datashardId},
                    {"pathId", tableId},
                    {"schemeshard", Self->TabletID()},
                );

                return true;
            }

            currentCpuUsage = stats->GetSplitCpuUsage();
        }

        if (tableInfo->CheckSplitByLoad(
            Self->SplitSettings,
            shardIdx,
            currentCpuUsage,
            Self->GetMainTableForIndex(tableId),
            splitReasonMsg
        )) {
            splitReason = ESplitReason::SPLIT_BY_LOAD;

            if (tableInfo->GetPartitions().size() >= tableInfo->GetMaxPartitionsCount()) {
                YDB_LOG_DEBUG_CTX(ctx, "TTxPartitionHistogram Do not want to split tablet by load, its table already has the maximum number of partitions",
                    {"datashard", datashardId},
                    {"partitions", tableInfo->GetPartitions().size()},
                    {"maxPartitions", tableInfo->GetMaxPartitionsCount()},
                );

                return true;
            }
        }
    }

    if (splitReason == ESplitReason::NO_SPLIT) {
        YDB_LOG_DEBUG_CTX(ctx, "TTxPartitionHistogram Do not want to split tablet",
            {"datashard", datashardId},
            {"reason", splitReasonMsg},
        );
        return true;
    }

    YDB_LOG_NOTICE_CTX(ctx, "TTxPartitionHistogram Want to split",
        {"datashard", datashardId},
        {"splitKind", ToString(splitReason)},
        {"reason", splitReasonMsg},
    );

    TTxId txId = Self->GetCachedTxId(ctx);

    if (!txId) {
        YDB_LOG_WARN_CTX(ctx, "TTxPartitionHistogram Do not request split: no cached tx ids for internal operation",
            {"datashard", datashardId},
            {"shardIdx", shardIdx},
            {"splitKind", ToString(splitReason)},
            {"reason", splitReasonMsg},
        );
        return true;
    }

    const auto getSplitBoundary = (splitReason == ESplitReason::SPLIT_BY_LOAD ? GetSplitBoundaryByLoad : GetSplitBoundaryBySize);

    TSerializedCellVec splitKey = getSplitBoundary(rec.GetTableStats(), GetKeyColumnTypes(*tableInfo));

    const auto specialType = tableInfo->TableDescription.GetPartitionConfig().GetSpecialTableType();
    if (specialType == NKikimrSchemeOp::ESpecialTableType::ESpecialTableTypeFulltextCompact ||
        specialType == NKikimrSchemeOp::ESpecialTableType::ESpecialTableTypeFulltextCompactRelevance) {
        const auto prefixSize = tableInfo->KeyColumnIds.size() - NTableIndex::NFulltext::CompactTableKeySize;
        if (splitKey.GetCells().size() > prefixSize + 1) {
            // For now, only allow to split compact fulltext index table by prefix + __ydb_token
            splitKey = TSerializedCellVec(splitKey.GetCells().Slice(0, prefixSize + 1));
        }
    }

    if (splitKey.GetBuffer().empty()) {
        YDB_LOG_WARN_CTX(ctx, "TTxPartitionHistogram Failed to find proper split key",
            {"splitKind", ToString(splitReason)},
            {"reason", splitReasonMsg},
            {"datashard", datashardId},
        );
        Self->ReturnTxIdToCache(txId);
        return true;
    }

    auto request = SplitRequest(Self, txId, tableId, datashardId, splitKey.GetBuffer(),
        /* loadSplitLineage */ splitReason == ESplitReason::SPLIT_BY_LOAD);

    YDB_LOG_NOTICE_CTX(ctx, "TTxPartitionHistogram Propose",
        {"datashard", datashardId},
        {"splitKind", ToString(splitReason)},
        {"reason", splitReasonMsg},
        {"message", request->Record.ShortDebugString()},
    );

    TMemoryChanges memChanges;
    TStorageChanges dbChanges;
    TProposeContext context{Self, txc, ctx, SplitOpSideEffects, memChanges, dbChanges};

    auto response = Self->IgniteOperation(*request, context);

    dbChanges.Apply(Self, txc, ctx);
    SplitOpSideEffects.ApplyOnExecute(Self, txc, ctx);

    // Only clear the deferred state when the op actually ignited; on rejection the
    // recorded demand must survive so the shard keeps its fair-scheduling turn.
    const bool ignited = response
        && (response->IsAccepted() || response->IsDone() || response->IsConditionalAccepted());
    if (!ignited) {
        YDB_LOG_NOTICE_CTX(ctx, "Histogram split propose rejected; deferred state kept",
            {"status", response ? NKikimrScheme::EStatus_Name(response->Record.GetStatus()) : TString("unknown")},
            {"reason", response ? response->Record.GetReason() : TString()},
        );
        return true;
    }

    if (DemandTracking) {
        // The shard got a slot: drop it from the deferred set and reset its stuck counters.
        // The by-load reason is NOT stamped here -- it travels with the op
        // (TTxState::LoadSplitLineage, persisted in TxInFlightV2) and is applied at op completion.
        Self->RecordSplitApplied(tableId, *tableInfo, shardIdx, ctx.Now());
    }

    return true;
}


void TTxPartitionHistogram::Complete(const TActorContext& ctx) {
    SplitOpSideEffects.ApplyOnComplete(Self, ctx);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
