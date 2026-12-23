#include "schemeshard__tenant_shred_manager.h"
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard__operation_split_merge.h"
#include "schemeshard_impl.h"
#include "schemeshard_table_description.h"

#include <ydb/core/base/subdomain.h>
#include <ydb/core/mind/hive/hive.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard::NSplitMerge {

// Serializes a proto message into a reusable buffer: clear() keeps the
// string's capacity between the staged messages of one pass.
static void SerializePiece(TString& out, const NKikimrTxDataShard::TEvSplit& msg) {
    out.clear();
    Y_PROTOBUF_SUPPRESS_NODISCARD msg.SerializeToString(&out);
}

static void SerializePiece(TString& out, const NKikimrTxDataShard::TEvInitSplitMergeDestination& msg) {
    out.clear();
    Y_PROTOBUF_SUPPRESS_NODISCARD msg.SerializeToString(&out);
}

// The part of a per-src TEvSplit shared by all src shards of the round:
// operation cookie + all destination ranges. Serialized once, shared by refcount.
static TString MakeSrcSplitCommonPart(
    ui64 operationCookie,
    const NKikimrTxDataShard::TSplitMergeDescription& splitDescription)
{
    NKikimrTxDataShard::TEvSplit record;
    record.SetOperationCookie(operationCookie);
    record.MutableSplitDescription()->MutableDestinationRanges()->CopyFrom(
        splitDescription.GetDestinationRanges()
    );
    return record.SerializeAsString();
}

TVector<TShardProposal> BuildSrcTEvSplitProposals(
    ui64 operationCookie,
    const NKikimrTxDataShard::TSplitMergeDescription& splitDescription)
{
    TVector<TShardProposal> proposals;
    if (!splitDescription.SourceRangesSize()) {
        return proposals;
    }
    proposals.reserve(splitDescription.SourceRangesSize());

    const TRcBuf commonPart = MakePipeMessageFragment(MakeSrcSplitCommonPart(
        operationCookie,
        splitDescription
    ));

    // Scratch message on a per-call arena: Clear() between shards keeps the
    // allocated string storage instead of freeing and reallocating it.
    google::protobuf::Arena arena;
    auto* scratch = google::protobuf::Arena::CreateMessage<NKikimrTxDataShard::TEvSplit>(&arena);
    TString scratchBytes;

    for (const auto& range : splitDescription.GetSourceRanges()) {
        scratch->Clear();
        *scratch->MutableSplitDescription()->AddSourceRanges() = range;
        SerializePiece(scratchBytes, *scratch);

        TPipeMessageFragments fragments;
        fragments.Items.reserve(2);
        fragments.Items.push_back(commonPart);
        fragments.Items.push_back(MakePipeMessageFragment(std::move(scratchBytes)));
        // ShardIdx stays invalid: the bind cookie rides on the tablet id
        // (owner-generation-proof, see the header).
        proposals.push_back(TShardProposal{
            .TabletId = TTabletId(range.GetTabletID()),
            .Fragments = std::move(fragments),
        });
    }

    return proposals;
}

// The part of every per-dst TEvInitSplitMergeDestination shared by all dst
// shards of the round: the envelope fields, all source ranges and the
// shard-independent CreateTable schema, serialized once and shared by
// refcount.
static TString MakeDstSplitCommonPart(
    ui64 operationCookie,
    ui64 schemeshardTabletId,
    ui64 subDomainPathId,
    const NKikimrSubDomains::TProcessingParams& processingParams,
    const NKikimrSchemeOp::TTableDescription& createTableCommon,
    const NKikimrTxDataShard::TSplitMergeDescription& splitDescription)
{
    NKikimrTxDataShard::TEvInitSplitMergeDestination record;
    record.SetOperationCookie(operationCookie);
    record.SetSchemeshardTabletId(schemeshardTabletId);
    record.SetSubDomainPathId(subDomainPathId);
    record.MutableProcessingParams()->CopyFrom(processingParams);
    *record.MutableCreateTable() = createTableCommon;
    record.MutableSplitDescription()->MutableSourceRanges()->CopyFrom(
        splitDescription.GetSourceRanges()
    );
    return record.SerializeAsString();
}

TVector<TShardProposal> BuildDstTEvInitSplitMergeDestinationProposals(
    ui64 operationCookie,
    ui64 schemeshardTabletId,
    ui64 subDomainPathId,
    const NKikimrSubDomains::TProcessingParams& processingParams,
    TTableInfo& tableInfo,
    const NKikimrSchemeOp::TTableDescription* descriptionPatch,
    const NKikimrSchemeOp::TTableDescription* childrenTemplate,
    const TString& path,
    const TString& name,
    TPathId pathId,
    ui64 alterVersion,
    const NKikimrTxDataShard::TSplitMergeDescription& splitDescription)
{
    TVector<TShardProposal> proposals;
    if (!splitDescription.DestinationRangesSize()) {
        return proposals;
    }
    proposals.reserve(splitDescription.DestinationRangesSize());

    // The shard-independent CreateTable schema: one description fill against
    // the first destination range, then strip the per-dst fields - they are
    // emitted by the delta only (a duplicated PartitionConfig message field
    // would merge on parse instead of being overridden).
    const auto& refRange = splitDescription.GetDestinationRanges(0);
    NKikimrSchemeOp::TTableDescription createTableCommon;
    FillTableDescriptionForShardIdx(
        {
            .TableInfo = tableInfo,
            .ShardIdx = TShardIdx(schemeshardTabletId, TLocalShardIdx(refRange.GetShardIdx())),
            .RangeBegin = refRange.GetKeyRangeBegin(),
            .RangeEnd = refRange.GetKeyRangeEnd(),
            .RangeBeginInclusive = true,
            .RangeEndInclusive = false,
            .DescriptionPatch = descriptionPatch,
            .ChildrenTemplate = childrenTemplate,
            .Path = path,
            .Name = name,
            .PathId = pathId,
        },
        &createTableCommon
    );
    createTableCommon.ClearPartitionConfig();
    createTableCommon.ClearPartitionRangeBegin();
    createTableCommon.ClearPartitionRangeEnd();
    createTableCommon.ClearPartitionRangeBeginIsInclusive();
    createTableCommon.ClearPartitionRangeEndIsInclusive();
    createTableCommon.ClearTableSchemaVersion();

    const TRcBuf commonPart = MakePipeMessageFragment(MakeDstSplitCommonPart(
        operationCookie,
        schemeshardTabletId,
        subDomainPathId,
        processingParams,
        createTableCommon,
        splitDescription
    ));

    // Scratch message on a per-call arena: Clear() between shards keeps the
    // allocated string storage instead of freeing and reallocating it.
    google::protobuf::Arena arena;
    auto* scratch = google::protobuf::Arena::CreateMessage<NKikimrTxDataShard::TEvInitSplitMergeDestination>(&arena);
    TString scratchBytes;

    for (const auto& range : splitDescription.GetDestinationRanges()) {
        const TShardIdx shardIdx(schemeshardTabletId, TLocalShardIdx(range.GetShardIdx()));

        scratch->Clear();
        *scratch->MutableSplitDescription()->AddDestinationRanges() = range;

        // Add a new-style CreateTable with correct per-shard settings
        // WARNING: legacy datashard will ignore this and use the schema
        // received from some source datashard instead, so schemas must not
        // diverge during a migration period. That's ok though, since
        // schemas may only become incompatible after column family storage
        // configuration is altered, and it's protected with a feature flag.
        auto* createTableDelta = scratch->MutableCreateTable();
        createTableDelta->SetPartitionRangeBegin(range.GetKeyRangeBegin());
        createTableDelta->SetPartitionRangeEnd(range.GetKeyRangeEnd());
        createTableDelta->SetPartitionRangeBeginIsInclusive(true);
        createTableDelta->SetPartitionRangeEndIsInclusive(false);
        createTableDelta->SetTableSchemaVersion(alterVersion);
        if (tableInfo.TableDescription.HasPartitionConfig()
            || tableInfo.PerShardPartitionConfig.contains(shardIdx))
        {
            // The cache config, tier-projected and patched for this shard:
            // emitted in the delta only (a duplicated message field would
            // merge on parse).
            FillPartitionConfigFromCache(
                createTableDelta->MutablePartitionConfig(),
                tableInfo,
                shardIdx
            );
        }
        SerializePiece(scratchBytes, *scratch);

        TPipeMessageFragments fragments;
        fragments.Items.reserve(2);
        fragments.Items.push_back(commonPart);
        fragments.Items.push_back(MakePipeMessageFragment(std::move(scratchBytes)));
        proposals.push_back({
            TTabletId(range.GetTabletID()),
            shardIdx,
            std::move(fragments)
        });
    }

    return proposals;
}

}

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

class TConfigureDestination: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TConfigureDestination"; }

private:
    TOperationId OperationId;

public:
    TConfigureDestination(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType});
    }

    bool HandleReply(TEvDataShard::TEvInitSplitMergeDestinationAck::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

        NIceDb::TNiceDb db(context.GetDB());

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxSplitTablePartition || txState->TxType == TTxState::TxMergeTablePartition);
        Y_ABORT_UNLESS(txState->State == TTxState::ConfigureParts);

        TTabletId tabletId = TTabletId(ev->Get()->Record.GetTabletId());
        TShardIdx idx = context.SS->MustGetShardIdx(tabletId);
        if (!idx) {
            YDB_LOG_ERROR_CTX(context.Ctx, "Tablet is not known in TxId",
                {"datashard", tabletId},
                {"txId", OperationId.GetTxId()},
            );
            return false;
        }

        if (!context.SS->ShardInfos.contains(idx)) {
            YDB_LOG_INFO_CTX(context.Ctx, "Got InitSplitMergeDestinationAck for unknown shard",
                {"shardIdx", idx},
                {"datashard", tabletId},
            );
            return false;
        }

        txState->ShardsInProgress.erase(idx);

        context.OnComplete.UnbindMsgFromPipe(OperationId, tabletId, idx);

        // If all dst datashards have been initialized
        if (txState->ShardsInProgress.empty()) {
            context.SS->ChangeTxState(db, OperationId, TTxState::TransferData);
            context.OnComplete.ActivateTx(OperationId);
            return true;
        }

        return false;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->TxInFlight.FindPtr(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxSplitTablePartition || txState->TxType == TTxState::TxMergeTablePartition);
        Y_ABORT_UNLESS(txState->State == TTxState::ConfigureParts);

        txState->ClearShardsInProgress();

        // Fill tablet ids in split description
        NKikimrTxDataShard::TSplitMergeDescription& splitDescr = *txState->SplitDescription;
        for (ui32 i = 0; i < splitDescr.DestinationRangesSize(); ++i) {
            auto* rangeDescr = splitDescr.MutableDestinationRanges()->Mutable(i);
            auto shardIdx = context.SS->MakeLocalId(TLocalShardIdx(rangeDescr->GetShardIdx()));
            auto datashardId = context.SS->ShardInfos[shardIdx].TabletID;
            rangeDescr->SetTabletID(ui64(datashardId));
        }

        // Save updated split description
        TString extraData;
        bool serializeRes = txState->SplitDescription->SerializeToString(&extraData);
        Y_ABORT_UNLESS(serializeRes);
        NIceDb::TNiceDb db(context.GetDB());
        db.Table<Schema::TxInFlightV2>().Key(OperationId.GetTxId(), OperationId.GetSubTxId()).Update(
                    NIceDb::TUpdate<Schema::TxInFlightV2::ExtraBytes>(extraData));

        const auto tableInfo = context.SS->Tables.FindPtr(txState->TargetPathId);
        Y_ABORT_UNLESS(tableInfo);

        const ui64 alterVersion = (*tableInfo)->AlterVersion;

        const ui64 subDomainPathId = context.SS->ResolvePathIdForDomain(txState->TargetPathId).LocalPathId;

        // The dst events share the envelope, the source ranges and the
        // shard-independent CreateTable schema; each owns its own destination
        // range, schema version and partition config (see
        // NSplitMerge::BuildDstTEvInitSplitMergeDestinationProposals).
        // DestinationRanges are exactly the op's CreateParts shards - born
        // together in one loop, set equality pinned at Propose, immutable
        // since - so the events are bound straight from the ranges: no
        // Shards scan, no lookup.
        //
        // Destination-specific enrichments, computed against the live context
        // and shipped to the shared fill pipeline as plain data (the
        // copy-table staging collects them the same way).
        TPathElement::TPtr pinfo = *context.SS->PathsById.FindPtr(txState->TargetPathId);
        NKikimrSchemeOp::TTableDescription descriptionPatch;
        FillHnswPostingTableDescription(*context.SS, txState->TargetPathId, false, &descriptionPatch);

        NKikimrSchemeOp::TTableDescription childrenTemplate;
        if (!AppData()->DisableRichTableDescriptionForTest) {
            context.SS->FillChildrenDescriptionTemplate(txState->TargetPathId, pinfo, false, &childrenTemplate);
        }

        TString path;
        if (!(*tableInfo)->TableDescription.HasPath()) {
            path = context.SS->PathToString(pinfo);
        }

        auto dstProposals = NSplitMerge::BuildDstTEvInitSplitMergeDestinationProposals(
            ui64(OperationId.GetTxId()),
            ui64(context.SS->TabletID()),
            subDomainPathId,
            context.SS->SelectProcessingParams(txState->TargetPathId),
            **tableInfo,
            &descriptionPatch,
            &childrenTemplate,
            path,
            pinfo->Name,
            txState->TargetPathId,
            alterVersion,
            splitDescr
        );

        for (auto& proposal : dstProposals) {
            YDB_LOG_DEBUG_CTX(context.Ctx, "Initializing scheme on dst datashard",
                {"datashard", proposal.TabletId},
                {"shardIdx", proposal.ShardIdx},
                {"alterVersion", alterVersion},
            );

            context.OnComplete.BindMsgToPipe(
                OperationId, proposal.TabletId, proposal.ShardIdx,
                TEvDataShard::TEvInitSplitMergeDestination::EventType,
                std::move(proposal.Fragments)
            );
        }

        txState->UpdateShardsInProgress(TTxState::CreateParts);
        return false;
    }
};

class TTransferData: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TTransferData"; }

private:
    TOperationId OperationId;

public:
    TTransferData(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvInitSplitMergeDestinationAck::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSplitAck::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"operationCookie", ev->Get()->Record.GetOperationCookie()},
            {"datashard", ev->Get()->Record.GetTabletId()},
        );

        NIceDb::TNiceDb db(context.GetDB());

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxSplitTablePartition || txState->TxType == TTxState::TxMergeTablePartition);
        Y_ABORT_UNLESS(txState->State == TTxState::TransferData);

        auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());
        auto srcShardIdx = context.SS->GetShardIdx(tabletId);
        if (!srcShardIdx) {
            YDB_LOG_ERROR_CTX(context.Ctx, "Tablet is not known in TxId",
                {"datashard", tabletId},
                {"txId", OperationId.GetTxId()},
            );
            return false;
        }

        if (!context.SS->ShardInfos.contains(srcShardIdx)) {
            YDB_LOG_INFO_CTX(context.Ctx, "Got SplitAck from unknown shard",
                {"shardIdx", srcShardIdx},
                {"datashard", tabletId},
            );
            return false;
        }

        txState->ShardsInProgress.erase(srcShardIdx);
        // The bind cookie rides on the tablet id (TTransferData::ProgressState).
        context.OnComplete.UnbindMsgFromPipe(OperationId, tabletId, TPipeMessageId(0, ui64(tabletId)));

        if (!txState->ShardsInProgress.empty()) {
            // TODO: verify that we only wait for Src shards
            return false;
        }

        // Switch table partitioning: exclude src shard and include all dst shards
        TPathId tableId = txState->TargetPathId;
        TTableInfo::TPtr tableInfo = *context.SS->Tables.FindPtr(tableId);
        Y_ABORT_UNLESS(tableInfo);

        // Replace all Src datashard(s) with Dst datashard(s)
        TVector<TShardIdx> newShardsIdx;
        TVector<TShardIdx> allSrcShardIdxs;
        // Pre-build the dst partition list in a single pass over txState->Shards.
        TVector<TTableShardInfo> dstPartitions;
        const auto now = context.Ctx.Now();
        for (const auto& txShard : txState->Shards) {
            if (txShard.Operation == TTxState::TransferData) {
                allSrcShardIdxs.push_back(txShard.Idx);
            } else if (txShard.Operation == TTxState::CreateParts) {
                //NOTE: proper dst order in txState->Shards is determined at operation start
                // and preserved schemeshard restarts
                Y_ABORT_UNLESS(context.SS->ShardInfos.contains(txShard.Idx));
                TTableShardInfo dst(txShard.Idx, txShard.RangeEnd);
                if (tableInfo->IsTTLEnabled()) {
                    auto& lag = dst.LastCondEraseLag;
                    Y_DEBUG_ABORT_UNLESS(!lag.Defined());
                    lag = now - dst.LastCondErase;
                    context.SS->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].IncrementFor(lag->Seconds());
                }
                newShardsIdx.push_back(dst.ShardIdx);
                dstPartitions.push_back(std::move(dst));
            }
        }

        // Clear TTL lag counters for src shards (O(k) instead of O(N)).
        if (tableInfo->IsTTLEnabled()) {
            for (const TShardIdx& srcIdx : allSrcShardIdxs) {
                if (auto* p = tableInfo->GetPartitionStore().FindPtr(srcIdx)) {
                    if (auto& lag = p->LastCondEraseLag) {
                        context.SS->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].DecrementFor(lag->Seconds());
                        lag.Clear();
                    }
                }
            }
        }

        auto oldAggrStats = tableInfo->GetStats().Aggregated;

        // srcFirstIdx: position of the first src shard in Partitions (O(k) via Position field).
        ui64 srcFirstIdx = Max<ui64>(); // sentinel — will be overwritten
        for (const TShardIdx& s : allSrcShardIdxs) {
            const auto* p = tableInfo->GetPartitionStore().FindPtr(s);
            Y_ABORT_UNLESS(p);
            srcFirstIdx = Min(srcFirstIdx, p->Position);
        }
        Y_ABORT_UNLESS(srcFirstIdx != Max<ui64>());

        ui64 partitionsSkipped = 0;
        ui64 partitionsRewritten = 0;

        // Whether this op deepens the by-load split lineage: set at Propose from the
        // request and persisted with the tx state (TxInFlightV2), so it survives reboot.
        // Absent (pre-upgrade or non-by-load ops) means false.
        const bool loadSplitLineage = txState->LoadSplitLineage;
        // Tx-level snapshot of the feature flag (AppData() global, as used elsewhere in schemeshard).
        const bool trackSplitMergeDemand = AppData()->FeatureFlags.GetEnableSplitMergeDemandTracking();

        if (tableInfo->PartitionsInShardIdxFormat) {
            // O(k) fast path: touch only src/dst rows in TablePartitionsByShardIdx.
            const auto kAdded = newShardsIdx.size();

            context.SS->PersistTablePartitioningByShardIdxDelete(db, tableId, tableInfo, allSrcShardIdxs);
            context.SS->ApplySplitMerge(tableId, tableInfo, std::move(dstPartitions), allSrcShardIdxs, srcFirstIdx, trackSplitMergeDemand, loadSplitLineage);
            context.SS->PersistTablePartitioningByShardIdxInsert(db, tableId, tableInfo, srcFirstIdx, kAdded);
            context.SS->PersistTablePartitioningVersion(db, tableId, tableInfo);

            const ui64 newPartitionCount = tableInfo->GetPartitions().size();
            partitionsSkipped = newPartitionCount - kAdded;
            partitionsRewritten = kAdded;
        } else {
            // O(N) slow path: full or partial rewrite in TablePartitions.
            ui64 splitStartIdx = AppData()->FeatureFlags.GetEnableSplitMergePartialPersistence() ? srcFirstIdx : 0;

            context.SS->PersistTablePartitioningDeletion(db, tableId, tableInfo, splitStartIdx);
            context.SS->ApplySplitMerge(tableId, tableInfo, std::move(dstPartitions), allSrcShardIdxs, srcFirstIdx, trackSplitMergeDemand, loadSplitLineage);
            context.SS->PersistTablePartitioning(db, tableId, tableInfo, splitStartIdx);
            context.SS->PersistAllTablePartitionStats(db, tableId, tableInfo, splitStartIdx);

            const ui64 newPartitionCount = tableInfo->GetPartitions().size();
            partitionsSkipped = splitStartIdx;
            partitionsRewritten = newPartitionCount - splitStartIdx;
        }

        context.SS->TabletCounters->Cumulative()[COUNTER_SPLIT_MERGE_PARTITIONS_SKIPPED].Increment(partitionsSkipped);
        context.SS->TabletCounters->Cumulative()[COUNTER_SPLIT_MERGE_PARTITIONS_REWRITTEN].Increment(partitionsRewritten);

        context.SS->TabletCounters->Simple()[COUNTER_TABLE_SHARD_ACTIVE_COUNT].Sub(allSrcShardIdxs.size());
        context.SS->TabletCounters->Simple()[COUNTER_TABLE_SHARD_INACTIVE_COUNT].Add(allSrcShardIdxs.size());

        context.SS->ProcessForcedCompactionOnSplitMerge(db, tableId, allSrcShardIdxs, newShardsIdx);

        if (context.SS->EnableShred && context.SS->TenantShredManager->GetStatus() == EShredStatus::IN_PROGRESS) {
            context.OnComplete.Send(context.SS->SelfId(), new TEvPrivate::TEvAddNewShardToShred(std::move(newShardsIdx)));
        }

        if (!tableInfo->IsBackup && !tableInfo->IsShardsStatsDetached()) {
            auto newAggrStats = tableInfo->GetStats().Aggregated;
            auto subDomainId = context.SS->ResolvePathIdForDomain(tableId);
            auto subDomainInfo = context.SS->ResolveDomainInfo(tableId);
            subDomainInfo->AggrDiskSpaceUsage(context.SS, newAggrStats, oldAggrStats);
            if (subDomainInfo->CheckDiskSpaceQuotas(context.SS)) {
                context.SS->PersistSubDomainState(db, subDomainId, *subDomainInfo);
                context.OnComplete.PublishToSchemeBoard(OperationId, subDomainId);
            }
        }

        Y_ABORT_UNLESS(txState->ShardsInProgress.empty(), "All shards should have already completed their steps");

        context.SS->ChangeTxState(db, OperationId, TTxState::NotifyPartitioningChanged);
        context.OnComplete.ActivateTx(OperationId);

        context.OnComplete.PublishToSchemeBoard(OperationId, tableId);

        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->TxInFlight.FindPtr(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxSplitTablePartition || txState->TxType == TTxState::TxMergeTablePartition);
        Y_ABORT_UNLESS(txState->State == TTxState::TransferData);

        txState->ClearShardsInProgress();

        Y_ABORT_UNLESS(txState->SplitDescription);
        const auto& splitDescr = *txState->SplitDescription;

        // All src events share the common part; each owns only its own range
        // delta (see NSplitMerge::BuildSrcTEvSplitProposals). Iterating the
        // ranges is safe: they are exactly the op's src shards - born
        // together at Propose, set equality pinned there by an assertion,
        // immutable since (a restart shuffles the Shards order, not the set).
        // The tablet ids were filled by TConfigureDestination (ExtraBytes).
        auto srcProposals = NSplitMerge::BuildSrcTEvSplitProposals(ui64(OperationId.GetTxId()), splitDescr);

        for (auto& proposal : srcProposals) {
            YDB_LOG_DEBUG_CTX(context.Ctx, "Starting split on src datashard",
                {"datashard", proposal.TabletId},
            );

            // The cookie rides on the tablet id: no shard idx is resolved,
            // so a migrated shard's foreign owner cannot corrupt the bind;
            // the ack unbinds by the same tablet id (one message per
            // operation and src tablet keeps the cookie unique).
            context.OnComplete.BindMsgToPipe(
                OperationId,
                proposal.TabletId,
                TPipeMessageId(0, ui64(proposal.TabletId)),
                TEvDataShard::TEvSplit::EventType,
                std::move(proposal.Fragments)
            );
        }

        txState->UpdateShardsInProgress(TTxState::TransferData);
        return false;
    }
};

class TNotifySrc: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TNotifySrc"; }

private:
    TOperationId OperationId;

public:
    TNotifySrc(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvInitSplitMergeDestinationAck::EventType,  TEvDataShard::TEvSplitAck::EventType});
    }


    bool HandleReply(TEvDataShard::TEvSplitPartitioningChangedAck::TPtr& ev, TOperationContext& context) override {
        auto tabletId = TTabletId(ev->Get()->Record.GetTabletId());

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"datashard", tabletId},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxSplitTablePartition || txState->TxType == TTxState::TxMergeTablePartition);
        Y_ABORT_UNLESS(txState->State == TTxState::NotifyPartitioningChanged);


        auto idx = context.SS->GetShardIdx(tabletId);
        if (!idx) {
            YDB_LOG_ERROR_CTX(context.Ctx, "Datashard is not listed in tablet-to-shard map",
                {"datashard", tabletId},
            );
            return false;
        }

        if (!txState->ShardsInProgress.contains(idx)) {
            // TODO: verify that this is a repeated event from known Src shard, not a random one
            YDB_LOG_INFO_CTX(context.Ctx, "Got SplitPartitioningChangedAck from shard that is not a part of Tx",
                {"datashard", tabletId},
                {"txId", OperationId.GetTxId()},
            );
            return false;
        }

        txState->ShardsInProgress.erase(idx);
        context.OnComplete.UnbindMsgFromPipe(OperationId, tabletId, idx);

        if (!txState->ShardsInProgress.empty()) {
            // TODO: verify that we only wait for Src shards
            return false;
        }

        context.SS->DeleteSplitOp(OperationId, *txState);

        context.OnComplete.DoneOperation(OperationId);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        //By this moment the partitioning scheme of the table has been switched and is visible to the users
        //We just want notify Src shard that it should reject all new transactions and return SchemeChanged error
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->TxInFlight.FindPtr(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxSplitTablePartition || txState->TxType == TTxState::TxMergeTablePartition);
        Y_ABORT_UNLESS(txState->State == TTxState::NotifyPartitioningChanged);

//        Y_ABORT_UNLESS(txState->Notify.Empty(), "All notifications for split op shouldn't have been sent before switching to NotifyPartitioningChanged state");

        txState->ClearShardsInProgress();

        bool needToNotifySrc = false;

        for (const auto& shard : txState->Shards) {
            // Skip Dst shards
            if (shard.Operation != TTxState::TransferData) {
                continue;
            }

            if (!context.SS->ShardInfos.contains(shard.Idx) || context.SS->ShardDeleter.Has(shard.Idx)) {
                YDB_LOG_DEBUG_CTX(context.Ctx, "Src datashard is already deleted or is intended to",
                    {"shardIdx", shard.Idx},
                    {"txId", OperationId.GetTxId()},
                );
                continue;
            }

            auto datashardId = context.SS->ShardInfos[shard.Idx].TabletID;

            needToNotifySrc = true;
            YDB_LOG_DEBUG_CTX(context.Ctx, "Notify src datashard on partitioning changed",
                {"datashard", datashardId},
                {"txId", OperationId.GetTxId()},
            );

            THolder<TEvDataShard::TEvSplitPartitioningChanged> event = MakeHolder<TEvDataShard::TEvSplitPartitioningChanged>(ui64(OperationId.GetTxId()));

            context.OnComplete.BindMsgToPipe(OperationId, datashardId, shard.Idx, event.Release());

            txState->ShardsInProgress.insert(shard.Idx);
        }

        if (!needToNotifySrc) {
            // The Src datashard could have already completed all its work, reported Offline state and got deleted
            // In this case the transaction is finished because this was the last step
            context.SS->DeleteSplitOp(OperationId, *txState);

            context.OnComplete.DoneOperation(OperationId);
            return true;
        }

        return false;
    }
};

class TSplitMerge: public TSubOperation {
public:
    virtual const char* Name() const override final { return "TSplitMerge"; }

    static TTxState::ETxState NextState() {
        return TTxState::CreateParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::CreateParts:
            return TTxState::ConfigureParts;
        case TTxState::ConfigureParts:
            return TTxState::TransferData;
        case TTxState::TransferData:
            return TTxState::NotifyPartitioningChanged;
        case TTxState::NotifyPartitioningChanged:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::CreateParts:
            return MakeHolder<TCreateParts>(OperationId);
        case TTxState::ConfigureParts:
            return MakeHolder<TConfigureDestination>(OperationId);
        case TTxState::TransferData:
            return MakeHolder<TTransferData>(OperationId);
        case TTxState::NotifyPartitioningChanged:
            return MakeHolder<TNotifySrc>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    using TSubOperation::TSubOperation;

    bool AllocateDstForMerge(
            const NKikimrSchemeOp::TSplitMergeTablePartitions& info,
            TTxId txId,
            const TPathId& pathId,
            const TVector<ui64>& srcPartitionIdxs,
            const TTableInfo::TCPtr tableInfo,
            TTxState& op,
            const TChannelsBindings& channels,
            TString& errStr,
            TOperationContext& context)
    {
        // N source shards are merged into 1
        Y_ABORT_UNLESS(srcPartitionIdxs.size() > 1);
        Y_ABORT_UNLESS(info.SplitBoundarySize() == 0);

        if (tableInfo->GetExpectedPartitionCount() + 1 - srcPartitionIdxs.size() < tableInfo->GetMinPartitionsCount()) {
            errStr = "Reached MinPartitionsCount limit: " + ToString(tableInfo->GetMinPartitionsCount());
            return false;
        }

        // Check that partitions for merge are consecutive in tableInfo->Partitions (e.g. don't allow to merge #1 with #3 tree and leave #2)
        for (ui32 i = 1; i < srcPartitionIdxs.size(); ++i) {
            ui64 pi = srcPartitionIdxs[i];
            ui64 piPrev = srcPartitionIdxs[i-1];

            if (pi != piPrev + 1) {
                auto shardIdx = tableInfo->GetPartitions()[pi]->ShardIdx;
                auto shardIdxPrev = tableInfo->GetPartitions()[piPrev]->ShardIdx;

                errStr = TStringBuilder()
                    << "Partitions are not consecutive at index " << i << " : #" << piPrev << "(" << context.SS->ShardInfos[shardIdxPrev].TabletID << ")"
                    << " then #" << pi << "(" << context.SS->ShardInfos[shardIdx].TabletID << ")";
                return false;
            }
        }

        TString firstRangeBegin;
        if (srcPartitionIdxs[0] != 0) {
            // Take the end of previous shard
            firstRangeBegin = tableInfo->GetPartitions()[srcPartitionIdxs[0]-1]->EndOfRange;
        } else {
            TVector<TCell> firstKey;
            ui32 keyColCount = 0;
            for (const auto& col : tableInfo->Columns) {
                if (col.second.IsKey()) {
                    ++keyColCount;
                }
            }
            // Or start from (NULL, NULL, .., NULL)
            firstKey.resize(keyColCount);
            firstRangeBegin = TSerializedCellVec::Serialize(firstKey);
        }

        op.SplitDescription = std::make_shared<NKikimrTxDataShard::TSplitMergeDescription>();
        // Fill src shards
        TString prevRangeEnd = firstRangeBegin;
        for (ui64 pi : srcPartitionIdxs) {
            auto* srcRange = op.SplitDescription->AddSourceRanges();
            auto shardIdx = tableInfo->GetPartitions()[pi]->ShardIdx;
            srcRange->SetShardIdx(ui64(shardIdx.GetLocalId()));
            srcRange->SetTabletID(ui64(context.SS->ShardInfos[shardIdx].TabletID));
            srcRange->SetKeyRangeBegin(prevRangeEnd);
            TString rangeEnd = tableInfo->GetPartitions()[pi]->EndOfRange;
            srcRange->SetKeyRangeEnd(rangeEnd);
            prevRangeEnd = rangeEnd;
        }

        // Fill dst shard
        TShardInfo datashardInfo = TShardInfo::DataShardInfo(txId, pathId);
        datashardInfo.BindedChannels = channels;

        auto idx = context.SS->RegisterShardInfo(datashardInfo);

        ui64 lastSrcPartition = srcPartitionIdxs.back();
        TString lastRangeEnd = tableInfo->GetPartitions()[lastSrcPartition]->EndOfRange;

        TTxState::TShardOperation dstShardOp(idx, ETabletType::DataShard, TTxState::CreateParts);
        dstShardOp.RangeEnd = lastRangeEnd;
        op.Shards.push_back(dstShardOp);

        auto* dstRange = op.SplitDescription->AddDestinationRanges();
        dstRange->SetShardIdx(ui64(idx.GetLocalId()));
        dstRange->SetKeyRangeBegin(firstRangeBegin);
        dstRange->SetKeyRangeEnd(lastRangeEnd);

        return true;
    }

    bool AllocateDstForSplit(
            const NKikimrSchemeOp::TSplitMergeTablePartitions& info,
            TTxId txId,
            const TPathId& pathId,
            ui64 srcPartitionIdx,
            const TTableInfo::TCPtr tableInfo,
            TTxState& op,
            const TChannelsBindings& channels,
            TString& errStr,
            TOperationContext& context)
    {
        // n split points produce n+1 parts
        ui64 count = info.SplitBoundarySize() + 1;
        if (count == 1) {
            errStr = "No split boundaries specified";
            return false;
        }

        auto srcShardIdx = tableInfo->GetPartitions()[srcPartitionIdx]->ShardIdx;

        if (tableInfo->GetExpectedPartitionCount() + count - 1 > tableInfo->GetMaxPartitionsCount() &&
            !tableInfo->IsForceSplitBySizeShardIdx(srcShardIdx, context.SS->GetSplitMergeSettings()))
        {
            errStr = "Reached MaxPartitionsCount limit: " + ToString(tableInfo->GetMaxPartitionsCount());
            return false;
        }

        TShardInfo datashardInfo = TShardInfo::DataShardInfo(txId, pathId);
        datashardInfo.BindedChannels = channels;

        // Build vector of key column types
        TVector<NScheme::TTypeInfo> keyColTypeIds;
        for (const auto& col : tableInfo->Columns) {
            if (!col.second.IsKey())
                continue;
            size_t keyIdx = col.second.KeyOrder;
            keyColTypeIds.resize(Max(keyColTypeIds.size(), keyIdx+1));
            keyColTypeIds[keyIdx] = col.second.PType;
        }

        TVector<TString> rangeEnds;
        if (!TSchemeShard::FillSplitPartitioning(rangeEnds, keyColTypeIds, info.GetSplitBoundary(), errStr)) {
            return false;
        }

        // Last dst shard ends where src shard used to end
        rangeEnds.push_back(tableInfo->GetPartitions()[srcPartitionIdx]->EndOfRange);

        op.SplitDescription = std::make_shared<NKikimrTxDataShard::TSplitMergeDescription>();
        auto* srcRange = op.SplitDescription->AddSourceRanges();
        srcRange->SetShardIdx(ui64(srcShardIdx.GetLocalId()));
        srcRange->SetTabletID(ui64(context.SS->ShardInfos[srcShardIdx].TabletID));
        srcRange->SetKeyRangeEnd(tableInfo->GetPartitions()[srcPartitionIdx]->EndOfRange);

        // Check that ranges are sorted in ascending order
        // The parsed cells point directly into the source buffers
        // (rangeEnds elements and EndOfRange), which are alive and
        // unmodified for the whole scope of this check.
        TVector<TCell> prevKey;
        TVector<TCell> key;
        if (srcPartitionIdx != 0) {
            // Take the end of previous shard
            Y_ENSURE(TSerializedCellVec::TryParseCells(
                tableInfo->GetPartitions()[srcPartitionIdx-1]->EndOfRange, prevKey));
        } else {
            // Or start from (NULL, NULL, .., NULL)
            prevKey.resize(keyColTypeIds.size());
        }
        TString firstRangeBegin = TSerializedCellVec::Serialize(prevKey);
        srcRange->SetKeyRangeBegin(firstRangeBegin);

        for (ui32 i = 0; i < rangeEnds.size(); ++i) {
            Y_ENSURE(TSerializedCellVec::TryParseCells(rangeEnds[i], key));
            if (CompareBorders<true, true>(prevKey, key, true, true, keyColTypeIds) >= 0) {
                errStr = Sprintf("Partition ranges are not sorted at index %u", i);
                return false;
            }
            prevKey.swap(key);
        }

        // Allocate new datashard ids
        TString rangeBegin = firstRangeBegin;
        for (ui64 i = 0; i < count; ++i) {
            const auto idx = context.SS->RegisterShardInfo(datashardInfo);

            TString rangeEnd = rangeEnds[i];
            TTxState::TShardOperation dstShardOp(idx, ETabletType::DataShard, TTxState::CreateParts);
            dstShardOp.RangeEnd = rangeEnd;
            op.Shards.push_back(dstShardOp);

            auto* dstRange = op.SplitDescription->AddDestinationRanges();
            dstRange->SetShardIdx(ui64(idx.GetLocalId()));
            dstRange->SetKeyRangeBegin(rangeBegin);
            dstRange->SetKeyRangeEnd(rangeEnd);

            rangeBegin = rangeEnd;
        }

        return true;
    }

    bool AllocateDstForOneToOne(
            const NKikimrSchemeOp::TSplitMergeTablePartitions& info,
            TTxId txId,
            const TPathId& pathId,
            const TVector<ui64>& srcPartitionIdxs,
            const TTableInfo::TCPtr tableInfo,
            TTxState& op,
            const TChannelsBindings& channels,
            TString& errStr,
            TOperationContext& context)
    {
        Y_UNUSED(errStr);

        // 1 source shard is split/merged into 1 shard
        Y_ABORT_UNLESS(srcPartitionIdxs.size() == 1);
        Y_ABORT_UNLESS(info.SplitBoundarySize() == 0);

        TString firstRangeBegin;
        if (srcPartitionIdxs[0] != 0) {
            // Take the end of previous shard
            firstRangeBegin = tableInfo->GetPartitions()[srcPartitionIdxs[0]-1]->EndOfRange;
        } else {
            TVector<TCell> firstKey;
            ui32 keyColCount = 0;
            for (const auto& col : tableInfo->Columns) {
                if (col.second.IsKey()) {
                    ++keyColCount;
                }
            }
            // Or start from (NULL, NULL, .., NULL)
            firstKey.resize(keyColCount);
            firstRangeBegin = TSerializedCellVec::Serialize(firstKey);
        }

        op.SplitDescription = std::make_shared<NKikimrTxDataShard::TSplitMergeDescription>();
        // Fill src shards
        TString prevRangeEnd = firstRangeBegin;
        for (ui64 pi : srcPartitionIdxs) {
            auto* srcRange = op.SplitDescription->AddSourceRanges();
            auto shardIdx = tableInfo->GetPartitions()[pi]->ShardIdx;
            srcRange->SetShardIdx(ui64(shardIdx.GetLocalId()));
            srcRange->SetTabletID(ui64(context.SS->ShardInfos[shardIdx].TabletID));
            srcRange->SetKeyRangeBegin(prevRangeEnd);
            TString rangeEnd = tableInfo->GetPartitions()[pi]->EndOfRange;
            srcRange->SetKeyRangeEnd(rangeEnd);
            prevRangeEnd = rangeEnd;
        }

        // Fill dst shard
        TShardInfo datashardInfo = TShardInfo::DataShardInfo(txId, pathId);
        datashardInfo.BindedChannels = channels;

        auto idx = context.SS->RegisterShardInfo(datashardInfo);

        ui64 lastSrcPartition = srcPartitionIdxs.back();
        TString lastRangeEnd = tableInfo->GetPartitions()[lastSrcPartition]->EndOfRange;

        TTxState::TShardOperation dstShardOp(idx, ETabletType::DataShard, TTxState::CreateParts);
        dstShardOp.RangeEnd = lastRangeEnd;
        op.Shards.push_back(dstShardOp);

        auto* dstRange = op.SplitDescription->AddDestinationRanges();
        dstRange->SetShardIdx(ui64(idx.GetLocalId()));
        dstRange->SetKeyRangeBegin(firstRangeBegin);
        dstRange->SetKeyRangeEnd(lastRangeEnd);

        return true;
    }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto& info = Transaction.GetSplitMergeTablePartitions();
        const ui64 dstCount = info.SplitBoundarySize() + 1;
        const ui64 srcCount = info.SourceTabletIdSize();

        TPathId pathId = InvalidPathId;
        if (info.HasTableOwnerId()) {
            pathId = TPathId(TOwnerId(info.GetTableOwnerId()),
                             TLocalPathId(info.GetTableLocalId()));
        } else if (info.HasTableLocalId()) {
            pathId = context.SS->MakeLocalId(TLocalPathId(info.GetTableLocalId()));
        }

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"tablePath", info.GetTablePath()},
            {"tableId", pathId},
            {"request", info.ShortDebugString()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        auto setResultError = [&](NKikimrScheme::EStatus status, const TString& error) {
            result->SetError(status, error);
            YDB_LOG_WARN_CTX(context.Ctx, "Propose failed",
                {"status", status},
                {"error", error},
                {"tablePath", info.GetTablePath()},
                {"tableId", pathId},
                {"request", info.ShortDebugString()},
            );
        };

        TString errStr;

        if (!info.HasTablePath() && !info.HasTableLocalId()) {
            errStr = "Neither table name nor pathId in SplitMergeInfo";
            setResultError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }

        TPath path = pathId
            ? TPath::Init(pathId, context.SS)
            : TPath::Resolve(info.GetTablePath(), context.SS);
        if (path.IsResolved() && context.SS->IsDatabaseFreezeBlocking(path.Base()->PathId)) {
            setResultError(NKikimrScheme::StatusPreconditionFailed, "Database is frozen for partitioning changes");
            return result;
        }
        {
            TPath::TChecker checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .IsTable()
                .NotUnderOperation();

            if (checks) {
                if (dstCount >= srcCount) { //allow over commit for merge
                    checks
                        .ShardsLimit(dstCount)
                        .PathShardsLimit(dstCount);
                }
            }

            if (!checks) {
                setResultError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            setResultError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        if (!context.SS->CheckLocks(path.Base()->PathId, Transaction, errStr)) {
            setResultError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        Y_ABORT_UNLESS(context.SS->Tables.contains(path.Base()->PathId));
        TTableInfo::TCPtr tableInfo = context.SS->Tables.at(path.Base()->PathId);
        Y_ABORT_UNLESS(tableInfo);

        if (tableInfo->IsBackup) {
            TString errMsg = TStringBuilder()
                << "cannot split/merge backup table " << info.GetTablePath();
            setResultError(NKikimrScheme::StatusInvalidParameter, errMsg);
            return result;
        }

        if (tableInfo->IsRestore) {
            TString errMsg = TStringBuilder()
                << "cannot split/merge restore table " << info.GetTablePath();
            setResultError(NKikimrScheme::StatusInvalidParameter, errMsg);
            return result;
        }

        // Duplication check: no internal path produces duplicates,
        // but manual request via ydb cli can contain anything.
        {
            THashSet<ui64> seen;
            for (const auto i : info.GetSourceTabletId()) {
                if (!seen.insert(i).second) {
                    TString errMsg = TStringBuilder() << "Duplicate SourceTabletId: " << i;
                    setResultError(NKikimrScheme::StatusInvalidParameter, errMsg);
                    return result;
                }
            }
        }

        TVector<ui64> srcPartitionIdxs;
        i64 totalSrcPartCount = 0;
        for (ui32 si = 0; si < info.SourceTabletIdSize(); ++si) {
            auto srcTabletId = TTabletId(info.GetSourceTabletId(si));
            auto srcShardIdx = context.SS->GetShardIdx(srcTabletId);
            if (!srcShardIdx) {
                TString errMsg = TStringBuilder() << "Unknown SourceTabletId: " << srcTabletId;
                setResultError(NKikimrScheme::StatusInvalidParameter, errMsg);
                return result;
            }

            if (!context.SS->ShardInfos.contains(srcShardIdx)) {
                TString errMsg = TStringBuilder()
                    << "shard doesn't present at schemeshard at all"
                    << ", tablet: " << srcTabletId
                    << ", srcShardIdx: " << srcShardIdx
                    << ", pathId: " << path.Base()->PathId;
                setResultError(NKikimrScheme::StatusInvalidParameter, errMsg);
                return result;
            }

            const auto* partition = tableInfo->GetPartitionStore().FindPtr(srcShardIdx);

            if (partition == nullptr) {
                TString errMsg = TStringBuilder()
                    << "shard doesn't present at schemeshard at table"
                    << ", tablet: " << srcTabletId
                    << ", srcShardIdx: " << srcShardIdx
                    << ", pathId: " << path.Base()->PathId;
                setResultError(NKikimrScheme::StatusInvalidParameter, errMsg);
                return result;
            }

            if (context.SS->ShardInfos.FindPtr(srcShardIdx)->PathId != path.Base()->PathId) {
                TString errMsg = TStringBuilder() << "TabletId " << srcTabletId << " is not a partition of table " << info.GetTablePath();
                setResultError(NKikimrScheme::StatusInvalidParameter, errMsg);
                return result;
            }


            if (context.SS->ShardIsUnderSplitMergeOp(srcShardIdx)) {
                TString errMsg = TStringBuilder() << "TabletId " << srcTabletId << " is already in process of split";
                setResultError(NKikimrScheme::StatusMultipleModifications, errMsg);
                return result;
            }

            // Read from the live node-level control (not the drift-delayed
            // snapshot): -1 means "no part-count limit and no Ready-state
            // requirement", and tests set it right before proposing.
            if (i64(context.SS->SplitSettingsICBControls.SplitMergePartCountLimit) != -1) {
                const auto* stats = tableInfo->GetStats().PartitionStats.FindPtr(srcShardIdx);
                if (!stats || stats->ShardState != NKikimrTxDataShard::Ready) {
                    TString errMsg = TStringBuilder() << "Src TabletId " << srcTabletId << " is not in Ready state";
                    setResultError(NKikimrScheme::StatusNotAvailable, errMsg);
                    return result;
                }

                totalSrcPartCount += stats->PartCount;
            }

            const auto pi = partition->Position;
            Y_VERIFY_S(pi < tableInfo->GetPartitions().size(), "pi: " << pi << " partitions.size: " << tableInfo->GetPartitions().size());
            srcPartitionIdxs.push_back(pi);
        }

        if (i64(context.SS->SplitSettingsICBControls.SplitMergePartCountLimit) != -1 &&
            totalSrcPartCount >= ui64(context.SS->SplitSettingsICBControls.SplitMergePartCountLimit))
        {
            setResultError(NKikimrScheme::StatusNotAvailable,
                             Sprintf("Split/Merge operation involves too many parts: %" PRIu64, totalSrcPartCount));

            YDB_LOG_CRIT_CTX(context.Ctx, "Cannot start split/merge operation: the operation involves too many src parts",
                {"tablePath", info.GetTablePath()},
                {"tableId", path.Base()->PathId},
                {"srcPartCount", totalSrcPartCount},
            );
            return result;
        }

        if (srcPartitionIdxs.empty()) {
            setResultError(NKikimrScheme::StatusInvalidParameter, TStringBuilder() << "No source partitions specified for split/merge TxId " << OperationId.GetTxId());
            return result;
        }

        TChannelsBindings channelsBinding;

        bool storePerShardConfig = false;
        NKikimrSchemeOp::TPartitionConfig perShardConfig;

        if (context.SS->IsStorageConfigLogic(tableInfo)) {
            TVector<TStorageRoom> storageRooms;
            THashMap<ui32, ui32> familyRooms;
            storageRooms.emplace_back(0);

            if (!context.SS->GetBindingsRooms(path.GetPathIdForDomain(), tableInfo->PartitionConfig(), storageRooms, familyRooms, channelsBinding, errStr)) {
                errStr = TString("database doesn't have required storage pools to create tablet with storage config, details: ") + errStr;
                setResultError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }

            storePerShardConfig = true;
            for (const auto& room : storageRooms) {
                perShardConfig.AddStorageRooms()->CopyFrom(room);
            }
            for (const auto& familyRoom : familyRooms) {
                auto* protoFamily = perShardConfig.AddColumnFamilies();
                protoFamily->SetId(familyRoom.first);
                protoFamily->SetRoom(familyRoom.second);
            }
        } else if (context.SS->IsCompatibleChannelProfileLogic(path.GetPathIdForDomain(), tableInfo)) {
            if (!context.SS->GetChannelsBindings(path.GetPathIdForDomain(), tableInfo, channelsBinding, errStr)) {
                setResultError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
        }

        TTxState op;

        op.TxType = TTxState::TxSplitTablePartition;
        op.TargetPathId = path.Base()->PathId;
        op.State = TTxState::CreateParts;

        // Fill Src shards for tx
        for (ui64 pi : srcPartitionIdxs) {
            auto srcShardIdx = tableInfo->GetPartitions()[pi]->ShardIdx;
            op.Shards.emplace_back(srcShardIdx, ETabletType::DataShard, TTxState::TransferData);
        }

        if (srcPartitionIdxs.size() == 1 && dstCount > 1) {
            // This is Split operation, allocate new shards for split Dsts
            if (!AllocateDstForSplit(info, OperationId.GetTxId(), path.Base()->PathId, srcPartitionIdxs[0], tableInfo, op, channelsBinding, errStr, context)) {
                setResultError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
        } else if (dstCount == 1 && srcPartitionIdxs.size() > 1) {
            // This is merge, allocate 1 Dst shard
            if (!AllocateDstForMerge(info, OperationId.GetTxId(), path.Base()->PathId, srcPartitionIdxs, tableInfo, op, channelsBinding, errStr, context)) {
                setResultError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
        } else if (srcPartitionIdxs.size() == 1 && dstCount == 1 && info.GetAllowOneToOneSplitMerge()) {
            // This is one-to-one split/merge
            if (!AllocateDstForOneToOne(info, OperationId.GetTxId(), path.Base()->PathId, srcPartitionIdxs, tableInfo, op, channelsBinding, errStr, context)) {
                setResultError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
        } else {
            setResultError(NKikimrScheme::StatusInvalidParameter, "Invalid request: only 1->N or N->1 are supported");
            return result;
        }

        // The description and the op's shard list are born together (the
        // src loop above, the dst loops in the Allocate* helpers) and must
        // stay set-equal for the op's lifetime: persisted atomically below,
        // immutable since - a restart shuffles the Shards order, not the
        // set. Staging binds per range, so this equality keeps it aligned
        // with the shards the op waits on.
        Y_ABORT_UNLESS(op.SplitDescription);
        const auto& splitDescription = *op.SplitDescription;
        {
            // Srcs are keyed by tablet id: the ranges' ShardIdx field is
            // local-only, and local ids can collide across generations (a
            // migrated shard vs a locally allocated one); tablet ids cannot.
            // Dst ranges carry no tablet id yet (TConfigureParts fills it),
            // but dst locals are freshly allocated by this schemeshard -
            // unique by construction.
            THashSet<ui64> srcTablets;
            srcTablets.reserve(splitDescription.SourceRangesSize());
            for (const auto& range : splitDescription.GetSourceRanges()) {
                srcTablets.insert(range.GetTabletID());
            }
            ui64 srcOps = 0;
            for (const auto& shard : op.Shards) {
                if (shard.Operation != TTxState::TransferData) {
                    continue;
                }

                Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shard.Idx));
                const ui64 tabletId = ui64(context.SS->ShardInfos[shard.Idx].TabletID);
                ++srcOps;
                Y_ABORT_UNLESS(srcTablets.contains(tabletId), "Op shard tablet %" PRIu64 " is missing from SourceRanges", tabletId);
            }
            Y_ABORT_UNLESS(srcOps == srcTablets.size(), "SourceRanges do not match the op's src shards");

            THashSet<ui64> dstLocals;
            dstLocals.reserve(splitDescription.DestinationRangesSize());
            for (const auto& range : splitDescription.GetDestinationRanges()) {
                dstLocals.insert(range.GetShardIdx());
            }
            ui64 dstOps = 0;
            for (const auto& shard : op.Shards) {
                if (shard.Operation != TTxState::CreateParts) {
                    continue;
                }

                const ui64 localId = ui64(shard.Idx.GetLocalId());
                ++dstOps;
                Y_ABORT_UNLESS(dstLocals.contains(localId), "Op shard %" PRIu64 " is missing from DestinationRanges", localId);
            }
            Y_ABORT_UNLESS(dstOps == dstLocals.size(), "DestinationRanges do not match the op's dst shards");
        }

        ///////////
        /// Accept operation
        ///

        //NOTE: No MemChanges.Grab* calls are made here: TSplitMerge::Propose() has no
        // failure paths after this point, so AbortOperationPropose / UnDo() will
        // never be triggered for these objects.
        // AbortUnsafe() (triggered by TDropForceUnsafe) handles its own rollback
        // by performing the inverse in-memory operations directly.
        context.DbChanges.PersistTxState(OperationId);
        for (const auto& shard : op.Shards) {
            context.DbChanges.PersistShard(shard.Idx);
        }

        TTableInfo::TPtr mutableTableInfo = context.SS->Tables.at(path->PathId);

        mutableTableInfo->RegisterSplitMergeOp(OperationId, op);

        // CreateTx acquires the path refs; move the prepared fields instead of
        // the whole state so the refs are acquired exactly once.
        auto& txState = context.SS->CreateTx(OperationId, TTxState::TxSplitTablePartition, path->PathId);
        txState.State = op.State;
        txState.Shards = std::move(op.Shards);
        txState.SplitDescription = std::move(op.SplitDescription);
        // LoadSplitLineage is internal-only: ignore it in client (non-internal) proposes so
        // external callers cannot deepen the by-load lineage of their partitions.
        txState.LoadSplitLineage = Transaction.GetInternal() && info.GetLoadSplitLineage();
        context.OnComplete.ActivateTx(OperationId);

        for (const auto& shard : txState.Shards) {
            Y_ABORT_UNLESS(shard.Operation == TTxState::TransferData || shard.Operation == TTxState::CreateParts);
            // Add new (DST) shards to the list of all shards and update LastTxId for the old (SRC) shards
            Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shard.Idx));
            TShardInfo& shardInfo = context.SS->ShardInfos[shard.Idx];
            shardInfo.CurrentTxId = OperationId.GetTxId();

            if (shard.Operation == TTxState::CreateParts) {
                if (storePerShardConfig) {
                    mutableTableInfo->PerShardPartitionConfig[shard.Idx].CopyFrom(perShardConfig);
                }
            }
        }

        path.DomainInfo()->AddInternalShards(txState, context.SS); //allow over commit for merge
        path->IncShardsInside(dstCount);

        SetState(NextState());

        YDB_LOG_NOTICE_CTX(context.Ctx, "Propose accepted",
            {"tablePath", info.GetTablePath()},
            {"tableId", pathId},
            {"op", txState.SplitDescription->ShortDebugString()},
            {"request", info.ShortDebugString()},
        );

        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT("no AbortPropose for TSplitMerge");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TSplitMerge AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        TPathId pathId = txState->TargetPathId;
        Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
        TTableInfo::TPtr tableInfo = context.SS->Tables.at(pathId);
        Y_ABORT_UNLESS(tableInfo);

        // Undo the in-memory changes made by Propose() using inverse operations.
        //
        // Dst shards are left in ShardInfos (with their InternalShards / ShardsInside
        // tracking intact) so that:
        //   1. TDropForceUnsafe::CollectAllShards() can find and schedule them for
        //      tablet deletion via Hive.
        //   2. TTxDeleteTabletReply will call RemoveInternalShard / DecShardsInside
        //      when the deletion completes, keeping the counters consistent.
        for (const auto& shard : txState->Shards) {
            if (shard.Operation == TTxState::TransferData) {
                // Src shard: restore CurrentTxId to InvalidTxId so the shard is
                // no longer considered "under operation".
                Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shard.Idx));
                context.SS->ShardInfos[shard.Idx].CurrentTxId = InvalidTxId;
            }
            // Dst shards (CreateParts): leave everything as-is; TTxDeleteTabletReply
            // will clean up InternalShards, ShardsInside, and ShardInfos entries.
        }

        tableInfo->AbortSplitMergeOp(OperationId);

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateSplitMerge(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TSplitMerge>(id, tx);
}

ISubOperation::TPtr CreateSplitMerge(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TSplitMerge>(id, state);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
