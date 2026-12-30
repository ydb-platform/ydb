#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard__operation_states.h"
#include "schemeshard__operation_copy_table.h"  // for TShardProposal and TShardProposalInputs
#include "schemeshard_cdc_stream_common.h"
#include "schemeshard_impl.h"
#include "schemeshard_tx_infly.h"
#include "schemeshard__tenant_shred_manager.h"

#include <ydb/core/base/subdomain.h>
#include <ydb/core/mind/hive/hive.h>

#include <util/generic/algorithm.h>

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

// CopyTable ConfigureParts proposal building on plain-data TShardProposalInputs
// (see schemeshard__operation_copy_table.h), so it runs without a live SchemeShard tablet.
namespace NKikimr::NSchemeShard::NCopyTable {



// Tablet-free wrapper over the shared fill pipeline
// (schemeshard_table_description.h): computes the partition range and applies
// the schema version.
void FillTableDescription(
    TTableInfo& tableInfo, ui32 partitionIdx, ui64 schemaVersion,
    const TString& path, const TString& name, TPathId pathId,
    NKikimrSchemeOp::TTableDescription* tableDescr,
    const NKikimrSchemeOp::TTableDescription* descriptionPatch,
    const NKikimrSchemeOp::TTableDescription* childrenTemplate
) {
    TString rangeBegin = (partitionIdx != 0)
        ? tableInfo.GetPartitions()[partitionIdx-1]->EndOfRange
        : TString();
    TString rangeEnd = tableInfo.GetPartitions()[partitionIdx]->EndOfRange;

    // For uniform partitioning we include range start and exclude range end
    FillTableDescriptionForShardIdx(
        {
            .TableInfo = tableInfo,
            .ShardIdx = tableInfo.GetPartitions()[partitionIdx]->ShardIdx,
            .RangeBegin = std::move(rangeBegin),
            .RangeEnd = std::move(rangeEnd),
            .RangeBeginInclusive = true,
            .RangeEndInclusive = false,
            .DescriptionPatch = descriptionPatch,
            .ChildrenTemplate = childrenTemplate,
            .Path = path,
            .Name = name,
            .PathId = pathId,
        },
        tableDescr
    );
    tableDescr->SetTableSchemaVersion(schemaVersion);
}

// The event envelope: all Record fields except TxBody, filled by the
// body-less TEvProposeTransaction constructor (datashard.h) and serialized
// once per pass; every staged message references it by refcount.
static TString BuildEnvelopeRecord(
    ui64 selfTabletId,
    const TActorId& selfId,
    TTxId txId,
    const NKikimrSubDomains::TProcessingParams& processingParams,
    ui64 subDomainPathId
) {
    auto ev = MakeHolder<TEvDataShard::TEvProposeTransaction>(
        NKikimrTxDataShard::TX_KIND_SCHEME, selfTabletId, selfId,
        ui64(txId), processingParams
    );
    if (subDomainPathId) {
        ev->Record.SetSubDomainPathId(subDomainPathId);
    }
    return ev->Record.SerializeAsString();
}

TRcBuf MakeTxBodyOpener(ui64 bodySize) {
    TString buf;
    {
        google::protobuf::io::StringOutputStream stream(&buf);
        google::protobuf::io::CodedOutputStream coded(&stream);
        coded.WriteTag((NKikimrTxDataShard::TEvProposeTransaction::kTxBodyFieldNumber << 3) | 0x02);
        coded.WriteVarint64(bodySize);
    }
    return MakePipeMessageFragment(std::move(buf));
}

namespace {

// A "piece" is a serialized TFlatSchemeTransaction; concatenating pieces of the
// common part and the per-partition delta inside the TxBody region merges them
// on parse (repeated fields concatenate, scalars last-win, message fields
// merge). The delta must contain no repeated fields present in the common
// part, and PartitionConfig must live in the delta only (a duplicated message
// field merges instead of overriding).
void SerializePiece(TString& out, NKikimrTxDataShard::TFlatSchemeTransaction& t) {
    out.clear();
    Y_PROTOBUF_SUPPRESS_NODISCARD t.SerializeToString(&out);
}

// Shared body of the dst proposal: the CreateTable description minus the
// per-partition fields (supplied by the delta), the ReceiveSnapshot table id
// (the ReceiveFrom list is per-partition) and the SeqNo.
TString BuildDstBodyCommon(const TShardProposalInputs& in) {
    NKikimrTxDataShard::TFlatSchemeTransaction t;
    auto* createTable = t.MutableCreateTable();
    // Partition 0's full description minus the delta fields; PartitionConfig is
    // emitted by the delta only (a duplicated message field merges on parse).
    // The dst-specific enrichments (HNSW identity, children) are applied by the
    // shared pipeline from the inputs.
    FillTableDescription(
        in.DstTable, 0, in.DstSchemaVersion, in.DstPath, in.DstName, in.TargetPathId, createTable,
        &in.DstDescriptionPatch, &in.DstChildrenTemplate
    );
    createTable->ClearPartitionConfig();
    createTable->ClearPartitionRangeBegin();
    createTable->ClearPartitionRangeEnd();
    createTable->ClearPartitionRangeBeginIsInclusive();
    createTable->ClearPartitionRangeEndIsInclusive();
    createTable->ClearTableSchemaVersion();

    // The impl table of an async index must learn its role at creation
    // (IsAsyncIndexImplTable): its datashards apply the collected index calls.
    if (in.DstIsAsyncIndexImpl) {
        t.MutableAsyncIndexInfo();
    }

    auto* snapshot = t.MutableReceiveSnapshot();
    snapshot->SetTableId_Deprecated(in.TargetPathId.LocalPathId);
    snapshot->MutableTableId()->SetOwnerId(in.TargetPathId.OwnerId);
    snapshot->MutableTableId()->SetTableId(in.TargetPathId.LocalPathId);

    TSchemeShard::FillSeqNo(t, in.SeqNo);

    TString piece;
    SerializePiece(piece, t);
    return piece;
}

// Shared body of the src proposal: SendSnapshot + ReadOnly for a plain copy, or
// CreateIncrementalBackupSrc with the drop/create notices for an incremental
// backup (the SendTo shard is per-partition), plus the SeqNo.
TString BuildSrcBodyCommon(const TShardProposalInputs& in) {
    NKikimrTxDataShard::TFlatSchemeTransaction t;
    if (in.UseIncrementalBackup) {
        auto& combined = *t.MutableCreateIncrementalBackupSrc();
        auto& snapshot = *combined.MutableSendSnapshot();
        snapshot.SetTableId_Deprecated(in.SourcePathId.LocalPathId);
        snapshot.MutableTableId()->SetOwnerId(in.SourcePathId.OwnerId);
        snapshot.MutableTableId()->SetTableId(in.SourcePathId.LocalPathId);

        const bool hasDrop = !in.StreamsToDrop.empty();
        const bool hasCreate = (in.CdcPathId != InvalidPathId);

        if (hasDrop) {
            auto& dropNotice = *combined.MutableDropCdcStreamNotice();
            in.SourcePathId.ToProto(dropNotice.MutablePathId());
            dropNotice.SetTableSchemaVersion(in.CoordVersion);

            for (const auto& id : in.StreamsToDrop) {
                id.ToProto(dropNotice.AddStreamPathId());
            }
        }

        if (hasCreate) {
            *combined.MutableCreateCdcStreamNotice() = in.CreateCdcNotice;
            combined.MutableCreateCdcStreamNotice()->SetTableSchemaVersion(in.CoordVersion);
        }
    } else {
        auto& snapshot = *t.MutableSendSnapshot();
        snapshot.SetTableId_Deprecated(in.SourcePathId.LocalPathId);
        snapshot.MutableTableId()->SetOwnerId(in.SourcePathId.OwnerId);
        snapshot.MutableTableId()->SetTableId(in.SourcePathId.LocalPathId);
        t.SetReadOnly(true);
    }

    TSchemeShard::FillSeqNo(t, in.SeqNo);

    TString piece;
    SerializePiece(piece, t);
    return piece;
}

// Per-partition dst CreateTable delta: the shard's range, schema version and
// the full (possibly per-shard-patched) PartitionConfig.
void BuildCreateTableDelta(const TShardProposalInputs& in, ui32 partitionIdx, NKikimrTxDataShard::TFlatSchemeTransaction& t) {
    auto* delta = t.MutableCreateTable();

    TString rangeBegin = (partitionIdx != 0)
        ? in.DstTable.GetPartitions()[partitionIdx-1]->EndOfRange
        : SerializeNullKey(in.DstTable.KeyColumnIds.size());
    delta->SetPartitionRangeBegin(std::move(rangeBegin));
    delta->SetPartitionRangeEnd(in.DstTable.GetPartitions()[partitionIdx]->EndOfRange);
    delta->SetPartitionRangeBeginIsInclusive(true);
    delta->SetPartitionRangeEndIsInclusive(false);
    delta->SetTableSchemaVersion(in.DstSchemaVersion);

    // Per-shard partition config for new-style shards. Emitted in the delta
    // only: a duplicated message field would merge on parse.
    if (const auto* patch = in.DstTable.PerShardPartitionConfig.FindPtr(in.DstTable.GetPartitions()[partitionIdx]->ShardIdx);
        patch || in.DstTable.TableDescription.HasPartitionConfig())
    {
        // The delta carries the cache config: project the tier model into
        // datashard-visible column families exactly like the member
        // FillTableDescriptionForShardIdx does for the shipped description.
        FillPartitionConfigFromCache(
            delta->MutablePartitionConfig(),
            in.DstTable,
            in.DstTable.GetPartitions()[partitionIdx]->ShardIdx
        );
    }
}

}

TVector<TShardProposal> BuildConfigurePartsProposals(const TShardProposalInputs& in) {
    const auto& srcPartitions = in.SrcTable.GetPartitions();
    const auto& dstPartitions = in.DstTable.GetPartitions();

    TVector<TShardProposal> proposals;
    if (dstPartitions.empty()) {
        return proposals;
    }
    proposals.reserve(dstPartitions.size() * 2);

    // Shared per-pass fragments: the event envelope (Record fields sans TxBody)
    // and the body common part. Every staged message references them by
    // refcount (see the lifecycle comment in schemeshard__pipe_messages.h).
    //NOTE: SubDomainPathId is set on dst proposals only - inherited behavior of the
    // pre-fragments code; src proposals never carry it.
    const TRcBuf dstEnvelope = MakePipeMessageFragment(BuildEnvelopeRecord(
        in.SelfTabletId, in.SelfId, in.TxId, in.DstProcessingParams, in.DstSubDomainPathId
    ));
    const TRcBuf srcEnvelope = MakePipeMessageFragment(BuildEnvelopeRecord(
        in.SelfTabletId, in.SelfId, in.TxId, in.DstProcessingParams, 0
    ));
    const TRcBuf dstBodyCommon = MakePipeMessageFragment(BuildDstBodyCommon(in));
    const TRcBuf srcBodyCommon = MakePipeMessageFragment(BuildSrcBodyCommon(in));

    // Scratch message on a per-call arena: Clear() between partitions keeps the
    // allocated string storage instead of freeing and reallocating it.
    google::protobuf::Arena arena;
    auto* scratchTx = google::protobuf::Arena::CreateMessage<NKikimrTxDataShard::TFlatSchemeTransaction>(&arena);
    TString scratch;

    for (ui32 i = 0; i < dstPartitions.size(); ++i) {
        const TShardIdx srcShardIdx = srcPartitions[i]->ShardIdx;
        const TTabletId srcDatashardId = in.ShardToTablet(srcShardIdx);
        const TShardIdx dstShardIdx = dstPartitions[i]->ShardIdx;
        const TTabletId dstDatashardId = in.ShardToTablet(dstShardIdx);

        // Dst "CreateTable + ReceiveParts" proposal: envelope | TxBody opener |
        // common body | delta (CreateTable delta + ReceiveFrom).
        {
            scratchTx->Clear();
            BuildCreateTableDelta(in, i, *scratchTx);
            scratchTx->MutableReceiveSnapshot()->AddReceiveFrom()->SetShard(ui64(srcDatashardId));
            SerializePiece(scratch, *scratchTx);

            TPipeMessageFragments fragments;
            fragments.Items.reserve(4);
            fragments.Items.push_back(dstEnvelope);
            fragments.Items.push_back(MakeTxBodyOpener(dstBodyCommon.GetSize() + scratch.size()));
            fragments.Items.push_back(dstBodyCommon);
            fragments.Items.push_back(MakePipeMessageFragment(std::move(scratch)));
            proposals.push_back({dstDatashardId, dstShardIdx, std::move(fragments)});
        }

        // Src "SendParts" / incremental-backup proposal: envelope | TxBody
        // opener | common body | delta (SendTo).
        {
            scratchTx->Clear();
            if (in.UseIncrementalBackup) {
                scratchTx->MutableCreateIncrementalBackupSrc()->MutableSendSnapshot()->AddSendTo()->SetShard(ui64(dstDatashardId));
            } else {
                scratchTx->MutableSendSnapshot()->AddSendTo()->SetShard(ui64(dstDatashardId));
            }
            SerializePiece(scratch, *scratchTx);

            TPipeMessageFragments fragments;
            fragments.Items.reserve(4);
            fragments.Items.push_back(srcEnvelope);
            fragments.Items.push_back(MakeTxBodyOpener(srcBodyCommon.GetSize() + scratch.size()));
            fragments.Items.push_back(srcBodyCommon);
            fragments.Items.push_back(MakePipeMessageFragment(std::move(scratch)));
            proposals.push_back({srcDatashardId, srcShardIdx, std::move(fragments)});
        }
    }

    return proposals;
}

}

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

void PrepareScheme(NKikimrSchemeOp::TTableDescription* schema, const TString& name, const TTableInfo::TPtr srcTableInfo, TOperationContext &context) {
    const NScheme::TTypeRegistry* typeRegistry = AppData(context.Ctx)->TypeRegistry;
    const bool tieringPolicySpecified = schema->GetPartitionConfig().HasTieringPolicy();

    NKikimrSchemeOp::TTableDescription completedSchema;
    context.SS->DescribeTable(*srcTableInfo, typeRegistry, true, &completedSchema);
    completedSchema.SetName(name);

    //inherit all from Src except PartitionConfig, PartitionConfig could be altered
    completedSchema.MutablePartitionConfig()->CopyFrom(schema->GetPartitionConfig());
    const auto& sourceTtl = srcTableInfo->TTLSettings();
    if (tieringPolicySpecified && AnyOf(sourceTtl.GetEnabled().GetTiers(),
            [](const auto& tier) { return tier.HasMoveToTier(); })) {
        // The destination policy replaces inherited cooling actions while DELETE
        // retains its source column, unit and threshold.
        auto* ttl = completedSchema.MutableTTLSettings();
        ttl->CopyFrom(sourceTtl);
        auto* settings = ttl->MutableEnabled();
        settings->ClearTiers();
        for (const auto& tier : sourceTtl.GetEnabled().GetTiers()) {
            if (!tier.HasMoveToTier()) {
                settings->AddTiers()->CopyFrom(tier);
            }
        }
        if (!settings->TiersSize()) {
            ttl->MutableDisabled();
        }
    }
    schema->Swap(&completedSchema);
    schema->SetSystemColumnNamesAllowed(true);
}

class TConfigureParts: public TSubOperationState {
    virtual const char* Name() const override final { return "TConfigureParts"; }

private:
    TOperationId OperationId;

    // This round is volatile, like the messages already bound to pipes. On
    // restart ProgressState builds fresh proposals for the entire copy.
    TVector<TShardProposal> Proposals;
    size_t NextProposal = 0;
    THashSet<TTabletId> InFlight;
    TMessageSeqNo SeqNo;
    ui32 Limit = 0;

    void Dispatch(TOperationContext& context) {
        while (NextProposal < Proposals.size() && (!Limit || InFlight.size() < Limit)) {
            auto& p = Proposals[NextProposal++];
            if (Limit) {
                InFlight.insert(p.TabletId);
            }
            YDB_LOG_DEBUG_CTX(context.Ctx, "Propose modify scheme on datashard",
                {"datashard", p.TabletId},
                {"shardIdx", p.ShardIdx},
                {"operationId", OperationId},
                {"seqNo", SeqNo},
            );

            context.OnComplete.BindMsgToPipe(OperationId, p.TabletId, p.ShardIdx,
                TEvDataShard::TEvProposeTransaction::EventType, std::move(p.Fragments)
            );
        }
        if (NextProposal == Proposals.size()) {
            // Once everything has been sent the common collector handles duplicates.
            TVector<TShardProposal>().swap(Proposals);
            InFlight.clear();
        }
    }

public:
    TConfigureParts(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, });
    }

    bool HandleReply(TEvDataShard::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

        if (!Proposals.empty() && ev->Get()->IsPrepared()) {
            if (!InFlight.erase(TTabletId(ev->Get()->Record.GetOrigin()))) {
                // A duplicate or a late reply for an unsent shard cannot free a slot.
                return false;
            }
            Dispatch(context);
        }

        return NTableState::CollectProposeTransactionResults(OperationId, ev, context);
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_DEBUG_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        txState->ClearShardsInProgress();

        Y_ABORT_UNLESS(txState->SourcePathId != InvalidPathId);
        Y_ABORT_UNLESS(txState->TargetPathId != InvalidPathId);
        const TTableInfo::TPtr srcTableInfo = *context.SS->Tables.FindPtr(txState->SourcePathId);
        const TTableInfo::TPtr dstTableInfo = *context.SS->Tables.FindPtr(txState->TargetPathId);

        Y_ABORT_UNLESS(srcTableInfo->GetPartitions().size() == dstTableInfo->GetPartitions().size(),
                 "CopyTable partition counts don't match");
        // CDC streams dropped by this operation; the same for all partitions.
        TVector<TPathId> streamsToDrop;

        TPath srcPath = TPath::Init(txState->SourcePathId, context.SS);
        for (const auto& [name, id] : srcPath.Base()->GetChildren()) {
            if (context.SS->PathsById.contains(id)) {
                auto childPath = context.SS->PathsById.at(id);
                if (childPath->IsCdcStream() &&
                    childPath->PathState == TPathElement::EPathState::EPathStateDrop &&
                    childPath->DropTxId == OperationId.GetTxId()) {
                    streamsToDrop.push_back(id);
                }
            }
        }

        const bool hasDrop = !streamsToDrop.empty();
        const bool hasCreate = (txState->CdcPathId != InvalidPathId);
        const bool useIncrementalBackup = hasDrop || hasCreate;

        // Coordinated version and AlterData persistence stay here:
        // proposal building must stay free of DB/mem changes.
        ui64 coordVersion = 0;
        NKikimrTxDataShard::TCreateCdcStreamNotice createCdcNotice;
        if (useIncrementalBackup) {
            auto srcTable = context.SS->Tables.at(txState->SourcePathId);
            srcTable->InitAlterData(OperationId);
            coordVersion = srcTable->AlterData->CoordinatedSchemaVersion.GetOrElse(srcTable->AlterVersion + 1);

            NIceDb::TNiceDb db(context.GetDB());
            context.SS->PersistAddAlterTable(db, txState->SourcePathId, srcTable->AlterData);

            if (hasCreate) {
                NCdcStreamAtTable::FillNotice(txState->CdcPathId, context, createCdcNotice);
            }
        }

        TPath dstPath = TPath::Init(txState->TargetPathId, context.SS);
        const TString dstPathString = context.SS->PathToString(dstPath.Base());
        const TString dstName = dstPath.Base()->Name;

        // Dst-specific description enrichment: for posting tables of
        // KMeans/HNSW indexes, LocalHnswIndex is derived from the destination
        // parent index (a copied posting table must not retain the source
        // graph identity).
        NKikimrSchemeOp::TTableDescription dstDescriptionPatch;
        FillHnswPostingTableDescription(*context.SS, txState->TargetPathId, true, &dstDescriptionPatch);

        auto shardToTablet = [&context](TShardIdx idx) -> TTabletId {
            return context.SS->ShardInfos[idx].TabletID;
        };

        // Child descriptions for the dst CreateTable. The copy-table op
        // creates dst child suboperations for the source table's indexes
        // (CreateNewTableIndex), and their Propose registers the children
        // before this phase runs - the datashard must see them in the
        // CreateTable transaction, or it creates the table without them (a
        // copied async index would silently miss subsequent writes).
        NKikimrSchemeOp::TTableDescription childrenTemplate;
        if (!AppData()->DisableRichTableDescriptionForTest) {
            context.SS->FillChildrenDescriptionTemplate(
                txState->TargetPathId, dstPath.Base(), true, &childrenTemplate);
        }

        // The impl table of an async index must learn its role at creation
        // (the dst tx body sets AsyncIndexInfo): its datashards apply the
        // collected index calls.
        const bool dstIsAsyncIndexImpl = context.SS->IsAsyncIndexImplTable(txState->TargetPathId);

        // StartRound returns one seqNo for all partitions in this call.
        const auto seqNo = context.SS->StartRound(*txState);

        const ui64 dstSubDomainPathId = context.SS->ResolvePathIdForDomain(txState->TargetPathId).LocalPathId;
        const NKikimrSubDomains::TProcessingParams& dstProcessingParams =
            context.SS->SelectProcessingParams(txState->TargetPathId);

        const NCopyTable::TShardProposalInputs inputs = {
            .SrcTable = *srcTableInfo,
            .DstTable = *dstTableInfo,
            .ShardToTablet = shardToTablet,
            .SourcePathId = txState->SourcePathId,
            .TargetPathId = txState->TargetPathId,
            .CdcPathId = txState->CdcPathId,
            .DstSubDomainPathId = dstSubDomainPathId,
            .DstProcessingParams = dstProcessingParams,
            .SelfTabletId = ui64(context.SS->SelfTabletId()),
            .SelfId = context.Ctx.SelfID,
            .SeqNo = seqNo,
            .DstSchemaVersion = NEW_TABLE_ALTER_VERSION,
            .TxId = OperationId.GetTxId(),
            .DstPath = dstPathString,
            .DstName = dstName,
            .DstChildrenTemplate = childrenTemplate,
            .DstDescriptionPatch = dstDescriptionPatch,
            .DstIsAsyncIndexImpl = dstIsAsyncIndexImpl,
            .UseIncrementalBackup = useIncrementalBackup,
            .StreamsToDrop = streamsToDrop,
            .CoordVersion = coordVersion,
            .CreateCdcNotice = createCdcNotice,
        };

        // Planning always waits for every participant, including the unsent ones.
        txState->UpdateShardsInProgress();
        Proposals = NCopyTable::BuildConfigurePartsProposals(inputs);
        NextProposal = 0;
        InFlight.clear();
        SeqNo = seqNo;
        Limit = dstTableInfo->IsBackup && !useIncrementalBackup
            ? AppData(context.Ctx)->SchemeShardConfig.GetMaxBackupCopyProposalsInFlight()
            : 0;
        Dispatch(context);
        return false;
    }
};

class TPropose: public TSubOperationState {
    virtual const char* Name() const override final { return "TPropose"; }

private:
    TOperationId OperationId;

public:
    TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvProposeTransactionResult::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        TStepId step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        TTxState* txState = context.SS->FindTx(OperationId);

        TPathId pathId = txState->TargetPathId;
        TPathElement::TPtr path = context.SS->PathsById.at(pathId);

        NIceDb::TNiceDb db(context.GetDB());

        path->StepCreated = step;
        context.SS->PersistCreateStep(db, pathId, step);

        TTableInfo::TPtr table = context.SS->Tables.at(pathId);
        Y_ABORT_UNLESS(table);
        table->AlterVersion = NEW_TABLE_ALTER_VERSION;
        context.SS->PersistTableCreated(db, pathId);

        if (path->ParentPathId && context.SS->PathsById.contains(path->ParentPathId)) {
            auto dstParentPath = context.SS->PathsById.at(path->ParentPathId);
            if (dstParentPath->IsTableIndex() && context.SS->Indexes.contains(path->ParentPathId)) {
                auto dstIndex = context.SS->Indexes.at(path->ParentPathId);
                if (dstIndex->AlterVersion < table->AlterVersion) {
                    dstIndex->AlterVersion = table->AlterVersion;
                    if (dstIndex->AlterData && dstIndex->AlterData->AlterVersion < table->AlterVersion) {
                        dstIndex->AlterData->AlterVersion = table->AlterVersion;
                        context.SS->PersistTableIndexAlterData(db, path->ParentPathId);
                    }
                    context.SS->PersistTableIndexAlterVersion(db, path->ParentPathId, dstIndex);
                    context.SS->ClearDescribePathCaches(dstParentPath);
                    context.OnComplete.PublishToSchemeBoard(OperationId, path->ParentPathId);
                }
            }
        }

        context.SS->TabletCounters->Simple()[COUNTER_TABLE_COUNT].Add(1);

        if (table->IsTTLEnabled() && !context.SS->TTLEnabledTables.contains(pathId)) {
            context.SS->TTLEnabledTables[pathId] = table;
            context.SS->TabletCounters->Simple()[COUNTER_TTL_ENABLED_TABLE_COUNT].Add(1);

            const auto now = context.Ctx.Now();
            for (const auto& shard : table->GetPartitionStore() | std::views::values) {
                auto& lag = shard.LastCondEraseLag;
                Y_DEBUG_ABORT_UNLESS(!lag.Defined());

                lag = now - shard.LastCondErase;
                context.SS->TabletCounters->Percentile()[COUNTER_NUM_SHARDS_BY_TTL_LAG].IncrementFor(lag->Seconds());
            }
        }

        if (table->PartitionsInShardIdxFormat) {
            context.SS->TabletCounters->Simple()[COUNTER_FORMAT_SHARDIDX_TABLE_COUNT].Add(1);
        } else {
            context.SS->TabletCounters->Simple()[COUNTER_FORMAT_POSITION_TABLE_COUNT].Add(1);
        }

        auto parentDir = context.SS->PathsById.at(path->ParentPathId);
        ++parentDir->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, parentDir);
        context.SS->ClearDescribePathCaches(parentDir);
        context.OnComplete.PublishToSchemeBoard(OperationId, parentDir->PathId);

        TPathId srcPathId = txState->SourcePathId;
        if (srcPathId != InvalidPathId && context.SS->PathsById.contains(srcPathId)) {
            auto srcPath = context.SS->PathsById.at(srcPathId);

            Y_VERIFY_S(!srcPath->Dropped(),
                "TCopyTable TPropose::HandleReply: source path is dropped at plan step"
                << ", srcPathId: " << srcPathId
                << ", StepDropped: " << srcPath->StepDropped);
            context.SS->PersistPath(db, srcPathId);
            context.SS->ClearDescribePathCaches(srcPath);

            bool hasCdcChanges = (txState->CdcPathId != InvalidPathId);

            if (!hasCdcChanges) {
                for (const auto& [name, id] : srcPath->GetChildren()) {
                    if (context.SS->CdcStreams.contains(id) && context.SS->PathsById.contains(id)) {
                        auto streamPath = context.SS->PathsById.at(id);
                        if (streamPath->IsCdcStream() &&
                            streamPath->PathState == TPathElement::EPathState::EPathStateDrop &&
                            streamPath->DropTxId == OperationId.GetTxId()) {
                            hasCdcChanges = true;
                            break;
                        }
                    }
                }
            }

            if (hasCdcChanges && context.SS->Tables.contains(srcPathId)) {
                auto srcTable = context.SS->Tables.at(srcPathId);

                // Don't call InitAlterData() here - it was already called in ConfigureParts,
                // and calling it again after another subop's Done() updated AlterVersion
                // would incorrectly create a new version.
                Y_ABORT_UNLESS(srcTable->AlterData && srcTable->AlterData->CoordinatedSchemaVersion,
                    "AlterData with CoordinatedSchemaVersion must be set in ConfigureParts before Done phase");
                srcTable->AlterVersion = Max(srcTable->AlterVersion, *srcTable->AlterData->CoordinatedSchemaVersion);

                // Persist updated AlterVersion so it survives restart
                context.SS->PersistTableAlterVersion(db, srcPathId, srcTable);

                // After successful completion, clear AlterTableFull if this was the last user
                if (srcTable->ReleaseAlterData(OperationId)) {
                    context.SS->PersistClearAlterTableFull(db, srcPathId);
                }

                TPathId parentPathId = srcPath->ParentPathId;
                if (parentPathId && context.SS->PathsById.contains(parentPathId)) {
                    auto parentPath = context.SS->PathsById.at(parentPathId);
                    if (parentPath->IsTableIndex() && context.SS->Indexes.contains(parentPathId)) {
                        auto index = context.SS->Indexes.at(parentPathId);
                        if (index->AlterVersion < srcTable->AlterVersion) {
                            index->AlterVersion = srcTable->AlterVersion;
                            if (index->AlterData && index->AlterData->AlterVersion < srcTable->AlterVersion) {
                                index->AlterData->AlterVersion = srcTable->AlterVersion;
                                context.SS->PersistTableIndexAlterData(db, parentPathId);
                            }
                            context.SS->PersistTableIndexAlterVersion(db, parentPathId, index);
                            context.SS->ClearDescribePathCaches(parentPath);
                            context.OnComplete.PublishToSchemeBoard(OperationId, parentPathId);
                        }
                    }
                }

                for (const auto& [childName, childPathId] : srcPath->GetChildren()) {
                    if (!context.SS->PathsById.contains(childPathId)) {
                        continue;
                    }
                    auto childPath = context.SS->PathsById.at(childPathId);
                    if (!childPath->IsTableIndex() || childPath->Dropped()) {
                        continue;
                    }
                    if (context.SS->Indexes.contains(childPathId)) {
                        auto index = context.SS->Indexes.at(childPathId);
                        if (index->AlterVersion < srcTable->AlterVersion) {
                            index->AlterVersion = srcTable->AlterVersion;
                            if (index->AlterData && index->AlterData->AlterVersion < srcTable->AlterVersion) {
                                index->AlterData->AlterVersion = srcTable->AlterVersion;
                                context.SS->PersistTableIndexAlterData(db, childPathId);
                            }
                            context.SS->PersistTableIndexAlterVersion(db, childPathId, index);
                            context.SS->ClearDescribePathCaches(childPath);
                            context.OnComplete.PublishToSchemeBoard(OperationId, childPathId);
                        }
                    }
                }
            }

            context.OnComplete.PublishToSchemeBoard(OperationId, srcPathId);

            if (txState->CdcPathId != InvalidPathId && context.SS->CdcStreams.contains(txState->CdcPathId)) {
                auto stream = context.SS->CdcStreams.at(txState->CdcPathId);
                if (stream->AlterData) {
                    stream->FinishAlter();
                    context.SS->PersistCdcStream(db, txState->CdcPathId);
                }
            }

            for (const auto& [name, id] : srcPath->GetChildren()) {
                if (id == txState->CdcPathId) continue;

                if (context.SS->CdcStreams.contains(id)) {
                    auto streamPath = context.SS->PathsById.at(id);

                    if (streamPath->IsCdcStream() &&
                        streamPath->PathState == TPathElement::EPathState::EPathStateDrop &&
                        streamPath->DropTxId == OperationId.GetTxId()) {

                        context.SS->PersistRemoveCdcStream(db, id);
                        context.SS->CdcStreams.erase(id);

                        Y_ABORT_UNLESS(!streamPath->Dropped());
                        streamPath->SetDropped(step, OperationId.GetTxId());
                        context.SS->PersistDropStep(db, id, step, OperationId);

                        auto parent = srcPath;

                        context.SS->ResolveDomainInfo(id)->DecPathsInside(context.SS);

                        DecAliveChildrenDirect(OperationId, parent, context);

                        context.SS->ClearDescribePathCaches(streamPath);
                        context.OnComplete.PublishToSchemeBoard(OperationId, id);
                    }
                }
            }
        }

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, pathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::ProposedWaitParts);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        TSet<TTabletId> shardSet;
        for (const auto& shard : txState->Shards) {
            TShardIdx idx = shard.Idx;
            TTabletId tablet = context.SS->ShardInfos.at(idx).TabletID;
            shardSet.insert(tablet);
        }

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, txState->MinStep, shardSet);
        return false;
    }
};

class TCopyTable: public TSubOperation {
    virtual const char* Name() const override final { return "TCopyTable"; }

    THashSet<TString> LocalSequences;
    TMaybe<TPathElement::EPathState> TargetState;

    static TTxState::ETxState NextState() {
        return TTxState::CreateParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return TTxState::ConfigureParts;
        case TTxState::ConfigureParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::ProposedWaitParts;
        case TTxState::ProposedWaitParts:
            return TTxState::CopyTableBarrier;
        case TTxState::CopyTableBarrier:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return MakeHolder<TCreateParts>(OperationId);
        case TTxState::ConfigureParts:
            return MakeHolder<TConfigureParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId);
        case TTxState::ProposedWaitParts:
            return MakeHolder<NTableState::TProposedWaitParts>(OperationId, TTxState::ETxState::CopyTableBarrier);
        case TTxState::CopyTableBarrier:
            return MakeHolder<TWaitCopyTableBarrier>(OperationId);
        case TTxState::Done:
            if (!TargetState) {
                return MakeHolder<TDone>(OperationId);
            } else {
                return MakeHolder<TDone>(OperationId, *TargetState);
            }
        default:
            return nullptr;
        }
    }

public:
    explicit TCopyTable(const TOperationId& id, TTxState::ETxState txState, TTxState* state)
        : TSubOperation(id, txState)
    {
        Y_ENSURE(state);
        TargetState = state->TargetPathTargetState;
    }

    explicit TCopyTable(const TOperationId& id, const TTxTransaction& tx, const THashSet<TString>& localSequences, TMaybe<TPathElement::EPathState> targetState)
        : TSubOperation(id, tx)
        , LocalSequences(localSequences)
        , TargetState(targetState)
    {
    }

    bool IsShadowDataAllowed() const {
        return AppData()->AllowShadowDataInSchemeShardForTests;
    }

    THolder<TProposeResponse> Propose(const TString& owner, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();
        const TString& parentPath = Transaction.GetWorkingDir();
        const TString& name = Transaction.GetCreateTable().GetName();
        const auto acceptExisted = !Transaction.GetFailOnExist();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", parentPath + "/" + name},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        TPath parent = TPath::Resolve(parentPath, context.SS);
        {
            TPath::TChecker checks = parent.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .FailOnRestrictedCreateInTempZone(Transaction.GetAllowCreateInTempDir());

            if (checks) {
                if (parent.Base()->IsTableIndex()) {
                    checks
                        .IsInsideTableIndexPath()
                        .IsUnderCreating(NKikimrScheme::StatusNameConflict)
                        .IsUnderTheSameOperation(OperationId.GetTxId());
                } else {
                    checks
                        .IsCommonSensePath()
                        .IsLikeDirectory();

                    if (!Transaction.GetCreateTable().GetAllowUnderSameOperation()) {
                        checks.NotUnderOperation();
                    }
                }
            }

            if (checks && Transaction.HasCreateCdcStream()) {
                NCdcStreamAtTable::CheckWorkingDirOnPropose(
                    checks,
                    parent.IsTableIndex(Nothing(), false));
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        TPath srcPath = TPath::Resolve(Transaction.GetCreateTable().GetCopyFromTable(), context.SS);

        {
            TPath::TChecker checks = srcPath.Check();
            checks
                .NotEmpty()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsTable();

            if (!Transaction.GetCreateTable().GetAllowUnderSameOperation()) {
                checks
                    .NotUnderTheSameOperation(OperationId.GetTxId())
                    .NotUnderOperation();
            }

            if (checks) {
                if (parent.Base()->IsTableIndex()) {
                    checks.IsInsideTableIndexPath();
                } else {
                    if (!srcPath.ShouldSkipCommonPathCheckForIndexImplTable()) {
                        checks.IsCommonSensePath();
                    }
                }
            }

            if (checks && Transaction.HasCreateCdcStream()) {
                NCdcStreamAtTable::CheckSrcDirOnPropose(
                    checks,
                    srcPath);
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        const ui32 maxShardsToCreate = srcPath.Shards();
        const TString acl = Transaction.GetModifyACL().GetDiffACL();

        auto schema = Transaction.GetCreateTable();
        const bool isBackup = schema.GetIsBackup();
        const EPathCategory pathCategory = isBackup ? EPathCategory::Backup : EPathCategory::Regular;

        TPath dstPath = parent.Child(name);
        {
            TPath::TChecker checks = dstPath.Check();
            if (dstPath.IsResolved()) {
                checks
                    .IsResolved()
                    .NotUnderDeleting()
                    .FailOnExist(TPathElement::EPathType::EPathTypeTable, acceptExisted);
            } else {
                checks
                    .NotEmpty()
                    .NotResolved();
            }

            if (checks) {
                if (!parent.Base()->IsTableIndex() && !isBackup) {
                    checks.DepthLimit();
                }

                checks
                    .IsValidLeafName(context.UserToken.Get())
                    .IsTheSameDomain(srcPath)
                    .IsValidACL(acl);
            }

            if (checks && !isBackup) {
                checks
                    .PathsLimit()
                    .DirChildrenLimit()
                    .PathShardsLimit(maxShardsToCreate)
                    .ShardsLimit(maxShardsToCreate)
                ;
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        auto domainInfo = parent.DomainInfo();
        bool transactionSupport = domainInfo->IsSupportTransactions();
        if (domainInfo->GetAlter()) {
            TPathId domainPathId = parent.GetPathIdForDomain();
            Y_ABORT_UNLESS(context.SS->PathsById.contains(domainPathId));
            TPathElement::TPtr domainPath = context.SS->PathsById.at(domainPathId);
            Y_ABORT_UNLESS(domainPath->PlannedToCreate() || domainPath->HasActiveChanges());

            transactionSupport |= domainInfo->GetAlter()->IsSupportTransactions();
        }
        if (!transactionSupport) {
            result->SetError(NKikimrScheme::StatusNameConflict, "Inclusive subDomain do not support shared transactions");
            return result;
        }

        TString errStr;
        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        if (!isBackup && !context.SS->CheckLocks(srcPath.Base()->PathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        Y_ABORT_UNLESS(context.SS->Tables.contains(srcPath.Base()->PathId));
        TTableInfo::TPtr srcTableInfo = context.SS->Tables.at(srcPath.Base()->PathId);

        {
            const NKikimrSchemeOp::TPartitionConfig &srcPartitionConfig = srcTableInfo->PartitionConfig();
            if (PartitionConfigHasExternalBlobsEnabled(srcPartitionConfig)) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "source table contains external blobs, copy operation is not safe so prohibited");
                return result;
            }
            if (srcPartitionConfig.GetShadowData()) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "Cannot copy tables with enabled ShadowData");
                return result;
            }
        }

        const bool omitFollowers = schema.GetOmitFollowers();

        if (Transaction.GetCreateTable().HasDropSrcCdcStream()) {
            const auto& dropOp = Transaction.GetCreateTable().GetDropSrcCdcStream();
            for (const auto& streamName : dropOp.GetStreamName()) {
                TPath oldStreamPath = srcPath.Child(streamName);

                auto checks = oldStreamPath.Check();
                checks.NotEmpty().IsResolved().NotDeleted().IsCdcStream();

                if (!checks) {
                    result->SetError(checks.GetStatus(), checks.GetError());
                    return result;
                }

                if (oldStreamPath.Base()->LastTxId != InvalidTxId && oldStreamPath.Base()->LastTxId != OperationId.GetTxId()) {
                    YDB_LOG_NOTICE_CTX(context.Ctx, "Stream was busy by txId, overriding with current opId because CopyTable owns the parent table",
                        {"streamName", streamName},
                        {"txId", oldStreamPath.Base()->LastTxId},
                    );
                }

                context.MemChanges.GrabPath(context.SS, oldStreamPath.Base()->PathId);
                context.MemChanges.GrabCdcStream(context.SS, oldStreamPath.Base()->PathId);

                oldStreamPath.Base()->PathState = TPathElement::EPathState::EPathStateDrop;
                oldStreamPath.Base()->LastTxId = OperationId.GetTxId();
                oldStreamPath.Base()->DropTxId = OperationId.GetTxId();

                context.DbChanges.PersistPath(oldStreamPath.Base()->PathId);
            }
        }

        PrepareScheme(&schema, name, srcTableInfo, context);
        schema.SetIsBackup(isBackup);

        if (omitFollowers) {
            schema.MutablePartitionConfig()->AddFollowerGroups()->Clear();
        }

        if (isBackup) {
            schema.ClearTTLSettings();
        }

        schema.ClearReplicationConfig();
        schema.ClearIncrementalBackupConfig();

        const bool isServerless = context.SS->IsServerlessDomain(TPath::Init(context.SS->RootPathId(), context.SS));

        NKikimrSchemeOp::TPartitionConfig compilationPartitionConfig;
        if (!TPartitionConfigMerger::ApplyChanges(compilationPartitionConfig, srcTableInfo->PartitionConfig(),
                schema.GetPartitionConfig(), schema.GetColumns(), AppData(), isServerless, errStr)
            || !TPartitionConfigMerger::VerifyCreateParams(compilationPartitionConfig, AppData(), IsShadowDataAllowed(), errStr)) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
            return result;
        }
        schema.MutablePartitionConfig()->CopyFrom(compilationPartitionConfig);

        const NScheme::TTypeRegistry* typeRegistry = AppData()->TypeRegistry;
        const TSchemeLimits& limits = domainInfo->GetSchemeLimits();

        const TTableInfo::TCreateAlterDataFeatureFlags featureFlags = {
            .EnableTablePgTypes = true,
            .DisablePgCompatibility = AppData()->FeatureFlags.GetDisablePgCompatibility(),
            .EnableTableDatetime64 = true,
            .EnableParameterizedDecimal = true,
            .EnableDetailedMetrics = true,
            .EnableColumnStatistics = AppData()->FeatureFlags.GetEnableColumnStatistics(),
            .EnableGeneratedStored = AppData()->FeatureFlags.GetEnableGeneratedStored(),
            .EnableGeneratedVirtual = AppData()->FeatureFlags.GetEnableGeneratedVirtual(),
            .EnableDataTiering = AppData()->FeatureFlags.GetEnableDataTiering(),
            .EnableDefaultFromExpression = AppData()->FeatureFlags.GetEnableDefaultFromExpression(),
        };
        TTableInfo::TAlterDataPtr alterData = TTableInfo::CreateAlterData(nullptr, schema, *typeRegistry,
            limits, *domainInfo, featureFlags, errStr, LocalSequences);
        if (!alterData.Get()) {
            result->SetError(NKikimrScheme::StatusSchemeError, errStr);
            return result;
        }

        TTableInfo::TPtr tableInfo = new TTableInfo(std::move(*alterData));
        alterData.Reset();

        // Preserve table partitions storage format from source table.
        tableInfo->PartitionsInShardIdxFormat = srcTableInfo->PartitionsInShardIdxFormat;

        TChannelsBindings channelsBinding;
        bool storePerShardConfig = false;
        NKikimrSchemeOp::TPartitionConfig perShardConfig;

        if (context.SS->IsStorageConfigLogic(tableInfo)) {
            TVector<TStorageRoom> storageRooms;
            THashMap<ui32, ui32> familyRooms;
            storageRooms.emplace_back(0);

            if (!context.SS->GetBindingsRooms(dstPath.GetPathIdForDomain(), tableInfo->PartitionConfig(), storageRooms, familyRooms, channelsBinding, errStr)) {
                errStr = TString("database doesn't have required storage pools to create tablet with storage config, details: ") + errStr;
                result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
            tableInfo->SetRoom(storageRooms[0]);

            storePerShardConfig = true;
            for (const auto& room : storageRooms) {
                perShardConfig.AddStorageRooms()->CopyFrom(room);
            }
            for (const auto& familyRoom : familyRooms) {
                auto* protoFamily = perShardConfig.AddColumnFamilies();
                protoFamily->SetId(familyRoom.first);
                protoFamily->SetRoom(familyRoom.second);
            }
        } else if (context.SS->IsCompatibleChannelProfileLogic(dstPath.GetPathIdForDomain(), tableInfo)) {
            if (!context.SS->GetChannelsBindings(dstPath.GetPathIdForDomain(), tableInfo, channelsBinding, errStr)) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, errStr);
                return result;
            }
        }

        auto guard = context.DbGuard();
        TPathId allocatedPathId = context.SS->AllocatePathId();
        context.MemChanges.GrabNewPath(context.SS, allocatedPathId);
        context.MemChanges.GrabPath(context.SS, parent.Base()->PathId);
        context.MemChanges.GrabPath(context.SS, srcPath.Base()->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);
        context.MemChanges.GrabDomain(context.SS, parent.GetPathIdForDomain());
        context.MemChanges.GrabNewTable(context.SS, allocatedPathId);

        context.DbChanges.PersistPath(allocatedPathId);
        context.DbChanges.PersistPath(parent.Base()->PathId);
        context.DbChanges.PersistPath(srcPath.Base()->PathId);
        context.DbChanges.PersistApplyUserAttrs(allocatedPathId);
        context.DbChanges.PersistTable(allocatedPathId);
        context.DbChanges.PersistTxState(OperationId);

        // copy attrs without any checks
        TUserAttributes::TPtr userAttrs = new TUserAttributes(1);
        userAttrs->Attrs = srcPath.Base()->UserAttrs->Attrs;

        dstPath.MaterializeLeaf(owner, allocatedPathId);
        result->SetPathId(dstPath.Base()->PathId.LocalPathId);

        TPathElement::TPtr newTable = dstPath.Base();
        newTable->CreateTxId = OperationId.GetTxId();
        newTable->LastTxId = OperationId.GetTxId();
        newTable->PathState = TPathElement::EPathState::EPathStateCreate;
        newTable->PathType = TPathElement::EPathType::EPathTypeTable;
        newTable->UserAttrs->AlterData = userAttrs;

        srcPath.Base()->PathState = TPathElement::EPathState::EPathStateCopying;
        srcPath.Base()->LastTxId = OperationId.GetTxId();

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxCopyTable, newTable->PathId, srcPath.Base()->PathId);

        txState.State = TTxState::CreateParts;
        if (Transaction.HasCreateCdcStream()) {
            txState.CdcPathId = srcPath.Base()->PathId;
        }
        if (Transaction.GetCreateTable().HasPathState()) {
            txState.TargetPathTargetState = Transaction.GetCreateTable().GetPathState();
        }

        TShardInfo datashardInfo = TShardInfo::DataShardInfo(OperationId.GetTxId(), newTable->PathId);
        datashardInfo.BindedChannels = channelsBinding;
        auto newPartition = NTableState::ApplyPartitioningCopyTable(datashardInfo, srcTableInfo, txState, context.SS);
        TVector<TShardIdx> newShardsIdx;
        newShardsIdx.reserve(newPartition.size());
        for (const auto& part: newPartition) {
            context.MemChanges.GrabNewShard(context.SS, part.ShardIdx);
            context.DbChanges.PersistShard(part.ShardIdx);
            newShardsIdx.push_back(part.ShardIdx);
        }
        context.SS->SetPartitioning(newTable->PathId, tableInfo, std::move(newPartition));
        if (context.SS->EnableShred && context.SS->TenantShredManager->GetStatus() == EShredStatus::IN_PROGRESS) {
            context.OnComplete.Send(context.SS->SelfId(), new TEvPrivate::TEvAddNewShardToShred(std::move(newShardsIdx)));
        }
        for (const auto& shardIdx : tableInfo->GetPartitionStore() | std::views::keys) {
            Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shardIdx), "shard info is set before");
            if (storePerShardConfig) {
                tableInfo->PerShardPartitionConfig[shardIdx].CopyFrom(perShardConfig);
            }
        }

        Y_ABORT_UNLESS(tableInfo->GetPartitions().back()->EndOfRange.empty(), "End of last range must be +INF");

        context.SS->Tables.Set(newTable->PathId, tableInfo);

        if (parent.Base()->HasActiveChanges()) {
            TTxId parentTxId = parent.Base()->PlannedToCreate() ? parent.Base()->CreateTxId : parent.Base()->LastTxId;
            context.OnComplete.Dependence(parentTxId, OperationId.GetTxId());
        }

        // Add dependencies on in-flight split operations for source table in case of CopyTable
        Y_ABORT_UNLESS(txState.SourcePathId != InvalidPathId);
        for (auto splitTx: context.SS->Tables.at(srcPath.Base()->PathId)->GetSplitOpsInFlight()) {
            YDB_LOG_DEBUG_CTX(context.Ctx, "wait split ops in flight on src table",
                {"splitTx", splitTx},
            );
            context.OnComplete.Dependence(splitTx.GetTxId(), OperationId.GetTxId());
        }

        context.OnComplete.ActivateTx(OperationId);

        ++parent.Base()->DirAlterVersion;
        context.SS->ClearDescribePathCaches(parent.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, parent.Base()->PathId);

        context.SS->ClearDescribePathCaches(newTable);
        context.OnComplete.PublishToSchemeBoard(OperationId, newTable->PathId);

        const ui32 shardsToCreate = tableInfo->GetPartitions().size();
        Y_VERIFY_S(shardsToCreate <= maxShardsToCreate, "shardsToCreate: " << shardsToCreate << " maxShardsToCreate: " << maxShardsToCreate);

        dstPath.DomainInfo()->IncPathsInside(context.SS, 1, pathCategory);
        dstPath.DomainInfo()->AddInternalShards(txState, context.SS, isBackup);
        dstPath.Base()->IncShardsInside(shardsToCreate);
        IncAliveChildrenSafeWithUndo(OperationId, parent, context, isBackup);

        YDB_LOG_TRACE_CTX(context.Ctx, "creating new table",
            {"srcPath", srcPath.PathString()},
            {"srcPathId", srcPath.Base()->PathId},
            {"path", dstPath.PathString()},
            {"pathId", newTable->PathId},
            {"withNewCdc", Transaction.HasCreateCdcStream()},
            {"tx", Transaction.DebugString()},
        );

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TCopyTable AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        //txState->TargetPathId should be marked as drop by forceDropTxId

        TPathId srcPathId = txState->SourcePathId;
        Y_ABORT_UNLESS(srcPathId != InvalidPathId);
        Y_ABORT_UNLESS(context.SS->PathsById.contains(srcPathId));
        TPathElement::TPtr srcPath = context.SS->PathsById.at(srcPathId);
        srcPath->PathState = TPathElement::EPathState::EPathStateDrop;

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateCopyTable(TOperationId id, const TTxTransaction& tx, const THashSet<TString>& localSequences, TMaybe<TPathElement::EPathState> targetState)
{
    return MakeSubOperation<TCopyTable>(id, tx, localSequences, targetState);
}

ISubOperation::TPtr CreateCopyTable(TOperationId id, TTxState::ETxState txState, TTxState* state) {
    Y_ABORT_UNLESS(txState != TTxState::Invalid);
    return MakeSubOperation<TCopyTable>(id, txState, state);
}

TVector<ISubOperation::TPtr> CreateCopyTable(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable);

    auto copying = tx.GetCreateTable();
    Y_ABORT_UNLESS(copying.HasCopyFromTable());

    auto cdcPeerOp = tx.HasCreateCdcStream() ? &tx.GetCreateCdcStream() : nullptr;

    TPath srcPath = TPath::Resolve(copying.GetCopyFromTable(), context.SS);

    {
        TPath::TChecker checks = srcPath.Check();
        checks.NotEmpty()
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .NotUnderDeleting()
            .IsTable()
            // Never allow copying a backup table as a source
            .NotBackupTable();

        // Allow copying index impl tables when feature flag is enabled
        if (checks && !srcPath.ShouldSkipCommonPathCheckForIndexImplTable()) {
            checks.IsCommonSensePath();
        }

        if (!copying.GetAllowUnderSameOperation()) {
            checks.NotUnderOperation();
        }

        if (!checks) {
            return {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
        }
    }

    THashSet<TString> sequences = GetLocalSequences(context, srcPath);

    TPath workDir = TPath::Resolve(tx.GetWorkingDir(), context.SS);
    TPath dstPath = workDir.Child(copying.GetName());

    TVector<ISubOperation::TPtr> result;
    {
        auto schema = TransactionTemplate(tx.GetWorkingDir(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable);
        schema.SetFailOnExist(tx.GetFailOnExist());

        auto operation = schema.MutableCreateTable();
        operation->SetName(copying.GetName());
        operation->SetCopyFromTable(copying.GetCopyFromTable());
        operation->SetOmitFollowers(copying.GetOmitFollowers());
        operation->SetIsBackup(copying.GetIsBackup());
        operation->MutablePartitionConfig()->CopyFrom(copying.GetPartitionConfig());
        if (cdcPeerOp) {
            schema.MutableCreateCdcStream()->CopyFrom(*cdcPeerOp);
        }

        if (copying.HasDropSrcCdcStream()) {
            operation->MutableDropSrcCdcStream()->CopyFrom(copying.GetDropSrcCdcStream());
        }

        result.push_back(CreateCopyTable(NextPartId(nextId, result), schema, sequences));
    }

    // Process indexes: always create index structure, but skip impl table copies if OmitIndexes is set
    // (impl tables are handled separately by CreateConsistentCopyTables for incremental backups with CDC)
    for (auto& child: srcPath.Base()->GetChildren()) {
        auto name = child.first;
        auto pathId = child.second;

        TPath childPath = srcPath.Child(name);
        if (childPath.IsDeleted()) {
            continue;
        }

        if (childPath.IsSequence()) {
            continue;
        }

        if (!childPath.IsTableIndex()) {
            continue;
        }

        Y_ABORT_UNLESS(childPath.Base()->PathId == pathId);

        TTableIndexInfo::TPtr indexInfo = context.SS->Indexes.at(pathId);

        if (indexInfo->State != NKikimrSchemeOp::EIndexState::EIndexStateReady) {
            continue;
        }

        {
            auto schema = TransactionTemplate(dstPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpCreateTableIndex);
            schema.SetFailOnExist(tx.GetFailOnExist());

            auto operation = schema.MutableCreateTableIndex();
            operation->SetName(name);
            operation->SetType(indexInfo->Type);
            operation->SetState(indexInfo->State);
            for (const auto& keyName: indexInfo->IndexKeys) {
                *operation->MutableKeyColumnNames()->Add() = keyName;
            }
            for (const auto& dataColumn: indexInfo->IndexDataColumns) {
                *operation->MutableDataColumnNames()->Add() = dataColumn;
            }

            switch (indexInfo->Type) {
                case NKikimrSchemeOp::EIndexTypeGlobal:
                case NKikimrSchemeOp::EIndexTypeGlobalAsync:
                case NKikimrSchemeOp::EIndexTypeGlobalUnique:
                case NKikimrSchemeOp::EIndexTypeLocalMinMax:
                case NKikimrSchemeOp::EIndexTypeLocalCountMinSketch:
                    // no specialized index description
                    Y_ASSERT(std::holds_alternative<std::monostate>(indexInfo->SpecializedIndexDescription));
                    break;
                case NKikimrSchemeOp::EIndexTypeGlobalJson:
                case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
                    // JSON indexes carry a fulltext description only in rowid mode (__ydb_row_id as doc_id).
                    if (const auto* ft = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&indexInfo->SpecializedIndexDescription)) {
                        *operation->MutableFulltextIndexDescription() = *ft;
                    } else {
                        Y_ASSERT(std::holds_alternative<std::monostate>(indexInfo->SpecializedIndexDescription));
                    }
                    break;
                case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
                    *operation->MutableVectorIndexKmeansTreeDescription() =
                        std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(indexInfo->SpecializedIndexDescription);
                    break;
                case NKikimrSchemeOp::EIndexTypeGlobalHnsw: {
                    const auto* description = std::get_if<NKikimrSchemeOp::THnswIndexDescription>(
                        &indexInfo->SpecializedIndexDescription);
                    if (!description) {
                        return {CreateReject(nextId, NKikimrScheme::StatusInvalidParameter,
                            "HNSW index type and description do not match")};
                    }
                    *operation->MutableHnswIndexDescription() = *description;
                    break;
                }
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
                case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
                    *operation->MutableFulltextIndexDescription() =
                        std::get<NKikimrSchemeOp::TFulltextIndexDescription>(indexInfo->SpecializedIndexDescription);
                    break;
                case NKikimrSchemeOp::EIndexTypeLocalBloomFilter:
                    *operation->MutableBloomFilterDescription() =
                        std::get<NKikimrSchemeOp::TBloomFilter>(indexInfo->SpecializedIndexDescription);
                    break;
                case NKikimrSchemeOp::EIndexTypeLocalBloomNgramFilter:
                    *operation->MutableBloomNGrammFilterDescription() =
                        std::get<NKikimrSchemeOp::TBloomNGrammFilter>(indexInfo->SpecializedIndexDescription);
                    break;
                default:
                    return {CreateReject(nextId, NKikimrScheme::EStatus::StatusInvalidParameter, InvalidIndexType(indexInfo->Type))};
            }

            if (TTableIndexInfo::IsLocalIndex(indexInfo->Type)) {
                // Column tables use the OLAP local-index op; row tables use the generic one.
                if (srcPath.Base()->IsColumnTable()) {
                    result.push_back(CreateNewColumnTableLocalIndex(NextPartId(nextId, result), schema));
                } else {
                    result.push_back(CreateNewTableIndex(NextPartId(nextId, result), schema));
                }
                continue; // local indexes have no impl tables
            } else {
                result.push_back(CreateNewTableIndex(NextPartId(nextId, result), schema));
            }
        }

        // Skip impl table copies if OmitIndexes is set (handled by CreateConsistentCopyTables for incremental backups)
        if (copying.GetOmitIndexes()) {
            continue;
        }

        for (const auto& [implTableName, implTablePathId] : childPath.Base()->GetChildren()) {
            TPath implTable = childPath.Child(implTableName);
            if (implTable.IsDeleted()) {
                continue;
            }
            Y_ABORT_UNLESS(implTable.Base()->PathId == implTablePathId);

            NKikimrSchemeOp::TModifyScheme schema;
            schema.SetFailOnExist(tx.GetFailOnExist());
            schema.SetWorkingDir(JoinPath({dstPath.PathString(), name}));
            schema.SetOperationType(NKikimrSchemeOp::EOperationType::ESchemeOpCreateTable);

            auto operation = schema.MutableCreateTable();
            operation->SetName(implTableName);
            operation->SetCopyFromTable(implTable.PathString());
            operation->SetOmitFollowers(copying.GetOmitFollowers());
            operation->SetIsBackup(copying.GetIsBackup());

            result.push_back(CreateCopyTable(NextPartId(nextId, result), schema, GetLocalSequences(context, implTable)));
            AddCopySequences(nextId, tx, context, result, implTable, JoinPath({dstPath.PathString(), name, implTableName}));
        }
    }

    AddCopySequences(nextId, tx, context, result, srcPath, dstPath.PathString());
    return result;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
