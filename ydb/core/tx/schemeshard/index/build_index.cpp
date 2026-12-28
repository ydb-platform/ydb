#include <ydb/core/tx/schemeshard/index/build_index.h>

#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <util/string/cast.h>

namespace NKikimr {
namespace NSchemeShard {

void TSchemeShard::Handle(TEvIndexBuilder::TEvCreateRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxCreate(ev), ctx);
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvGetRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxGet(ev), ctx);
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvCheckHnswBuildGate::TPtr& ev, const TActorContext& ctx) {
    const auto& request = ev->Get()->Record;
    const auto buildId = TIndexBuildId(request.GetIndexBuildId());
    if (buildId == InvalidIndexBuildId || !request.GetTableLocalId()) {
        return;
    }
    if (const auto* build = IndexBuilds.FindPtr(buildId); build &&
            (*build)->IndexType == NKikimrSchemeOp::EIndexTypeGlobalHnsw &&
            (*build)->State == TIndexBuildInfo::EState::Applying) {
        return;
    }
    // A legacy shard may have persisted the gate but been unable to clear it
    // during release. The DataShard applies this command only to a matching gate.
    auto release = MakeHolder<TEvDataShard::TEvGetTableStats>(request.GetTableLocalId());
    release->Record.SetHnswIndexBuildId(ui64(buildId));
    release->Record.SetHnswReleaseBuild(true);
    ctx.Send(ev->Sender, release.Release());
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvCancelRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxCancel(ev), ctx);
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvForgetRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxForget(ev), ctx);
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvListRequest::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxList(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvBuildIndexProgressResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvSampleKResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvReshuffleKMeansResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvRecomputeKMeansResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvFilterKMeansResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvLocalKMeansResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvDeltaKMeansResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvPrefixKMeansResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvUploadSampleKResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvValidateUniqueIndexResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvBuildFulltextIndexResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvDataShard::TEvBuildFulltextDictResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::Handle(TEvIndexBuilder::TEvGetIndexStatsResponse::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxReply(ev), ctx);
}

void TSchemeShard::ClearHnswProbeAlias(TIndexBuildInfo& buildInfo) {
    if (buildInfo.HnswProbeReplyTo) {
        HnswProbeAliases.erase(buildInfo.HnswProbeReplyTo);
        UnregisterAlias(buildInfo.HnswProbeReplyTo);
        buildInfo.HnswProbeReplyTo = {};
    }
}

void TSchemeShard::Handle(TEvPrivate::TEvProgressIndexBuild::TPtr& ev, const TActorContext& ctx) {
    if (const auto* build = IndexBuilds.FindPtr(TIndexBuildId(ev->Get()->BuildId))) {
        (*build)->HnswProgressScheduled = false;
        (*build)->RebuildCleanupPaused = false;
        Execute(CreateTxProgress((*build)->Id), ctx);
    }
}

void TSchemeShard::Handle(TEvPrivate::TEvIndexBuildingMakeABill::TPtr& ev, const TActorContext& ctx) {
    Execute(CreateTxBilling(ev), ctx);
}

NKikimrIndexBuilder::TIndexBuildScanSettings TSchemeShard::ResolveIndexBuildScanSettings(
    const NKikimrIndexBuilder::TIndexBuildScanSettings& requested, bool isColumnBuild) const
{
    auto settings = requested;
    if (!settings.HasMaxBatchRows()) {
        settings.SetMaxBatchRows(isColumnBuild ? BuildColumnsMaxBatchRows : BuildIndexMaxBatchRows);
    }
    if (!settings.HasMaxBatchBytes()) {
        settings.SetMaxBatchBytes(isColumnBuild ? BuildColumnsMaxBatchBytes : BuildIndexMaxBatchBytes);
    }
    return settings;
}

void TSchemeShard::PersistCreateBuildIndex(NIceDb::TNiceDb& db, const TIndexBuildInfo& info) {
    Y_ENSURE(info.BuildKind != TIndexBuildInfo::EBuildKind::BuildKindUnspecified);
    auto persistedBuildIndex = db.Table<Schema::IndexBuild>().Key(info.Id);
    persistedBuildIndex.Update(
        NIceDb::TUpdate<Schema::IndexBuild::Uid>(info.Uid),
        NIceDb::TUpdate<Schema::IndexBuild::DomainOwnerId>(info.DomainPathId.OwnerId),
        NIceDb::TUpdate<Schema::IndexBuild::DomainLocalId>(info.DomainPathId.LocalPathId),
        NIceDb::TUpdate<Schema::IndexBuild::TableOwnerId>(info.TablePathId.OwnerId),
        NIceDb::TUpdate<Schema::IndexBuild::TableLocalId>(info.TablePathId.LocalPathId),
        NIceDb::TUpdate<Schema::IndexBuild::IndexName>(info.IndexName),
        NIceDb::TUpdate<Schema::IndexBuild::IndexType>(info.IndexType),
        NIceDb::TUpdate<Schema::IndexBuild::MaxBatchRows>(info.ScanSettings.GetMaxBatchRows()),
        NIceDb::TUpdate<Schema::IndexBuild::MaxBatchBytes>(info.ScanSettings.GetMaxBatchBytes()),
        NIceDb::TUpdate<Schema::IndexBuild::MaxShards>(info.MaxInProgressShards),
        NIceDb::TUpdate<Schema::IndexBuild::MaxRetries>(info.ScanSettings.GetMaxBatchRetries()),
        NIceDb::TUpdate<Schema::IndexBuild::BuildKind>(ui32(info.BuildKind)),
        NIceDb::TUpdate<Schema::IndexBuild::StartTime>(info.StartTime.Seconds())
    );
    if (info.UserSID) {
        persistedBuildIndex.Update(
            NIceDb::TUpdate<Schema::IndexBuild::UserSID>(*info.UserSID)
        );
    }
    if (info.IsRebuild) {
        persistedBuildIndex.Update(
            NIceDb::TUpdate<Schema::IndexBuild::IsRebuild>(true),
            NIceDb::TUpdate<Schema::IndexBuild::RebuildIndexName>(info.RebuildIndexName)
        );
    }
    // Persist details of the index build operation: ImplTableDescriptions and SpecializedIndexDescription.
    // We have chosen TIndexCreationConfig's string representation as the serialization format.
    if (bool hasSpecializedDescription = !std::holds_alternative<std::monostate>(info.SpecializedIndexDescription);
        info.ImplTableDescriptions || hasSpecializedDescription
    ) {
        NKikimrSchemeOp::TIndexCreationConfig serializableRepresentation;

        for (const auto& description : info.ImplTableDescriptions) {
            *serializableRepresentation.AddIndexImplTableDescriptions() = description;
        }

        switch (info.IndexType) {
            case NKikimrSchemeOp::EIndexTypeGlobal:
            case NKikimrSchemeOp::EIndexTypeGlobalAsync:
            case NKikimrSchemeOp::EIndexTypeGlobalUnique:
                // no specialized index description
                Y_ASSERT(std::holds_alternative<std::monostate>(info.SpecializedIndexDescription));
                break;
            case NKikimrSchemeOp::EIndexTypeGlobalJson:
            case NKikimrSchemeOp::EIndexTypeGlobalJsonCompact:
                // JSON indexes carry a fulltext description only when rowid mode (__ydb_row_id as doc_id)
                // has been enabled; otherwise there is no specialized index description.
                if (const auto* ft = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(&info.SpecializedIndexDescription)) {
                    *serializableRepresentation.MutableFulltextIndexDescription() = *ft;
                } else {
                    Y_ASSERT(std::holds_alternative<std::monostate>(info.SpecializedIndexDescription));
                }
                break;
            case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
                *serializableRepresentation.MutableVectorIndexKmeansTreeDescription() =
                    std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(info.SpecializedIndexDescription);
                break;
            case NKikimrSchemeOp::EIndexTypeGlobalHnsw:
                *serializableRepresentation.MutableHnswIndexDescription() =
                    std::get<NKikimrSchemeOp::THnswIndexDescription>(info.SpecializedIndexDescription);
                break;
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextPlain:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextRelevance:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompact:
            case NKikimrSchemeOp::EIndexTypeGlobalFulltextCompactRelevance:
                *serializableRepresentation.MutableFulltextIndexDescription() =
                    std::get<NKikimrSchemeOp::TFulltextIndexDescription>(info.SpecializedIndexDescription);
                break;
            default:
                Y_DEBUG_ABORT_S(NTableIndex::InvalidIndexType(info.IndexType));
                break;
        }

        persistedBuildIndex.Update(
            NIceDb::TUpdate<Schema::IndexBuild::CreationConfig>(serializableRepresentation.SerializeAsString())
        );
    }

    ui32 columnNo = 0;
    for (ui32 i = 0; i < info.IndexColumns.size(); ++i, ++columnNo) {
        db.Table<Schema::IndexBuildColumns>().Key(info.Id, columnNo).Update(
            NIceDb::TUpdate<Schema::IndexBuildColumns::ColumnName>(info.IndexColumns[i]),
            NIceDb::TUpdate<Schema::IndexBuildColumns::ColumnKind>(EIndexColumnKind::KeyColumn)
        );
    }

    for (ui32 i = 0; i < info.DataColumns.size(); ++i, ++columnNo) {
        db.Table<Schema::IndexBuildColumns>().Key(info.Id, columnNo).Update(
            NIceDb::TUpdate<Schema::IndexBuildColumns::ColumnName>(info.DataColumns[i]),
            NIceDb::TUpdate<Schema::IndexBuildColumns::ColumnKind>(EIndexColumnKind::DataColumn)
        );
    }

    for(ui32 i = 0; i < info.BuildColumns.size(); i++) {
        db.Table<Schema::BuildColumnOperationSettings>().Key(info.Id, i).Update(
            NIceDb::TUpdate<Schema::BuildColumnOperationSettings::ColumnName>(info.BuildColumns[i].ColumnName),
            NIceDb::TUpdate<Schema::BuildColumnOperationSettings::DefaultFromLiteral>(
                TString(info.BuildColumns[i].DefaultFromLiteral.SerializeAsString())),
            NIceDb::TUpdate<Schema::BuildColumnOperationSettings::NotNull>(info.BuildColumns[i].NotNull),
            NIceDb::TUpdate<Schema::BuildColumnOperationSettings::FamilyName>(info.BuildColumns[i].FamilyName),
            NIceDb::TUpdate<Schema::BuildColumnOperationSettings::DefaultFromSequence>(info.BuildColumns[i].DefaultFromSequence),
            NIceDb::TUpdate<Schema::BuildColumnOperationSettings::BitReverseSequenceValue>(info.BuildColumns[i].BitReverseSequenceValue)
        );
    }
}

void TSchemeShard::PersistBuildIndexSpecializedDescription(NIceDb::TNiceDb& db, const TIndexBuildInfo& info) {
    NKikimrSchemeOp::TIndexCreationConfig serializableRepresentation;

    for (const auto& description : info.ImplTableDescriptions) {
        *serializableRepresentation.AddIndexImplTableDescriptions() = description;
    }

    switch (info.IndexType) {
        case NKikimrSchemeOp::EIndexTypeGlobalVectorKmeansTree:
            *serializableRepresentation.MutableVectorIndexKmeansTreeDescription() =
                std::get<NKikimrSchemeOp::TVectorIndexKmeansTreeDescription>(info.SpecializedIndexDescription);
            break;
        case NKikimrSchemeOp::EIndexTypeGlobalHnsw:
            *serializableRepresentation.MutableHnswIndexDescription() =
                std::get<NKikimrSchemeOp::THnswIndexDescription>(info.SpecializedIndexDescription);
            break;
        default:
            break;
    }

    db.Table<Schema::IndexBuild>().Key(info.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::CreationConfig>(serializableRepresentation.SerializeAsString())
    );
}

void TSchemeShard::PersistBuildIndexState(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::State>(ui32(indexInfo.State)),
        NIceDb::TUpdate<Schema::IndexBuild::SubState>(ui32(indexInfo.SubState)),
        NIceDb::TUpdate<Schema::IndexBuild::Issue>(indexInfo.GetIssue()),
        NIceDb::TUpdate<Schema::IndexBuild::StartTime>(indexInfo.StartTime.Seconds()),
        NIceDb::TUpdate<Schema::IndexBuild::EndTime>(indexInfo.EndTime.Seconds())
    );
}

void TSchemeShard::PersistBuildIndexCancelRequest(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::CancelRequest>(indexInfo.CancelRequested));
}

void TSchemeShard::PersistBuildIndexAddIssue(NIceDb::TNiceDb& db, TIndexBuildInfo& indexInfo, const TString& issue) {
    if (indexInfo.AddIssue(issue)) {
        db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
            NIceDb::TUpdate<Schema::IndexBuild::Issue>(indexInfo.GetIssue()));
    }
}

void TSchemeShard::PersistBuildIndexFulltextProvisioning(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::FulltextNeedsRowIdColumn>(indexInfo.FulltextNeedsRowIdColumn),
        NIceDb::TUpdate<Schema::IndexBuild::FulltextNeedsUniqueIndex>(indexInfo.FulltextNeedsUniqueIndex),
        NIceDb::TUpdate<Schema::IndexBuild::AutoUniqueIndexName>(indexInfo.AutoUniqueIndexName),
        NIceDb::TUpdate<Schema::IndexBuild::RowIdColumnBuildId>(indexInfo.RowIdColumnBuildId),
        NIceDb::TUpdate<Schema::IndexBuild::RowIdUniqueBuildId>(indexInfo.RowIdUniqueBuildId),
        NIceDb::TUpdate<Schema::IndexBuild::ParentBuildId>(indexInfo.ParentBuildId));
}

void TSchemeShard::PersistBuildIndexAlterMainTableTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::AlterMainTableTxId>(indexInfo.AlterMainTableTxId),
        NIceDb::TUpdate<Schema::IndexBuild::AlterMainTableTxStatus>(indexInfo.AlterMainTableTxStatus),
        NIceDb::TUpdate<Schema::IndexBuild::AlterMainTableTxDone>(indexInfo.AlterMainTableTxDone));
}

void TSchemeShard::PersistBuildIndexCreateBuildSequenceTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::CreateBuildSequenceTxId>(indexInfo.CreateBuildSequenceTxId),
        NIceDb::TUpdate<Schema::IndexBuild::CreateBuildSequenceTxStatus>(indexInfo.CreateBuildSequenceTxStatus),
        NIceDb::TUpdate<Schema::IndexBuild::CreateBuildSequenceTxDone>(indexInfo.CreateBuildSequenceTxDone));
}

void TSchemeShard::PersistBuildIndexInitiateTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::InitiateTxId>(indexInfo.InitiateTxId),
        NIceDb::TUpdate<Schema::IndexBuild::InitiateTxStatus>(indexInfo.InitiateTxStatus),
        NIceDb::TUpdate<Schema::IndexBuild::InitiateTxDone>(indexInfo.InitiateTxDone));
}

void TSchemeShard::PersistBuildIndexApplyTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::ApplyTxId>(indexInfo.ApplyTxId),
        NIceDb::TUpdate<Schema::IndexBuild::ApplyTxStatus>(indexInfo.ApplyTxStatus),
        NIceDb::TUpdate<Schema::IndexBuild::ApplyTxDone>(indexInfo.ApplyTxDone));
}

void TSchemeShard::PersistBuildIndexLockTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::LockTxId>(indexInfo.LockTxId),
        NIceDb::TUpdate<Schema::IndexBuild::LockTxStatus>(indexInfo.LockTxStatus),
        NIceDb::TUpdate<Schema::IndexBuild::LockTxDone>(indexInfo.LockTxDone));
}

void TSchemeShard::PersistBuildIndexUnlockTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::UnlockTxDone>(indexInfo.UnlockTxDone),
        NIceDb::TUpdate<Schema::IndexBuild::UnlockTxStatus>(indexInfo.UnlockTxStatus),
        NIceDb::TUpdate<Schema::IndexBuild::UnlockTxId>(indexInfo.UnlockTxId));
}

void TSchemeShard::PersistBuildIndexDropColumnsTx(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::DropColumnsTxId>(indexInfo.DropColumnsTxId),
        NIceDb::TUpdate<Schema::IndexBuild::DropColumnsTxStatus>(indexInfo.DropColumnsTxStatus),
        NIceDb::TUpdate<Schema::IndexBuild::DropColumnsTxDone>(indexInfo.DropColumnsTxDone));
}

void TSchemeShard::PersistBuildIndexProcessed(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::UploadRowsProcessed>(indexInfo.Processed.GetUploadRows()),
        NIceDb::TUpdate<Schema::IndexBuild::UploadBytesProcessed>(indexInfo.Processed.GetUploadBytes()),
        NIceDb::TUpdate<Schema::IndexBuild::ReadRowsProcessed>(indexInfo.Processed.GetReadRows()),
        NIceDb::TUpdate<Schema::IndexBuild::ReadBytesProcessed>(indexInfo.Processed.GetReadBytes()),
        NIceDb::TUpdate<Schema::IndexBuild::CpuTimeUsProcessed>(indexInfo.Processed.GetCpuTimeUs())
    );
}

void TSchemeShard::PersistBuildIndexBilled(NIceDb::TNiceDb& db, const TIndexBuildInfo& indexInfo) {
    db.Table<Schema::IndexBuild>().Key(indexInfo.Id).Update(
        NIceDb::TUpdate<Schema::IndexBuild::UploadRowsBilled>(indexInfo.Billed.GetUploadRows()),
        NIceDb::TUpdate<Schema::IndexBuild::UploadBytesBilled>(indexInfo.Billed.GetUploadBytes()),
        NIceDb::TUpdate<Schema::IndexBuild::ReadRowsBilled>(indexInfo.Billed.GetReadRows()),
        NIceDb::TUpdate<Schema::IndexBuild::ReadBytesBilled>(indexInfo.Billed.GetReadBytes()),
        NIceDb::TUpdate<Schema::IndexBuild::CpuTimeUsBilled>(indexInfo.Processed.GetCpuTimeUs())
    );
}

void TSchemeShard::PersistBuildIndexShardStatus(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus) {
    db.Table<Schema::IndexBuildShardStatus>().Key(buildId, shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastKeyAck>(shardStatus.LastKeyAck),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Status>(shardStatus.Status),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Message>(shardStatus.DebugMessage),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::UploadStatus>(shardStatus.UploadStatus),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::UploadRowsProcessed>(shardStatus.Processed.GetUploadRows()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::UploadBytesProcessed>(shardStatus.Processed.GetUploadBytes()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::ReadRowsProcessed>(shardStatus.Processed.GetReadRows()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::ReadBytesProcessed>(shardStatus.Processed.GetReadBytes()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::CpuTimeUsProcessed>(shardStatus.Processed.GetCpuTimeUs())
    );
}

void TSchemeShard::PersistBuildIndexShardRange(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus) {
    NKikimrTx::TKeyRange range;
    shardStatus.Range.Serialize(range);
    db.Table<Schema::IndexBuildShardStatus>().Key(buildId, shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Status>(shardStatus.Status),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Message>(shardStatus.DebugMessage),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Range>(range),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::ReadRowsProcessed>(shardStatus.Processed.GetReadRows()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::ReadBytesProcessed>(shardStatus.Processed.GetReadBytes())
    );
}

void TSchemeShard::PersistBuildIndexShardStatusFulltext(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus) {
    db.Table<Schema::IndexBuildShardStatus>().Key(buildId, shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastKeyAck>(shardStatus.LastKeyAck),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::DocCount>(shardStatus.DocCount),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::TotalDocLength>(shardStatus.TotalDocLength),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstToken>(shardStatus.FirstToken),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastToken>(shardStatus.LastToken),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstTokenRows>(shardStatus.FirstTokenRows),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastTokenRows>(shardStatus.LastTokenRows),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstPrefix>(shardStatus.FirstPrefix),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstPrefixDocCount>(shardStatus.FirstPrefixDocCount),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstPrefixSumDocLength>(shardStatus.FirstPrefixSumDocLength),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastPrefix>(shardStatus.LastPrefix),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastPrefixDocCount>(shardStatus.LastPrefixDocCount),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastPrefixSumDocLength>(shardStatus.LastPrefixSumDocLength)
    );
}

void TSchemeShard::PersistBuildIndexShardStatusInitiate(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, const TIndexBuildShardStatus& shardStatus) {
    NKikimrTx::TKeyRange range;
    shardStatus.Range.Serialize(range);
    db.Table<Schema::IndexBuildShardStatus>().Key(buildId, shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Range>(range),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastKeyAck>(shardStatus.LastKeyAck),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Status>(shardStatus.Status),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::UploadStatus>(shardStatus.UploadStatus)
    );
}

void TSchemeShard::PersistBuildIndexShardStatusReset(NIceDb::TNiceDb& db, TIndexBuildId buildId, const TShardIdx& shardIdx, TIndexBuildShardStatus& shardStatus) {
    shardStatus.Status = NKikimrIndexBuilder::EBuildStatus::INVALID;
    shardStatus.Processed = {};
    db.Table<Schema::IndexBuildShardStatus>().Key(buildId, shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::Status>(shardStatus.Status),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::UploadRowsProcessed>(shardStatus.Processed.GetUploadRows()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::UploadBytesProcessed>(shardStatus.Processed.GetUploadBytes()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::ReadRowsProcessed>(shardStatus.Processed.GetReadRows()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::ReadBytesProcessed>(shardStatus.Processed.GetReadBytes()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::CpuTimeUsProcessed>(shardStatus.Processed.GetCpuTimeUs()),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::DocCount>(0),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::TotalDocLength>(0),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstToken>(""),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastToken>(""),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstTokenRows>(0),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastTokenRows>(0),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstPrefix>(""),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstPrefixDocCount>(0),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::FirstPrefixSumDocLength>(0),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastPrefix>(""),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastPrefixDocCount>(0),
        NIceDb::TUpdate<Schema::IndexBuildShardStatus::LastPrefixSumDocLength>(0)
    );
}

void TSchemeShard::PersistBuildIndexShardStatusReset(NIceDb::TNiceDb& db, TIndexBuildInfo& info) {
    for (const auto& [shardIdx, _]: info.Shards) {
        db.Table<Schema::IndexBuildShardStatus>().Key(info.Id, shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Delete();
    }
    info.Shards.clear();
}

void TSchemeShard::PersistBuildIndexKMeansState(NIceDb::TNiceDb& db, const TIndexBuildInfo& buildInfo) {
    db.Table<Schema::KMeansTreeProgress>().Key(buildInfo.Id).Update(
        NIceDb::TUpdate<Schema::KMeansTreeProgress::Level>(buildInfo.KMeans.Level),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::State>(buildInfo.KMeans.State),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::Parent>(buildInfo.KMeans.Parent),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::ParentBegin>(buildInfo.KMeans.ParentBegin),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::Child>(buildInfo.KMeans.Child),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::ChildBegin>(buildInfo.KMeans.ChildBegin),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::TableSize>(buildInfo.KMeans.TableSize),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::Round>(buildInfo.KMeans.Round),
        NIceDb::TUpdate<Schema::KMeansTreeProgress::IsEmpty>(buildInfo.KMeans.IsEmpty)
    );
}

void TSchemeShard::PersistBuildIndexSampleForget(NIceDb::TNiceDb& db, const TIndexBuildInfo& info) {
    Y_ASSERT(info.IsBuildVectorIndex());
    for (ui32 row = 0; row < info.KMeans.K * 2; ++row) {
        db.Table<Schema::KMeansTreeSample>().Key(info.Id, row).Delete();
    }
}

bool TSchemeShard::PersistBuildIndexSampleForgetAll(NIceDb::TNiceDb& db, const TIndexBuildInfo& info) {
    // There may be more KMeansTreeSamples than 2*K when an index is build with overlap
    // We want forget to work correctly even with index builds failed because of some reason
    // So we don't want to remove all samples instead of relying on FilterBorderRows.size()
    Y_ENSURE(info.IsBuildVectorIndex());
    ui32 maxCount = 0;
    {
        auto rowset = db.Table<Schema::KMeansTreeSample>().Reverse().Range(info.Id).Select();
        if (!rowset.IsReady()) {
            return false;
        }
        while (!rowset.EndOfSet()) {
            TIndexBuildId id = rowset.template GetValue<Schema::KMeansTreeSample::Id>();
            if (id != info.Id) {
                break;
            }
            maxCount = rowset.template GetValue<Schema::KMeansTreeSample::Row>();
            break;
        }
    }
    for (ui32 row = 0; row <= maxCount; ++row) {
        db.Table<Schema::KMeansTreeSample>().Key(info.Id, row).Delete();
    }
    return true;
}

void TSchemeShard::PersistBuildIndexSampleToClusters(NIceDb::TNiceDb& db, TIndexBuildInfo& info) {
    TVector<TString> clusters;
    for (const auto& [_, row] : info.Sample.Rows) {
        clusters.push_back(TString(TSerializedCellVec::ExtractCell(row, 0).AsBuf()));
    }
    for (ui32 i = info.KMeans.K; i <= 2*info.KMeans.K; i++) {
        db.Table<Schema::KMeansTreeSample>().Key(info.Id, i).Delete();
    }
    for (ui32 i = 0; i < info.Sample.Rows.size(); i++) {
        db.Table<Schema::KMeansTreeClusters>().Key(info.Id, i).Update(
            NIceDb::TUpdate<Schema::KMeansTreeClusters::OldSize>(0),
            NIceDb::TUpdate<Schema::KMeansTreeClusters::Size>(0),
            NIceDb::TUpdate<Schema::KMeansTreeClusters::Data>(clusters[i])
        );
    }
    for (ui32 i = info.Sample.Rows.size(); i < info.KMeans.K; i++) {
        db.Table<Schema::KMeansTreeClusters>().Key(info.Id, i).Delete();
    }
    bool ok = info.Clusters->SetClusters(std::move(clusters));
    Y_ENSURE(ok);
}

void TSchemeShard::PersistBuildIndexClustersToSample(NIceDb::TNiceDb& db, TIndexBuildInfo& info) {
    info.Sample.Clear();
    const auto & clusters = info.Clusters->GetClusters();
    const auto & sizes = info.Clusters->GetClusterSizes();
    for (ui32 i = 0; i < clusters.size(); i++) {
        auto sampleRow = TSerializedCellVec::Serialize(TVector<TCell>{TCell(clusters[i])});
        info.Sample.Add(i+1, sampleRow);
        db.Table<Schema::KMeansTreeSample>().Key(info.Id, i).Update(
            NIceDb::TUpdate<Schema::KMeansTreeSample::Probability>(i+1),
            NIceDb::TUpdate<Schema::KMeansTreeSample::Data>(sampleRow)
        );
        db.Table<Schema::KMeansTreeClusters>().Key(info.Id, i).Update(
            NIceDb::TUpdate<Schema::KMeansTreeClusters::OldSize>(sizes[i]),
            NIceDb::TUpdate<Schema::KMeansTreeClusters::Size>(0),
            NIceDb::TUpdate<Schema::KMeansTreeClusters::Data>(clusters[i])
        );
    }
    for (ui32 i = clusters.size(); i < 2*info.KMeans.K; ++i) {
        db.Table<Schema::KMeansTreeSample>().Key(info.Id, i).Delete();
    }
    for (ui32 i = clusters.size(); i < info.KMeans.K; i++) {
        db.Table<Schema::KMeansTreeClusters>().Key(info.Id, i).Delete();
    }
}

void TSchemeShard::PersistBuildIndexClusterSize(NIceDb::TNiceDb& db, const TIndexBuildInfo& info, ui32 i) {
    auto& sizes = info.Clusters->GetClusterSizes();
    db.Table<Schema::KMeansTreeClusters>().Key(info.Id, i).Update(
        NIceDb::TUpdate<Schema::KMeansTreeClusters::OldSize>(sizes[i])
    );
}

void TSchemeShard::PersistBuildIndexClustersUpdate(NIceDb::TNiceDb& db, const TIndexBuildInfo& info) {
    auto& newClusters = info.Clusters->GetClusters();
    auto& newSizes = info.Clusters->GetNextClusterSizes();
    for (ui32 i = 0; i < newClusters.size(); i++) {
        if (newSizes[i] > 0) {
            db.Table<Schema::KMeansTreeClusters>().Key(info.Id, i).Update(
                NIceDb::TUpdate<Schema::KMeansTreeClusters::Size>(newSizes[i]),
                NIceDb::TUpdate<Schema::KMeansTreeClusters::Data>(newClusters[i])
            );
        }
    }
}

void TSchemeShard::PersistBuildIndexClustersForget(NIceDb::TNiceDb& db, const TIndexBuildInfo& info) {
    Y_ASSERT(info.IsBuildVectorIndex());
    for (ui32 row = 0; row < info.KMeans.K; ++row) {
        db.Table<Schema::KMeansTreeClusters>().Key(info.Id, row).Delete();
    }
}

bool TSchemeShard::PersistBuildIndexForget(NIceDb::TNiceDb& db, const TIndexBuildInfo& info) {
    db.Table<Schema::IndexBuild>().Key(info.Id).Delete();

    ui32 columnNo = 0;
    for (ui32 i = 0; i < info.IndexColumns.size(); ++i, ++columnNo) {
        db.Table<Schema::IndexBuildColumns>().Key(info.Id, columnNo).Delete();
    }

    for (ui32 i = 0; i < info.DataColumns.size(); ++i, ++columnNo) {
        db.Table<Schema::IndexBuildColumns>().Key(info.Id, columnNo).Delete();
    }

    for (const auto& item: info.Shards) {
        auto shardIdx = item.first;
        db.Table<Schema::IndexBuildShardStatus>().Key(info.Id, shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Delete();
    }

    for(ui32 idx = 0; idx < info.BuildColumns.size(); ++idx) {
        db.Table<Schema::BuildColumnOperationSettings>().Key(info.Id, idx).Delete();
    }

    if (info.IsBuildVectorIndex()) {
        db.Table<Schema::KMeansTreeProgress>().Key(info.Id).Delete();
        if (!PersistBuildIndexSampleForgetAll(db, info)) {
            return false;
        }
        info.KMeans.EraseStoredCompactFilterBorders(db, info.Id);
        PersistBuildIndexClustersForget(db, info);
    }
    return true;
}

void TSchemeShard::Resume(const TDeque<TIndexBuildId>& indexIds, const TActorContext& ctx) {
    for (const auto& id : indexIds) {
        if (const auto* opPtr = SetColumnConstraintOperations.FindPtr(id); opPtr) {
            Execute(CreateTxSetColumnConstraintProgress(id), ctx);
        } else if (const auto* buildInfoPtr = IndexBuilds.FindPtr(id); buildInfoPtr && !buildInfoPtr->get()->IsBroken) {
            Execute(CreateTxProgress(id), ctx);
        }
    }
}

const TIndexBuildInfo* TIndexBuildInfo::FindByRebuildReplacement(const TSchemeShard& ss, const TPathElement& indexPath) {
    TStringBuf name = indexPath.Name;
    ui64 buildId;
    if (!name.SkipPrefix(TIndexBuildInfo::RebuildIndexNamePrefix) || !TryFromString(name, buildId)) {
        return nullptr;
    }

    // The name locates the build record. Creation and parent identity prove ownership.
    const auto* build = ss.IndexBuilds.FindPtr(TIndexBuildId(buildId));
    if (build && (*build)->IsGlobalSyncRebuild() && indexPath.IsTableIndex() && !indexPath.Dropped()
        && indexPath.CreateTxId && (*build)->InitiateTxId == indexPath.CreateTxId
        && (*build)->TablePathId == indexPath.ParentPathId && (*build)->RebuildIndexName == indexPath.Name) {
        return build->get();
    }
    return nullptr;
}

const TPathElement* TIndexBuildInfo::FindRebuildReplacementPath(const TSchemeShard& ss) const {
    const auto* table = ss.PathsById.FindPtr(TablePathId);
    const auto* indexId = table ? (*table)->FindChild(RebuildIndexName) : nullptr;
    const auto* index = indexId ? ss.PathsById.FindPtr(*indexId) : nullptr;
    return index && FindByRebuildReplacement(ss, **index) == this ? index->Get() : nullptr;
}

const TIndexBuildInfo* TIndexBuildInfo::FindByRebuildApplyTx(const TSchemeShard& ss, TTxId txId) {
    const auto* id = ss.TxIdToIndexBuilds.FindPtr(txId);
    const auto* build = id ? ss.IndexBuilds.FindPtr(*id) : nullptr;
    return build && (*build)->IsGlobalSyncRebuild() && (*build)->ApplyTxId == txId ? build->get() : nullptr;
}

bool TIndexBuildInfo::HasRebuildCleanupResources(const TSchemeShard& ss) const {
    return IsGlobalSyncRebuild()
        && (ss.HasTableSnapshot(TablePathId, InitiateTxId) || FindRebuildReplacementPath(ss));
}

bool TSchemeShard::IsActiveIndexRebuildReplacement(const TPathElement& indexPath) const {
    return TIndexBuildInfo::FindByRebuildReplacement(*this, indexPath);
}

void TSchemeShard::SetupRouting(const TDeque<TIndexBuildId>& indexIds, const TActorContext &) {
    for (const auto& id : indexIds) {
        const auto* buildInfoPtr = IndexBuilds.FindPtr(id);
        if (!buildInfoPtr) {
            continue;
        }
        const auto& buildInfo = *buildInfoPtr->get();

        auto handle = [&] (auto txId) {
            if (txId) {
                auto [it, emplaced] = TxIdToIndexBuilds.try_emplace(txId, buildInfo.Id);
                Y_ENSURE(it->second == buildInfo.Id);
            }
        };

        // TODO(mbkkt) order here is unexpected, is it intentional or accidental?
        handle(buildInfo.LockTxId);
        handle(buildInfo.CreateBuildSequenceTxId);
        handle(buildInfo.AlterMainTableTxId);
        handle(buildInfo.InitiateTxId);
        handle(buildInfo.ApplyTxId);
        handle(buildInfo.UnlockTxId);
        handle(buildInfo.DropColumnsTxId);
    }
}

}
}
