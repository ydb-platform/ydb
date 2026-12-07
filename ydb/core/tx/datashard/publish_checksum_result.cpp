#include "datashard_impl.h"

#include <ydb/library/aclib/user_context.h>
#include <ydb/library/table_digest/aggregate.h>

namespace NKikimr::NDataShard {

IDataShardChangeCollector::TChange TDataShard::PersistChecksumRecord(NIceDb::TNiceDb& db, TChangeRecord::EKind kind, TRowVersion version,
    const TPathId& tableId, ui64 schemaVersion, const TPathId& streamId, TString body) {
    const ui64 order = AllocateChangeRecordOrder(db);
    auto record = TChangeRecordBuilder(kind)
                      .WithOrder(order)
                      .WithGroup(0)
                      .WithStep(version.Step)
                      .WithTxId(version.TxId)
                      .WithPathId(streamId)
                      .WithTableId(tableId)
                      .WithSchemaVersion(schemaVersion)
                      .WithBody(std::move(body))
                      .WithUserCtx(NACLib::TUserContextBuilder().WithUserSID(BUILTIN_ACL_CDC_WITHOUT_USER_SID).Build()).Build();
    PersistChangeRecord(db, *record);
    return {
        .Order = record->GetOrder(),
        .Group = record->GetGroup(),
        .Step = record->GetStep(),
        .TxId = record->GetTxId(),
        .PathId = record->GetPathId(),
        .BodySize = record->GetBodySize(),
        .TableId = record->GetTableId(),
        .SchemaVersion = record->GetSchemaVersion(),
    };
}

class TDataShard::TTxPublishChecksumResult: public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    TEvDataShard::TEvPublishChecksumResult::TPtr Request;
    TVector<IDataShardChangeCollector::TChange> Changes;
    Ydb::StatusIds::StatusCode Status = Ydb::StatusIds::SUCCESS;

public:
    TTxPublishChecksumResult(TDataShard* self, TEvDataShard::TEvPublishChecksumResult::TPtr request)
        : TBase(self)
        , Request(std::move(request))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_PUBLISH_CHECKSUM_RESULT;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Self->State != TShardState::Ready || Self->Stopping || Self->Pipeline.HasDrop() ||
            Self->DatabaseFreeze.GetStage() >= NKikimrTxDataShard::TDatabaseFreezeState::DRAIN_CDC) {
            Status = Ydb::StatusIds::UNAVAILABLE;
            return true;
        }
        const auto& result = Request->Get()->Record.GetResult();
        const auto& meta = result.GetMeta();
        const auto tableId = TPathId::FromProto(meta.GetTableId());
        const auto* table = Self->GetUserTables().FindPtr(tableId.LocalPathId);
        const bool success = result.GetStatus() == Ydb::StatusIds::SUCCESS;
        const auto algorithm = NYql::NDigest::TryParseAlgorithm(meta.GetAlgorithm());
        if (!AppData(ctx)->FeatureFlags.GetEnableAsyncReplicationChecksumCheck() || !table || tableId.OwnerId != Self->GetPathOwnerId() ||
            (*table)->IsBackup || (*table)->IsReplicated() || !algorithm || meta.GetAlgorithmVersion() != 1 || !meta.GetSnapshotStep() ||
            !meta.GetSnapshotTxId() || !meta.StreamPathIdsSize() || result.GetStatus() == Ydb::StatusIds::STATUS_CODE_UNSPECIFIED ||
            (success && !NYql::NDigest::IsValidHexDigest(*algorithm, result.GetChecksum().GetHash()))) {
            Status = Ydb::StatusIds::BAD_REQUEST;
            return true;
        }
        const TSnapshotKey checkpoint(tableId, meta.GetSnapshotStep(), meta.GetSnapshotTxId());
        auto& snapshots = Self->GetSnapshotManager();
        const auto* snapshot = snapshots.FindAvailable(checkpoint);
        if (!snapshot) {
            Status = Ydb::StatusIds::PRECONDITION_FAILED;
            return true;
        }
        if (snapshot->HasFlags(TSnapshot::FlagChecksumResultPublished)) {
            return true;
        }
        if (Self->CheckChangesQueueOverflow()) {
            Status = Ydb::StatusIds::OVERLOADED;
            return true;
        }
        const bool keyRangeFeedsOnly = Request->Get()->Record.GetKeyRangeFeedsOnly();
        TVector<TPathId> feeds;
        for (const auto& id : meta.GetStreamPathIds()) {
            const auto pathId = TPathId::FromProto(id);
            const auto* feed = (*table)->CdcStreams.FindPtr(pathId);
            if (keyRangeFeedsOnly) {
                if (!feed) {
                    Status = Ydb::StatusIds::PRECONDITION_FAILED;
                    return true;
                }
                if (feed->PartitioningMode != NKikimrSchemeOp::ECdcStreamPartitioningModeKeyRange) {
                    continue;
                }
            }
            if (feed && feed->State == NKikimrSchemeOp::ECdcStreamStateReady && feed->Format == NKikimrSchemeOp::ECdcStreamFormatJson) {
                feeds.push_back(pathId);
            } else if (success) {
                Status = Ydb::StatusIds::PRECONDITION_FAILED;
                return true;
            }
        }

        // The queue order is allocated here. The payload keeps the source checkpoint version.
        const auto version = Self->GetMvccTxVersion(EMvccTxMode::ReadWrite);
        NIceDb::TNiceDb db(txc.DB);
        auto record = result;
        record.MutableMeta()->ClearStreamPathIds();
        const auto body = record.SerializeAsString();
        for (const auto& pathId : feeds) {
            Changes.push_back(Self->PersistChecksumRecord(
                db, TChangeRecord::EKind::CdcChecksumResult, version, tableId, (*table)->GetTableSchemaVersion(), pathId, body));
        }
        snapshots.PersistAddSnapshotFlags(db, checkpoint, TSnapshot::FlagChecksumResultPublished);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Self->EnqueueChangeRecords(std::move(Changes));
        auto reply = MakeHolder<TEvDataShard::TEvPublishChecksumResultResponse>();
        reply->Record.SetStatus(Status);
        ctx.Send(Request->Sender, reply.Release(), 0, Request->Cookie);
    }
};

void TDataShard::Handle(TEvDataShard::TEvPublishChecksumResult::TPtr& ev, const TActorContext& ctx) {
    Execute(new TTxPublishChecksumResult(this, std::move(ev)), ctx);
}

}   // namespace NKikimr::NDataShard
