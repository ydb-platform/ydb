#include "datashard_impl.h"

#include <ydb/core/tablet_flat/tablet_flat_executor.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TDataShard::TTxSaveAsyncIndexChanges : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
private:
    TEvPrivate::TEvAsyncIndexChanges::TPtr Ev;
    bool Saved = false;

public:
    TTxSaveAsyncIndexChanges(TDataShard* ds, TEvPrivate::TEvAsyncIndexChanges::TPtr& ev)
        : TTransactionBase(ds)
        , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_REPLICATION_SOURCE_OFFSETS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto* msg = Ev->Get();
        const auto& page = msg->Page;

        YDB_LOG_DEBUG_CTX(ctx, "Received async index changes from srcTablet for table with pathId",
            {"tabletId", Self->TabletID()},
            {"srcTabletId", msg->SrcTabletId},
            {"pathId", msg->PathId},
            {"changes", page.ChangesSize()},
            {"finished", page.GetFinished()});

        const auto it = Self->ReceiveReplicationSourceOffsetsFrom.find(msg->SrcTabletId);
        if (it == Self->ReceiveReplicationSourceOffsetsFrom.end() || !it->second.Pending.contains(msg->PathId)) {
            YDB_LOG_WARN_CTX(ctx, "Ignoring unexpected async index changes from srcTablet for table with pathId",
                {"tabletId", Self->TabletID()},
                {"srcTabletId", msg->SrcTabletId},
                {"pathId", msg->PathId});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        Self->SaveAsyncIndexChanges(db, msg->SrcTabletId, msg->PathId, page.GetChanges(), page.GetNext());
        Saved = true;
        return true;
    }

    void Complete(const TActorContext&) override {
        if (!Saved) {
            return;
        }
        const auto* msg = Ev->Get();
        auto& position = Self->ReceiveReplicationSourceOffsetsFrom[msg->SrcTabletId].AsyncIndexChangesPosition;
        position = msg->Page.GetNext();
        if (msg->Page.GetFinished()) {
            Self->RequestReplicationSourceOffsets(msg->SrcTabletId, msg->PathId);
            return;
        }
        Self->RequestAsyncIndexChangesFromSrc(msg->SrcTabletId, msg->PathId, position);
    }
};

void TDataShard::StartAsyncIndexSplitMergeTransfer(ui64 srcTabletId, const TPathId& pathId) {
    RequestAsyncIndexChangesFromSrc(srcTabletId, pathId,
        ReceiveReplicationSourceOffsetsFrom[srcTabletId].AsyncIndexChangesPosition);
}

void TDataShard::CompleteAsyncIndexSplitMergeTransfer(NIceDb::TNiceDb& db, ui64 srcTabletId) {
    db.Table<Schema::AsyncIndexSplitMergeTransfers>().Key(srcTabletId).Delete();
}

bool TDataShard::LoadAsyncIndexSplitMergeTransfers(NIceDb::TNiceDb& db) {
    using TTransfers = Schema::AsyncIndexSplitMergeTransfers;
    if (State != TShardState::SplitDstReceivingSnapshot || !db.HaveTable<TTransfers>()) {
        return true;
    }
    auto rows = db.Table<TTransfers>().Select();
    if (!rows.IsReady()) {
        return false;
    }
    while (!rows.EndOfSet()) {
        auto& position = ReceiveReplicationSourceOffsetsFrom[rows.GetValue<TTransfers::SrcTabletId>()].AsyncIndexChangesPosition;
        position.SetLockId(rows.GetValue<TTransfers::NextLockId>());
        position.SetLockOffset(rows.GetValue<TTransfers::NextLockOffset>());
        if (!rows.Next()) {
            return false;
        }
    }
    return true;
}

void TDataShard::SaveAsyncIndexChanges(
        NIceDb::TNiceDb& db,
        ui64 srcTabletId,
        const TPathId& pathId,
        const google::protobuf::RepeatedPtrField<NKikimrTxDataShard::TAsyncIndexChange>& changes,
        const NKikimrTxDataShard::TAsyncIndexChangesPosition& next)
{
    using TTransfers = Schema::AsyncIndexSplitMergeTransfers;
    const auto schema = FindUserTable(pathId);
    for (const auto& change : changes) {
        const auto txId = change.GetWriteTxId();
        auto record = TChangeRecordBuilder(TChangeRecord::EKind::AsyncIndex)
            .WithLockId(txId)
            .WithLockOffset(GetNextChangeRecordLockOffset(txId))
            .WithTableId(pathId)
            .WithPathId(TPathId::FromProto(change.GetIndexId()))
            .WithSchemaVersion(change.GetSchemaVersion())
            .WithSchema(schema)
            .WithBody(change.GetBody())
            .Build();
        PersistChangeRecord(db, *record);
    }
    db.Table<TTransfers>().Key(srcTabletId).Update(
        NIceDb::TUpdate<TTransfers::NextLockId>(next.GetLockId()),
        NIceDb::TUpdate<TTransfers::NextLockOffset>(next.GetLockOffset()));
}

void TDataShard::Handle(TEvPrivate::TEvAsyncIndexChanges::TPtr& ev, const TActorContext& ctx) {
    Actors.erase(ev->Sender);
    Execute(new TTxSaveAsyncIndexChanges(this, ev), ctx);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
