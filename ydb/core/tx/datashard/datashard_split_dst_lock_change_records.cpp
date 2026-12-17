#include "datashard_impl.h"
#include "datashard_lock_change_records_client.h"

#include <ydb/core/tablet_flat/tablet_flat_executor.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

struct TDataShard::TLockChangeRecordsTransfersTable {
    using TTable = Schema::LockChangeRecordsTransfers;
    using TCursors = THashMap<ui64, std::optional<NKikimrTxDataShard::TLockChangeRecordsCursor>>;

    static std::optional<TCursors> Select(NIceDb::TNiceDb& db) {
        TCursors cursors;
        if (!db.HaveTable<TTable>()) {
            return cursors;
        }
        auto rows = db.Table<TTable>().Select();
        if (!rows.IsReady()) {
            return std::nullopt;
        }
        while (!rows.EndOfSet()) {
            cursors[rows.GetValue<TTable::SrcTabletId>()] = ReadCursor(rows);
            if (!rows.Next()) {
                return std::nullopt;
            }
        }
        return cursors;
    }

    static void WriteCursor(
            NIceDb::TNiceDb& db,
            ui64 srcTabletId,
            const std::optional<NKikimrTxDataShard::TLockChangeRecordsCursor>& cursor)
    {
        if (cursor) {
            db.Table<TTable>().Key(srcTabletId).Update(
                NIceDb::TUpdate<TTable::CursorWriteTxId>(cursor->GetWriteTxId()),
                NIceDb::TUpdate<TTable::CursorRecordIndex>(cursor->GetRecordIndex()));
        } else {
            db.Table<TTable>().Key(srcTabletId).Update(
                NIceDb::TNull<TTable::CursorWriteTxId>(),
                NIceDb::TNull<TTable::CursorRecordIndex>());
        }
    }

    static void Delete(NIceDb::TNiceDb& db, ui64 srcTabletId) {
        db.Table<TTable>().Key(srcTabletId).Delete();
    }

private:
    template <typename TRowset>
    static std::optional<NKikimrTxDataShard::TLockChangeRecordsCursor> ReadCursor(TRowset& rows) {
        if (!rows.template HaveValue<TTable::CursorWriteTxId>()) {
            return std::nullopt;
        }
        NKikimrTxDataShard::TLockChangeRecordsCursor cursor;
        cursor.SetWriteTxId(rows.template GetValue<TTable::CursorWriteTxId>());
        cursor.SetRecordIndex(rows.template GetValue<TTable::CursorRecordIndex>());
        return cursor;
    }
};

bool TDataShard::ShouldTransferLockChangeRecords(const TEvDataShard::TEvSplitTransferSnapshot& snapshot) const {
    const ui64 srcTabletId = snapshot.Record.GetSrcTabletId();
    return snapshot.Record.GetTransferLockChangeRecords()
        && ReceiveSnapshotsFrom.contains(srcTabletId)
        && !IsLockChangeRecordsTransferFinished(srcTabletId);
}

bool TDataShard::IsLockChangeRecordsTransferRunning(ui64 srcTabletId) const {
    const auto it = LockChangeRecordsTransfers.find(srcTabletId);
    return it != LockChangeRecordsTransfers.end() && it->second.Snapshot;
}

bool TDataShard::IsLockChangeRecordsTransferFinished(ui64 srcTabletId) const {
    const auto it = LockChangeRecordsTransfers.find(srcTabletId);
    return it != LockChangeRecordsTransfers.end() && !it->second.Cursor;
}

void TDataShard::RequestLockChangeRecords(ui64 srcTabletId) {
    const auto& cursor = *LockChangeRecordsTransfers.at(srcTabletId).Cursor;
    Actors.insert(RegisterWithSameMailbox(CreateLockChangeRecordsClient(SelfId(), srcTabletId, TabletID(), cursor)));
}

class TDataShard::TTxSaveLockChangeRecordsPage : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    TEvPrivate::TEvLockChangeRecordsPage::TPtr Ev;
    bool Saved = false;

public:
    TTxSaveLockChangeRecordsPage(TDataShard* ds, TEvPrivate::TEvLockChangeRecordsPage::TPtr& ev)
        : TTransactionBase(ds)
        , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_REPLICATION_SOURCE_OFFSETS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto* msg = Ev->Get();
        YDB_LOG_DEBUG_CTX(ctx, "Received lock change records from srcTablet",
            {"tabletId", Self->TabletID()},
            {"srcTabletId", msg->SrcTabletId},
            {"records", msg->Page.RecordsSize()},
            {"finished", !msg->Page.HasCursor()});

        if (!Self->IsLockChangeRecordsTransferRunning(msg->SrcTabletId)) {
            YDB_LOG_WARN_CTX(ctx, "Ignoring unexpected lock change records from srcTablet",
                {"tabletId", Self->TabletID()},
                {"srcTabletId", msg->SrcTabletId});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        Self->SaveLockChangeRecords(db, msg->Page.GetRecords());
        Self->SaveLockChangeRecordsCursor(db, msg->SrcTabletId, msg->Page.HasCursor()
            ? std::make_optional(msg->Page.GetCursor())
            : std::nullopt);
        Saved = true;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!Saved) {
            return;
        }
        const ui64 srcTabletId = Ev->Get()->SrcTabletId;
        if (Ev->Get()->Page.HasCursor()) {
            Self->RequestLockChangeRecords(srcTabletId);
        } else {
            Self->ApplySplitSnapshot(std::move(Self->LockChangeRecordsTransfers.at(srcTabletId).Snapshot), ctx);
        }
    }
};

void TDataShard::Handle(TEvPrivate::TEvLockChangeRecordsPage::TPtr& ev, const TActorContext& ctx) {
    Actors.erase(ev->Sender);
    Execute(new TTxSaveLockChangeRecordsPage(this, ev), ctx);
}

void TDataShard::SaveLockChangeRecords(
        NIceDb::TNiceDb& db,
        const google::protobuf::RepeatedPtrField<NKikimrTxDataShard::TLockChangeRecord>& records)
{
    for (const auto& proto : records) {
        const auto tableId = TPathId::FromProto(proto.GetTableId());
        auto record = TChangeRecordBuilder(static_cast<TChangeRecord::EKind>(proto.GetKind()))
            .WithLockId(proto.GetWriteTxId())
            .WithLockOffset(GetNextChangeRecordLockOffset(proto.GetWriteTxId()))
            .WithTableId(tableId)
            .WithPathId(TPathId::FromProto(proto.GetPathId()))
            .WithSchemaVersion(proto.GetSchemaVersion())
            .WithSchema(FindUserTable(tableId))
            .WithBody(proto.GetBody())
            .Build();
        PersistChangeRecord(db, *record);
    }
}

void TDataShard::SaveLockChangeRecordsCursor(
        NIceDb::TNiceDb& db,
        ui64 srcTabletId,
        const std::optional<NKikimrTxDataShard::TLockChangeRecordsCursor>& cursor)
{
    TLockChangeRecordsTransfersTable::WriteCursor(db, srcTabletId, cursor);
    LockChangeRecordsTransfers[srcTabletId].Cursor = cursor;
}

void TDataShard::RemoveLockChangeRecordsTransfer(NIceDb::TNiceDb& db, ui64 srcTabletId) {
    if (LockChangeRecordsTransfers.erase(srcTabletId)) {
        TLockChangeRecordsTransfersTable::Delete(db, srcTabletId);
    }
}

bool TDataShard::LoadLockChangeRecordsTransfers(NIceDb::TNiceDb& db) {
    auto cursors = TLockChangeRecordsTransfersTable::Select(db);
    if (!cursors) {
        return false;
    }
    LockChangeRecordsTransfers.clear();
    for (auto& [srcTabletId, cursor] : *cursors) {
        LockChangeRecordsTransfers[srcTabletId].Cursor = std::move(cursor);
    }
    return true;
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
