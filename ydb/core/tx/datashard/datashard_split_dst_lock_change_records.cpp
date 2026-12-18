#include "datashard_impl.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>
#include <ydb/library/actors/async/continuation.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/timeout.h>
#include <ydb/library/actors/async/wait_for_event.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

constexpr TDuration LockChangeRecordsRetryInterval = TDuration::Seconds(1);

}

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

class TDataShard::TTxSaveLockChangeRecordsPage : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    const ui64 SrcTabletId;
    const NKikimrTxDataShard::TLockChangeRecordsPage Page;
    TAsyncContinuation<bool> Continuation;
    bool Saved = false;

public:
    TTxSaveLockChangeRecordsPage(
            TDataShard* ds,
            ui64 srcTabletId,
            NKikimrTxDataShard::TLockChangeRecordsPage&& page,
            TAsyncContinuation<bool>&& continuation)
        : TTransactionBase(ds)
        , SrcTabletId(srcTabletId)
        , Page(std::move(page))
        , Continuation(std::move(continuation))
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_REPLICATION_SOURCE_OFFSETS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_DEBUG_CTX(ctx, "Received lock change records from srcTablet",
            {"tabletId", Self->TabletID()},
            {"srcTabletId", SrcTabletId},
            {"records", Page.RecordsSize()},
            {"finished", !Page.HasCursor()});

        if (!Self->IsLockChangeRecordsTransferRunning(SrcTabletId)) {
            YDB_LOG_WARN_CTX(ctx, "Ignoring unexpected lock change records from srcTablet",
                {"tabletId", Self->TabletID()},
                {"srcTabletId", SrcTabletId});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        Self->SaveLockChangeRecords(db, Page.GetRecords());
        Self->SaveLockChangeRecordsCursor(db, SrcTabletId, Page.HasCursor()
            ? std::make_optional(Page.GetCursor())
            : std::nullopt);
        Saved = true;
        return true;
    }

    void Complete(const TActorContext&) override {
        if (Continuation) {
            Continuation.Resume(Saved);
        }
    }
};

void TDataShard::TransferLockChangeRecords(ui64 srcTabletId) {
    for (;;) {
        auto page = co_await RequestLockChangeRecordsPage(srcTabletId);
        const bool saved = co_await WithAsyncContinuation<bool>([&](TAsyncContinuation<bool> continuation) {
            Execute(new TTxSaveLockChangeRecordsPage(this, srcTabletId, std::move(page), std::move(continuation)));
        });
        if (!saved) {
            co_return;
        }
        if (IsLockChangeRecordsTransferFinished(srcTabletId)) {
            ApplySplitSnapshot(std::move(LockChangeRecordsTransfers.at(srcTabletId).Snapshot), ActorContext());
            co_return;
        }
    }
}

async<NKikimrTxDataShard::TLockChangeRecordsPage> TDataShard::RequestLockChangeRecordsPage(ui64 srcTabletId) {
    for (;;) {
        auto request = MakeHolder<TEvDataShard::TEvGetLockChangeRecords>();
        request->Record.SetDstTabletId(TabletID());
        *request->Record.MutableCursor() = *LockChangeRecordsTransfers.at(srcTabletId).Cursor;
        YDB_LOG_DEBUG("Requesting lock change records from srcTablet",
            {"tabletId", TabletID()},
            {"srcTabletId", srcTabletId});
        const ui64 cookie = AllocateWaitCookie();
        Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvForward(request.Release(), srcTabletId, false), 0, cookie);
        auto reply = co_await WithTimeout(LockChangeRecordsRetryInterval, [&]() -> async<TEvDataShard::TEvLockChangeRecords::TPtr> {
            co_return co_await ActorWaitForEvent<TEvDataShard::TEvLockChangeRecords>(cookie);
        });
        if (reply && (*reply)->Get()->Record.GetStatus() == NKikimrTxDataShard::TEvLockChangeRecords::OK) {
            co_return std::move(*(*reply)->Get()->Record.MutablePage());
        }
        YDB_LOG_WARN("srcTablet has not sent lock change records, retrying",
            {"tabletId", TabletID()},
            {"srcTabletId", srcTabletId});
        co_await AsyncSleepFor(LockChangeRecordsRetryInterval);
    }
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
