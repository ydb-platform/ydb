#include "datashard_impl.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/scheme/scheme_borders.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

constexpr ui64 MaxLockChangeRecordsPageBytes = 8 * 1024 * 1024;

struct TSelectedLockChangeRecords {
    TVector<NKikimrTxDataShard::TLockChangeRecord> Records;
    std::optional<NKikimrTxDataShard::TLockChangeRecordsCursor> Cursor;
};

ui64 RecordBytes(const NKikimrTxDataShard::TLockChangeRecord& record) {
    return record.GetBody().size() + sizeof(IDataShardChangeCollector::TChange);
}

bool IsWriteTxOpen(
        const TDataShard& self,
        const NTable::TDatabase& db,
        const TUserTable& table,
        const NKikimrTxDataShard::TLockChangeRecord& record)
{
    return self.ShouldKeepStagedIndexChanges(db, table, record.GetWriteTxId());
}

ui64 FindRecordDstTabletId(
        const NKikimrTxDataShard::TLockChangeRecord& record,
        const NKikimrTxDataShard::TSplitMergeDescription& split,
        const TUserTable& table)
{
    NKikimrChangeExchange::TDataChange change;
    Y_ENSURE(change.ParseFromString(record.GetBody()));
    const auto& key = change.GetKey();
    const TSerializedCellVec cells(key.GetData());
    Y_ENSURE(key.TagsSize() == cells.GetCells().size());

    TVector<TCell> primaryKey(Reserve(table.KeyColumnIds.size()));
    const auto& tags = key.GetTags();
    for (ui32 tag : table.KeyColumnIds) {
        const auto it = std::find(tags.begin(), tags.end(), tag);
        Y_ENSURE(it != tags.end());
        primaryKey.push_back(cells.GetCells()[it - tags.begin()]);
    }

    for (const auto& dst : split.GetDestinationRanges()) {
        const TSerializedTableRange range(dst.GetKeyRangeBegin(), dst.GetKeyRangeEnd(), true, false);
        if (ComparePrefixBorders(table.KeyColumnTypes,
                primaryKey, PrefixModeLeftBorderInclusive,
                range.From.GetCells(), PrefixModeLeftBorderInclusive) < 0)
        {
            continue;
        }
        if (!range.To.GetCells()
            || ComparePrefixBorders(table.KeyColumnTypes,
                primaryKey, PrefixModeLeftBorderInclusive,
                range.To.GetCells(), PrefixModeRightBorderNonInclusive) < 0)
        {
            return dst.GetTabletID();
        }
    }
    return 0;
}

NKikimrTxDataShard::TLockChangeRecordsPage BuildLockChangeRecordsPage(TSelectedLockChangeRecords selected) {
    NKikimrTxDataShard::TLockChangeRecordsPage page;
    for (auto& record : selected.Records) {
        *page.AddRecords() = std::move(record);
    }
    if (selected.Cursor) {
        *page.MutableCursor() = *selected.Cursor;
    }
    return page;
}

}

class TDataShard::TTxReadLockChangeRecordsPage : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    using TRecords = Schema::LockChangeRecords;
    using TDetails = Schema::LockChangeRecordDetails;

    TEvDataShard::TEvGetLockChangeRecords::TPtr Ev;
    THolder<TEvDataShard::TEvLockChangeRecords> Reply;

public:
    TTxReadLockChangeRecordsPage(TDataShard* ds, TEvDataShard::TEvGetLockChangeRecords::TPtr& ev)
        : TTransactionBase(ds)
        , Ev(ev)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_REPLICATION_SOURCE_OFFSETS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto& request = Ev->Get()->Record;
        const ui64 maxBytes = request.HasMaxBytes()
            ? Min(MaxLockChangeRecordsPageBytes, request.GetMaxBytes())
            : MaxLockChangeRecordsPageBytes;
        auto selected = SelectLockChangeRecordsForDst(*Self, txc.DB, request.GetDstTabletId(), request.GetCursor(), maxBytes);
        if (!selected) {
            return false;
        }

        Reply = MakeHolder<TEvDataShard::TEvLockChangeRecords>();
        Reply->Record.SetReadId(request.GetReadId());
        Reply->Record.SetStatus(NKikimrTxDataShard::TEvLockChangeRecords::OK);
        *Reply->Record.MutablePage() = BuildLockChangeRecordsPage(std::move(*selected));
        YDB_LOG_DEBUG_CTX(ctx, "Sending lock change records to dstTablet",
            {"tabletId", Self->TabletID()},
            {"dstTabletId", request.GetDstTabletId()},
            {"records", Reply->Record.GetPage().RecordsSize()},
            {"finished", !Reply->Record.GetPage().HasCursor()});
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Ev->Sender, Reply.Release(), 0, Ev->Cookie);
    }

private:
    static std::optional<TSelectedLockChangeRecords> SelectLockChangeRecordsForDst(
            TDataShard& self,
            NTable::TDatabase& txDb,
            ui64 dstTabletId,
            const NKikimrTxDataShard::TLockChangeRecordsCursor& cursor,
            ui64 maxBytes)
    {
        const auto& table = *self.GetUserTables().begin()->second;
        NIceDb::TNiceDb db(txDb);
        auto records = db.Table<TRecords>().GreaterOrEqual(cursor.GetWriteTxId(), cursor.GetRecordIndex()).Select();
        if (!records.IsReady()) {
            return std::nullopt;
        }

        TSelectedLockChangeRecords selected;
        ui64 bytes = 0;
        while (!records.EndOfSet() && bytes < maxBytes) {
            const TLockChangeRecordId recordId(records.GetValue<TRecords::LockId>(), records.GetValue<TRecords::LockOffset>());
            const ui64* knownDstTabletId = self.SplitDstTabletIdByLockChangeRecord.FindPtr(recordId);
            if (knownDstTabletId && *knownDstTabletId != dstTabletId) {
                bytes += sizeof(IDataShardChangeCollector::TChange);
            } else {
                auto details = db.Table<TDetails>().Key(recordId.first, recordId.second)
                    .Select<TDetails::LockId, TDetails::LockOffset, TDetails::Kind, TDetails::Body>();
                if (!details.IsReady()) {
                    return std::nullopt;
                }
                auto record = BuildLockChangeRecord(records, details);
                bytes += RecordBytes(record);
                const ui64 recordDstTabletId = FindRecordDstTabletId(record, *self.SrcSplitDescription, table);
                self.SplitDstTabletIdByLockChangeRecord[recordId] = recordDstTabletId;
                if (recordDstTabletId == dstTabletId && IsWriteTxOpen(self, txDb, table, record)) {
                    selected.Records.push_back(std::move(record));
                }
            }
            if (!records.Next()) {
                return std::nullopt;
            }
        }
        if (!records.EndOfSet()) {
            selected.Cursor = BuildNextCursor(records);
        }
        return selected;
    }

    template <typename TRecordsRowset, typename TDetailsRowset>
    static NKikimrTxDataShard::TLockChangeRecord BuildLockChangeRecord(TRecordsRowset& records, TDetailsRowset& details) {
        const ui64 writeTxId = records.template GetValue<TRecords::LockId>();
        const ui64 recordIndex = records.template GetValue<TRecords::LockOffset>();
        Y_ENSURE(!details.EndOfSet()
            && details.template GetValue<TDetails::LockId>() == writeTxId
            && details.template GetValue<TDetails::LockOffset>() == recordIndex);

        NKikimrTxDataShard::TLockChangeRecord record;
        record.SetWriteTxId(writeTxId);
        record.SetRecordIndex(recordIndex);
        record.SetKind(static_cast<ui32>(details.template GetValue<TDetails::Kind>()));
        TPathId(records.template GetValue<TRecords::PathOwnerId>(), records.template GetValue<TRecords::LocalPathId>())
            .ToProto(record.MutablePathId());
        TPathId(records.template GetValue<TRecords::TableOwnerId>(), records.template GetValue<TRecords::TablePathId>())
            .ToProto(record.MutableTableId());
        record.SetSchemaVersion(records.template GetValue<TRecords::SchemaVersion>());
        record.SetBody(details.template GetValue<TDetails::Body>());
        return record;
    }

    template <typename TRecordsRowset>
    static NKikimrTxDataShard::TLockChangeRecordsCursor BuildNextCursor(TRecordsRowset& records) {
        NKikimrTxDataShard::TLockChangeRecordsCursor cursor;
        cursor.SetWriteTxId(records.template GetValue<TRecords::LockId>());
        cursor.SetRecordIndex(records.template GetValue<TRecords::LockOffset>());
        return cursor;
    }
};

void TDataShard::Handle(TEvDataShard::TEvGetLockChangeRecords::TPtr& ev, const TActorContext& ctx) {
    if (FindSplitDstKeyRange(ev->Get()->Record.GetDstTabletId())) {
        Execute(new TTxReadLockChangeRecordsPage(this, ev), ctx);
    } else {
        ReplyLockChangeRecordsNotReady(ev, ctx);
    }
}

const NKikimrTxDataShard::TKeyRangeToTablet* TDataShard::FindSplitDstKeyRange(ui64 dstTabletId) const {
    if (State != TShardState::SplitSrcSendingSnapshot || !SplitSrcSnapshotSender.GetDstSet().contains(dstTabletId)) {
        return nullptr;
    }
    for (const auto& range : SrcSplitDescription->GetDestinationRanges()) {
        if (range.GetTabletID() == dstTabletId) {
            return &range;
        }
    }
    return nullptr;
}

void TDataShard::ReplyLockChangeRecordsNotReady(TEvDataShard::TEvGetLockChangeRecords::TPtr& ev, const TActorContext& ctx) {
    auto reply = MakeHolder<TEvDataShard::TEvLockChangeRecords>();
    reply->Record.SetReadId(ev->Get()->Record.GetReadId());
    reply->Record.SetStatus(NKikimrTxDataShard::TEvLockChangeRecords::WRONG_SHARD_STATE);
    ctx.Send(ev->Sender, reply.Release(), 0, ev->Cookie);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
