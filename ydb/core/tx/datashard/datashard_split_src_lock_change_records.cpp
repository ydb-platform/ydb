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

struct TSplitDstRange {
    ui64 TabletId;
    TSerializedTableRange Range;
};

TVector<TSplitDstRange> BuildSplitDstRanges(const NKikimrTxDataShard::TSplitMergeDescription& split) {
    TVector<TSplitDstRange> ranges(Reserve(split.DestinationRangesSize()));
    for (const auto& dst : split.GetDestinationRanges()) {
        ranges.push_back({
            dst.GetTabletID(),
            TSerializedTableRange(dst.GetKeyRangeBegin(), dst.GetKeyRangeEnd(), true, false),
        });
    }
    return ranges;
}

bool IsWriteTxOpen(
        const TDataShard& self,
        const NTable::TDatabase& db,
        const TUserTable& table,
        ui64 writeTxId)
{
    return self.ShouldKeepStagedIndexChanges(db, table, writeTxId);
}

ui64 FindRecordDstTabletId(
        const NKikimrTxDataShard::TLockChangeRecord& record,
        const TVector<TSplitDstRange>& dstRanges,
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

    const auto owner = FindIf(dstRanges, [&](const TSplitDstRange& dst) {
        return ComparePrefixBorders(table.KeyColumnTypes,
                primaryKey, PrefixModeLeftBorderInclusive,
                dst.Range.From.GetCells(), PrefixModeLeftBorderInclusive) >= 0
            && (!dst.Range.To.GetCells()
                || ComparePrefixBorders(table.KeyColumnTypes,
                    primaryKey, PrefixModeLeftBorderInclusive,
                    dst.Range.To.GetCells(), PrefixModeRightBorderNonInclusive) < 0);
    });
    Y_ENSURE(owner != dstRanges.end(), "Staged index record is outside of all split destination ranges"
        << ", writeTxId# " << record.GetWriteTxId()
        << ", recordIndex# " << record.GetRecordIndex());
    return owner->TabletId;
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

THolder<TEvDataShard::TEvLockChangeRecords> MakeLockChangeRecordsReply(NKikimrTxDataShard::TEvLockChangeRecords::EStatus status) {
    auto reply = MakeHolder<TEvDataShard::TEvLockChangeRecords>();
    reply->Record.SetStatus(status);
    return reply;
}

}

class TDataShard::TTxReadLockChangeRecordsPage : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    using TRecords = Schema::LockChangeRecords;
    using TDetails = Schema::LockChangeRecordDetails;

    TEvDataShard::TEvGetLockChangeRecords::TPtr Ev;
    const TVector<TSplitDstRange> DstRanges;
    THolder<TEvDataShard::TEvLockChangeRecords> Reply;

public:
    TTxReadLockChangeRecordsPage(TDataShard* ds, TEvDataShard::TEvGetLockChangeRecords::TPtr& ev)
        : TTransactionBase(ds)
        , Ev(ev)
        , DstRanges(BuildSplitDstRanges(*ds->SrcSplitDescription))
    {}

    TTxType GetTxType() const override { return TXTYPE_READ_LOCK_CHANGE_RECORDS_PAGE; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto& request = Ev->Get()->Record;
        if (!Self->IsSendingSplitSnapshotTo(request.GetDstTabletId())) {
            Reply = MakeLockChangeRecordsReply(NKikimrTxDataShard::TEvLockChangeRecords::WRONG_SHARD_STATE);
            return true;
        }
        const ui64 maxBytes = request.HasMaxBytes()
            ? Min(MaxLockChangeRecordsPageBytes, Max<ui64>(1, request.GetMaxBytes()))
            : MaxLockChangeRecordsPageBytes;
        auto selected = SelectLockChangeRecordsForDst(*Self, txc.DB, DstRanges, request.GetDstTabletId(), request.GetCursor(), maxBytes);
        if (!selected) {
            return false;
        }

        Reply = MakeLockChangeRecordsReply(NKikimrTxDataShard::TEvLockChangeRecords::OK);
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
            const TVector<TSplitDstRange>& dstRanges,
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
        THashMap<TLockChangeRecordKey, ui64> foundDstTabletIds;
        bool restart = false;
        ui64 bytes = 0;
        while (!records.EndOfSet() && bytes < maxBytes) {
            const TLockChangeRecordKey recordKey(records.GetValue<TRecords::LockId>(), records.GetValue<TRecords::LockOffset>());
            const ui64* cachedDstTabletId = self.SrcSplitDstTabletIdByLockChangeRecord.FindPtr(recordKey);
            if (!IsWriteTxOpen(self, txDb, table, recordKey.first)
                || (cachedDstTabletId && *cachedDstTabletId != dstTabletId))
            {
                bytes += sizeof(IDataShardChangeCollector::TChange);
            } else {
                bytes += records.GetValue<TRecords::BodySize>() + sizeof(IDataShardChangeCollector::TChange);
                auto details = db.Table<TDetails>().Key(recordKey.first, recordKey.second)
                    .Select<TDetails::LockId, TDetails::LockOffset, TDetails::Kind, TDetails::Body>();
                if (!details.IsReady()) {
                    restart = true;
                } else {
                    auto record = BuildLockChangeRecord(records, details);
                    const ui64 recordDstTabletId = cachedDstTabletId
                        ? *cachedDstTabletId
                        : foundDstTabletIds.emplace(recordKey, FindRecordDstTabletId(record, dstRanges, table)).first->second;
                    if (recordDstTabletId == dstTabletId) {
                        selected.Records.push_back(std::move(record));
                    }
                }
            }
            if (!records.Next()) {
                return std::nullopt;
            }
        }
        if (restart) {
            return std::nullopt;
        }
        self.SrcSplitDstTabletIdByLockChangeRecord.insert(foundDstTabletIds.begin(), foundDstTabletIds.end());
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
    if (IsSendingSplitSnapshotTo(ev->Get()->Record.GetDstTabletId())) {
        Execute(new TTxReadLockChangeRecordsPage(this, ev), ctx);
    } else {
        ReplyLockChangeRecordsNotReady(ev, ctx);
    }
}

bool TDataShard::IsSendingSplitSnapshotTo(ui64 dstTabletId) const {
    return State == TShardState::SplitSrcSendingSnapshot && SplitSrcSnapshotSender.GetDstSet().contains(dstTabletId);
}

void TDataShard::ReplyLockChangeRecordsNotReady(TEvDataShard::TEvGetLockChangeRecords::TPtr& ev, const TActorContext& ctx) {
    ctx.Send(ev->Sender, MakeLockChangeRecordsReply(NKikimrTxDataShard::TEvLockChangeRecords::WRONG_SHARD_STATE).Release(), 0, ev->Cookie);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
