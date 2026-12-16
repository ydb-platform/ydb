#include "datashard_impl.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

constexpr ui64 MaxLockChangeRecordsPageBytes = 8 * 1024 * 1024;

bool IsChangeInKeyRange(const TString& body, const TUserTable& table, const TTableRange& range) {
    NKikimrChangeExchange::TDataChange change;
    Y_ENSURE(change.ParseFromString(body));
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
    return ComparePointAndRange(primaryKey, range, table.KeyColumnTypes, table.KeyColumnTypes) == 0;
}

}

std::optional<NKikimrTxDataShard::TEvLockChangeRecords> TDataShard::ReadLockChangeRecordsPage(
        NTable::TDatabase& txDb,
        const TSerializedTableRange& range,
        const NKikimrTxDataShard::TLockChangeRecordsPosition& from,
        ui64 maxBytes) const
{
    using TRecords = Schema::LockChangeRecords;
    using TDetails = Schema::LockChangeRecordDetails;
    const auto& table = *TableInfos.begin()->second;
    NIceDb::TNiceDb db(txDb);
    auto rows = db.Table<TRecords>().GreaterOrEqual(from.GetLockId(), from.GetLockOffset()).Select();
    if (!rows.IsReady()) {
        return std::nullopt;
    }

    NKikimrTxDataShard::TEvLockChangeRecords page;
    page.SetStatus(NKikimrTxDataShard::TEvLockChangeRecords::OK);
    *page.MutableNext() = from;
    ui64 bytes = 0;
    while (!rows.EndOfSet() && bytes < maxBytes) {
        const ui64 lockId = rows.GetValue<TRecords::LockId>();
        const ui64 lockOffset = rows.GetValue<TRecords::LockOffset>();
        if (ShouldKeepStagedIndexChanges(txDb, table, lockId)) {
            auto details = db.Table<TDetails>().Key(lockId, lockOffset).Select<TDetails::Kind, TDetails::Body>();
            if (!details.IsReady()) {
                return std::nullopt;
            }
            Y_ENSURE(!details.EndOfSet());
            auto body = details.GetValue<TDetails::Body>();
            if (IsChangeInKeyRange(body, table, range.ToTableRange())) {
                auto* record = page.AddRecords();
                record->SetLockId(lockId);
                record->SetKind(static_cast<ui32>(details.GetValue<TDetails::Kind>()));
                TPathId(rows.GetValue<TRecords::PathOwnerId>(), rows.GetValue<TRecords::LocalPathId>())
                    .ToProto(record->MutablePathId());
                TPathId(rows.GetValue<TRecords::TableOwnerId>(), rows.GetValue<TRecords::TablePathId>())
                    .ToProto(record->MutableTableId());
                record->SetSchemaVersion(rows.GetValue<TRecords::SchemaVersion>());
                record->SetBody(std::move(body));
            }
        }
        page.MutableNext()->SetLockId(lockId);
        page.MutableNext()->SetLockOffset(lockOffset + 1);
        bytes += rows.GetValue<TRecords::BodySize>() + sizeof(IDataShardChangeCollector::TChange);
        if (!rows.Next()) {
            return std::nullopt;
        }
    }
    page.SetFinished(rows.EndOfSet());
    return page;
}

class TDataShard::TTxReadLockChangeRecordsPage : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    TEvDataShard::TEvGetLockChangeRecords::TPtr Ev;
    const TSerializedTableRange Range;
    THolder<TEvDataShard::TEvLockChangeRecords> Reply;

public:
    TTxReadLockChangeRecordsPage(
            TDataShard* ds,
            TEvDataShard::TEvGetLockChangeRecords::TPtr& ev,
            const NKikimrTxDataShard::TKeyRangeToTablet& dst)
        : TTransactionBase(ds)
        , Ev(ev)
        , Range(dst.GetKeyRangeBegin(), dst.GetKeyRangeEnd(), true, false)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_REPLICATION_SOURCE_OFFSETS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        const auto& request = Ev->Get()->Record;
        const ui64 maxBytes = request.HasMaxBytes()
            ? Min(MaxLockChangeRecordsPageBytes, request.GetMaxBytes())
            : MaxLockChangeRecordsPageBytes;
        auto page = Self->ReadLockChangeRecordsPage(txc.DB, Range, request.GetFrom(), maxBytes);
        if (!page) {
            return false;
        }

        Reply = MakeHolder<TEvDataShard::TEvLockChangeRecords>();
        Reply->Record = std::move(*page);
        Reply->Record.SetReadId(request.GetReadId());
        YDB_LOG_DEBUG_CTX(ctx, "Sending lock change records to dstTablet",
            {"tabletId", Self->TabletID()},
            {"dstTabletId", request.GetDstTabletId()},
            {"records", Reply->Record.RecordsSize()},
            {"finished", Reply->Record.GetFinished()});
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Ev->Sender, Reply.Release(), 0, Ev->Cookie);
    }
};

void TDataShard::Handle(TEvDataShard::TEvGetLockChangeRecords::TPtr& ev, const TActorContext& ctx) {
    const auto* range = FindSplitDstKeyRange(ev->Get()->Record.GetDstTabletId());
    if (range) {
        Execute(new TTxReadLockChangeRecordsPage(this, ev, *range), ctx);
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
