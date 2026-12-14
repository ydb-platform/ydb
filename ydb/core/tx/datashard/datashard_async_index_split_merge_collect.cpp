#include "datashard_impl.h"

#include <ydb/core/protos/change_exchange.pb.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

bool IsIndexChangeInRange(const TString& body, const TUserTable& table, const TTableRange& range) {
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

class TDataShard::TTxReadAsyncIndexChanges : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
    TEvDataShard::TEvGetAsyncIndexChanges::TPtr Ev;
    TSerializedTableRange Range;
    THolder<TEvDataShard::TEvAsyncIndexChanges> Result;

    bool ReadChange(
            NIceDb::TNiceDb& db,
            const TUserTable& table,
            ui64 lockId,
            ui64 offset,
            const TPathId& indexId,
            ui64 schemaVersion)
    {
        using TDetails = Schema::LockChangeRecordDetails;
        auto details = db.Table<TDetails>().Key(lockId, offset).Select<TDetails::Kind, TDetails::Body>();
        if (!details.IsReady()) {
            return false;
        }
        Y_ENSURE(!details.EndOfSet());
        if (details.GetValue<TDetails::Kind>() != TChangeRecord::EKind::AsyncIndex) {
            return true;
        }
        auto body = details.GetValue<TDetails::Body>();
        if (IsIndexChangeInRange(body, table, Range.ToTableRange())) {
            auto* change = Result->Record.AddChanges();
            change->SetWriteTxId(lockId);
            indexId.ToProto(change->MutableIndexId());
            change->SetSchemaVersion(schemaVersion);
            change->SetBody(std::move(body));
        }
        return true;
    }

public:
    TTxReadAsyncIndexChanges(
            TDataShard* ds,
            TEvDataShard::TEvGetAsyncIndexChanges::TPtr& ev,
            const NKikimrTxDataShard::TKeyRangeToTablet& dst)
        : TTransactionBase(ds)
        , Ev(ev)
        , Range(dst.GetKeyRangeBegin(), dst.GetKeyRangeEnd(), true, false)
    {}

    TTxType GetTxType() const override { return TXTYPE_SPLIT_REPLICATION_SOURCE_OFFSETS; }
    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        using TRecords = Schema::LockChangeRecords;
        const auto& request = Ev->Get()->Record;
        const auto& from = request.GetFrom();
        const auto& table = *Self->TableInfos.begin()->second;
        NIceDb::TNiceDb db(txc.DB);
        auto rows = db.Table<TRecords>().GreaterOrEqual(from.GetLockId(), from.GetLockOffset()).Select();
        if (!rows.IsReady()) {
            return false;
        }

        Result = MakeHolder<TEvDataShard::TEvAsyncIndexChanges>();
        auto& page = Result->Record;
        page.SetReadId(request.GetReadId());
        page.SetStatus(NKikimrTxDataShard::TEvAsyncIndexChanges::OK);
        *page.MutableNext() = from;
        constexpr ui64 maxBytes = 8 * 1024 * 1024;
        const ui64 limit = request.HasMaxBytes() ? Min(maxBytes, request.GetMaxBytes()) : maxBytes;
        ui64 bytes = 0;
        while (!rows.EndOfSet()) {
            const ui64 lockId = rows.GetValue<TRecords::LockId>();
            const ui64 offset = rows.GetValue<TRecords::LockOffset>();
            if (txc.DB.HasOpenTx(table.LocalTid, lockId)) {
                const TPathId indexId(rows.GetValue<TRecords::PathOwnerId>(), rows.GetValue<TRecords::LocalPathId>());
                if (!ReadChange(db, table, lockId, offset, indexId, rows.GetValue<TRecords::SchemaVersion>())) {
                    return false;
                }
            }
            page.MutableNext()->SetLockId(lockId);
            page.MutableNext()->SetLockOffset(offset + 1);
            bytes += rows.GetValue<TRecords::BodySize>() + sizeof(IDataShardChangeCollector::TChange);
            if (!rows.Next()) {
                return false;
            }
            if (bytes >= limit) {
                break;
            }
        }
        page.SetFinished(rows.EndOfSet());

        YDB_LOG_DEBUG_CTX(ctx, "Sending async index changes to dstTablet",
            {"tabletId", Self->TabletID()},
            {"dstTabletId", request.GetDstTabletId()},
            {"changes", page.ChangesSize()},
            {"finished", page.GetFinished()});
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        ctx.Send(Ev->Sender, Result.Release(), 0, Ev->Cookie);
    }
};

void TDataShard::SendAsyncIndexChangesToDst(TEvDataShard::TEvGetAsyncIndexChanges::TPtr& ev, const TActorContext& ctx) {
    const ui64 dst = ev->Get()->Record.GetDstTabletId();
    if (State == TShardState::SplitSrcSendingSnapshot && SplitSrcSnapshotSender.GetDstSet().contains(dst)
            && IsReplicated() && TableInfos.begin()->second->HasAsyncIndexes()) {
        for (const auto& range : SrcSplitDescription->GetDestinationRanges()) {
            if (range.GetTabletID() == dst) {
                Execute(new TTxReadAsyncIndexChanges(this, ev, range), ctx);
                return;
            }
        }
    }
    auto reply = MakeHolder<TEvDataShard::TEvAsyncIndexChanges>();
    reply->Record.SetReadId(ev->Get()->Record.GetReadId());
    reply->Record.SetStatus(NKikimrTxDataShard::TEvAsyncIndexChanges::WRONG_SHARD_STATE);
    ctx.Send(ev->Sender, reply.Release(), 0, ev->Cookie);
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
