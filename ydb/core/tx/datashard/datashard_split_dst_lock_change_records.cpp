#include "datashard_impl.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/tablet_flat/tablet_flat_executor.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

namespace {

class TLockChangeRecordsClient
    : public TActorBootstrapped<TLockChangeRecordsClient>
{
    using TEvPrivate = TDataShard::TEvPrivate;

public:
    TLockChangeRecordsClient(
            TActorId owner,
            ui64 srcTabletId,
            ui64 dstTabletId,
            const NKikimrTxDataShard::TLockChangeRecordsPosition& from)
        : Owner(owner)
        , SrcTabletId(srcTabletId)
        , DstTabletId(dstTabletId)
        , From(from)
        , PipeCache(MakePipePerNodeCacheID(false))
    { }

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TX_DATASHARD_SOURCE_OFFSETS_CLIENT;
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        SendRequest();
    }

    void PassAway() override {
        Send(PipeCache, new TEvPipeCache::TEvUnlink(0));
        TActorBootstrapped::PassAway();
    }

private:
    STFUNC(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(TEvents::TEvPoison, PassAway);
            sFunc(TEvPipeCache::TEvDeliveryProblem, ScheduleRetry);
            hFunc(TEvents::TEvWakeup, Handle);
            hFunc(TEvDataShard::TEvLockChangeRecords, Handle);
        }
    }

    void SendRequest() {
        auto request = MakeHolder<TEvDataShard::TEvGetLockChangeRecords>();
        request->Record.SetReadId(++CurrentReadId);
        request->Record.SetDstTabletId(DstTabletId);
        *request->Record.MutableFrom() = From;
        YDB_LOG_DEBUG("Requesting lock change records from srcTablet",
            {"tabletId", DstTabletId},
            {"srcTabletId", SrcTabletId},
            {"readId", CurrentReadId});
        Send(PipeCache, new TEvPipeCache::TEvForward(request.Release(), SrcTabletId, true));
    }

    void ScheduleRetry() {
        Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(CurrentReadId));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == CurrentReadId) {
            SendRequest();
        }
    }

    void Handle(TEvDataShard::TEvLockChangeRecords::TPtr& ev) {
        auto& page = ev->Get()->Record;
        if (page.GetReadId() != CurrentReadId) {
            return;
        }
        if (page.GetStatus() == NKikimrTxDataShard::TEvLockChangeRecords::WRONG_SHARD_STATE) {
            YDB_LOG_WARN("srcTablet is not ready to send lock change records, retrying",
                {"tabletId", DstTabletId},
                {"srcTabletId", SrcTabletId});
            ScheduleRetry();
            return;
        }
        Send(Owner, new TEvPrivate::TEvLockChangeRecordsPage(SrcTabletId, std::move(page)));
        PassAway();
    }

private:
    const TActorId Owner;
    const ui64 SrcTabletId;
    const ui64 DstTabletId;
    const NKikimrTxDataShard::TLockChangeRecordsPosition From;
    const TActorId PipeCache;
    ui64 CurrentReadId = 0;
};

}

bool TDataShard::ShouldTransferLockChangeRecords(const TEvDataShard::TEvSplitTransferSnapshot& snapshot) const {
    return snapshot.Record.GetTransferLockChangeRecords() && ReceiveSnapshotsFrom.contains(snapshot.Record.GetSrcTabletId());
}

bool TDataShard::IsLockChangeRecordsTransferRunning(ui64 srcTabletId) const {
    const auto it = LockChangeRecordsTransfers.find(srcTabletId);
    return it != LockChangeRecordsTransfers.end() && it->second.Snapshot;
}

void TDataShard::RequestLockChangeRecords(ui64 srcTabletId) {
    const auto& position = LockChangeRecordsTransfers.at(srcTabletId).Position;
    Actors.insert(RegisterWithSameMailbox(new TLockChangeRecordsClient(SelfId(), srcTabletId, TabletID(), position)));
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
            {"finished", msg->Page.GetFinished()});

        if (!Self->IsLockChangeRecordsTransferRunning(msg->SrcTabletId)) {
            YDB_LOG_WARN_CTX(ctx, "Ignoring unexpected lock change records from srcTablet",
                {"tabletId", Self->TabletID()},
                {"srcTabletId", msg->SrcTabletId});
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        Self->SaveLockChangeRecords(db, msg->Page.GetRecords());
        Self->SaveLockChangeRecordsPosition(db, msg->SrcTabletId, msg->Page.GetNext());
        Saved = true;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!Saved) {
            return;
        }
        const ui64 srcTabletId = Ev->Get()->SrcTabletId;
        if (Ev->Get()->Page.GetFinished()) {
            Self->ApplySplitSnapshot(std::move(Self->LockChangeRecordsTransfers.at(srcTabletId).Snapshot), ctx);
        } else {
            Self->RequestLockChangeRecords(srcTabletId);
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
            .WithLockId(proto.GetLockId())
            .WithLockOffset(GetNextChangeRecordLockOffset(proto.GetLockId()))
            .WithTableId(tableId)
            .WithPathId(TPathId::FromProto(proto.GetPathId()))
            .WithSchemaVersion(proto.GetSchemaVersion())
            .WithSchema(FindUserTable(tableId))
            .WithBody(proto.GetBody())
            .Build();
        PersistChangeRecord(db, *record);
    }
}

void TDataShard::SaveLockChangeRecordsPosition(
        NIceDb::TNiceDb& db,
        ui64 srcTabletId,
        const NKikimrTxDataShard::TLockChangeRecordsPosition& next)
{
    using TTransfers = Schema::LockChangeRecordsTransfers;
    db.Table<TTransfers>().Key(srcTabletId).Update(
        NIceDb::TUpdate<TTransfers::NextLockId>(next.GetLockId()),
        NIceDb::TUpdate<TTransfers::NextLockOffset>(next.GetLockOffset()));
    LockChangeRecordsTransfers[srcTabletId].Position = next;
}

void TDataShard::RemoveLockChangeRecordsTransfer(NIceDb::TNiceDb& db, ui64 srcTabletId) {
    if (LockChangeRecordsTransfers.erase(srcTabletId)) {
        db.Table<Schema::LockChangeRecordsTransfers>().Key(srcTabletId).Delete();
    }
}

bool TDataShard::LoadLockChangeRecordsTransfers(NIceDb::TNiceDb& db) {
    using TTransfers = Schema::LockChangeRecordsTransfers;
    LockChangeRecordsTransfers.clear();
    if (State != TShardState::SplitDstReceivingSnapshot || !db.HaveTable<TTransfers>()) {
        return true;
    }
    auto rows = db.Table<TTransfers>().Select();
    if (!rows.IsReady()) {
        return false;
    }
    while (!rows.EndOfSet()) {
        auto& position = LockChangeRecordsTransfers[rows.GetValue<TTransfers::SrcTabletId>()].Position;
        position.SetLockId(rows.GetValue<TTransfers::NextLockId>());
        position.SetLockOffset(rows.GetValue<TTransfers::NextLockOffset>());
        if (!rows.Next()) {
            return false;
        }
    }
    return true;
}

}}

#undef YDB_LOG_THIS_FILE_COMPONENT
