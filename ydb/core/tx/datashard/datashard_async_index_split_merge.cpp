#include "datashard_impl.h"

#include <ydb/core/base/tablet_pipecache.h>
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

class TAsyncIndexChangesClient
    : public TActorBootstrapped<TAsyncIndexChangesClient>
{
    using TEvPrivate = TDataShard::TEvPrivate;

public:
    TAsyncIndexChangesClient(
            TActorId owner,
            ui64 srcTabletId,
            ui64 dstTabletId,
            const TPathId& pathId,
            const NKikimrTxDataShard::TAsyncIndexChangesPosition& from)
        : Owner(owner)
        , SrcTabletId(srcTabletId)
        , DstTabletId(dstTabletId)
        , PathId(pathId)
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
            sFunc(TEvPipeCache::TEvDeliveryProblem, SendRequest);
            hFunc(TEvents::TEvWakeup, Handle);
            hFunc(TEvDataShard::TEvAsyncIndexChanges, Handle);
        }
    }

    void SendRequest() {
        auto req = MakeHolder<TEvDataShard::TEvGetAsyncIndexChanges>();
        req->Record.SetReadId(++CurrentReadId);
        req->Record.SetDstTabletId(DstTabletId);
        *req->Record.MutableFrom() = From;
        YDB_LOG_DEBUG("Requesting async index changes from srcTablet",
            {"tabletId", DstTabletId},
            {"srcTabletId", SrcTabletId},
            {"pathId", PathId},
            {"readId", CurrentReadId});
        Send(PipeCache, new TEvPipeCache::TEvForward(req.Release(), SrcTabletId, true));
    }

    void Handle(TEvents::TEvWakeup::TPtr& ev) {
        if (ev->Get()->Tag == CurrentReadId) {
            SendRequest();
        }
    }

    void Handle(TEvDataShard::TEvAsyncIndexChanges::TPtr& ev) {
        auto& page = ev->Get()->Record;
        if (page.GetReadId() != CurrentReadId) {
            return;
        }
        if (page.GetStatus() == NKikimrTxDataShard::TEvAsyncIndexChanges::WRONG_SHARD_STATE) {
            YDB_LOG_WARN("srcTablet is not ready to send async index changes, retrying",
                {"tabletId", DstTabletId},
                {"srcTabletId", SrcTabletId},
                {"pathId", PathId});
            Schedule(TDuration::Seconds(1), new TEvents::TEvWakeup(CurrentReadId));
            return;
        }
        Send(Owner, new TEvPrivate::TEvAsyncIndexChanges(SrcTabletId, PathId, std::move(page)));
        PassAway();
    }

private:
    const TActorId Owner;
    const ui64 SrcTabletId;
    const ui64 DstTabletId;
    const TPathId PathId;
    const NKikimrTxDataShard::TAsyncIndexChangesPosition From;
    const TActorId PipeCache;
    ui64 CurrentReadId = 0;
};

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

class TDataShard::TTxSaveAsyncIndexChanges : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
private:
    TEvPrivate::TEvAsyncIndexChanges::TPtr Ev;
    bool Saved = false;
    bool Rejected = false;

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

        const bool hasChangeWithoutWriteTx = AnyOf(page.GetChanges(), [](const auto& change) {
            return change.GetWriteTxId() == 0;
        });
        if (hasChangeWithoutWriteTx || (!page.GetFinished() && !page.HasNext())) {
            YDB_LOG_WARN_CTX(ctx, "Rejecting malformed async index changes from srcTablet, requesting them again",
                {"tabletId", Self->TabletID()},
                {"srcTabletId", msg->SrcTabletId},
                {"pathId", msg->PathId});
            Rejected = true;
            return true;
        }

        NIceDb::TNiceDb db(txc.DB);
        Self->SaveAsyncIndexChanges(db, msg->SrcTabletId, msg->PathId, page.GetChanges(), page.GetNext());
        Saved = true;
        return true;
    }

    void Complete(const TActorContext&) override {
        if (!Saved && !Rejected) {
            return;
        }
        const auto* msg = Ev->Get();
        auto& position = Self->ReceiveReplicationSourceOffsetsFrom[msg->SrcTabletId].AsyncIndexChangesPosition;
        if (Saved) {
            position = msg->Page.GetNext();
            if (msg->Page.GetFinished()) {
                Self->RequestReplicationSourceOffsets(msg->SrcTabletId, msg->PathId);
                return;
            }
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

void TDataShard::RequestAsyncIndexChangesFromSrc(
        ui64 srcTabletId,
        const TPathId& pathId,
        const NKikimrTxDataShard::TAsyncIndexChangesPosition& from)
{
    Actors.insert(RegisterWithSameMailbox(new TAsyncIndexChangesClient(SelfId(), srcTabletId, TabletID(), pathId, from)));
}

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
