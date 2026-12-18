#include "service.h"

#include "repository.h"

#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_tx_infly.h>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

void FillCompletedPath(
    const TPathId& pathId,
    TSchemeShard& schemeShard,
    NKikimrScheme::TCompletedTxPath& out)
{
    pathId.ToProto(out.MutablePathId());
    if (!schemeShard.PathsById.contains(pathId)) {
        return;
    }

    const TPath path = TPath::Init(pathId, &schemeShard);
    out.SetPath(path.PathString());
    out.SetVersion(schemeShard.GetPathVersion(path).GetGeneralVersion());
    if (path.Base()
        && !path.Base()->IsRoot()
        && path.Base()->ParentPathId != InvalidPathId
        && schemeShard.PathsById.contains(path.Base()->ParentPathId))
    {
        out.SetParentPathType(schemeShard.PathsById.at(path.Base()->ParentPathId)->PathType);
    }
}

bool IsCaughtUpBatch(const NKikimrScheme::TEvTxCompletionsBatch& batch, ui64 fromSeqNo) {
    if (batch.GetTruncated()) {
        return false;
    }
    const ui64 lastSeqNo = batch.GetLastSeqNo();
    if (lastSeqNo == 0 || fromSeqNo > lastSeqNo) {
        return true;
    }
    return batch.ItemsSize() > 0 && batch.GetItems(batch.ItemsSize() - 1).GetSeqNo() == lastSeqNo;
}

NKikimrScheme::TCompletedTx BuildCompletedTx(
    TTxId txId,
    const TTxState& txState,
    TInstant now,
    TSchemeShard& schemeShard)
{
    NKikimrScheme::TCompletedTx record;
    record.SetTxId(ui64(txId));
    if (txState.PlanStep != InvalidStepId) {
        record.SetPlanStep(ui64(txState.PlanStep));
    }
    record.SetTxType(static_cast<ui32>(txState.TxType));
    record.SetCreatedAtUs(now.MicroSeconds());
    if (txState.TargetPathId != InvalidPathId) {
        FillCompletedPath(txState.TargetPathId, schemeShard, *record.MutableTarget());
    }
    if (txState.SourcePathId != InvalidPathId) {
        FillCompletedPath(txState.SourcePathId, schemeShard, *record.MutableSource());
    }
    return record;
}

}

struct TTxCompletionService::TTxSubscribe : public TSchemeShard::TRwTxBase {
    TTxCompletionService& Service;
    TEvSchemeShard::TEvSubscribeTxCompletions::TPtr Event;
    NKikimrScheme::TEvTxCompletionsBatch InitialBatch;

    TTxSubscribe(
        TSchemeShard* self,
        TTxCompletionService& service,
        TEvSchemeShard::TEvSubscribeTxCompletions::TPtr ev)
        : TRwTxBase(self)
        , Service(service)
        , Event(std::move(ev))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SUBSCRIBE_TX_COMPLETIONS;
    }

    void DoExecute(TTransactionContext&, const TActorContext&) override {
        InitialBatch = Service.Outbox.GetNextBatch(Event->Get()->Record.GetFromSeqNo());
    }

    void DoComplete(const TActorContext& ctx) override {
        const TActorId pipeServerId = Event->Recipient != Self->SelfId() ? Event->Recipient : TActorId();
        if (pipeServerId) {
            auto pending = Service.PendingSubscribePipes.find(pipeServerId);
            if (pending == Service.PendingSubscribePipes.end()) {
                return;
            }
            if (--pending->second == 0) {
                Service.PendingSubscribePipes.erase(pending);
            }
        }

        const ui64 fromSeqNo = Event->Get()->Record.GetFromSeqNo();
        const bool isCaughtUp = IsCaughtUpBatch(InitialBatch, fromSeqNo);
        if (isCaughtUp) {
            TSubscriber subscriber;
            subscriber.ActorId = Event->Sender;
            subscriber.PipeServerId = pipeServerId;
            subscriber.Cookie = Event->Cookie;
            Service.Subscriber = std::move(subscriber);
        } else if (Service.Subscriber && Service.Subscriber->ActorId == Event->Sender) {
            Service.Subscriber.reset();
        }

        YDB_LOG_INFO_CTX(ctx, "Handled tx completion subscription",
            {"tabletId", Self->TabletID()},
            {"subscriber", Event->Sender},
            {"pipeServer", pipeServerId},
            {"fromSeqNo", fromSeqNo},
            {"batchSize", InitialBatch.ItemsSize()},
            {"truncated", InitialBatch.GetTruncated()},
            {"caughtUp", isCaughtUp},
        );

        auto response = MakeHolder<TEvSchemeShard::TEvTxCompletionsBatch>();
        response->Record = std::move(InitialBatch);
        ctx.Send(Event->Sender, response.Release(), 0, Event->Cookie);
    }
};

struct TTxCompletionService::TTxConfirmBatch : public TSchemeShard::TRwTxBase {
    TTxCompletionService& Service;
    TEvSchemeShard::TEvAckTxCompletions::TPtr Event;

    TTxConfirmBatch(
        TSchemeShard* self,
        TTxCompletionService& service,
        TEvSchemeShard::TEvAckTxCompletions::TPtr ev)
        : TRwTxBase(self)
        , Service(service)
        , Event(std::move(ev))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ACK_TX_COMPLETIONS;
    }

    void DoExecute(TTransactionContext& txc, const TActorContext& ctx) override {
        const ui64 upToSeqNo = Event->Get()->Record.GetUpToSeqNo();
        YDB_LOG_DEBUG_CTX(ctx, "Confirming tx completions batch",
            {"tabletId", Self->TabletID()},
            {"upToSeqNo", upToSeqNo},
        );

        Service.Outbox.ConfirmBatch(upToSeqNo);
        NIceDb::TNiceDb db(txc.DB);
        TTxCompletionRepository::Sync(db, Service.Outbox);
    }

    void DoComplete(const TActorContext&) override {
    }
};

TTxCompletionService::TTxCompletionService(TSchemeShard& self)
    : Self(self)
{
}

bool TTxCompletionService::Load(NIceDb::TNiceDb& db) {
    return TTxCompletionRepository::Load(db, Outbox);
}

void TTxCompletionService::Clear() {
    Outbox.Clear();
    Subscriber.reset();
    PendingSubscribePipes.clear();
}

NKikimrScheme::TCompletedTx TTxCompletionService::RegisterTxCompletion(
    NIceDb::TNiceDb& db,
    TTxId txId,
    const TTxState& txState,
    TInstant now)
{
    auto record = BuildCompletedTx(txId, txState, now, Self);
    const auto& inserted = Outbox.RegisterTxCompletion(std::move(record));
    TTxCompletionRepository::Sync(db, Outbox);
    return inserted;
}

void TTxCompletionService::PushBatch(
    const TVector<NKikimrScheme::TCompletedTx>& records,
    const NActors::TActorContext& ctx)
{
    if (!Subscriber || records.empty()) {
        return;
    }

    auto response = MakeHolder<TEvSchemeShard::TEvTxCompletionsBatch>();
    response->Record = Outbox.BuildLiveBatch(records);
    ctx.Send(Subscriber->ActorId, response.Release(), 0, Subscriber->Cookie);
}

void TTxCompletionService::Subscribe(
    TEvSchemeShard::TEvSubscribeTxCompletions::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const TActorId pipeServerId = ev->Recipient != Self.SelfId() ? ev->Recipient : TActorId();
    if (pipeServerId) {
        ++PendingSubscribePipes[pipeServerId];
    }
    Self.Execute(new TTxSubscribe(&Self, *this, std::move(ev)), ctx);
}

void TTxCompletionService::ConfirmBatch(
    TEvSchemeShard::TEvAckTxCompletions::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Self.Execute(new TTxConfirmBatch(&Self, *this, std::move(ev)), ctx);
}

void TTxCompletionService::DisconnectSubscriber(const NActors::TActorId& pipeServerId) {
    PendingSubscribePipes.erase(pipeServerId);
    if (Subscriber && Subscriber->PipeServerId && Subscriber->PipeServerId == pipeServerId) {
        Subscriber.reset();
    }
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
