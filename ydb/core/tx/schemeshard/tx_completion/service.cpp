#include "service.h"

#include "repository.h"

#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_tx_infly.h>

#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

NActors::TActorId ExtractPipeServerId(const NActors::TActorId& recipient, const NActors::TActorId& selfId) {
    return recipient != selfId ? recipient : NActors::TActorId();
}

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

}

struct TTxCompletionService::TTxSubscribe : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TTxCompletionService& Service;
    TEvSchemeShard::TEvSubscribeTxCompletions::TPtr Event;
    NKikimrScheme::TEvTxCompletionsBatch InitialBatch;

    TTxSubscribe(
        TSchemeShard* self,
        TTxCompletionService& service,
        TEvSchemeShard::TEvSubscribeTxCompletions::TPtr ev)
        : TBase(self)
        , Service(service)
        , Event(std::move(ev))
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_SUBSCRIBE_TX_COMPLETIONS;
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        return TTxCompletionRepository::ReadNextBatch(
            db,
            Service.Outbox,
            Event->Get()->Record.GetFromSeqNo(),
            TTxCompletionOutbox::DefaultMaxBatchSize,
            InitialBatch);
    }

    void Complete(const TActorContext& ctx) override {
        const TActorId pipeServerId = ExtractPipeServerId(Event->Recipient, Self->SelfId());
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
            Service.Subscriber = TSubscriber{Event->Sender, pipeServerId, Event->Cookie};
        } else if (Service.Subscriber && Service.Subscriber->ActorId == Event->Sender) {
            Service.Subscriber.reset();
        }

        YDB_LOG_INFO_CTX(ctx, "Handled tx completion subscription",
            {"tabletId", Self->TabletID()},
            {"subscriber", Event->Sender},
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
    ui64 UpToSeqNo = 0;
    bool HasMore = false;

    TTxConfirmBatch(TSchemeShard* self, TTxCompletionService& service, ui64 upToSeqNo)
        : TRwTxBase(self)
        , Service(service)
        , UpToSeqNo(upToSeqNo)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_ACK_TX_COMPLETIONS;
    }

    void DoExecute(TTransactionContext& txc, const TActorContext&) override {
        HasMore = Service.Outbox.ConfirmBatch(UpToSeqNo);
        NIceDb::TNiceDb db(txc.DB);
        TTxCompletionRepository::Sync(db, Service.Outbox);
    }

    void DoComplete(const TActorContext& ctx) override {
        if (HasMore) {
            Self->Execute(new TTxConfirmBatch(Self, Service, UpToSeqNo), ctx);
        }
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
    auto inserted = Outbox.RegisterTxCompletion(std::move(record));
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
    const TActorId pipeServerId = ExtractPipeServerId(ev->Recipient, Self.SelfId());
    if (pipeServerId) {
        ++PendingSubscribePipes[pipeServerId];
    }
    Self.Execute(new TTxSubscribe(&Self, *this, std::move(ev)), ctx);
}

void TTxCompletionService::ConfirmBatch(
    TEvSchemeShard::TEvAckTxCompletions::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    Self.Execute(new TTxConfirmBatch(&Self, *this, ev->Get()->Record.GetUpToSeqNo()), ctx);
}

void TTxCompletionService::DisconnectSubscriber(const NActors::TActorId& pipeServerId) {
    PendingSubscribePipes.erase(pipeServerId);
    if (Subscriber && Subscriber->PipeServerId && Subscriber->PipeServerId == pipeServerId) {
        Subscriber.reset();
    }
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
