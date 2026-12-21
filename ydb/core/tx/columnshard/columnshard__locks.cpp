#include "columnshard_impl.h"

namespace NKikimr::NColumnShard {

class TAbortWriteTransaction: public NTabletFlatExecutor::TTransactionBase<TColumnShard> {
private:
    using TBase = NTabletFlatExecutor::TTransactionBase<TColumnShard>;

public:
    TAbortWriteTransaction(TColumnShard* self, const ui64 lockId)
        : TBase(self)
        , LockId(lockId)
    {
    }

    virtual bool Execute(TTransactionContext& txc, const TActorContext&) override {
        // MaybeAbortTransaction() marks the lock as Aborting before scheduling this transaction to prevent duplicate aborts.
        Self->GetOperationsManager().DoAbortTransactionOnExecute(*Self, 0, LockId, txc);
        return true;
    }

    virtual void Complete(const TActorContext& /*ctx*/) override {
        Self->GetOperationsManager().AbortTransactionOnComplete(*Self, 0, LockId);
    }

    TTxType GetTxType() const override {
        return TXTYPE_PROPOSE;
    }

private:
    ui64 LockId;
};

const TLockFeatures& TColumnShard::RegisterLock(ui64 lockId, std::optional<ui32> lockNodeId) {
    auto& lock = OperationsManager->GetOrCreateLock(lockId, Generation());
    if (lockNodeId && !lock.IsSubscribed()) {
        lock.SetSubscribed();
        Send(NLongTxService::MakeLongTxServiceID(SelfId().NodeId()),
            std::make_unique<NLongTxService::TEvLongTxService::TEvSubscribeLock>(lockId, *lockNodeId));
    }
    return lock;
}

void TColumnShard::TransactionToAbort(const ui64 lockId) {
    if (auto lock = OperationsManager->GetLockOptional(lockId)) {
        if (lock->IsTxIdAssigned()) {
            return;
        }
        lock->SetNeedsAborting();
<<<<<<< HEAD
        MaybeAbortTransaction(lockId);
=======
>>>>>>> ea0b19ff42a (CS: initialize mediator time properly (#61110))
    }
    TWriteGate::TWritesOfLock writes = GetWriteGate().ExtractWritesOfLock(lockId);
    for (const TWriteTask& task : writes.QueuedWrites) {
        task.Abort(this, "transaction is aborted", ActorContext(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN);
    }
    for (const NOlap::TEvPassWriteGate::TPtr& ev : writes.WaitingForLoadedPortions) {
        FailStartedWrite(*ev->Get(), NKikimrDataEvents::TEvWriteResult::STATUS_LOCKS_BROKEN, "transaction is aborted", ActorContext());
    }
    MaybeAbortTransaction(lockId);
}

void TColumnShard::AbortNotProposedTransactions() {
    for (const ui64 lockId : OperationsManager->GetLockIdsOfNotProposedTransactions()) {
        YDB_LOG_WARN_COMP(NKikimrServices::TX_COLUMNSHARD_TX, "",
            {"event", "abort_not_proposed_transaction"},
            {"tabletId", TabletID()},
            {"lockId", lockId});
        TransactionToAbort(lockId);
    }
}

void TColumnShard::MaybeAbortTransaction(const ui64 lockId) {
    auto lock = OperationsManager->GetLockOptional(lockId);
    if (!lock || !lock->ReadyForAborting() || lock->IsTxIdAssigned()) {
        return;
    }

    lock->SetAborting();
    Execute(new TAbortWriteTransaction(this, lockId));
}

void TColumnShard::Handle(NLongTxService::TEvLongTxService::TEvLockStatus::TPtr& ev, const TActorContext& /*ctx*/) {
    auto* msg = ev->Get();
    const ui64 lockId = msg->Record.GetLockId();
    switch (msg->Record.GetStatus()) {
        case NKikimrLongTxService::TEvLockStatus::STATUS_NOT_FOUND:
        case NKikimrLongTxService::TEvLockStatus::STATUS_UNAVAILABLE: {
            TransactionToAbort(lockId);
            break;
        }
        default:
            break;
    }
}

}   // namespace NKikimr::NColumnShard
