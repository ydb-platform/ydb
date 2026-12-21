#include "columnshard_impl.h"
#include "columnshard_schema.h"

#include "blobs_action/transaction/tx_blobs_written.h"

#include <ydb/core/tx/columnshard/operations/write.h>

#include <ydb/library/actors/struct_log/log_stack.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <variant>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_TX

namespace NKikimr::NColumnShard {

class TColumnShard::TTxProgressTx: public TTransactionBase<TColumnShard> {
private:
    struct TPlannedTxCompletion {
        TTxController::ITransactionOperator::TPtr Operator;
        NOlap::TSnapshot Snapshot;
        TMonotonic StartedAt;
    };

    struct TNoTxWriteCompletion {
        std::shared_ptr<TQueuedNoTxWrite> Write;
        NOlap::TSnapshot Snapshot;
    };

    const ui32 TabletTxNo;
    std::variant<std::monostate, TPlannedTxCompletion, TNoTxWriteCompletion> Completion;
    const TMonotonic ConstructionInstant = TMonotonic::Now();

public:
    TTxProgressTx(TColumnShard* self)
        : TTransactionBase(self)
        , TabletTxNo(++Self->TabletTxCounter)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_PROGRESS;
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_TX,
            {"tabletId", Self->TabletID()},
            {"txState", "TTxProgressTx::Execute"},
            {"txCurrent", Self->InProgressTxId});
<<<<<<< HEAD
        AFL_VERIFY(Self->ProgressTxScheduled);
        Self->Counters.GetTabletCounters()->SetCounter(COUNTER_TX_COMPLETE_LAG, Self->GetTxCompleteLag().MilliSeconds());
=======
        YDB_LOG_VERIFY(Self->ProgressTxScheduled);
        if (Self->MediatorTime.Ready()) {
            Self->Counters.GetTabletCounters()->SetCounter(COUNTER_TX_COMPLETE_LAG, Self->GetTxCompleteLag().MilliSeconds());
        }
>>>>>>> ea0b19ff42a (CS: initialize mediator time properly (#61110))

        const size_t removedCount = Self->ProgressTxController->CleanExpiredTxs();
        if (removedCount > 0) {
            // We cannot continue with this transaction, start a new transaction
            Self->Execute(new TTxProgressTx(Self), ctx);
            return true;
        }

        Self->ProgressTxScheduled = false;
        if (const auto next = Self->ProgressTxController->GetNextTxToExecute()) {
            const bool executed = next->Kind == IPlannedTxs::EQueueEntryKind::NoTxWrite ? TryExecuteNoTxWrite(next->Snapshot, txc, ctx)
                                                                                        : TryExecutePlannedTx(next->Snapshot, txc, ctx);
            if (!executed) {
                return true;
<<<<<<< HEAD
            } else if (txOperator->IsInProgress()) {
                YDB_LOG_DEBUG("",
                    {"event", "PlannedItemContinue"},
<<<<<<< HEAD
                    {"opType", TxOperator->GetOpType()});
                AFL_VERIFY(Self->InProgressTxId == txId);
=======
                    {"opType", txOperator->GetOpType()});
                YDB_LOG_VERIFY(Self->InProgressTxId == txId);
>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
                return true;
            } else {
                YDB_LOG_DEBUG("",
                    {"event", "PlannedItemStart"},
                    {"details", "PopFirstPlannedTx"},
                    {"opType", txOperator->GetOpType()});
                Self->ProgressTxController->PopFirstPlannedTx();
            }
<<<<<<< HEAD
            StartExecution = TMonotonic::Now();

            LastCompletedTx = NOlap::TSnapshot(step, txId);
            AFL_VERIFY(LastCompletedTx > Self->LastCompletedTx)("self.last_completed_tx", Self->LastCompletedTx)(
                "last_completed_step", LastCompletedTx);
=======
            const NOlap::TSnapshot snapshot(step, txId);
            Completion = TCompletion{ txOperator, snapshot, TMonotonic::Now() };
            const auto lastCompletedTx = Self->SnapshotOrdering.GetLastCompletedTx();
            YDB_LOG_VERIFY(snapshot > lastCompletedTx,
                {"selfLastCompletedTx", lastCompletedTx},
                {"lastCompletedStep", snapshot});
>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
            NIceDb::TNiceDb db(txc.DB);
            Schema::SaveSpecialValue(db, Schema::EValueIds::LastCompletedStep, step);
            Schema::SaveSpecialValue(db, Schema::EValueIds::LastCompletedTxId, txId);

<<<<<<< HEAD
            AFL_VERIFY(TxOperator->ProgressOnExecute(*Self, NOlap::TSnapshot(step, txId), txc));
=======
            YDB_LOG_VERIFY(txOperator->ProgressOnExecute(*Self, snapshot, txc));
>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
            Self->ProgressTxController->ProgressOnExecute(txId, txc);
            Self->Counters.GetTabletCounters()->IncCounter(COUNTER_PLANNED_TX_COMPLETED);
=======
            }
>>>>>>> cedc42a585f (CS: Snapshot ordering: NoTx writes (#62938))
        }
        Self->InProgressTxId = 0;
        if (Self->ProgressTxController->GetNextTxToExecute()) {
            Self->EnqueueProgressTx(ctx);
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (const auto* noTx = std::get_if<TNoTxWriteCompletion>(&Completion)) {
            noTx->Write->Complete(*Self, ctx);
            Self->ProgressTxController->CompleteNoTxWrite(noTx->Snapshot);
            Self->RescheduleWaitingReads();
            return;
        }
        const auto* planned = std::get_if<TPlannedTxCompletion>(&Completion);
        if (!planned) {
            return;
        }
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_TX,
            {"tabletId", Self->TabletID()},
            {"txState", "TTxProgressTx::Complete"});
<<<<<<< HEAD
        if (TxOperator) {
            TxOperator->ProgressOnComplete(*Self, ctx);
            Self->RescheduleWaitingReads();
        }
        if (PlannedQueueItem) {
            AFL_VERIFY(TxOperator);
            Self->GetProgressTxController().GetCounters().OnTxProgressLag(
                TxOperator->GetOpType(), TMonotonic::Now() - TMonotonic::MilliSeconds(PlannedQueueItem->Step));
            Self->GetProgressTxController().ProgressOnComplete(*PlannedQueueItem);
        }
        if (LastCompletedTx) {
            Self->LastCompletedTx = std::max(*LastCompletedTx, Self->LastCompletedTx);
        }
        if (StartExecution) {
            Self->GetProgressTxController().GetCounters().OnTxExecuteDuration(TxOperator->GetOpType(), TMonotonic::Now() - *StartExecution);
            Self->GetProgressTxController().GetCounters().OnTxLiveDuration(TxOperator->GetOpType(), TMonotonic::Now() - ConstructionInstant);
        }
=======

        const auto& [txOperator, snapshot, startedAt] = *planned;
        txOperator->ProgressOnComplete(*Self, ctx);

        auto& controller = Self->GetProgressTxController();
        auto& counters = controller.GetCounters();
        const auto opType = txOperator->GetOpType();
        counters.OnTxProgressLag(opType, TMonotonic::Now() - TMonotonic::MilliSeconds(snapshot.GetPlanStep()));
        controller.CompletePlannedTx(snapshot);
        Self->SnapshotOrdering.OnTxCompleted(snapshot);
        Self->RescheduleWaitingReads();

        counters.OnTxExecuteDuration(opType, TMonotonic::Now() - startedAt);
        counters.OnTxLiveDuration(opType, TMonotonic::Now() - ConstructionInstant);
>>>>>>> bf65ab22f99 (CS: Snapshot ordering: refactoring, some fixes for scan snapshot selection (#62051))
    }

private:
    bool TryExecuteNoTxWrite(const NOlap::TSnapshot& snapshot, TTransactionContext& txc, const TActorContext& ctx) {
        if (Self->WaitForPlanStep(snapshot.GetPlanStep(), ctx)) {
            return false;
        }
        auto noTxWrite = Self->ProgressTxController->TryStartNoTxWrite(snapshot);
        if (!noTxWrite) {
            return false;
        }
        noTxWrite->Execute(*Self, snapshot, txc);
        Completion = TNoTxWriteCompletion{ std::move(noTxWrite), snapshot };
        return true;
    }

    bool TryExecutePlannedTx(const NOlap::TSnapshot& snapshot, TTransactionContext& txc, const TActorContext& ctx) {
        const ui64 txId = snapshot.GetTxId();
        YDB_LOG_CREATE_CONTEXT_COMP(NKikimrServices::TX_COLUMNSHARD_TX,
            {"txId", txId});
        const auto txOperator = Self->ProgressTxController->GetTxOperator(txId, ETxOperatorStatus::InProgress);
        YDB_LOG_DEBUG("",
            {"event", "PlannedItemStart"},
            {"opType", txOperator->GetOpType()});
        if (auto txPrepare = txOperator->BuildTxPrepareForProgress(Self)) {
            YDB_LOG_DEBUG("",
                {"event", "PlannedItemStart"},
                {"details", "BuildTxPrepareForProgress"},
                {"opType", txOperator->GetOpType()});
            Self->InProgressTxId = txId;
            Self->Execute(txPrepare.release(), ctx);
            return false;
        } else if (txOperator->IsInProgress()) {
            YDB_LOG_DEBUG("",
                {"event", "PlannedItemContinue"},
                {"opType", txOperator->GetOpType()});
            YDB_LOG_VERIFY(Self->InProgressTxId == txId);
            return false;
        } else {
            YDB_LOG_DEBUG("",
                {"event", "PlannedItemStart"},
                {"details", "StartPlannedTx"},
                {"opType", txOperator->GetOpType()});
            Self->ProgressTxController->StartPlannedTx(snapshot);
        }
        Completion = TPlannedTxCompletion{ txOperator, snapshot, TMonotonic::Now() };
        const auto lastCompletedTx = Self->SnapshotOrdering.GetLastCompletedTx();
        YDB_LOG_VERIFY(snapshot > lastCompletedTx,
            {"selfLastCompletedTx", lastCompletedTx},
            {"lastCompletedStep", snapshot});
        NIceDb::TNiceDb db(txc.DB);
        Schema::SaveSpecialValue(db, Schema::EValueIds::LastCompletedStep, snapshot.GetPlanStep());
        Schema::SaveSpecialValue(db, Schema::EValueIds::LastCompletedTxId, txId);

        YDB_LOG_VERIFY(txOperator->ProgressOnExecute(*Self, snapshot, txc));
        Self->ProgressTxController->ProgressOnExecute(txId, txc);
        Self->Counters.GetTabletCounters()->IncCounter(COUNTER_PLANNED_TX_COMPLETED);
        return true;
    }
};

void TColumnShard::EnqueueProgressTx(const TActorContext& ctx, const ui64 continueTxId) {
    YDB_LOG_DEBUG("",
        {"event", "EnqueueProgressTx"},
        {"tabletId", TabletID()},
        {"txId", continueTxId});
    // While a particular tx is in the distributed commit process, only its own nudge can advance it.
    // So, skip everything else.
    if (InProgressTxId != 0 && continueTxId != InProgressTxId) {
        return;
    }
    if (!ProgressTxScheduled) {
        YDB_LOG_DEBUG("",
            {"event", "EnqueueProgressTxStart"},
            {"tabletId", TabletID()},
            {"txId", continueTxId},
            {"txCurrent", InProgressTxId});
        ProgressTxScheduled = true;
        Execute(new TTxProgressTx(this), ctx);
    }
}

void TColumnShard::Handle(TEvColumnShard::TEvCheckPlannedTransaction::TPtr& ev, const TActorContext& ctx) {
    auto& record = Proto(ev->Get());
    ui64 step = record.GetStep();
    ui64 txId = record.GetTxId();
    YDB_LOG_DEBUG_COMP(TX_COLUMNSHARD, "CheckTransaction",
        {"step", step},
        {"txId", txId},
        {"tabletID", TabletID()});

    if (SnapshotOrdering.IsTxFinished({ step, txId }, *ProgressTxController)) {
        auto txKind = NKikimrTxColumnShard::ETransactionKind::TX_KIND_COMMIT;
        auto status = NKikimrTxColumnShard::SUCCESS;
        auto result = MakeHolder<TEvColumnShard::TEvProposeTransactionResult>(TabletID(), txKind, txId, status);
        result->Record.SetStep(step);

        ctx.Send(ev->Get()->GetSource(), result.Release());
    }

    // For now do not return result for not finished tx. It would be sent in TTxProgressTx::Complete()
}

}   // namespace NKikimr::NColumnShard
