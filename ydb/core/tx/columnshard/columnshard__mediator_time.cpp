#include "columnshard_impl.h"

#include "blobs_action/transaction/tx_blobs_written.h"

namespace NKikimr::NColumnShard {

void TColumnShard::TryMakeMediatorTimeReady(const TActorContext& ctx) {
    if (!MediatorTime.TryBecomeReady(ctx)) {
        return;
    }
    SnapshotOrdering.OnMediatorTimeReady();
    StartupTimeline.OnMediatorTimeReady();
    if (CurrentStateFunc() == &TThis::StateWork) {
        OnMediatorTimeReady();
    }
}

void TColumnShard::Handle(TEvMediatorTimecast::TEvRegisterTabletResult::TPtr& ev, const TActorContext& ctx) {
    Y_ABORT_UNLESS(ev->Get()->TabletId == TabletID());
    MediatorTime.OnRegistered(ev->Get()->Entry);
    TryMakeMediatorTimeReady(ctx);
}

void TColumnShard::Handle(TEvMediatorTimecast::TEvNotifyPlanStep::TPtr& ev, const TActorContext& ctx) {
    Y_ABORT_UNLESS(ev->Get()->TabletId == TabletID());
    MediatorTime.OnNotifyPlanStep();

    if (!MediatorTime.Ready()) {
        TryMakeMediatorTimeReady(ctx);
    } else if (CurrentStateFunc() == &TThis::StateWork) {
        OnPlanStepAdvanced(ctx);
    }
}

void TColumnShard::Handle(TEvMediatorTimecast::TEvSubscribeReadStepResult::TPtr& ev, const TActorContext& ctx) {
    MediatorTime.OnNextReadStep(ev->Get()->CoordinatorId, ev->Get()->NextReadStep, ctx);
    TryMakeMediatorTimeReady(ctx);
}

void TColumnShard::OnMediatorTimeReady() {
    EnqueueBackgroundActivities();

    RescheduleWaitingReads();
    DrainWriteQueue(ActorContext());
}

void TColumnShard::OnPlanStepAdvanced(const TActorContext& ctx) {
    const auto replies = ProgressTxController->CollectNoTxWritesReadyToReply();
    for (const auto& write : replies.Ready) {
        write->SendPendingSuccessReplies(ctx, Counters);
    }
    if (replies.NextStep) {
        MediatorTime.WaitStep(*replies.NextStep, ctx);
    }

    RescheduleWaitingReads();

    // Only NoTx writes can stop the queue while waiting for their plan step.
    const auto next = ProgressTxController->GetNextTxToExecute();
    if (next && next->Kind == IPlannedTxs::EQueueEntryKind::NoTxWrite) {
        EnqueueProgressTx(ctx);
    }
}

void TColumnShard::WaitForScanPlanStep(ui64 step) {
    if (!MediatorTime.Ready()) {
        return;
    }
    if (ProgressTxController->GetFirstPendingSnapshot()) {
        // Completing a pending transaction or NoTx write rechecks waiting scans.
        return;
    }
    MediatorTime.WaitStep(step, ActorContext());
}

bool TColumnShard::WaitForPlanStep(ui64 step, const TActorContext& ctx) {
    YDB_LOG_VERIFY(MediatorTime.Ready());
    if (step <= SnapshotOrdering.GetMaxObservedStep()) {
        return false;
    }
    MediatorTime.WaitStep(step, ctx);
    return true;
}

TDuration TColumnShard::GetTxCompleteLag() const {
    return ProgressTxController->GetTxCompleteLag(MediatorTime.GetStepVerified());
}

}   // namespace NKikimr::NColumnShard
