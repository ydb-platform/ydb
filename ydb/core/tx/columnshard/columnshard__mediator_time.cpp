#include "columnshard_impl.h"

#include "bg_tasks/manager/manager.h"

namespace NKikimr::NColumnShard {

void TColumnShard::TryMakeMediatorTimeReady(const TActorContext& ctx) {
    if (!MediatorTime.TryBecomeReady(ctx)) {
        return;
    }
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
        RescheduleWaitingReads();
    }
}

void TColumnShard::Handle(TEvMediatorTimecast::TEvSubscribeReadStepResult::TPtr& ev, const TActorContext& ctx) {
    MediatorTime.OnNextReadStep(ev->Get()->CoordinatorId, ev->Get()->NextReadStep, ctx);
    TryMakeMediatorTimeReady(ctx);
}

void TColumnShard::OnMediatorTimeReady() {
    EnqueueBackgroundActivities();
    BackgroundSessionsManager->Start();

    RescheduleWaitingReads();
    DrainWriteQueue(ActorContext());
}

void TColumnShard::WaitPlanStep(ui64 step) {
    if (MediatorTime.Ready() && !ProgressTxController->GetPlannedTx()) {
        MediatorTime.WaitStep(step, ActorContext());
    }
}

ui64 TColumnShard::GetOutdatedStep() const {
    return MediatorTime.Ready() ? Max(LastPlannedStep, MediatorTime.GetStepVerified()) : LastPlannedStep;
}

TDuration TColumnShard::GetTxCompleteLag() const {
    return ProgressTxController->GetTxCompleteLag(MediatorTime.GetStepVerified());
}

}   // namespace NKikimr::NColumnShard
