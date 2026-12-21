#include "worker.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_CONVEYOR

namespace NKikimr::NConveyorComposite {

TDuration TWorker::GetWakeupDuration() const {
    YDB_LOG_VERIFY(ExecutionDuration);
    return (*ExecutionDuration) * (1 - CPULimit) / CPULimit;
}

// Own the tasks so their process guards are released while the worker still has an actor context.
void TWorker::ExecuteTask(std::vector<TWorkerTask> workerTasks, TSchedulerLease schedulerLease) {
    YDB_LOG_VERIFY(!ExecutionDuration && Results.empty());
    std::vector<TWorkerTaskResult> results;
    results.reserve(workerTasks.size());
    const TMonotonic startGlobal = TMonotonic::Now();
    {
        auto executionLease = std::move(schedulerLease);
        for (auto&& t : workerTasks) {
            const TMonotonic start = TMonotonic::Now();
            t.GetTask()->OnAssignedToWorker(WorkerIdx);
            t.GetTask()->Execute(t.GetTaskSignals(), t.GetTask());
            results.emplace_back(t.GetResult(start, TMonotonic::Now()));
        }
    }
    if (CPULimit < 1) {
        YDB_LOG_DEBUG("",
            {"action", "to_wait_result"},
            {"id", SelfId()},
            {"count", workerTasks.size()});
        ExecutionDuration = TMonotonic::Now() - startGlobal;
        Results = std::move(results);
        Schedule(GetWakeupDuration(), new NActors::TEvents::TEvWakeup());
        WaitWakeUp = true;
    } else {
        YDB_LOG_VERIFY(!!ForwardDuration);
        YDB_LOG_DEBUG("",
            {"action", "to_result"},
            {"id", SelfId()},
            {"count", results.size()},
            {"d", TMonotonic::Now() - startGlobal});
        TBase::Sender<TEvInternal::TEvTaskProcessedResult>(std::move(results), *ForwardDuration, WorkerIdx, WorkersPoolId, QueryIdentity).SendTo(DistributorId);
        ForwardDuration.reset();
    }
}

void TWorker::HandleMain(NActors::TEvents::TEvWakeup::TPtr& /*ev*/) {
    OnWakeup();
}

void TWorker::OnWakeup() {
    YDB_LOG_VERIFY(ExecutionDuration);
    YDB_LOG_VERIFY(Results.size());
    YDB_LOG_VERIFY(!!ForwardDuration);
    YDB_LOG_DEBUG("",
        {"action", "wake_up"},
        {"id", SelfId()},
        {"count", Results.size()});
    TBase::Sender<TEvInternal::TEvTaskProcessedResult>(std::move(Results), *ForwardDuration, WorkerIdx, WorkersPoolId, QueryIdentity).SendTo(DistributorId);
    ForwardDuration.reset();
    Results.clear();
    ExecutionDuration.reset();

    WaitWakeUp = false;
}

void TWorker::HandleMain(TEvInternal::TEvNewTask::TPtr& ev) {
    YDB_LOG_VERIFY(!WaitWakeUp);
    const double newLimit = ev->Get()->GetCPULimit();
    Y_ENSURE(std::isfinite(newLimit) && 0 < newLimit && newLimit <= 1, "invalid worker CPU limit: " << newLimit);
    CPULimit = newLimit;
    QueryIdentity = ev->Get()->GetQueryIdentity();
    const TMonotonic now = TMonotonic::Now();
    ForwardDuration = now - ev->Get()->GetConstructInstant();
    ExecuteTask(ev->Get()->ExtractTasks(), ev->Get()->ExtractSchedulerLease());
}

void TWorker::HandleMain(NActors::TEvents::TEvPoisonPill::TPtr& /*ev*/) {
    Y_ENSURE(!WaitWakeUp, "worker received poison while throttled");
    Y_ENSURE(Results.empty(), "worker received poison with pending results");
    PassAway();
}

}
