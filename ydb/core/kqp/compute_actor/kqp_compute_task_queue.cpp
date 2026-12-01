#include "kqp_compute_task_queue.h"

#include <util/system/yassert.h>

#include <algorithm>

namespace NKikimr::NKqp::NComputeActor {

namespace {

void Inc(const ::NMonitoring::TDynamicCounters::TCounterPtr& counter, i64 value = 1) {
    if (counter) {
        counter->Add(value);
    }
}

} // namespace

TKqpComputeTaskQueue::TCounters::TCounters(const ::NMonitoring::TDynamicCounterPtr& counters) {
    if (!counters) {
        return;
    }
    QueueSize = counters->GetCounter("AnonymousCompute/QueueSize", false);
    Enqueued = counters->GetCounter("AnonymousCompute/Enqueued", true);
    Runs = counters->GetCounter("AnonymousCompute/Runs", true);
    WaitUs = counters->GetCounter("AnonymousCompute/QueueWaitUs", true);
    Wakeups = counters->GetCounter("AnonymousCompute/Wakeups", true);
    ParkedWorkers = counters->GetCounter("AnonymousCompute/ParkedWorkers", false);
}

TKqpComputeTaskQueue::TKqpComputeTaskQueue(TWakeupFunc wakeup, TCounters counters)
    : Wakeup(std::move(wakeup))
    , Counters(std::move(counters))
{
    Y_ABORT_UNLESS(Wakeup);
}

void TKqpComputeTaskQueue::Enqueue(IKqpComputeRunPtr run) {
    Y_ABORT_UNLESS(run);

    NActors::TActorId worker;
    {
        std::lock_guard lock(Mutex);
        Items.push_back(TItem{std::move(run), TMonotonic::Now()});
        if (!Parked.empty()) {
            worker = Parked.front();
            Parked.pop_front();
        }
    }

    Inc(Counters.Enqueued);
    Inc(Counters.QueueSize);
    if (worker) {
        Inc(Counters.ParkedWorkers, -1);
        Inc(Counters.Wakeups);
        Wakeup(worker);
    }
}

IKqpComputeRunPtr TKqpComputeTaskQueue::Take(const NActors::TActorId& worker) {
    TItem item;
    {
        std::lock_guard lock(Mutex);
        if (Items.empty()) {
            Parked.push_back(worker);
            Inc(Counters.ParkedWorkers);
            return nullptr;
        }
        item = std::move(Items.front());
        Items.pop_front();
    }

    Inc(Counters.QueueSize, -1);
    Inc(Counters.Runs);
    Inc(Counters.WaitUs, (TMonotonic::Now() - item.EnqueuedAt).MicroSeconds());
    return std::move(item.Run);
}

bool TKqpComputeTaskQueue::Cancel(const IKqpComputeRunPtr& run) {
    {
        std::lock_guard lock(Mutex);
        auto it = std::find_if(Items.begin(), Items.end(), [&](const TItem& item) { return item.Run == run; });
        if (it == Items.end()) {
            return false;
        }
        Items.erase(it);
    }

    Inc(Counters.QueueSize, -1);
    return true;
}

size_t TKqpComputeTaskQueue::Size() const {
    std::lock_guard lock(Mutex);
    return Items.size();
}

size_t TKqpComputeTaskQueue::ParkedCount() const {
    std::lock_guard lock(Mutex);
    return Parked.size();
}

} // namespace NKikimr::NKqp::NComputeActor
