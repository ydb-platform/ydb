#include "kqp_compute_task_queue.h"

#include <util/system/spinlock.h>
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
    ui8 state = IKqpComputeRun::Created;
    Y_ABORT_UNLESS(run->State.compare_exchange_strong(state, IKqpComputeRun::Queued), "a run is enqueued only once");

    Pending.fetch_add(1);
    Inc(Counters.Enqueued);
    Inc(Counters.QueueSize);

    // the run must be visible before its token: whoever claims the token finds the run
    Items.Enqueue(TItem{std::move(run), TMonotonic::Now()});
    if (Tokens.fetch_add(1) >= 0) {
        return;
    }

    // there was a parked worker: hand the token off and wake it up
    HandedOff.fetch_add(1);
    NActors::TActorId worker;
    // the worker has already registered itself in Tokens but may not have pushed its id yet, it's a few instructions
    while (!Waiters.Dequeue(&worker)) {
        SpinLockPause();
    }
    Inc(Counters.ParkedWorkers, -1);
    Inc(Counters.Wakeups);
    Wakeup(worker);
}

bool TKqpComputeTaskQueue::ClaimToken(const NActors::TActorId& worker) {
    for (i64 handedOff = HandedOff.load(); handedOff > 0;) {
        if (HandedOff.compare_exchange_weak(handedOff, handedOff - 1)) {
            return true;
        }
    }
    if (Tokens.fetch_sub(1) > 0) {
        return true;
    }

    // registered as a waiter, the next Enqueue() takes the id and wakes the worker
    Inc(Counters.ParkedWorkers);
    Waiters.Enqueue(worker);
    return false;
}

IKqpComputeRunPtr TKqpComputeTaskQueue::Take(const NActors::TActorId& worker) {
    while (ClaimToken(worker)) {
        TItem item;
        // a token guarantees a run, it's in the queue already or is being pushed right now
        while (!Items.Dequeue(&item)) {
            SpinLockPause();
        }

        ui8 state = IKqpComputeRun::Queued;
        if (!item.Run->State.compare_exchange_strong(state, IKqpComputeRun::Taken)) {
            // cancelled, Cancel() has already updated the counters
            Y_DEBUG_ABORT_UNLESS(state == IKqpComputeRun::Cancelled);
            continue;
        }

        Pending.fetch_sub(1);
        Inc(Counters.QueueSize, -1);
        Inc(Counters.Runs);
        Inc(Counters.WaitUs, (TMonotonic::Now() - item.EnqueuedAt).MicroSeconds());
        return std::move(item.Run);
    }
    return nullptr;
}

bool TKqpComputeTaskQueue::Cancel(const IKqpComputeRunPtr& run) {
    Y_ABORT_UNLESS(run);
    ui8 state = IKqpComputeRun::Queued;
    if (!run->State.compare_exchange_strong(state, IKqpComputeRun::Cancelled)) {
        return false;
    }

    // the run stays in Items until a worker gets to it and drops it
    Pending.fetch_sub(1);
    Inc(Counters.QueueSize, -1);
    return true;
}

size_t TKqpComputeTaskQueue::Size() const {
    return std::max<i64>(Pending.load(std::memory_order_relaxed), 0);
}

size_t TKqpComputeTaskQueue::ParkedCount() const {
    return std::max<i64>(-Tokens.load(std::memory_order_relaxed), 0);
}

} // namespace NKikimr::NKqp::NComputeActor
