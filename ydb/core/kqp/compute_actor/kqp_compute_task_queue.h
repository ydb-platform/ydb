#pragma once

#include <ydb/library/actors/core/actorid.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/time_provider/monotonic.h>

#include <util/thread/lfqueue.h>

#include <atomic>
#include <functional>
#include <memory>

namespace NKikimr::NKqp::NComputeActor {

class TKqpComputeTaskQueue;

// One unit of work for an anonymous compute actor: a single TaskRunner->Run() of some task.
// Execute() runs on a worker thread and must report the result to the task owner by itself.
// A run object goes through the queue once: a cancelled or executed run is not enqueued again, a new one is made.
class IKqpComputeRun {
public:
    virtual ~IKqpComputeRun() = default;
    virtual void Execute() = 0;

private:
    friend class TKqpComputeTaskQueue;

    enum EState : ui8 {
        Created,
        Queued,
        Taken,
        Cancelled,
    };
    std::atomic<ui8> State = Created;
};

using IKqpComputeRunPtr = std::shared_ptr<IKqpComputeRun>;

// Node-level FIFO of pending runs. It's shared by all the anonymous compute actors of the node: a worker takes the
// next run, executes it and takes the next one, so one worker executes many tasks in a row.
//
// Lock-free. Tokens is a semaphore: the number of runs nobody has claimed yet minus the number of parked workers.
// Take() claims a token or, if there is none, parks the worker (registers it as a waiter) with the same atomic
// operation, so the emptiness check and the parking can't race with Enqueue(). Enqueue() pushes the run and returns
// a token: if the semaphore was negative there is a parked worker, the token is handed off to woken workers and
// exactly one parked worker is woken, so a wakeup can't be lost or doubled. A worker that calls Take() after the
// wakeup (or any other active worker) picks up the handed off token.
//
// Cancel() is lazy: it only marks the run, a worker drops it when it gets to it.
class TKqpComputeTaskQueue {
public:
    using TWakeupFunc = std::function<void(const NActors::TActorId& worker)>;

    struct TCounters {
        ::NMonitoring::TDynamicCounters::TCounterPtr QueueSize;
        ::NMonitoring::TDynamicCounters::TCounterPtr Enqueued;
        ::NMonitoring::TDynamicCounters::TCounterPtr Runs;
        ::NMonitoring::TDynamicCounters::TCounterPtr WaitUs;
        ::NMonitoring::TDynamicCounters::TCounterPtr Wakeups;
        ::NMonitoring::TDynamicCounters::TCounterPtr ParkedWorkers;

        TCounters() = default;
        explicit TCounters(const ::NMonitoring::TDynamicCounterPtr& counters);
    };

    explicit TKqpComputeTaskQueue(TWakeupFunc wakeup, TCounters counters = {});

    // The run must be a new one, never enqueued before.
    void Enqueue(IKqpComputeRunPtr run);

    // Returns the next run, or nullptr after parking the worker. A parked worker gets exactly one wakeup.
    IKqpComputeRunPtr Take(const NActors::TActorId& worker);

    // Cancels a run that no worker has taken yet. Returns false if a worker already took it (it's executing or done).
    bool Cancel(const IKqpComputeRunPtr& run);

    // Both are approximate under concurrency.
    size_t Size() const;
    size_t ParkedCount() const;

private:
    struct TItem {
        IKqpComputeRunPtr Run;
        TMonotonic EnqueuedAt;
    };

    // Claims a token, or registers the worker as a waiter and returns false.
    bool ClaimToken(const NActors::TActorId& worker);

    const TWakeupFunc Wakeup;
    const TCounters Counters;

    TLockFreeQueue<TItem> Items;
    TLockFreeQueue<NActors::TActorId> Waiters;
    std::atomic<i64> Tokens = 0;
    // tokens returned by Enqueue() to woken workers
    std::atomic<i64> HandedOff = 0;
    // runs that are queued and not cancelled
    std::atomic<i64> Pending = 0;
};

using TKqpComputeTaskQueuePtr = std::shared_ptr<TKqpComputeTaskQueue>;

} // namespace NKikimr::NKqp::NComputeActor
