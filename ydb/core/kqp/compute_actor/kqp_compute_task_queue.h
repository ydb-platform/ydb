#pragma once

#include <ydb/library/actors/core/actorid.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/time_provider/monotonic.h>

#include <deque>
#include <functional>
#include <memory>
#include <mutex>

namespace NKikimr::NKqp::NComputeActor {

// One unit of work for an anonymous compute actor: a single TaskRunner->Run() of some task.
// Execute() runs on a worker thread and must report the result to the task owner by itself.
class IKqpComputeRun {
public:
    virtual ~IKqpComputeRun() = default;
    virtual void Execute() = 0;
};

using IKqpComputeRunPtr = std::shared_ptr<IKqpComputeRun>;

// Node-level FIFO of pending runs. It's shared by all the anonymous compute actors of the node: a worker takes the
// next run, executes it and takes the next one, so one worker executes many tasks in a row.
//
// A worker that finds the queue empty is parked inside Take() atomically with the emptiness check, Enqueue() wakes
// exactly one parked worker (if any) through the wakeup callback, so a wakeup can't be lost.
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

    void Enqueue(IKqpComputeRunPtr run);

    // Returns the next run, or nullptr after parking the worker. A parked worker gets exactly one wakeup.
    IKqpComputeRunPtr Take(const NActors::TActorId& worker);

    // Removes a run that no worker has taken yet. Returns false if a worker already took it (it's executing or done).
    bool Cancel(const IKqpComputeRunPtr& run);

    size_t Size() const;
    size_t ParkedCount() const;

private:
    struct TItem {
        IKqpComputeRunPtr Run;
        TMonotonic EnqueuedAt;
    };

    const TWakeupFunc Wakeup;
    const TCounters Counters;

    mutable std::mutex Mutex;
    std::deque<TItem> Items;
    std::deque<NActors::TActorId> Parked;
};

using TKqpComputeTaskQueuePtr = std::shared_ptr<TKqpComputeTaskQueue>;

} // namespace NKikimr::NKqp::NComputeActor
