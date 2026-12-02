#pragma once

#include <ydb/library/actors/core/actorid.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/threading/bounded_queue/bounded_queue.h>
#include <library/cpp/time_provider/monotonic.h>

#include <util/thread/lfqueue.h>

#include <atomic>
#include <functional>
#include <memory>

namespace NKikimr::NKqp::NComputeActor {

class TKqpComputeTaskQueue;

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

class TKqpComputeTaskQueue {
public:
    static constexpr size_t DefaultRingSize = 4096;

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

    explicit TKqpComputeTaskQueue(TWakeupFunc wakeup, TCounters counters = {}, size_t ringSize = DefaultRingSize);

    void Enqueue(IKqpComputeRunPtr run);

    IKqpComputeRunPtr Take(const NActors::TActorId& worker);

    bool Cancel(const IKqpComputeRunPtr& run);

    size_t Size() const;
    size_t ParkedCount() const;

private:
    struct TItem {
        IKqpComputeRunPtr Run;
        TMonotonic EnqueuedAt;
    };

    bool ClaimToken(const NActors::TActorId& worker);
    bool TryPop(TItem& item);

    const TWakeupFunc Wakeup;
    const TCounters Counters;

    NThreading::TBoundedQueue<TItem> Items;
    TLockFreeQueue<TItem> Overflow;
    TLockFreeQueue<NActors::TActorId> Waiters;
    std::atomic<i64> Tokens = 0;
    std::atomic<i64> HandedOff = 0;
    std::atomic<i64> Pending = 0;
};

using TKqpComputeTaskQueuePtr = std::shared_ptr<TKqpComputeTaskQueue>;

} // namespace NKikimr::NKqp::NComputeActor
