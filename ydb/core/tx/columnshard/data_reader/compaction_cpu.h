#pragma once

#include <ydb/core/kqp/runtime/scheduler/fwd.h>

#include <library/cpp/time_provider/monotonic.h>
#include <util/generic/noncopyable.h>

#include <atomic>
#include <optional>

namespace NKikimr::NKqp::NScheduler {
class TComputeScheduler;
}   // namespace NKikimr::NKqp::NScheduler

namespace NKikimr::NOlap {

// One CPU slot of a resource pool admits one compaction. The slot is kept across I/O, so that
// an admitted compaction always finishes, but the pool is charged only with the CPU used on the workers.
class TCompactionCpu final: TNonCopyable {
public:
    const NKqp::NScheduler::NHdrf::TFullPoolId Pool;

    TCompactionCpu(TString databaseId, TString poolId);
    ~TCompactionCpu();

    // The resource pool registry keeps a tracked pool registered in the scheduler of the node while the pool exists.
    static bool IsPoolRegistered(const TString& databaseId, const TString& poolId);

    // Takes the slot, otherwise returns the time to retry in.
    std::optional<TDuration> TryAcquire();

    void AddCpuTime(const ui64 microseconds) {
        CpuTimeUs.fetch_add(microseconds, std::memory_order_relaxed);
    }

private:
    void StopWaiting(const TMonotonic now);

    // The task refers to the tree of the scheduler, which has to outlive it.
    std::shared_ptr<NKqp::NScheduler::TComputeScheduler> Scheduler;
    NKqp::NScheduler::TSchedulableTaskPtr Task;
    std::optional<TMonotonic> WaitingSince;
    bool Acquired = false;
    std::atomic<ui64> CpuTimeUs = 0;
};

}   // namespace NKikimr::NOlap
