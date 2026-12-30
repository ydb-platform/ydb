#include "compaction_cpu.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_task.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>

#include <ydb/library/actors/core/log.h>

namespace NKikimr::NOlap {

namespace {

// The registry registers a pool and the scheduler shares its CPU on their own, nothing notifies the tablet.
constexpr TDuration PoolRetryDelay = TDuration::Seconds(1);
// A retry goes through both the tablet and the node queue. Avoid polling them at worker timescales.
constexpr TDuration CpuRetryDelay = TDuration::MilliSeconds(100);

// The policy of the pool, if the scheduler of the node runs queries in it.
NKqp::NScheduler::NHdrf::NStatic::TPoolPtr FindPool(const TString& databaseId, const TString& poolId) {
    const auto& scheduler = AppData()->KqpComputeScheduler;
    if (!scheduler || !scheduler->IsEnabled()) {
        return nullptr;
    }
    using namespace NKqp::NScheduler::NHdrf;
    auto pool = NStatic::GetPool(NStatic::GetDatabase(scheduler->GetStaticTree(), databaseId), poolId);
    return pool && pool->IsLeaf() ? pool : nullptr;
}

}   // namespace

TCompactionCpu::TCompactionCpu(TString databaseId, TString poolId)
    : Pool{ std::move(databaseId), std::move(poolId) }
{
}

bool TCompactionCpu::IsPoolRegistered(const TString& databaseId, const TString& poolId) {
    return !!FindPool(databaseId, poolId);
}

std::optional<TDuration> TCompactionCpu::TryAcquire() {
    YDB_LOG_VERIFY(!Acquired);
    const auto now = TMonotonic::Now();
    const auto policy = FindPool(Pool.DatabaseId, Pool.PoolId);
    if (!policy) {
        // The read query outlives its pool in the scheduler, so the registration is checked on every attempt.
        StopWaiting(now);
        Task.reset();
        return PoolRetryDelay;
    }
    if (!Task) {
        // All compactions of the pool on the node share its read query, so they compete for the same slots.
        Scheduler = AppData()->KqpComputeScheduler;
        const auto query = Scheduler->GetReadQuery(Pool.DatabaseId, Pool.PoolId);
        if (!query) {
            return PoolRetryDelay;
        }
        Task = std::make_shared<NKqp::NScheduler::TSchedulableTask>(query);
    }
    bool taken = false;
    if (Pool.PoolId == NResourcePool::DEFAULT_POOL_ID) {
        // The scheduler does not limit the built-in pool, its work is only accounted.
        Task->IncreaseUsage();
        taken = true;
    } else if (policy->GetCpuLimit() == 0) {
        // Only a new policy gives CPU to the pool, so the scheduler has nothing to share with the waiting.
        StopWaiting(now);
        return PoolRetryDelay;
    } else if (const auto snapshot = Task->Query->GetSnapshot(); snapshot && snapshot->CpuFairShare <= policy->GetCpuLimit()) {
        // The scheduler compares the usage of the pool with the share from the last snapshot of the query.
        // Without a snapshot it gives the query a slot of its own, and a share from an older policy may exceed the limit.
        taken = Task->TryIncreaseUsage();
    }
    if (!taken) {
        // The pool gets its share of CPU by the demand, which includes the waiting.
        if (WaitingSince) {
            Task->IncreaseBurstThrottle(now - *WaitingSince);
        } else {
            Task->IncreaseThrottle();
        }
        WaitingSince = now;
        return CpuRetryDelay;
    }
    StopWaiting(now);
    Acquired = true;
    return std::nullopt;
}

void TCompactionCpu::StopWaiting(const TMonotonic now) {
    if (WaitingSince) {
        Task->IncreaseBurstThrottle(now - *WaitingSince);
        Task->DecreaseThrottle();
        WaitingSince.reset();
    }
}

TCompactionCpu::~TCompactionCpu() {
    if (Acquired) {
        Task->DecreaseUsage(TDuration::MicroSeconds(CpuTimeUs.load()), NKqp::NScheduler::TSchedulableTask::CPU_DEFAULT);
    } else {
        StopWaiting(TMonotonic::Now());
    }
}

}   // namespace NKikimr::NOlap
