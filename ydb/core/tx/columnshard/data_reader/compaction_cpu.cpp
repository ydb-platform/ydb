#include "compaction_cpu.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_base.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>

#include <ydb/services/workload_manager/gateway.h>

namespace NKikimr::NOlap {

TCompactionCpu::TCompactionCpu(TString database, TString pool, ui64 queryId)
    : Pool{ std::move(database), std::move(pool) }
    , QueryId(queryId)
    , Scheduler(AppData()->KqpComputeScheduler)
{
}

std::optional<TDuration> TCompactionCpu::TryAcquire() {
    const auto& gateway = AppData()->WorkloadManagerGateway;
    if (!gateway || !Scheduler->IsEnabled() || !AppData()->FeatureFlags.GetEnableCompositeConveyorScheduling()) {
        return TDuration::Seconds(1);
    }
    const auto settings = gateway->GetPoolSettings(Pool.DatabaseId, Pool.PoolId);
    if (!settings || settings->TotalCpuLimitPercentPerNode == 0) {
        return TDuration::Seconds(1);
    }

    // The workload manager and the scheduler receive their pool updates independently.
    // Wait until the scheduler has installed the limit before using the pool.
    using namespace NKqp::NScheduler;
    const auto tree = Scheduler->GetStaticTree();
    const auto policy = NHdrf::NStatic::GetPool(NHdrf::NStatic::GetDatabase(tree, Pool.DatabaseId), Pool.PoolId);
    if (!policy || !policy->IsLeaf() || policy->GetCpuLimit() == 0) {
        return TDuration::Seconds(1);
    }
    if (const double percent = settings->TotalCpuLimitPercentPerNode;
        percent > 0 && (tree->TotalCpuLimit == NHdrf::Infinity() || policy->GetCpuLimit() > Max<ui64>(1, percent * tree->TotalCpuLimit / 100))) {
        return TDuration::Seconds(1);
    }

    if (!Work) {
        Query = Scheduler->AddOrUpdateQuery(Pool.DatabaseId, Pool.PoolId, QueryId, /*initialMemoryDemand=*/0, /*requireConfiguredPool=*/true).first;
        if (!Query) {
            return TDuration::Seconds(1);
        }
        Work = std::make_unique<TSchedulableBase>(TSchedulableOptions{ .Query = Query, .IsSchedulable = true });
    }
    // Before its first snapshot, a new query may use a private startup permit.
    // Wait for the shared pool counters so concurrent shards respect the same cap.
    const auto snapshot = Query->GetSnapshot();
    if (!snapshot || snapshot->CpuFairShare > policy->GetCpuLimit()) {
        return TDuration::Seconds(1);
    }
    if (const auto delay = Work->TryStartExecution(TMonotonic::Now())) {
        // A retry goes through both the tablet and the node queue. Avoid polling them at worker timescales.
        return Max(*delay, TDuration::MilliSeconds(100));
    }
    return std::nullopt;
}

TCompactionCpu::~TCompactionCpu() {
    if (Work) {
        if (Work->IsExecuting() || Work->IsThrottled()) {
            Work->StopExecution(TDuration::MicroSeconds(CpuTimeUs.load()));
        }
        Work.reset();
        Scheduler->RemoveQuery(QueryId);
    }
}

}   // namespace NKikimr::NOlap
