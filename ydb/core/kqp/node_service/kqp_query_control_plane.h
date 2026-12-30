#pragma once

#include <memory>

#include "kqp_node_state.h"

#include <ydb/library/actors/core/actor.h>
#include <ydb/library/yql/dq/actors/protos/dq_events.pb.h>

#include <ydb/core/kqp/compute_actor/kqp_compute_actor_factory.h>
#include <ydb/core/kqp/counters/kqp_counters.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_memory.h>

namespace NKikimr::NKqp {

NActors::IActor* CreateKqpQueryManager(TIntrusivePtr<TKqpCounters>& counters, std::shared_ptr<TNodeState>& state,
    std::shared_ptr<NRm::IKqpResourceManager>& resourceManager, std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory>& caFactory,
    bool enableSmallComputeMemoryAllocations, bool enableChannelMemoryTracking);

class TQueryMemoryAccounting;
struct TQueryMemoryTaskSlot;

struct TQueryMemoryTotals {
    ui64 ReservedMemory;
    ui64 ExtraMemory;
};

struct TQueryMemoryDetails {
    struct TTask {
        ui64 TaskId;
        TQueryMemoryTotals Memory;
    };

    TVector<TTask> Tasks;
    ui64 ChannelReservedMemory;
    ui64 ArrowReservedMemory;
    TQueryMemoryTotals Total;
};

// Per query (per tx on a node), IS THREAD SAFE: the mediator between the query's tx and the node resources. Implemented
// in the cpp twice, see CreateQueryQuotaManager(): by TQueryQuotaManager, which takes everything from the resource
// manager, and by TSchedulerQueryQuotaManager, which takes the execution units from the resource manager and the memory
// from the compute scheduler (see NScheduler::TSchedulableMemory). It holds the execution units and the external memory
// of the started tasks, see AllocateTasks(); the task, channel and Arrow quota managers keep it alive and take Memory from it
// through AllocateQuota() and FreeQuota(). GetCurrentQuota() is what the query holds: Memory + ExternalMemory.
// Called from compute actors and from the channel service (under its locks), so it must never wait for an actor: its
// own state is atomics, and the resource manager calls it makes take short mutexes (resource manager, resource broker)
// and at most post events.
class IQueryQuotaManager : public NYql::NDq::IMemoryQuotaManager {
public:
    explicit IQueryQuotaManager(bool enableTaskAwareMemoryAvailability);

    using NYql::NDq::IMemoryQuotaManager::GetMemoryAvailability;
    // Cap query availability at the estimate obtained if every local task reserved as much as the caller.
    i64 GetMemoryAvailability(const TQueryMemoryTaskSlot& caller) const;

    // Independent atomic counters. Concurrent reads can observe values from different updates.
    TQueryMemoryTotals GetMemoryTotals() const;
    TQueryMemoryDetails GetMemoryDetails() const;
    // Report disjoint parts of the reservation without walking the task list.
    void FillMemoryStats(NYql::NDqProto::TDqQueryMemory& stats) const;
    const std::shared_ptr<TQueryMemoryAccounting> MemoryAccounting;

    // The execution units and the external memory (M) of the tasks of a start request. The task and channel quota
    // managers use their part of the external memory as their initial limit. The elastic memory (E) is what the tasks
    // are expected to grow by - it's only the demand. If `initialMemory` is provided, already-published startup demand
    // is transferred from it atomically without a transient spike. What FreeTasks() does not return is returned when
    // the query quota manager dies
    virtual NRm::TKqpRMAllocateResult AllocateTasks(ui64 executionUnits, ui64 externalMemory, ui64 elasticMemory = 0,
        NScheduler::TSchedulableMemory* initialMemory = nullptr) = 0;
    // A part of what AllocateTasks() took, e.g. the execution unit, the initial memory limit and the elastic memory of
    // a task whose compute actor terminated
    virtual void FreeTasks(ui64 executionUnits, ui64 externalMemory, ui64 elasticMemory = 0) = 0;
    virtual const TIntrusivePtr<NRm::TTxState>& GetTx() const = 0;

private:
    const bool EnableTaskAwareMemoryAvailability;
};

using TQueryQuotaManagerPtr = std::shared_ptr<IQueryQuotaManager>;

// The memory is taken from the resource manager, see FeatureFlags.EnableComputeSchedulerMemory
TQueryQuotaManagerPtr CreateQueryQuotaManager(TIntrusivePtr<NRm::TTxState> tx, bool enableTaskAwareMemoryAvailability = true);

// The memory is taken from the compute scheduler. Without the memory (no compute scheduler) the memory is only
// accounted in the statistics, but not limited. The execution units are not charged for memory here: only the
// external memory of the tasks is.
TQueryQuotaManagerPtr CreateQueryQuotaManager(TIntrusivePtr<NRm::TTxState> tx, NScheduler::TSchedulableMemoryPtr memory,
    bool enableTaskAwareMemoryAvailability = true);

// initialMemoryLimit is the part of the external memory of the query quota manager the task starts with
NYql::NDq::IMemoryQuotaManager::TPtr CreateTaskQuotaManager(TQueryQuotaManagerPtr queryQuotaManager, ui64 taskId,
    ui64 initialMemoryLimit, ui64 allocationStep = 1_MB);

// initialMemoryLimit is the part of the external memory of the query quota manager the channels start with
NYql::NDq::IMemoryQuotaManager::TPtr CreateChannelQuotaManager(TQueryQuotaManagerPtr queryQuotaManager,
    ui64 initialMemoryLimit, ui64 allocationStep = 1_MB);

// Shared by the query's compute actors. Arrow takes memory on demand, without an initial reservation.
NYql::NDq::IMemoryQuotaManager::TPtr CreateArrowQuotaManager(TQueryQuotaManagerPtr queryQuotaManager,
    ui64 allocationStep = 1_MB);

} // namespace NKikimr::NKqp
