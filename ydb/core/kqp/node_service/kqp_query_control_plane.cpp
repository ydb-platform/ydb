#include "kqp_node_service.h"
#include "kqp_query_control_plane.h"

#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>

#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/wilson/wilson_span.h>

#include <ydb/library/wilson_ids/wilson.h>

#include <contrib/libs/tcmalloc/tcmalloc/malloc_extension.h>

#include <util/generic/bitops.h>
#include <util/generic/hash.h>
#include <util/stream/format.h>
#include <util/system/align.h>
#include <util/system/backtrace.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <list>
#include <mutex>
#include <utility>

namespace NKikimr::NKqp {

struct TQueryMemoryTaskSlot {
    const ui64 TaskId;
    std::atomic<ui64> ReservedMemory;
    std::atomic<ui64> ExtraMemory = 0;
};

class TQueryMemoryAccounting {
public:
    using TSlot = std::list<TQueryMemoryTaskSlot>::iterator;

    TSlot RegisterTask(ui64 taskId, ui64 limit) {
        std::lock_guard guard(Mutex);
        auto slot = Tasks.emplace(Tasks.end(), taskId, limit);
        TaskReservedMemory.fetch_add(limit, std::memory_order_relaxed);
        TaskCount.store(Tasks.size(), std::memory_order_relaxed);
        return slot;
    }

    void RemoveTask(TSlot slot) {
        std::lock_guard guard(Mutex);
        TaskReservedMemory.fetch_sub(slot->ReservedMemory.load(std::memory_order_relaxed), std::memory_order_relaxed);
        TotalExtraMemory.fetch_sub(slot->ExtraMemory.load(std::memory_order_relaxed), std::memory_order_relaxed);
        Tasks.erase(slot);
        TaskCount.store(Tasks.size(), std::memory_order_relaxed);
    }

    void UpdateTask(TSlot slot, ui64 limit, ui64 extra) {
        Publish(slot->ReservedMemory, TaskReservedMemory, limit);
        Publish(slot->ExtraMemory, TotalExtraMemory, extra);
    }

    void AddChannelMemory(ui64 bytes) {
        ChannelReservedMemory.fetch_add(bytes, std::memory_order_relaxed);
    }

    void FreeChannelMemory(ui64 bytes) {
        ChannelReservedMemory.fetch_sub(bytes, std::memory_order_relaxed);
    }

    bool TryFreeChannelMemory(ui64 bytes, ui64 minMemory) {
        ui64 memory = ChannelReservedMemory.load(std::memory_order_relaxed);
        while (memory >= minMemory && memory - minMemory >= bytes) {
            if (ChannelReservedMemory.compare_exchange_weak(memory, memory - bytes, std::memory_order_relaxed)) {
                return true;
            }
        }
        return false;
    }

    ui64 GetChannelMemory() const {
        return ChannelReservedMemory.load(std::memory_order_relaxed);
    }

    void AddArrowMemory(ui64 bytes) {
        ArrowReservedMemory.fetch_add(bytes, std::memory_order_relaxed);
    }

    void FreeArrowMemory(ui64 bytes) {
        ArrowReservedMemory.fetch_sub(bytes, std::memory_order_relaxed);
    }

    TQueryMemoryTotals GetTotals() const {
        return {TaskReservedMemory.load(std::memory_order_relaxed) + GetChannelMemory() + ArrowReservedMemory.load(std::memory_order_relaxed),
            TotalExtraMemory.load(std::memory_order_relaxed)};
    }

    void FillMemoryStats(NYql::NDqProto::TDqQueryMemory& stats) const {
        const ui64 reserved = TaskReservedMemory.load(std::memory_order_relaxed);
        // Extra memory is part of the task reservation. The two counters can change between loads.
        const ui64 extra = std::min(reserved, TotalExtraMemory.load(std::memory_order_relaxed));
        stats.SetTaskMemoryBytes(reserved - extra);
        stats.SetExtraMemoryBytes(extra);
        stats.SetChannelMemoryBytes(GetChannelMemory());
        stats.SetArrowMemoryBytes(ArrowReservedMemory.load(std::memory_order_relaxed));
    }

    i64 GetMemoryAvailability(i64 base, const TQueryMemoryTaskSlot& caller) const {
        if (base == std::numeric_limits<i64>::max()) {
            return base;
        }
        const __int128 actual = TaskReservedMemory.load(std::memory_order_relaxed);
        const __int128 callerReserved = caller.ReservedMemory.load(std::memory_order_relaxed);
        const __int128 estimated = callerReserved * TaskCount.load(std::memory_order_relaxed);
        return std::clamp<__int128>(base + actual - estimated,
            std::numeric_limits<i64>::min(), base);
    }

    TQueryMemoryDetails GetDetails() const {
        std::lock_guard guard(Mutex);
        TQueryMemoryDetails details{.Tasks = {}, .ChannelReservedMemory = GetChannelMemory(),
            .ArrowReservedMemory = ArrowReservedMemory.load(std::memory_order_relaxed), .Total = GetTotals()};
        details.Tasks.reserve(Tasks.size());
        for (const auto& task : Tasks) {
            details.Tasks.push_back({task.TaskId, {task.ReservedMemory.load(std::memory_order_relaxed),
                task.ExtraMemory.load(std::memory_order_relaxed)}});
        }
        return details;
    }

private:
    // The owning task is the sole writer of its slot. Only the query total needs a read-modify-write.
    static void Publish(std::atomic<ui64>& slot, std::atomic<ui64>& total, ui64 value) {
        const ui64 previous = slot.load(std::memory_order_relaxed);
        if (value != previous) {
            slot.store(value, std::memory_order_relaxed);
            if (value > previous) {
                total.fetch_add(value - previous, std::memory_order_relaxed);
            } else {
                total.fetch_sub(previous - value, std::memory_order_relaxed);
            }
        }
    }

    mutable std::mutex Mutex;
    std::list<TQueryMemoryTaskSlot> Tasks;
    std::atomic<size_t> TaskCount = 0;
    std::atomic<ui64> TaskReservedMemory = 0;
    std::atomic<ui64> TotalExtraMemory = 0;
    std::atomic<ui64> ChannelReservedMemory = 0;
    std::atomic<ui64> ArrowReservedMemory = 0;
};

IQueryQuotaManager::IQueryQuotaManager(bool enableTaskAwareMemoryAvailability)
    : MemoryAccounting(std::make_shared<TQueryMemoryAccounting>())
    , EnableTaskAwareMemoryAvailability(enableTaskAwareMemoryAvailability)
{}

i64 IQueryQuotaManager::GetMemoryAvailability(const TQueryMemoryTaskSlot& caller) const {
    const i64 base = GetMemoryAvailability();
    return EnableTaskAwareMemoryAvailability ? MemoryAccounting->GetMemoryAvailability(base, caller) : base;
}

TQueryMemoryTotals IQueryQuotaManager::GetMemoryTotals() const {
    return MemoryAccounting->GetTotals();
}

TQueryMemoryDetails IQueryQuotaManager::GetMemoryDetails() const {
    return MemoryAccounting->GetDetails();
}

void IQueryQuotaManager::FillMemoryStats(NYql::NDqProto::TDqQueryMemory& stats) const {
    MemoryAccounting->FillMemoryStats(stats);
}

namespace {

// Everything is taken from the resource manager, see FeatureFlags.EnableComputeSchedulerMemory
class TQueryQuotaManager final : public IQueryQuotaManager {
public:
    TQueryQuotaManager(TIntrusivePtr<NRm::TTxState> tx, bool enableTaskAwareMemoryAvailability)
        : IQueryQuotaManager(enableTaskAwareMemoryAvailability)
        , Tx(std::move(tx))
    {
        Y_ABORT_UNLESS(Tx && Tx->ResourceManager);
    }

    // the task, channel and Arrow quota managers keep it alive: their Memory is back by now. The external memory left is the
    // one of the channels and of the tasks whose compute actors did not terminate
    ~TQueryQuotaManager() override {
        const ui64 externalMemory = ExternalMemory.load();
        Y_DEBUG_ABORT_UNLESS(AllocatedMemory.load() == externalMemory, "TxId: %" PRIu64 ", %" PRIu64 " bytes of Memory not freed",
            Tx->TxId, AllocatedMemory.load() - externalMemory);
        const ui64 executionUnits = ExecutionUnits.load();
        if (executionUnits || externalMemory) {
            Tx->ResourceManager->FreeResources(*Tx, 0, NRm::TKqpResourcesRequest{
                .ExecutionUnits = executionUnits,
                .ExternalMemory = externalMemory,
            });
        }
    }

    // the elastic memory is the demand for the compute scheduler, the resource manager has no use for it
    NRm::TKqpRMAllocateResult AllocateTasks(ui64 executionUnits, ui64 externalMemory, ui64 /* elasticMemory */,
        NScheduler::TSchedulableMemory* /* initialMemory */ = nullptr) override
    {
        auto result = Tx->ResourceManager->AllocateResources(*Tx, 0,
            NRm::TKqpResourcesRequest{.ExecutionUnits = executionUnits, .ExternalMemory = externalMemory});
        if (result) {
            ExecutionUnits.fetch_add(executionUnits);
            ExternalMemory.fetch_add(externalMemory);
            Allocated(externalMemory);
        }
        return result;
    }

    void FreeTasks(ui64 executionUnits, ui64 externalMemory, ui64 /* elasticMemory */) override {
        // uncounted before the release: never more than the tx holds
        const ui64 prevUnits = ExecutionUnits.fetch_sub(executionUnits);
        const ui64 prevExternal = ExternalMemory.fetch_sub(externalMemory);
        const ui64 prevAllocated = AllocatedMemory.fetch_sub(externalMemory);
        Y_DEBUG_ABORT_UNLESS(prevUnits >= executionUnits && prevExternal >= externalMemory && prevAllocated >= externalMemory,
            "TxId: %" PRIu64 ", freeing %" PRIu64 " execution units of %" PRIu64 ", %" PRIu64 " bytes of external memory of %" PRIu64,
            Tx->TxId, executionUnits, prevUnits, externalMemory, prevExternal);
        Tx->ResourceManager->FreeResources(*Tx, 0, NRm::TKqpResourcesRequest{
            .ExecutionUnits = executionUnits,
            .ExternalMemory = externalMemory,
        });
    }

    const TIntrusivePtr<NRm::TTxState>& GetTx() const override {
        return Tx;
    }

    bool AllocateQuota(ui64 memorySize, bool isOptional) override {
        auto result = Tx->ResourceManager->AllocateResources(*Tx, 0,
            NRm::TKqpResourcesRequest{.Memory = memorySize, .Optional = isOptional});

        if (!result) {
            // an optional refusal is the spilling signal, the caller logs it
            if (!isOptional) {
                YDB_LOG_WARN_COMP(NKikimrServices::KQP_COMPUTE, "",
                    {"problem", "cannot_allocate_memory"},
                    {"txId", Tx->TxId},
                    {"memory", memorySize});
            }

            return false;
        }

        Allocated(memorySize);
        return true;
    }

    void FreeQuota(ui64 memorySize) override {
        // uncounted before the release: never more than the tx holds
        const ui64 prev = AllocatedMemory.fetch_sub(memorySize);
        Y_DEBUG_ABORT_UNLESS(prev >= memorySize, "TxId: %" PRIu64 ", freeing %" PRIu64 " bytes of %" PRIu64 " allocated",
            Tx->TxId, memorySize, prev);
        Tx->ResourceManager->FreeResources(*Tx, 0, NRm::TKqpResourcesRequest{.Memory = memorySize});
    }

    ui64 GetCurrentQuota() const override {
        return AllocatedMemory.load();
    }

    ui64 GetMaxMemorySize() const override {
        return MaxAllocatedMemory.load();
    }

    i64 GetMemoryAvailability() const override {
        return Tx->GetMemoryAvailability();
    }

    TString MemoryConsumptionDetails() const override {
        return Tx->ToString();
    }

private:
    // counted after the grant: never more than the tx holds
    void Allocated(ui64 bytes) {
        const ui64 allocated = AllocatedMemory.fetch_add(bytes) + bytes;
        ui64 peak = MaxAllocatedMemory.load();
        while (peak < allocated && !MaxAllocatedMemory.compare_exchange_weak(peak, allocated)) {
        }
    }

    const TIntrusivePtr<NRm::TTxState> Tx;
    // not returned yet
    std::atomic<ui64> ExecutionUnits = 0;
    std::atomic<ui64> ExternalMemory = 0;
    // Memory + ExternalMemory
    std::atomic<ui64> AllocatedMemory = 0;
    std::atomic<ui64> MaxAllocatedMemory = 0;
};

// The execution units are taken from the resource manager, the memory - from the compute scheduler
class TSchedulerQueryQuotaManager final : public IQueryQuotaManager {
public:
    TSchedulerQueryQuotaManager(TIntrusivePtr<NRm::TTxState> tx, NScheduler::TSchedulableMemoryPtr memory,
        bool enableTaskAwareMemoryAvailability)
        : IQueryQuotaManager(enableTaskAwareMemoryAvailability)
        , Tx(std::move(tx))
        , Memory(std::move(memory))
    {
        Y_ABORT_UNLESS(Tx && Tx->ResourceManager && Tx->Counters);
    }

    // the task, channel and Arrow quota managers keep it alive: their Memory is back by now. The external memory left is the
    // one of the channels and of the tasks whose compute actors did not terminate
    ~TSchedulerQueryQuotaManager() override {
        const ui64 externalMemory = ExternalMemory.load();
        const ui64 allocatedMemory = AllocatedMemory.load();
        Y_DEBUG_ABORT_UNLESS(allocatedMemory == externalMemory, "TxId: %" PRIu64 ", %" PRIu64 " bytes of Memory not freed",
            Tx->TxId, allocatedMemory - externalMemory);
        // the Memory not freed is returned anyway: otherwise it's lost for the pool and the node till the restart
        if (allocatedMemory > externalMemory) {
            FreeQuota(allocatedMemory - externalMemory);
        }
        FreeTasks(ExecutionUnits.load(), externalMemory, ElasticMemory.load());

        delete MaxAllocationBacktrace.load();
    }

    NRm::TKqpRMAllocateResult AllocateTasks(ui64 executionUnits, ui64 externalMemory, ui64 elasticMemory,
        NScheduler::TSchedulableMemory* initialMemory = nullptr) override
    {
        // the execution units first, then the memory
        auto result = Tx->ResourceManager->AllocateResources(*Tx, 0, NRm::TKqpResourcesRequest{.ExecutionUnits = executionUnits});
        if (!result) {
            return result;
        }

        if (!TryIncreaseUsage(externalMemory, /* isOptional = */ false)) {
            Tx->ResourceManager->FreeResources(*Tx, 0, NRm::TKqpResourcesRequest{.ExecutionUnits = executionUnits});
            Tx->Counters->RmNotEnoughMemory->Inc();
            AckFailedAllocation(externalMemory);
            result.SetError(NKikimrKqp::TEvStartKqpTasksResponse::NOT_ENOUGH_MEMORY, TStringBuilder()
                << "TxId: " << Tx->TxId << ". Not enough memory for query, requested: " << externalMemory << ". " << MemoryConsumptionDetails());
            return result;
        }

        ExecutionUnits.fetch_add(executionUnits);
        ExternalMemory.fetch_add(externalMemory);
        ElasticMemory.fetch_add(elasticMemory);
        Allocated(externalMemory);
        if (Memory) {
            Memory->AcquireDemand(externalMemory + elasticMemory, initialMemory);
        }
        Tx->Counters->RmExternalMemory->Add(externalMemory);
        return result;
    }

    void FreeTasks(ui64 executionUnits, ui64 externalMemory, ui64 elasticMemory) override {
        // uncounted before the release: never more than the tx holds
        const ui64 prevUnits = ExecutionUnits.fetch_sub(executionUnits);
        const ui64 prevExternal = ExternalMemory.fetch_sub(externalMemory);
        const ui64 prevElastic = ElasticMemory.fetch_sub(elasticMemory);
        const ui64 prevAllocated = AllocatedMemory.fetch_sub(externalMemory);
        Y_DEBUG_ABORT_UNLESS(prevUnits >= executionUnits && prevExternal >= externalMemory && prevElastic >= elasticMemory
            && prevAllocated >= externalMemory,
            "TxId: %" PRIu64 ", freeing %" PRIu64 " execution units of %" PRIu64 ", %" PRIu64 " bytes of external memory of %" PRIu64
            ", %" PRIu64 " bytes of elastic memory of %" PRIu64,
            Tx->TxId, executionUnits, prevUnits, externalMemory, prevExternal, elasticMemory, prevElastic);

        DecreaseUsage(externalMemory);
        if (Memory) {
            Memory->DecreaseDemand(externalMemory + elasticMemory);
        }
        Tx->Counters->RmExternalMemory->Sub(externalMemory);
        if (executionUnits) {
            Tx->ResourceManager->FreeResources(*Tx, 0, NRm::TKqpResourcesRequest{.ExecutionUnits = executionUnits});
        }
    }

    const TIntrusivePtr<NRm::TTxState>& GetTx() const override {
        return Tx;
    }

    bool AllocateQuota(ui64 memorySize, bool isOptional) override {
        return AllocateQuotaImpl(memorySize, isOptional, /* trackPendingDemand = */ true);
    }

    bool AllocateTaskExtraQuota(ui64 memorySize, bool isOptional) {
        return AllocateQuotaImpl(memorySize, isOptional, /* trackPendingDemand = */ false);
    }

    void IncreasePendingOptionalDemand(ui64 bytes) {
        if (Memory) {
            Memory->IncreasePendingOptionalDemand(bytes);
        }
    }

    void DecreasePendingOptionalDemand(ui64 bytes) {
        if (Memory) {
            Memory->DecreasePendingOptionalDemand(bytes);
        }
    }

    void FreeQuota(ui64 memorySize) override {
        // uncounted before the release: never more than the tx holds
        const ui64 prev = AllocatedMemory.fetch_sub(memorySize);
        Y_DEBUG_ABORT_UNLESS(prev >= memorySize, "TxId: %" PRIu64 ", freeing %" PRIu64 " bytes of %" PRIu64 " allocated",
            Tx->TxId, memorySize, prev);
        DecreaseUsage(memorySize);
        Tx->Counters->RmMemory->Sub(memorySize);
        Tx->Counters->RmExtraMemFree->Inc();
    }

    ui64 GetCurrentQuota() const override {
        return AllocatedMemory.load();
    }

    ui64 GetMaxMemorySize() const override {
        return MaxAllocatedMemory.load();
    }

    // See NScheduler::TSchedulableMemory::GetAvailability
    i64 GetMemoryAvailability() const override {
        return Memory ? Memory->GetAvailability() : std::numeric_limits<i64>::max();
    }

    TString MemoryConsumptionDetails() const override {
        // use unique_lock to safely unlock mutex in case of exceptions
        std::unique_lock backtraceLock(BacktraceMutex, std::defer_lock);

        auto res = TStringBuilder() << "TxMemoryInfo { "
            << "TxId: " << Tx->TxId
            << ", Database: " << Tx->Database;

        if (!Tx->PoolId.empty()) {
            res << ", PoolId: " << Tx->PoolId;
        }

        if (Tx->CollectBacktrace) {
            backtraceLock.lock();
        }

        const ui64 externalMemory = ExternalMemory.load();
        const ui64 allocatedMemory = AllocatedMemory.load();
        res << ", tx initially granted memory: " << HumanReadableSize(externalMemory, SF_BYTES)
            << ", tx expected elastic memory: " << HumanReadableSize(ElasticMemory.load(), SF_BYTES)
            << ", tx total memory allocations: " << HumanReadableSize(allocatedMemory > externalMemory ? allocatedMemory - externalMemory : 0, SF_BYTES)
            << ", tx largest successful memory allocation: " << HumanReadableSize(MaxAllocationSize.load(), SF_BYTES)
            << ", tx last failed memory allocation: " << HumanReadableSize(FailedAllocationSize.load(), SF_BYTES)
            << ", tx total execution units: " << ExecutionUnits.load()
            << ", memory availability: " << GetMemoryAvailability()
            << ", started at: " << Tx->CreatedAt
            << " }" << Endl;

        if (Tx->CollectBacktrace && HasFailedAllocationBacktrace.load()) {
            res << "TxFailedAllocationBacktrace:" << Endl << FailedAllocationBacktrace.PrintToString();
        }

        if (Tx->CollectBacktrace) {
            backtraceLock.unlock();
        }

        if (Tx->CollectBacktrace && MaxAllocationBacktrace.load()) {
            res << "TxMaxAllocationBacktrace:" << Endl << MaxAllocationBacktrace.load()->PrintToString();
        }

        return res;
    }

private:
    bool AllocateQuotaImpl(ui64 memorySize, bool isOptional, bool trackPendingDemand) {
        if (!TryIncreaseUsage(memorySize, isOptional, trackPendingDemand)) {
            // an optional refusal is the spilling signal of the caller, not a failure: not counted as one and not
            // recorded (the last failed allocation is reported on OOM), the caller logs it
            if (isOptional) {
                Tx->Counters->RmOptionalMemoryRefused->Inc();
            } else {
                Tx->Counters->RmNotEnoughMemory->Inc();
                AckFailedAllocation(memorySize);
                YDB_LOG_WARN_COMP(NKikimrServices::KQP_COMPUTE, "",
                    {"problem", "cannot_allocate_memory"},
                    {"txId", Tx->TxId},
                    {"memory", memorySize});
            }

            return false;
        }

        Allocated(memorySize);
        Tx->Counters->RmMemory->Add(memorySize);
        Tx->Counters->RmExtraMemAllocs->Inc();
        AckAllocation(memorySize);
        return true;
    }

    bool TryIncreaseUsage(ui64 bytes, bool isOptional, bool trackPendingDemand = true) {
        return !Memory || Memory->TryIncreaseUsage(bytes, isOptional, trackPendingDemand);
    }

    void DecreaseUsage(ui64 bytes) {
        if (Memory && bytes) {
            Memory->DecreaseUsage(bytes);
        }
    }

    // counted after the grant: never more than the tx holds
    void Allocated(ui64 bytes) {
        const ui64 allocated = AllocatedMemory.fetch_add(bytes) + bytes;
        ui64 peak = MaxAllocatedMemory.load();
        while (peak < allocated && !MaxAllocatedMemory.compare_exchange_weak(peak, allocated)) {
        }
    }

    void AckAllocation(ui64 memory) {
        auto* oldBacktrace = MaxAllocationBacktrace.load();
        ui64 maxAllocation = MaxAllocationSize.load();
        bool exchanged = false;

        while (maxAllocation < memory && !exchanged) {
            exchanged = MaxAllocationSize.compare_exchange_weak(maxAllocation, memory);
        }

        if (exchanged && Tx->CollectBacktrace) {
            auto* newBacktrace = new TBackTrace();
            newBacktrace->Capture();
            if (MaxAllocationBacktrace.compare_exchange_strong(oldBacktrace, newBacktrace)) {
                // XXX(ilezhankin): technically it's possible to have a race with `MemoryConsumptionDetails()`, but it's very unlikely.
                delete oldBacktrace;
            } else {
                delete newBacktrace;
            }
        }
    }

    void AckFailedAllocation(ui64 memory) {
        // use unique_lock to safely unlock mutex in case of exceptions
        std::unique_lock backtraceLock(BacktraceMutex, std::defer_lock);

        if (Tx->CollectBacktrace) {
            backtraceLock.lock();
        }

        FailedAllocationSize = memory;

        if (Tx->CollectBacktrace) {
            FailedAllocationBacktrace.Capture();
            HasFailedAllocationBacktrace = true;
            backtraceLock.unlock();
        }
    }

    const TIntrusivePtr<NRm::TTxState> Tx;
    const NScheduler::TSchedulableMemoryPtr Memory;

    // not returned yet
    std::atomic<ui64> ExecutionUnits = 0;
    std::atomic<ui64> ExternalMemory = 0;
    std::atomic<ui64> ElasticMemory = 0;
    // Memory + ExternalMemory
    std::atomic<ui64> AllocatedMemory = 0;
    std::atomic<ui64> MaxAllocatedMemory = 0;

    // the statistics of Memory for the out-of-memory reports
    std::atomic<ui64> MaxAllocationSize = 0;

    // TODO(ilezhankin): it's better to use std::atomic<std::shared_ptr<>> which is not supported at the moment.
    std::atomic<TBackTrace*> MaxAllocationBacktrace = nullptr;

    // NOTE: it's hard to maintain atomic pointer in case of tracking the last failed allocation backtrace,
    //       because while we try to print one - the new last may emerge and delete previous.
    mutable std::mutex BacktraceMutex;
    std::atomic<ui64> FailedAllocationSize = 0; // protected by BacktraceMutex (only if CollectBacktrace == true)
    TBackTrace FailedAllocationBacktrace;       // protected by BacktraceMutex
    std::atomic<bool> HasFailedAllocationBacktrace = false;
};

} // namespace

TQueryQuotaManagerPtr CreateQueryQuotaManager(TIntrusivePtr<NRm::TTxState> tx, bool enableTaskAwareMemoryAvailability) {
    return std::make_shared<TQueryQuotaManager>(std::move(tx), enableTaskAwareMemoryAvailability);
}

TQueryQuotaManagerPtr CreateQueryQuotaManager(TIntrusivePtr<NRm::TTxState> tx, NScheduler::TSchedulableMemoryPtr memory,
    bool enableTaskAwareMemoryAvailability) {
    return std::make_shared<TSchedulerQueryQuotaManager>(std::move(tx), std::move(memory), enableTaskAwareMemoryAvailability);
}

namespace {

// for CA/task, is NOT thread safe

struct TMemoryQuotaManager : public NYql::NDq::TGuaranteeQuotaManager {

    // the limit is external memory of the query quota manager: the compute actor returns it when it terminates (see
    // IQueryQuotaManager::FreeTasks), the query quota manager when it dies if the compute actor did not terminate
    TMemoryQuotaManager(TQueryQuotaManagerPtr query, ui64 taskId
        , ui64 limit, ui64 step = 1_MB)
    : NYql::NDq::TGuaranteeQuotaManager(limit, limit, step)
    , Query(std::move(query))
    , SchedulerQuery(dynamic_cast<TSchedulerQueryQuotaManager*>(Query.get()))
    , Accounting(Query ? Query->MemoryAccounting : nullptr)
    , Slot(Accounting ? Accounting->RegisterTask(taskId, limit) : TQueryMemoryAccounting::TSlot{})
    {
        Y_ABORT_UNLESS(Query);
    }

    ~TMemoryQuotaManager() override {
        ClearPendingOptionalExtra();
        Accounting->RemoveTask(Slot);
        if (Limit > Guarantee) {
            FreeExtraQuota(Limit - Guarantee);
        }
    }

    bool AllocateQuota(ui64 memorySize, bool isOptional) override {
        const bool granted = TGuaranteeQuotaManager::AllocateQuota(memorySize, isOptional);
        if (granted) {
            if (isOptional) {
                ClearPendingOptionalExtra();
                TotalExtraMemory += memorySize;
            }
            Accounting->UpdateTask(Slot, Limit, TotalExtraMemory);
        }
        return granted;
    }

    void FreeQuota(ui64 memorySize) override {
        TGuaranteeQuotaManager::FreeQuota(memorySize);
        TotalExtraMemory -= std::min(TotalExtraMemory, memorySize);
        Accounting->UpdateTask(Slot, Limit, TotalExtraMemory);
    }

    bool AllocateExtraQuota(ui64 extraSize, bool isOptional) override {
        const bool granted = SchedulerQuery
            ? SchedulerQuery->AllocateTaskExtraQuota(extraSize, isOptional)
            : Query->AllocateQuota(extraSize, isOptional);
        if (isOptional) {
            if (granted) {
                ClearPendingOptionalExtra();
            } else {
                SetPendingOptionalExtra(extraSize);
            }
        } else if (granted) {
            ReducePendingOptionalExtra(extraSize);
        }
        return granted;
    }

    void FreeExtraQuota(ui64 extraSize) override {
        ClearPendingOptionalExtra();
        Query->FreeQuota(extraSize);
    }

    void UpdateMemInfo(void* op, ui64 extraMemory, ui32 /* efficiency */) override {
        ui64 previous = 0;
        if (extraMemory) {
            previous = std::exchange(ExtraMemoryByOperator[op], extraMemory);
        } else if (auto it = ExtraMemoryByOperator.find(op); it != ExtraMemoryByOperator.end()) {
            previous = it->second;
            ExtraMemoryByOperator.erase(it);
        }

        constexpr ui64 max = std::numeric_limits<ui64>::max();
        if (OperatorsExtraMemory < max) {
            OperatorsExtraMemory -= previous;
            OperatorsExtraMemory += std::min(extraMemory, max - OperatorsExtraMemory);
        } else if (extraMemory < previous) {
            // A saturated sum may still exceed max after the decrease. Recompute it from the reports.
            OperatorsExtraMemory = 0;
            for (const auto& entry : ExtraMemoryByOperator) {
                OperatorsExtraMemory += std::min(entry.second, max - OperatorsExtraMemory);
                if (OperatorsExtraMemory == max) {
                    break;
                }
            }
        }
        TotalExtraMemory = std::min(OperatorsExtraMemory, GetCurrentQuota());
        Accounting->UpdateTask(Slot, Limit, TotalExtraMemory);
    }

    i64 GetExtraMemoryAvailability() const override {
        return Query->GetMemoryAvailability(*Slot);
    }

    TString MemoryConsumptionDetails() const override {
        return Query->MemoryConsumptionDetails();
    }

    const TQueryQuotaManagerPtr Query;
    TSchedulerQueryQuotaManager* const SchedulerQuery = nullptr;
    const std::shared_ptr<TQueryMemoryAccounting> Accounting;

private:
    void SetPendingOptionalExtra(ui64 bytes) {
        if (!SchedulerQuery || !bytes || PendingOptionalExtra == bytes) {
            return;
        }
        if (bytes > PendingOptionalExtra) {
            SchedulerQuery->IncreasePendingOptionalDemand(bytes - PendingOptionalExtra);
        } else {
            SchedulerQuery->DecreasePendingOptionalDemand(PendingOptionalExtra - bytes);
        }
        PendingOptionalExtra = bytes;
    }

    void ReducePendingOptionalExtra(ui64 bytes) {
        if (!SchedulerQuery || !PendingOptionalExtra || !bytes) {
            return;
        }
        const ui64 take = std::min(bytes, PendingOptionalExtra);
        SchedulerQuery->DecreasePendingOptionalDemand(take);
        PendingOptionalExtra -= take;
    }

    void ClearPendingOptionalExtra() {
        if (SchedulerQuery && PendingOptionalExtra) {
            SchedulerQuery->DecreasePendingOptionalDemand(std::exchange(PendingOptionalExtra, 0));
        }
    }

    const TQueryMemoryAccounting::TSlot Slot;
    THashMap<void*, ui64> ExtraMemoryByOperator;
    ui64 OperatorsExtraMemory = 0;
    ui64 TotalExtraMemory = 0;
    ui64 PendingOptionalExtra = 0;
};

} // namespace

NYql::NDq::IMemoryQuotaManager::TPtr CreateTaskQuotaManager(TQueryQuotaManagerPtr queryQuotaManager, ui64 taskId,
    ui64 initialMemoryLimit, ui64 allocationStep) {
    return std::make_shared<TMemoryQuotaManager>(std::move(queryQuotaManager), taskId, initialMemoryLimit, allocationStep);
}

namespace {

// for event/messages, IS THREAD SAFE, allows little overquoating

struct TChannelQuotaManager : public NYql::NDq::IMemoryQuotaManager {

    // the limit is external memory of the query quota manager, it returns it when it dies
    TChannelQuotaManager(TQueryQuotaManagerPtr query
        , ui64 limit, ui64 step = 1_MB)
    : Query(std::move(query))
    , Accounting(Query ? Query->MemoryAccounting : nullptr)
    , AvailableQuota(limit)
    , DataMemoryLimit(limit)
    , AllocationStep(step)
    {
        Y_ABORT_UNLESS(Query);
        Y_ABORT_UNLESS(IsPowerOf2(AllocationStep), "the allocation step must be a power of two"); // it is used as an alignment mask
        Accounting->AddChannelMemory(limit);
    }

    ~TChannelQuotaManager() {
        const ui64 limit = Accounting->GetChannelMemory();
        Accounting->FreeChannelMemory(limit);
        if (const ui64 memory = limit - DataMemoryLimit) {
            Query->FreeQuota(memory);
        }
    }

    bool AllocateQuota(ui64 memorySize, bool isOptional) override {
        i64 quota = AvailableQuota.fetch_sub(memorySize);

        if (static_cast<i64>(memorySize) > quota) {
            ui64 memoryRequired = memorySize - quota;
            memoryRequired += AllocationStep - 1;
            memoryRequired &= ~(AllocationStep - 1);

            // the resource manager refuses an optional request at the spilling threshold
            if (Query->AllocateQuota(memoryRequired, isOptional)) {
                Accounting->AddChannelMemory(memoryRequired);
                AvailableQuota.fetch_add(memoryRequired);
            } else {
                // a little over-quoting is tolerated for mandatory requests only: the caller of an optional
                // request can do without the memory, it must not get what the resource manager refused
                if (isOptional || memoryRequired >= AllocationStep * 10) {
                    AvailableQuota.fetch_add(memorySize);
                    return false;
                }
            }
        }

        AllocatedQuota.fetch_add(memorySize);
        return true;
    }

    // Node level memory availability of the tx (see IQueryQuotaManager::GetMemoryAvailability) plus the locally
    // prepaid quota. Channels do not spill on a negative value, but propagate it as back pressure,
    // see TInputDescriptor::MemoryPressure.
    i64 GetMemoryAvailability() const override {
        return NYql::NDq::CombineMemoryAvailability(AvailableQuota.load(), Query->GetMemoryAvailability());
    }

    void FreeQuota(ui64 memorySize) override {
        const ui64 prevQuota = AllocatedQuota.fetch_sub(memorySize);
        Y_DEBUG_ABORT_UNLESS(prevQuota >= memorySize);
        i64 available = AvailableQuota.fetch_add(memorySize) + static_cast<i64>(memorySize);
        const i64 threshold = static_cast<i64>(AllocationStep * 10 + DataMemoryLimit);
        while (available > threshold) {
            if (AvailableQuota.compare_exchange_weak(available, available - static_cast<i64>(AllocationStep))) {
                if (Accounting->TryFreeChannelMemory(AllocationStep, DataMemoryLimit)) {
                    Query->FreeQuota(AllocationStep);
                    available -= static_cast<i64>(AllocationStep);
                } else {
                    AvailableQuota.fetch_add(AllocationStep);
                    break;
                }
            }
        }
    }

    ui64 GetCurrentQuota() const override {
        return AllocatedQuota.load();
    }

    ui64 GetMaxMemorySize() const override {
        return AllocatedQuota.load();
    };

    TString MemoryConsumptionDetails() const override {
        return TString();
    }

    const TQueryQuotaManagerPtr Query;
    const std::shared_ptr<TQueryMemoryAccounting> Accounting;
    std::atomic<ui64> AllocatedQuota = 0;
    std::atomic<i64> AvailableQuota;
    const ui64 DataMemoryLimit;
    const ui64 AllocationStep;
};

} // namespace

NYql::NDq::IMemoryQuotaManager::TPtr CreateChannelQuotaManager(TQueryQuotaManagerPtr queryQuotaManager,
    ui64 initialMemoryLimit, ui64 allocationStep) {
    return std::make_shared<TChannelQuotaManager>(std::move(queryQuotaManager), initialMemoryLimit, allocationStep);
}

class TArrowQuotaManager final : public NYql::NDq::IMemoryQuotaManager {
public:
    TArrowQuotaManager(TQueryQuotaManagerPtr query, ui64 step)
        : Query(std::move(query))
        , AllocationStep(step)
    {
        Y_ABORT_UNLESS(IsPowerOf2(step) && step <= std::numeric_limits<i64>::max() / CacheSteps);
    }

    ~TArrowQuotaManager() override {
        // Buffers only hold weak references and may outlive the query.
        if (const ui64 reserved = AvailableQuota.load() + AllocatedQuota.load()) {
            Release(reserved);
        }
    }

    bool AllocateQuota(ui64 memorySize, bool isOptional) override {
        ui64 available = AvailableQuota.load();
        for (;;) {
            if (available < memorySize) {
                if (!RefillAndAllocate(memorySize, isOptional)) {
                    return false;
                }
                break;
            }
            if (AvailableQuota.compare_exchange_weak(available, available - memorySize)) {
                break;
            }
        }
        const ui64 allocated = AllocatedQuota.fetch_add(memorySize) + memorySize;
        ui64 peak = PeakQuota.load();
        while (peak < allocated && !PeakQuota.compare_exchange_weak(peak, allocated)) {
        }
        return true;
    }

    void FreeQuota(ui64 memorySize) override {
        const ui64 previous = AllocatedQuota.fetch_sub(memorySize);
        Y_DEBUG_ABORT_UNLESS(previous >= memorySize);
        ReturnQuota(memorySize);
    }

    ui64 GetCurrentQuota() const override {
        return AllocatedQuota.load();
    }

    ui64 GetMaxMemorySize() const override {
        return PeakQuota.load();
    }

    i64 GetMemoryAvailability() const override {
        return NYql::NDq::CombineMemoryAvailability(AvailableQuota.load(), Query->GetMemoryAvailability());
    }

    TString MemoryConsumptionDetails() const override {
        return Query->MemoryConsumptionDetails();
    }

private:
    // Serialize refills so a burst of small allocations only requests one new step. Claim the
    // prepaid bytes first, leaving concurrent frees and allocations free to use the cache.
    bool RefillAndAllocate(ui64 bytes, bool isOptional) {
        std::lock_guard guard(RefillMutex);
        ui64 available = AvailableQuota.exchange(0);
        if (available < bytes) {
            const ui64 missing = bytes - available;
            if (missing > std::numeric_limits<i64>::max() - (AllocationStep - 1)) {
                ReturnQuota(available);
                return false;
            }
            const ui64 required = AlignUp(missing, AllocationStep);
            if (!Query->AllocateQuota(required, isOptional)) {
                ReturnQuota(available);
                return false;
            }
            Query->MemoryAccounting->AddArrowMemory(required);
            available += required;
        }
        ReturnQuota(available - bytes);
        return true;
    }

    void ReturnQuota(ui64 bytes) {
        ui64 available = AvailableQuota.fetch_add(bytes) + bytes;
        while (available > CacheSteps * AllocationStep) {
            const ui64 excess = AlignUp(available - CacheSteps * AllocationStep, AllocationStep);
            if (AvailableQuota.compare_exchange_weak(available, available - excess)) {
                Release(excess);
                break;
            }
        }
    }

    void Release(ui64 bytes) {
        Query->MemoryAccounting->FreeArrowMemory(bytes);
        Query->FreeQuota(bytes);
    }

    static constexpr ui64 CacheSteps = 10;
    const TQueryQuotaManagerPtr Query;
    const ui64 AllocationStep;
    std::mutex RefillMutex;
    std::atomic<ui64> AvailableQuota = 0;
    std::atomic<ui64> AllocatedQuota = 0;
    std::atomic<ui64> PeakQuota = 0;
};

NYql::NDq::IMemoryQuotaManager::TPtr CreateArrowQuotaManager(TQueryQuotaManagerPtr queryQuotaManager, ui64 allocationStep) {
    return std::make_shared<TArrowQuotaManager>(std::move(queryQuotaManager), allocationStep);
}

template <class TTasksCollection>
TString TasksIdsStr(const TTasksCollection& tasks) {
    TVector<ui64> ids;
    for (auto& task: tasks) {
        ids.push_back(task.GetId());
    }
    return TStringBuilder() << "[" << JoinSeq(", ", ids) << "]";
}

class TKqpQueryManager : public NActors::TActor<TKqpQueryManager> {
public:
    TKqpQueryManager(TIntrusivePtr<TKqpCounters>& counters, std::shared_ptr<TNodeState>& state,
        std::shared_ptr<NRm::IKqpResourceManager>& resourceManager, std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory>& caFactory,
        bool enableSmallComputeMemoryAllocations, bool enableChannelMemoryTracking)
        : TActor(&TThis::StateFunc)
        , Counters_(counters)
        , State_(state)
        , ResourceManager_(resourceManager)
        , CaFactory_(caFactory)
        , EnableSmallComputeMemoryAllocations(enableSmallComputeMemoryAllocations)
        , EnableChannelMemoryTracking(enableChannelMemoryTracking)
    {
    }

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            hFunc(NActors::TEvents::TEvPoison, HandlePoison);
            hFunc(NActors::TEvents::TEvWakeup, HandleWakeup);
            hFunc(NActors::TEvents::TEvUndelivered, HandleUndelivered);
            hFunc(TEvKqpNode::TEvStartKqpTasksRequest, HandleStart);
        }
    }

    void HandlePoison(NActors::TEvents::TEvPoison::TPtr&) {
        if (StatsMode >= NYql::NDqProto::DQ_STATS_MODE_FULL) {
            SendStats(/* finished */ true);
        }
        PassAway();
    }

    void HandleWakeup(NActors::TEvents::TEvWakeup::TPtr&) {
        SendStats();
        Schedule(StatsReportPeriod, new TEvents::TEvWakeup());
    }

    void HandleUndelivered(NActors::TEvents::TEvUndelivered::TPtr& ev) {
        switch (ev->Get()->SourceType) {
            case NYql::NDq::TDqComputeEvents::EvNodeState:
                PassAway();
                break;
        }
    }

    void HandleStart(TEvKqpNode::TEvStartKqpTasksRequest::TPtr ev) {
        NWilson::TSpan createTasksSpan(TWilsonKqp::KqpNodeCreateTasks, NWilson::TTraceId(ev->TraceId), "Start tasks", NWilson::EFlags::AUTO_END);
        createTasksSpan.Attribute("ydb.actor.type", TString("TKqpQueryManager"));
        NHPTimer::STime workHandlerStart = ev->SendTime;
        Counters_->NodeServiceStartEventDelivery->Collect(NHPTimer::GetTimePassed(&workHandlerStart) * SecToUsec);

        const auto executerId = ev->Sender;
        auto& msg = ev->Get()->Record;

        if (ExecuterId) {
            YQL_ENSURE(ExecuterId == executerId);
        } else {
            ExecuterId = executerId;
        }
        YQL_ENSURE(msg.GetStartAllOrFail()); // TODO: support partial start
        YQL_ENSURE(!msg.GetTasks().empty(), "TEvStartKqpTasksRequest with empty task list");

        ui64 txId = msg.GetTxId();
        TMaybe<ui64> lockTxId = msg.HasLockTxId() ? TMaybe<ui64>(msg.GetLockTxId()) : Nothing();
        ui32 lockNodeId = msg.GetLockNodeId();
        TMaybe<NKikimrDataEvents::ELockMode> lockMode = msg.HasLockMode() ? TMaybe<NKikimrDataEvents::ELockMode>(msg.GetLockMode()) : Nothing();

        YDB_LOG_DEBUG_COMP(NKikimrServices::KQP_NODE, "HandleStartKqpTasksRequest",
            {"marker", "KQPNS"},
            {"nodeId", SelfId().NodeId()},
            {"txId", txId},
            {"requester", executerId},
            {"tasksCount", msg.GetTasks().size()},
            {"taskIds", TasksIdsStr(msg.GetTasks())},
            {"traceId", ev->TraceId.GetHexTraceIdLowerCase()});

        const auto& poolId = msg.GetPoolId().empty() ? NResourcePool::DEFAULT_POOL_ID : msg.GetPoolId();
        const auto& databaseId = msg.GetDatabaseId();

        // TODO: not expected - such a query is not in the scheduler, so the memory limit of its pool isn't applied
        if (databaseId.empty() && poolId != NResourcePool::DEFAULT_POOL_ID && NScheduler::IsMemoryScheduled()) {
            YDB_LOG_ERROR_COMP(NKikimrServices::KQP_NODE, "Query of a resource pool without the database id",
                {"marker", "KQPNS"},
                {"nodeId", SelfId().NodeId()},
                {"txId", txId},
                {"requester", executerId},
                {"poolId", poolId});
            Y_DEBUG_ABORT("TxId: %" PRIu64 ", query of the resource pool %s without the database id", txId, poolId.c_str());
        }

        const ui64 lightLimit = CaFactory_ ? CaFactory_->MkqlLightProgramMemoryLimit.load() : 0;
        const ui64 heavyLimit = CaFactory_ ? CaFactory_->MkqlHeavyProgramMemoryLimit.load() : 0;
        const ui32 tasksCount = msg.GetTasks().size();

        // The initial memory (M) of a task is the limit it's started with, the elastic one (E) - what it's expected to grow by
        struct TTaskMemory {
            ui64 Initial = 0;
            ui64 Elastic = 0;
        };
        auto taskMemoryOf = [this, lightLimit, heavyLimit](const NYql::NDqProto::TProgram& program) {
            const ui64 initialLimit = !EnableSmallComputeMemoryAllocations && IsHeavyProgram(program) ? heavyLimit : lightLimit;
            return TTaskMemory{
                .Initial = initialLimit,
                .Elastic = EstimateTaskElasticMemory(program, initialLimit, lightLimit, heavyLimit),
            };
        };

        ui64 externalMemory = 0;
        ui64 elasticMemory = 0;
        for (const auto& dqTask : msg.GetTasks()) {
            const auto taskMemory = taskMemoryOf(ev->Get()->GetTaskProgram(dqTask));
            externalMemory += taskMemory.Initial;
            elasticMemory += taskMemory.Elastic;
        }
        const ui64 initialChannelMemory = (!QueryQuotaManager && EnableChannelMemoryTracking) ? tasksCount * lightLimit : 0;

        NScheduler::NHdrf::NDynamic::TQueryPtr query;
        NScheduler::TSchedulableMemoryPtr initialMemory;
        if (!databaseId.empty() && (poolId != NResourcePool::DEFAULT_POOL_ID || CaFactory_->AccountDefaultPoolInScheduler.load())) {
            const auto schedulerServiceId = MakeKqpSchedulerServiceId(SelfId().NodeId());

            auto addQueryEvent = MakeHolder<NScheduler::TEvAddQuery>();
            addQueryEvent->DatabaseId = databaseId;
            addQueryEvent->PoolId = poolId;
            addQueryEvent->QueryId = txId;
            addQueryEvent->InitialMemoryDemand = externalMemory + elasticMemory + initialChannelMemory;
            Send(schedulerServiceId, addQueryEvent.Release(), 0, txId);

            auto response = co_await ActorWaitForEvent<NScheduler::TEvQueryResponse>(txId);
            query = std::move(response->Get()->Query);
            initialMemory = std::move(response->Get()->InitialMemory);
        }

        auto& runtimeSettings = msg.GetRuntimeSettings();

        const auto now = TAppData::TimeProvider->Now();
        TInstant deadline;
        if (runtimeSettings.GetTimeoutMs() > 0) {
            // compute actor should not arm timer since in case of timeout it will receive TEvAbortExecution from Executer
            deadline = now + TDuration::MilliSeconds(runtimeSettings.GetTimeoutMs()) + /* gap */ TDuration::Seconds(5);
        }

        std::vector<ui64> tasks;
        tasks.reserve(msg.GetTasks().size());
        for (const auto& dqTask : msg.GetTasks()) {
            tasks.push_back(dqTask.GetId());
        }

        ui64 taskCount = 0;
        if (!State_->UpdateRequest(executerId, txId, query, now, deadline, tasks, taskCount)) {
            if (query) {
                auto removeQuery = MakeHolder<NScheduler::TEvRemoveQuery>();
                removeQuery->QueryId = txId;
                Send(MakeKqpSchedulerServiceId(SelfId().NodeId()), removeQuery.Release());
            }
            co_return ReplyError(msg, NKikimrKqp::TEvStartKqpTasksResponse::INTERNAL_ERROR,
                ev->Cookie, "Request was cancelled");
        }

        YDB_LOG_DEBUG_COMP(NKikimrServices::KQP_NODE, ((tasks.size() == taskCount) ? "Created new request" : "Added tasks to existing request"),
            {"marker", "KQPNS"},
            {"nodeId", SelfId().NodeId()},
            {"txId", txId},
            {"tasksCount", tasks.size()},
            {"executer", executerId},
            {"traceId", ev->TraceId.GetHexTraceIdLowerCase()});

        auto reply = MakeHolder<TEvKqpNode::TEvStartKqpTasksResponse>();
        reply->Record.SetTxId(txId);

        NComputeActor::TComputeStagesWithScan computesByStage;

        const TString& serializedGUCSettings = ev->Get()->Record.HasSerializedGUCSettings() ?
            ev->Get()->Record.GetSerializedGUCSettings() : "";

        // start compute actors
        TMaybe<NYql::NDqProto::TRlPath> rlPath = Nothing();
        if (runtimeSettings.HasRlPath()) {
            rlPath.ConstructInPlace(runtimeSettings.GetRlPath());
        }

        ui64 channelMemory = 0;

        if (!QueryQuotaManager) {
            // - for the very 1st start request we reserve the same amount of memory for channels as well
            // - for following start requests (unlikely) we allocate no extra memory for channels
            if (EnableChannelMemoryTracking) {
                channelMemory = tasksCount * lightLimit;
                externalMemory += channelMemory;
            }
            if (NScheduler::IsMemoryScheduled()) {
                // the pool limits the memory in the scheduler, not in the resource manager
                QueryQuotaManager = CreateQueryQuotaManager(MakeIntrusive<NRm::TTxState>(ResourceManager_, txId, TInstant::Now(),
                    poolId, /* memoryPoolPercent */ 100.0, msg.GetDatabase(), CaFactory_->GetVerboseMemoryLimitException()),
                    NScheduler::CreateSchedulableMemory(query, databaseId),
                    CaFactory_->EnableTaskAwareMemoryAvailability.load());
            } else {
                QueryQuotaManager = CreateQueryQuotaManager(MakeIntrusive<NRm::TTxState>(ResourceManager_, txId, TInstant::Now(),
                    poolId, msg.GetMemoryPoolPercent(),
                    msg.GetDatabase(), CaFactory_->GetVerboseMemoryLimitException()), CaFactory_->EnableTaskAwareMemoryAvailability.load());
            }
        }

        // the tasks and the channels start with their part of it; a task returns its part when its compute actor
        // terminates, the rest is returned when the query quota manager dies
        auto rmResult = QueryQuotaManager->AllocateTasks(tasksCount, externalMemory, elasticMemory, initialMemory.get());
        // AllocateTasks has transferred actual demand on success; release any remaining startup reservation either way.
        initialMemory.reset();

        if (!rmResult) {
            ReplyError(msg, rmResult.GetStatus(), ev->Cookie, rmResult.GetFailReason());

            State_->MarkRequestAsCancelled(executerId);

            if (auto tasksToAbort = State_->GetTasksByExecuterId(executerId); !tasksToAbort.empty()) {
                YDB_LOG_ERROR_COMP(NKikimrServices::KQP_NODE, "Node service unable to allocate tasks",
                    {"marker", "KQPNS"},
                    {"tasksCount", tasksCount},
                    {"reason", rmResult.GetFailReason()},
                    {"nodeId", SelfId().NodeId()},
                    {"txId", txId});
                for (const auto& [taskId, computeActorId]: tasksToAbort) {
                    auto abortEv = std::make_unique<TEvKqp::TEvAbortExecution>(NYql::NDqProto::StatusIds::UNSPECIFIED, rmResult.GetFailReason());
                    Send(computeActorId, abortEv.release());
                }
            }

            // the tasks of this request never start, drop them: the request ends once the aborted tasks of the earlier
            // requests terminate (at once without them), then TNodeState::OnTaskFinished poisons this actor, the owner
            // of the query quota manager that returns what the earlier requests took
            for (const auto taskId : tasks) {
                State_->OnTaskFinished(txId, executerId, taskId, /* success */ false);
            }

            co_return;
        }

        if (EnableChannelMemoryTracking && !ChannelQuotaManager) {
            ChannelQuotaManager = CreateChannelQuotaManager(QueryQuotaManager, channelMemory);
        }
        if (!ArrowQuotaManager) {
            ArrowQuotaManager = CreateArrowQuotaManager(QueryQuotaManager);
        }

        auto reportStatsSettings = ReportStatsSettingsFromProto(runtimeSettings);

        for (auto& dqTask: *msg.MutableTasks()) {

            const auto taskId = dqTask.GetId();

            auto task = ev->Get()->GetTaskSettings(dqTask);
            const auto taskMemory = taskMemoryOf(task.GetProgram());
            const auto initialMemoryLimit = taskMemory.Initial;

            NComputeActor::IKqpNodeComputeActorFactory::TCreateArgs createArgs{
                .ExecuterId = executerId,
                .TxId = txId,
                .LockTxId = lockTxId,
                .LockNodeId = lockNodeId,
                .LockMode = lockMode,
                .Task = std::move(task),
                .TxInfo = QueryQuotaManager->GetTx(),
                .TaskQuotaManager = CreateTaskQuotaManager(QueryQuotaManager, taskId, initialMemoryLimit),
                .ChannelQuotaManager = ChannelQuotaManager,
                .ArrowQuotaManager = ArrowQuotaManager,
                .ReportStatsSettings = reportStatsSettings,
                .TraceId = NWilson::TTraceId(ev->TraceId),
                .SerializedGUCSettings = serializedGUCSettings,
                .NumberOfTasks = tasksCount,
                .OutputChunkMaxSize = msg.GetOutputChunkMaxSize(),
                .WithSpilling = runtimeSettings.GetUseSpilling(),
                .StatsMode = runtimeSettings.GetStatsMode(),
                .WithProgressStats = runtimeSettings.GetWithProgressStats(),
                .Deadline = TInstant(),
                .ShareMailbox = false,
                .RlPath = rlPath,
                .ComputesByStages = &computesByStage,
                .State = State_, // pass state to later inform when task is finished
                .QueryQuotaManager = QueryQuotaManager,
                .InitialMemoryLimit = initialMemoryLimit,
                .ElasticMemory = taskMemory.Elastic,
                .Database = msg.GetDatabase(),
                .Query = query,
                .UseBatchPool = msg.GetUseBatchPool(),
                // TODO: block tracking mode is not set!
            };
            if (msg.HasUserToken() && msg.GetUserToken()) {
                createArgs.UserToken.Reset(MakeIntrusive<NACLib::TUserToken>(msg.GetUserToken()));
            }

            TActorId actorId;
            try {
                actorId = CaFactory_->CreateKqpComputeActor(std::move(createArgs));
            } catch (...) {
                const TString message = TStringBuilder() << "Failed to create compute actor for task " << taskId
                    << ": " << CurrentExceptionMessage();
                YDB_LOG_ERROR_COMP(NKikimrServices::KQP_NODE, "Compute actor creation failed",
                    {"nodeId", SelfId().NodeId()},
                    {"txId", txId},
                    {"taskId", taskId},
                    {"message", message});
                const size_t startedTasks = reply->Record.StartedTasksSize();
                for (size_t i = startedTasks; i < tasks.size(); ++i) {
                    AddNotStartedTask(reply->Record, tasks[i],
                        NKikimrKqp::TEvStartKqpTasksResponse::INTERNAL_ERROR, ev->Cookie, message);
                }
                Send(executerId, reply.Release());
                State_->MarkRequestAsCancelled(executerId);
                for (const auto& [startedTaskId, computeActorId] : State_->GetTasksByExecuterId(executerId)) {
                    Send(computeActorId, new TEvKqp::TEvAbortExecution(NYql::NDqProto::StatusIds::INTERNAL_ERROR, message));
                }

                // Started actors finish their own tasks. Drop this and the remaining tasks so the query manager
                // can terminate and return their reserved resources when the last started actor finishes.
                for (size_t i = startedTasks; i < tasks.size(); ++i) {
                    State_->OnTaskFinished(txId, executerId, tasks[i], /* success */ false);
                }
                co_return;
            }
            auto* startedTask = reply->Record.AddStartedTasks();
            startedTask->SetTaskId(taskId);
            ActorIdToProto(actorId, startedTask->MutableActorId());
            if (State_->OnTaskStarted(executerId, taskId, actorId)) {
                YDB_LOG_DEBUG_COMP(NKikimrServices::KQP_NODE, "Executing task",
                    {"marker", "KQPNS"},
                    {"nodeId", SelfId().NodeId()},
                    {"txId", txId},
                    {"taskId", taskId},
                    {"computeActorId", actorId},
                    {"traceId", ev->TraceId.GetHexTraceIdLowerCase()});
            } else {
                YDB_LOG_DEBUG_COMP(NKikimrServices::KQP_NODE, "Task finished in an instant",
                    {"marker", "KQPNS"},
                    {"nodeId", SelfId().NodeId()},
                    {"txId", txId},
                    {"taskId", taskId},
                    {"computeActorId", actorId},
                    {"traceId", ev->TraceId.GetHexTraceIdLowerCase()});
            }
        }

        TCPULimits cpuLimits;
        if (msg.GetPoolMaxCpuShare() > 0) {
            // Share <= 0 means disabled limit
            cpuLimits.DeserializeFromProto(msg).Validate();
        }

        std::optional<NScheduler::NHdrf::TFullPoolId> schedulerPool;
        if (query) {
            schedulerPool = query->GetFullPoolId();
        }
        for (auto& [stageId, stageInfo] : computesByStage) {
            for (auto&& m : stageInfo.MutableMetaInfo()) {
                Register(CreateKqpScanFetcher(executerId, stageId, msg.GetSnapshot(), std::move(m.MutableActorIds()),
                    m.GetMeta(), {.StatsMode = runtimeSettings.GetStatsMode(), .ReportStatsSettings = reportStatsSettings},
                    msg.GetDatabase(), schedulerPool, txId, lockTxId, lockNodeId, lockMode,
                    CaFactory_->GetShardsScanningPolicy(), Counters_, NWilson::TTraceId(m.TraceId), cpuLimits,
                    msg.GetUseBatchPool()));
            }
        }

        if (StatsMode == NYql::NDqProto::DQ_STATS_MODE_NONE) {
            StatsMode = runtimeSettings.GetStatsMode();
            if (EnableChannelMemoryTracking && StatsMode == NYql::NDqProto::DQ_STATS_MODE_PROFILE) {
                auto channelCounters = Counters_->GetChannelCounters();
                InputBufferInflightBytes = channelCounters->GetCounter("InputBuffer/InflightBytes", false);
                OutputBufferInflightBytes = channelCounters->GetCounter("OutputBuffer/InflightBytes", false);
                OutputBufferWaiterBytes = channelCounters->GetCounter("OutputBuffer/WaiterBytes", false);
                LocalBufferInflightBytes = channelCounters->GetCounter("LocalBuffer/InflightBytes", false);
            }
            if (StatsMode >= NYql::NDqProto::DQ_STATS_MODE_FULL) {
                StatsReportPeriod = reportStatsSettings.MinInterval ? reportStatsSettings.MinInterval : reportStatsSettings.MaxInterval;
                if (StatsReportPeriod) {
                    Schedule(StatsReportPeriod, new TEvents::TEvWakeup());
                }
            }
        }
        if (StatsMode >= NYql::NDqProto::DQ_STATS_MODE_FULL) {
            SendStats();
        }

        Send(executerId, reply.Release(), IEventHandle::FlagTrackDelivery, txId);
    }

    void SendStats(bool finished = false) {
        auto ev = MakeHolder<NYql::NDq::TEvDqCompute::TEvNodeState>();
        ev->Record.SetNodeId(SelfId().NodeId());

        // Send a present, zero-valued snapshot when this node finishes so its last reservation is retired.
        auto* memory = ev->Record.MutableQueryMemory();
        if (!finished) {
            QueryQuotaManager->FillMemoryStats(*memory);
            if (EnableChannelMemoryTracking && StatsMode == NYql::NDqProto::DQ_STATS_MODE_PROFILE) {
                FillProfileStats(ev->Record);
            }
        }
        Send(ExecuterId, ev.Release());
    }

    void FillProfileStats(NYql::NDqProto::TEvNodeState& stats) const {
        if (auto p = tcmalloc::MallocExtension::GetNumericProperty("generic.physical_memory_used"); p) {
            stats.SetMemPhysicalUsage(*p);
        }
        if (auto p = tcmalloc::MallocExtension::GetNumericProperty("generic.current_allocated_bytes"); p) {
            stats.SetMemSysAllocated(*p);
        }
        if (auto p = tcmalloc::MallocExtension::GetNumericProperty("generic.realized_fragmentation"); p) {
            stats.SetMemSysFragmented(*p);
        }

        stats.SetMemArrowDefault(arrow::default_memory_pool()->bytes_allocated());
        stats.SetMemMkqlAllocated(GetTotalMmapedBytes<>());
        stats.SetMemMkqlFreeList(GetTotalFreeListBytes<>());

        if (InputBufferInflightBytes) {
            stats.SetInputInflightBytes(InputBufferInflightBytes->Val());
        }
        if (OutputBufferInflightBytes && OutputBufferWaiterBytes) {
            stats.SetOutputInflightBytes(OutputBufferInflightBytes->Val() + OutputBufferWaiterBytes->Val());
        }
        if (LocalBufferInflightBytes) {
            stats.SetLocalInflightBytes(LocalBufferInflightBytes->Val());
        }
        stats.SetMemQueryAllocated(QueryQuotaManager->GetCurrentQuota());
    }

    static void AddNotStartedTask(NKikimrKqp::TEvStartKqpTasksResponse& reply, ui64 taskId,
        NKikimrKqp::TEvStartKqpTasksResponse::ENotStartedTaskReason reason, ui64 requestId, const TString& message)
    {
        auto* task = reply.AddNotStartedTasks();
        task->SetTaskId(taskId);
        task->SetReason(reason);
        task->SetMessage(message);
        task->SetRequestId(requestId);
    }

    void ReplyError(const NKikimrKqp::TEvStartKqpTasksRequest& request,
        NKikimrKqp::TEvStartKqpTasksResponse::ENotStartedTaskReason reason, ui64 requestId, const TString& message = "")
    {
        auto ev = MakeHolder<TEvKqpNode::TEvStartKqpTasksResponse>();
        ev->Record.SetTxId(request.GetTxId());
        for (const auto& task : request.GetTasks()) {
            AddNotStartedTask(ev->Record, task.GetId(), reason, requestId, message);
        }
        Send(ExecuterId, ev.Release());
    }
private:
    TIntrusivePtr<TKqpCounters> Counters_;
    std::shared_ptr<TNodeState> State_;
    TQueryQuotaManagerPtr QueryQuotaManager;
    std::shared_ptr<NRm::IKqpResourceManager> ResourceManager_;
    std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory> CaFactory_;
    TActorId ExecuterId;
    NYql::NDqProto::EDqStatsMode StatsMode = NYql::NDqProto::DQ_STATS_MODE_NONE;
    TDuration StatsReportPeriod;
    ::NMonitoring::TDynamicCounters::TCounterPtr InputBufferInflightBytes;
    ::NMonitoring::TDynamicCounters::TCounterPtr OutputBufferInflightBytes;
    ::NMonitoring::TDynamicCounters::TCounterPtr OutputBufferWaiterBytes;
    ::NMonitoring::TDynamicCounters::TCounterPtr LocalBufferInflightBytes;
    NYql::NDq::IMemoryQuotaManager::TPtr ChannelQuotaManager;
    NYql::NDq::IMemoryQuotaManager::TPtr ArrowQuotaManager;
    const bool EnableSmallComputeMemoryAllocations;
    const bool EnableChannelMemoryTracking;
};

NActors::IActor* CreateKqpQueryManager(TIntrusivePtr<TKqpCounters>& counters, std::shared_ptr<TNodeState>& state,
    std::shared_ptr<NRm::IKqpResourceManager>& resourceManager, std::shared_ptr<NComputeActor::IKqpNodeComputeActorFactory>& caFactory,
    bool enableSmallComputeMemoryAllocations, bool enableChannelMemoryTracking) {
    return new TKqpQueryManager(counters, state, resourceManager, caFactory, enableSmallComputeMemoryAllocations, enableChannelMemoryTracking);
}

} // namespace NKikimr::NKqp
