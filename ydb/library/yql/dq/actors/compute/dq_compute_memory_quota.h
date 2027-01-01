
#pragma once

#include <util/system/mem_info.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>
#include <ydb/library/yql/dq/comp_nodes/operator_memory_quota/dq_operator_memory_quota.h>
#include <yql/essentials/minikql/mkql_alloc.h>
#include <yql/essentials/minikql/aligned_page_pool.h>

#include <ydb/library/actors/core/log.h>

#include <util/generic/size_literals.h>
#include <util/system/types.h>

#include <algorithm>
#include <limits>

namespace NYql::NDq {
// ActorSystem is null in standalone unit tests
#define CAMQ_LOG_T(s) \
    do { if (ActorSystem) { YDB_LOG_TRACE_CTX_COMP(*ActorSystem, NKikimrServices::KQP_COMPUTE, "", \
                                {"txId", TxId}, \
                                {"task", TaskId}, \
                                {"s", TStringBuilder() << s}); } } while (0)
#define CAMQ_LOG_D(s) \
    do { if (ActorSystem) { YDB_LOG_DEBUG_CTX_COMP(*ActorSystem, NKikimrServices::KQP_COMPUTE, "", \
                                {"txId", TxId}, \
                                {"task", TaskId}, \
                                {"s", TStringBuilder() << s}); } } while (0)
#define CAMQ_LOG_I(s) \
    do { if (ActorSystem) { YDB_LOG_INFO_CTX_COMP(*ActorSystem, NKikimrServices::KQP_COMPUTE, "", \
                                {"txId", TxId}, \
                                {"task", TaskId}, \
                                {"s", TStringBuilder() << s}); } } while (0)
#define CAMQ_LOG_W(s) \
    do { if (ActorSystem) { YDB_LOG_WARN_CTX_COMP(*ActorSystem, NKikimrServices::KQP_COMPUTE, "", \
                                {"txId", TxId}, \
                                {"task", TaskId}, \
                                {"s", TStringBuilder() << s}); } } while (0)

    class THardMemoryLimitException : public NKikimr::TMemoryLimitExceededException {
    };

    // Bridge between the MKQL allocator of a task and IMemoryQuotaManager (RFC dq_memory_quota_20, section 2).
    // The owner binds both the task's operator quota and the query's Arrow quota during graph execution.
    class TDqMemoryQuota final : public IDqOperatorMemoryQuota {
    public:
        class TExecutionScope {
        public:
            explicit TExecutionScope(TDqMemoryQuota* quota)
                : OperatorScope(quota ? quota->GetOperatorQuota() : nullptr)
                , ArrowScope(quota ? quota->MemoryLimits.ArrowQuotaManager : nullptr, quota)
            {}

        private:
            TDqOperatorMemoryQuotaScope OperatorScope;
            TDqArrowMemoryQuotaScope ArrowScope;
        };

        TDqMemoryQuota(::NMonitoring::TDynamicCounters::TCounterPtr& mkqlMemoryQuota, ui64 initialMkqlMemoryLimit, const NYql::NDq::TComputeMemoryLimits& memoryLimits, NYql::NDq::TTxId txId, ui64 taskId, bool profileStats, NActors::TActorSystem* actorSystem)
            : MkqlMemoryQuota(mkqlMemoryQuota)
            , InitialMkqlMemoryLimit(initialMkqlMemoryLimit)
            , MkqlMemoryLimit(0)
            , MemoryLimits(memoryLimits)
            , TxId(txId)
            , TaskId(taskId)
            , ProfileStats(profileStats ? MakeHolder<TProfileStats>() : nullptr)
            , ActorSystem(actorSystem) {

            auto memoryLimit = initialMkqlMemoryLimit;
            if (!MemoryLimits.MemoryQuotaManager->AllocateQuota(memoryLimit, /* isOptional = */ false)) {
                // fall back to the guaranteed part of the quota manager, this allocation should never fail
                memoryLimit = std::min(InitialMkqlMemoryLimit, MemoryLimits.MemoryQuotaManager->GetMaxMemorySize());
                if (!MemoryLimits.MemoryQuotaManager->AllocateQuota(memoryLimit, /* isOptional = */ false)) {
                    CAMQ_LOG_W("[Mem] initial memory allocation of " << memoryLimit << " failed, starting with 0");
                    return;
                }
            }
            MkqlMemoryLimit = memoryLimit;
            if (MkqlMemoryQuota) {
                MkqlMemoryQuota->Add(memoryLimit);
            }
        }

        // The bound allocator holds a callback into this object and the executing thread may hold quota
        // bindings. Detach from both before dying. Every owner keeps the allocator alive longer than the quota
        // (a shared_ptr declared before it, see the compute actor and the task runner actor), so the allocator
        // is still there to be detached from.
        ~TDqMemoryQuota() {
            UnbindExecutionQuotas();
            if (Alloc) {
                Alloc->Ref().SetIncreaseMemoryLimitCallback({});
            }
        }

        // The owner can terminate inside an execution. Clear its bindings before tearing down the graph.
        void UnbindExecutionQuotas() {
            UnbindDqOperatorMemoryQuota(this);
            UnbindDqArrowMemoryQuota(this);
        }

        ui64 GetMkqlMemoryLimit() const {
            return MkqlMemoryLimit;
        }

        // The allocator this quota manages: every other call works on it. Bound once by the owner, right after
        // the allocator is created and before anything runs under it; the quota is inert until then.
        void BindScopedAlloc(NKikimr::NMiniKQL::TScopedAlloc* alloc) {
            Y_ABORT_UNLESS(alloc);
            Y_ABORT_UNLESS(!Alloc || Alloc == alloc, "the memory quota is already bound to another allocator");
            Alloc = alloc;
        }

        void TrySetIncreaseMemoryLimitCallback() {
            Y_ABORT_UNLESS(Alloc, "bind the allocator first");
            Alloc->Ref().SetIncreaseMemoryLimitCallback([this](ui64 limit, ui64 required) {
                DoRequestExtraMemory(required - limit, /* isOptional = */ false);
            });
        }

        // This callback is created for testing purposes and will be enabled only with spilling.
        // Most likely this callback will be removed after KIKIMR-21481.
        void TrySetIncreaseMemoryLimitCallbackWithRSSControl() {
            Y_ABORT_UNLESS(Alloc, "bind the allocator first");
            const ui64 limitRSS = std::numeric_limits<ui64>::max();
            const ui64 criticalRSSValue = limitRSS / 100 * 80;

            Alloc->Ref().SetIncreaseMemoryLimitCallback([this](ui64 limit, ui64 required) {
                DoRequestExtraMemory(required - limit, /* isOptional = */ false);

                ui64 currentRSS = NMemInfo::GetMemInfo().RSS;
                if (currentRSS > criticalRSSValue) {
                    Alloc->SetMaximumLimitValueReached(true);
                }
            });
        }

        // IDqOperatorMemoryQuota, also the owner's entry points. They work on the bound allocator and only from
        // the thread that has it bound (the owner under its allocator guard, an operator inside a bound scope);
        // silent no-ops otherwise, operators then fall back to the allocator heuristics.
        //
        // RequestExtraMemory: raise the MKQL memory limit by `bytes` (rounded up to MB / MinMemAllocSize), true on
        // success. Mandatory (isOptional == false): the per-task hard limit throws THardMemoryLimitException; a
        // refusal of the quota manager is logged and the limit stays, the allocator then throws
        // TMemoryLimitExceededException itself. Optional: never throws, false when refused by the hard limit or
        // by the quota manager.
        bool RequestExtraMemory(ui64 bytes, bool isOptional) override {
            if (!IsBoundAllocator()) {
                return false;
            }
            return DoRequestExtraMemory(bytes, isOptional);
        }

        void UpdateMemInfo(void* op, ui64 extraMemory, ui32 efficiency) override {
            if (IsBoundAllocator()) {
                MemoryLimits.MemoryQuotaManager->UpdateMemInfo(op, extraMemory, efficiency);
            }
        }

        i64 GetMemoryAvailability() const override {
            return MemoryLimits.MemoryQuotaManager->GetMemoryAvailability();
        }

        // Explicit give-back: release free pages and return the unused part of the limit to the quota manager.
        // GetUsed() excludes free pages, so MkqlMemoryLimit - used is what can be returned after ReleaseFreePages().
        // Two triggers: enough cached free pages, or a grown limit with enough unused part - blocks larger than a
        // page are malloc-backed (sized allocators) and their release never produces free pages. Neither fires while
        // the limit is still the initial one and the page cache is small: the shrink never goes below the initial
        // limit, so releasing the pages would only make the next execution take them from the global pool again.
        void TryShrinkMemory() override {
            if (IsBoundAllocator()) {
                DoTryShrinkMemory();
            }
        }

        // What the owner binds for the operators, nullptr when the operator memory quota is disabled
        // or the allocator is not bound yet
        IDqOperatorMemoryQuota* GetOperatorQuota() {
            return (MemoryLimits.EnableOperatorMemoryQuota && Alloc) ? this : nullptr;
        }

    private:
        bool DoRequestExtraMemory(ui64 memory, bool isOptional) {
            auto* alloc = Alloc;
            memory = std::max(AlignMemorySizeToMbBoundary(memory), MemoryLimits.MinMemAllocSize);

            bool granted = false;
            if (MemoryLimits.MkqlProgramHardMemoryLimit && MkqlMemoryLimit + memory > MemoryLimits.MkqlProgramHardMemoryLimit) {
                if (!isOptional) {
                    throw THardMemoryLimitException();
                }
                CAMQ_LOG_D("[Mem] optional memory " << memory << " refused by hard limit " << MemoryLimits.MkqlProgramHardMemoryLimit);
            } else if (MemoryLimits.MemoryQuotaManager->AllocateQuota(memory, isOptional)) {
                MkqlMemoryLimit += memory;
                if (MkqlMemoryQuota) {
                    MkqlMemoryQuota->Add(memory);
                }
                CAMQ_LOG_D("[Mem] " << (isOptional ? "optional " : "") << "memory " << memory << " granted, new limit: " << MkqlMemoryLimit);
                alloc->SetLimit(MkqlMemoryLimit);
                granted = true;
            } else if (isOptional) {
                CAMQ_LOG_D("[Mem] optional memory " << memory << " NOT granted");
            } else {
                CAMQ_LOG_W("[Mem] memory " << memory << " NOT granted");
            }

            // negative availability is the memory pressure signal of the quota manager (former IsReasonableToUseSpilling)
            alloc->SetMaximumLimitValueReached(MemoryLimits.MemoryQuotaManager->GetMemoryAvailability() < 0);

            if (Y_UNLIKELY(ProfileStats)) {
                // every request counts, mandatory or optional, granted or not
                ProfileStats->MkqlExtraMemoryBytes += memory;
                ProfileStats->MkqlExtraMemoryRequests++;
            }
            return granted;
        }

        void DoTryShrinkMemory() {
            auto* alloc = Alloc;
            const ui64 used = alloc->GetUsed();
            const bool cachedPages = alloc->GetAllocated() - used > MemoryLimits.MinMemFreeSize;
            const bool grownLimit = MkqlMemoryLimit > InitialMkqlMemoryLimit && MkqlMemoryLimit > used
                && MkqlMemoryLimit - used > MemoryLimits.MinMemFreeSize;
            if (cachedPages || grownLimit) {
                alloc->ReleaseFreePages();
                auto newLimit = std::max(alloc->GetAllocated(), InitialMkqlMemoryLimit);
                if (MkqlMemoryLimit > newLimit) {
                    auto freedSize = MkqlMemoryLimit - newLimit;
                    MkqlMemoryLimit = newLimit;
                    alloc->SetLimit(newLimit);
                    MemoryLimits.MemoryQuotaManager->FreeQuota(freedSize);
                    if (MkqlMemoryQuota) {
                        MkqlMemoryQuota->Sub(freedSize);
                    }
                    CAMQ_LOG_D("[Mem] memory shrinked, new limit: " << MkqlMemoryLimit);
                }
            }

            if (Y_UNLIKELY(ProfileStats)) {
                auto& previousMaxUsedMemory = ProfileStats->MkqlMaxUsedMemory;
                auto currentUsedMemory = alloc->GetPeakAllocated();
                if (currentUsedMemory > previousMaxUsedMemory) {
                    previousMaxUsedMemory = currentUsedMemory;
                    CAMQ_LOG_T("Peak memory usage: " << currentUsedMemory);
                }
            }
        }

    public:
        struct TProfileStats
        {
            ui64 MkqlMaxUsedMemory = 0;
            ui64 MkqlExtraMemoryBytes = 0;
            ui32 MkqlExtraMemoryRequests = 0;
        };

        const TProfileStats* GetProfileStats() const {
            return ProfileStats.Get();
        }

        void ResetProfileStats() {
            ProfileStats.Destroy();
        }

        void TryReleaseQuota() {
            if (MkqlMemoryLimit) {
                MemoryLimits.MemoryQuotaManager->FreeQuota(MkqlMemoryLimit);
                if (MkqlMemoryQuota) {
                    MkqlMemoryQuota->Sub(MkqlMemoryLimit);
                }
                MkqlMemoryLimit = 0;
            }
        }

        ui64 GetHardMemoryLimit() const {
            return MemoryLimits.MkqlProgramHardMemoryLimit;
        }

    private:
        bool IsBoundAllocator() const {
            return Alloc && NKikimr::NMiniKQL::TlsAllocState == &Alloc->Ref();
        }

        ui64 AlignMemorySizeToMbBoundary(ui64 memory) {
            // allocate memory in 1_MB (2^20B) chunks, so requested value is rounded up to MB boundary
            constexpr ui64 alignMask = 1_MB - 1;
            return (memory + alignMask) & ~alignMask;
        }

    private:
        ::NMonitoring::TDynamicCounters::TCounterPtr MkqlMemoryQuota;
        const ui64 InitialMkqlMemoryLimit;
        ui64 MkqlMemoryLimit;
        const TComputeMemoryLimits MemoryLimits;
        const TTxId TxId;
        const ui64 TaskId;
        THolder<TProfileStats> ProfileStats;
        NActors::TActorSystem* ActorSystem;
        NKikimr::NMiniKQL::TScopedAlloc* Alloc = nullptr; // set by BindScopedAlloc
    };
} // namespace NYql::NDq
