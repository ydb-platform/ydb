#pragma once

#include "snapshot.h"

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/system/mutex.h>
#include <util/system/spinlock.h>

#include <array>

namespace NKikimr::NKqp::NScheduler::NHdrf::NDynamic {

    template <class TSnapshotPtr>
    class TSnapshotSwitch {
        public:
            // returns previous snapshot
            TSnapshotPtr SetSnapshot(const TSnapshotPtr& snapshot) {
                TGuard lock(mutex);
                ui8 oldSnapshotIdx = SnapshotIdx;
                ui8 newSnapshotIdx = 1 - SnapshotIdx;
                Snapshots.at(newSnapshotIdx) = snapshot;
                SnapshotIdx = newSnapshotIdx;
                return Snapshots.at(oldSnapshotIdx);
            }

            TSnapshotPtr GetSnapshot() const {
                TGuard lock(mutex);
                return Snapshots.at(SnapshotIdx);
            }

        private:
            TAdaptiveLock mutex;
            std::array<TSnapshotPtr, 2> Snapshots; // protected by mutex
            std::atomic<ui8> SnapshotIdx = 0;      // protected by mutex
    };

    struct TTreeElement : public virtual NHdrf::TTreeElementBase<ETreeType::DYNAMIC> {
        std::atomic<ui64> CpuUsage = 0;
        std::atomic<ui64> CpuMaxDemand = 0;
        std::atomic<ui64> CpuThrottle = 0;

        double CpuRemains = 0;

        std::atomic<ui64> CpuBurstUsage = 0;
        std::atomic<ui64> CpuBurstUsageResume = 0;
        std::atomic<ui64> CpuBurstThrottle = 0;
        std::atomic<ui64> ReadBurstUsage = 0;

        std::atomic<ui64> AllMemoryUsage = 0;
        std::atomic<ui64> ElasticMemoryUsage = 0;
        std::atomic<ui64> AllMemoryDemand = 0;
        std::atomic<ui64> ElasticMemoryDemand = 0;
        std::atomic<ui64> AllMemoryFairShare = Infinity();
        std::atomic<ui64> ElasticMemoryFairShare = Infinity();

        // TODO: implement Read resource - for now it's only per datashard.

        explicit TTreeElement(const TId& id) : TTreeElementBase(id) {}

        ui64 GetMandatoryMemoryUsage() const {
            const ui64 all = AllMemoryUsage;
            const ui64 elastic = ElasticMemoryUsage;
            return all > elastic ? all - elastic : 0;
        }

        TPool* GetParent() const;

        virtual NSnapshot::TTreeElement* TakeSnapshot() = 0;
    };

    class TQuery : public TTreeElement, public NHdrf::TQuery<ETreeType::DYNAMIC>, public TSnapshotSwitch<NSnapshot::TQueryPtr>, public std::enable_shared_from_this<TQuery> {
    public:
        // TODO: pass delay params directly to actors from table_service_config
        TQuery(const TQueryId& id, const TDelayParams* delayParams, bool initializeCpuDemand, bool readOnly = false);

        NSnapshot::TQuery* TakeSnapshot() override;

        bool GetAllowMinFairShare() const;

        // Gives the new query the fair-share of its pool right away - not to wait for its first snapshot.
        // The initial snapshot is not attached to the snapshot tree, so it has no parent.
        void CreateSnapshot(const NSnapshot::TPool& pool);

        TFullPoolId GetFullPoolId() const;

        TSchedulableTaskList::iterator AddTask(const TSchedulableTaskPtr& task);
        ui32 ResumeTasks(ui32 count);
        void ResumeAfterCpuRelease();

        bool IsClosing() const {
            return Closing;
        }

        void MarkClosing() {
            Closing = true;
        }

    public:
        std::atomic<ui64> CurrentTasksTime = 0; // sum of average execution time for all active tasks
        std::atomic<ui64> WaitingTasksTime = 0; // sum of average execution time for all throttled tasks

        const TDelayParams* const DelayParams; // owned by scheduler

    private:
        ui64 GetCpuLimit() const;
        ui64 TakeCpuMaxDemand();

        bool InitializeCpuDemand; // consumed by the first full or detached snapshot
        const bool ReadOnly;
        std::atomic<bool> Closing = false;

        // used to calculate adjusted satisfaction and actual demand between snapshots
        ui64 PrevCpuBurstUsage = 0;
        ui64 PrevCpuBurstThrottle = 0;

        TMutex TasksMutex;
        TSchedulableTaskList SchedulableTasks; // protected by TasksMutex
    };

    class TPool : public TTreeElement, public NHdrf::TPool<ETreeType::DYNAMIC>, public std::enable_shared_from_this<TPool> {
    public:
        TPool(const TPoolId& id, const NMonitoring::TDynamicCounterPtr& counters);

        NSnapshot::TPool* TakeSnapshot() override;

        // Resolves the stable runtime path in one version of the static tree.
        // The returned reference owns that version, including the node's ancestors.
        NStatic::TPoolPtr GetStaticPool() const;
        TStaticAttributes GetConfiguredAttributes() const;

        std::atomic<size_t> NextWakeChild = 0; // starting offset, shared across snapshots

        void CollectDelay(ui64 microseconds) const {
            if (Counters) {
                Counters->Delay->Collect(microseconds);
            }
        }

    protected:
        virtual NSnapshot::TPool* CreateSnapshot(const NStatic::TPoolPtr& pool);

    };

    // The memory of the default pool is accounted, but not limited by the pool itself
    class TDefaultPool : public TPool {
    public:
        TDefaultPool(const TPoolId& id, const NMonitoring::TDynamicCounterPtr& counters);

    protected:
        NSnapshot::TPool* CreateSnapshot(const NStatic::TPoolPtr& pool) override;
    };

    class TDatabase : public TPool {
    public:
        explicit TDatabase(const TDatabaseId& id);

        NSnapshot::TDatabase* TakeSnapshot() override;
    };

    class TRoot : public TPool, public TSnapshotSwitch<NSnapshot::TRootPtr> {
    public:
        explicit TRoot(const NMonitoring::TDynamicCounterPtr& counters, TTimeProviderPtr timeProvider = {});

        void AddDatabase(const TDatabasePtr& database);
        void RemoveDatabase(const TDatabaseId& databaseId);
        TDatabasePtr GetDatabase(const TDatabaseId& databaseId) const;

        NSnapshot::TRoot* TakeSnapshot() override;

        NStatic::TRootPtr GetStaticTree() const {
            return std::atomic_load(&StaticTree);
        }

        void SetStaticTree(NStatic::TRootPtr tree) {
            const ui64 allMemoryLimit = Min<ui64>(tree->TotalMemoryLimit, tree->GetMemoryLimit());
            AllMemoryFairShare = allMemoryLimit;
            ElasticMemoryFairShare = CalculateElasticMemoryShare(allMemoryLimit, tree->MandatoryMemoryReservePercent);
            std::atomic_store(&StaticTree, std::move(tree));
        }

    private:
        const TTimeProviderPtr TimeProvider;
        NStatic::TRootPtr StaticTree = std::make_shared<const NStatic::TRoot>();
        struct {
            NMonitoring::TDynamicCounters::TCounterPtr TotalCpuLimit;
            NMonitoring::TDynamicCounters::TCounterPtr TotalMemoryLimit;
        } Counters;
    };

} // namespace NKikimr::NKqp::NScheduler::NHdrf::NDynamic
