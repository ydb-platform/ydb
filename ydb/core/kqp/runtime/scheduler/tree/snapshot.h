#pragma once

#include "static.h"

#include <library/cpp/time_provider/monotonic.h>

namespace NKikimr::NKqp::NScheduler::NHdrf::NSnapshot {

    using TQueriesToResume = std::vector<std::pair<NDynamic::TQueryPtr, ui64>>;

    struct TTreeElement : public virtual TTreeElementBase<ETreeType::SNAPSHOT>, public TStaticAttributes {
        const std::weak_ptr<NDynamic::TTreeElement> Origin;

        ui64 CpuFairShare = 0;

        std::atomic<ui64> CpuMaxDemand = 0;

        ui64 CpuActualDemand = 0;
        ui64 PreciseCpuActualDemand = 0; // in micro-cores

        ui64 CpuBurstUsage = 0;
        ui64 CpuBurstThrottle = 0;

        ui64 AllMemoryFairShare = 0;
        ui64 ElasticMemoryFairShare = 0;
        ui64 AllMemoryStartShare = 0; // fallback weighted share for cold-starting a query when AllMemoryFairShare is 0
        ui64 ElasticMemoryStartShare = 0;
        ui64 AllMemoryDemand = 0;
        ui64 ElasticMemoryDemand = 0;
        ui64 AllMemoryUsage = 0;
        ui64 MandatoryMemoryUsage = 0;
        ui64 ElasticMemoryUsage = 0;
        bool HasActiveMemoryConsumer = false;

        explicit TTreeElement(const std::shared_ptr<NDynamic::TTreeElement>& origin, const TStaticAttributes& attrs = {});

        ui64 GetChildrenCpuGuarantee() const;

        virtual void AccountSnapshotDuration(TDuration period);
        virtual void UpdateCpuBottomUp(ui64 totalCpuLimit, TDuration period);
        void UpdateCpuTopDown();
        // Returns unclamped memory demand of the subtree (including default pools).
        virtual ui64 UpdateMemoryBottomUp(double reservePercent);
        void UpdateMemoryTopDown(double reservePercent);
        void PublishQuerySnapshots(TQueriesToResume& queriesToResume);

    protected:
        virtual void PrepareMemoryFairShare(double) {}
        virtual void PublishMemoryFairShare();
        virtual void DistributeMemoryFairShare(double reservePercent);

    private:
        void DistributeFairShare();
    };

    class TQuery : public TTreeElement, public NHdrf::TQuery<ETreeType::SNAPSHOT>, public std::enable_shared_from_this<TQuery> {
    public:
        explicit TQuery(const NDynamic::TQueryPtr& origin);

        void UpdateCpuBottomUp(ui64 totalCpuLimit, TDuration period) override;
        ui64 UpdateMemoryBottomUp(double reservePercent) override;
        NDynamic::TQueryPtr PublishSnapshot();

        bool IsDetached() const {
            return !Parent;
        }

        bool IsClosing() const;

        ui64 CpuUsage = 0;
        ui64 CpuThrottle = 0;

        // The actual demand before smoothing, in micro-cores - PreciseCpuActualDemand is the max of these two.
        ui64 RawCpuActualDemand = 0;     // measured over the latest period by UpdateCpuBottomUp(), read by the next snapshot
        ui64 PrevRawCpuActualDemand = 0; // copied from the previous snapshot by NDynamic::TQuery::TakeSnapshot()

    private:
        NDynamic::TQueryPtr GetOrigin() const;
        ui64 CalculateRawCpuActualDemand(TDuration period) const;
    };

    class TPool : public TTreeElement, public NHdrf::TPool<ETreeType::SNAPSHOT> {
    public:
        TPool(const NDynamic::TPoolPtr& origin, const std::optional<TPoolCounters>& counters, const NStatic::TPoolPtr& pool = {});

        const TStaticAttributes& GetConfiguredAttributes() const {
            static const TStaticAttributes defaults;
            return StaticPool ? static_cast<const TStaticAttributes&>(*StaticPool) : defaults;
        }

        const NStatic::TPoolPtr StaticPool;

        bool ResumeOne(NDynamic::TQuery* preferred = nullptr) const;
        void AccountSnapshotDuration(TDuration period) override;
        void UpdateCpuBottomUp(ui64 totalCpuLimit, TDuration period) override;
        ui64 UpdateMemoryBottomUp(double reservePercent) override;

    protected:
        void PrepareMemoryFairShare(double reservePercent) override;
        void DistributeMemoryFairShare(double reservePercent) override;
    };

    // The memory of the default pool is not limited by the pool itself. Always a child of its database.
    class TDefaultPool : public TPool {
    public:
        TDefaultPool(const NDynamic::TPoolPtr& origin, const std::optional<TPoolCounters>& counters, const NStatic::TPoolPtr& pool = {});

        ui64 UpdateMemoryBottomUp(double reservePercent) override;

    protected:
        void PrepareMemoryFairShare(double) override {}
        void PublishMemoryFairShare() override {}
        void DistributeMemoryFairShare(double reservePercent) override;
    };

    class TDatabase : public TPool {
    public:
        explicit TDatabase(const NDynamic::TPoolPtr& origin, const NStatic::TPoolPtr& pool = {});

    protected:
        void PrepareMemoryFairShare(double) override {}
    };

    class TRoot : public TPool {
    public:
        TRoot(const NDynamic::TPoolPtr& origin, const NStatic::TRootPtr& tree, TMonotonic timestamp = TMonotonic::Now());

        bool IsRoot() const final {
            return true;
        }

        void AddDatabase(const TDatabasePtr& database);
        void RemoveDatabase(const TDatabaseId& databaseId);
        TDatabasePtr GetDatabase(const TDatabaseId& databaseId) const;

        // Returns runtime queries whose CPU fair share became positive, with their new shares.
        TQueriesToResume Update(const TRootPtr& previous);

    protected:
        // NDynamic::TRoot::*MemoryFairShare holds the node total limits directly (updated by SetStaticTree),
        // whereas snapshot *MemoryFairShare has defaultPoolsUsage subtracted for named-pool distribution.
        void PublishMemoryFairShare() override {}

    public:
        const TMonotonic Timestamp;
        const NStatic::TRootPtr StaticTree;
        ui64 TotalCpuLimit = Infinity();
        ui64 TotalMemoryLimit = Infinity();
        ui64 TotalMemoryDemand = 0;
    };

} // namespace NKikimr::NKqp::NScheduler::NHdrf::NSnapshot
