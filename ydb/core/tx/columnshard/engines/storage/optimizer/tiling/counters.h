#pragma once
#include <ydb/core/tx/columnshard/counters/engine_logs.h>
#include <ydb/core/tx/columnshard/counters/histogram_borders.h>
#include <ydb/core/tx/columnshard/counters/portions.h>

#include <ydb/library/actors/core/log.h>

#include <util/generic/hash.h>
#include <util/system/spinlock.h>

#include <array>
#include <atomic>
#include <set>

namespace NKikimr::NOlap::NStorageOptimizer::NTiling {

static constexpr ui32 TILING_LAYERS_COUNT = 10;
static constexpr ui32 TILING_PRIORITY_LEVEL_COUNT = 11;
static constexpr ui32 TILING_DELAY_BUCKET_COUNT = 20;

class TPortionCategoryCounterAgents: public NColumnShard::TPortionCategoryCounterAgents {
private:
    using TBase = NColumnShard::TPortionCategoryCounterAgents;

public:
    using TLevelNodeCounts = std::array<std::atomic<i64>, TILING_PRIORITY_LEVEL_COUNT>;

    const std::shared_ptr<TLevelNodeCounts> LevelNodeCounts = std::make_shared<TLevelNodeCounts>();
    // Only the tiling++ root category reports it
    const std::shared_ptr<NColumnShard::TLazyValue> MaxOverload;
    const NColumnShard::TIncrementalHistogram OverloadHistogram;
    const NColumnShard::TIncrementalHistogram WidthHistogram;
    const NColumnShard::TIncrementalHistogram HeightHistogram;

    TPortionCategoryCounterAgents(TCommonCountersOwner& base, const TString& categoryName)
        : TBase(base, categoryName)
        , MaxOverload(TBase::GetLazyValue("Overload/Max"))
        , OverloadHistogram(base.GetModuleId(), "ByLevel/Overload", categoryName, NColumnShard::THistorgamBorders::PortionWidthBorders)
        , WidthHistogram(base.GetModuleId(), "ByLevel/Width", categoryName, NColumnShard::THistorgamBorders::PortionWidthBorders)
        , HeightHistogram(base.GetModuleId(), "ByLevel/Height", categoryName, NColumnShard::THistorgamBorders::PortionWidthBorders)
    {
    }
};

class TPortionCategoryCounters: public NColumnShard::TPortionCategoryCounters {
private:
    using TBase = NColumnShard::TPortionCategoryCounters;
    using TLevelNodeCounts = TPortionCategoryCounterAgents::TLevelNodeCounts;
    std::shared_ptr<TLevelNodeCounts> LevelNodeCounts;
    std::shared_ptr<NColumnShard::TLazyValue> MaxOverload;
    std::shared_ptr<NColumnShard::TIncrementalHistogram::TGuard> OverloadHistogram;
    std::shared_ptr<NColumnShard::TIncrementalHistogram::TGuard> WidthHistogram;
    std::shared_ptr<NColumnShard::TIncrementalHistogram::TGuard> HeightHistogram;
    std::optional<ui64> LastOverload;
    std::optional<ui64> LastHeight;

    static ui32 LevelBucket(const ui64 overload) {
        return std::min<ui64>(overload, TILING_PRIORITY_LEVEL_COUNT - 1);
    }

public:
    TPortionCategoryCounters(TPortionCategoryCounterAgents& agents)
        : TBase(agents)
        , LevelNodeCounts(agents.LevelNodeCounts)
        , MaxOverload(agents.MaxOverload)
        , OverloadHistogram(agents.OverloadHistogram.BuildGuard())
        , WidthHistogram(agents.WidthHistogram.BuildGuard())
        , HeightHistogram(agents.HeightHistogram.BuildGuard())
    {
    }

    ~TPortionCategoryCounters() {
        if (LastOverload) {
            (*LevelNodeCounts)[LevelBucket(*LastOverload)].fetch_sub(1);
        }
    }

    void SetOverload(const ui64 overload) {
        // Add before subtracting: a reader on another shard must never see the critical bucket empty while this
        // level stays overloaded.
        OverloadHistogram->Add(overload, 1);
        (*LevelNodeCounts)[LevelBucket(overload)].fetch_add(1);
        if (LastOverload) {
            OverloadHistogram->Sub(*LastOverload, 1);
            (*LevelNodeCounts)[LevelBucket(*LastOverload)].fetch_sub(1);
        }
        LastOverload = overload;
    }

    void SetHeight(const ui64 height) {
        if (LastHeight) {
            HeightHistogram->Sub(*LastHeight, 1);
        }
        HeightHistogram->Add(height, 1);
        LastHeight = height;
    }

    i64 GetMaxOverloadLevel() const {
        for (i64 level = TILING_PRIORITY_LEVEL_COUNT - 1; level >= 0; --level) {
            if ((*LevelNodeCounts)[level].load() > 0) {
                MaxOverload->Set(level);
                return level;
            }
        }
        MaxOverload->Set(0);
        return 0;
    }

    void AddWidth(const ui64 width) {
        WidthHistogram->Add(width, 1);
    }

    void RemoveWidth(const ui64 width) {
        WidthHistogram->Sub(width, 1);
    }
};

class TLevelAgents {
public:
    const std::shared_ptr<TPortionCategoryCounterAgents> Portions;

    TLevelAgents(const TString& name, NColumnShard::TCommonCountersOwner& baseOwner)
        : Portions(std::make_shared<TPortionCategoryCounterAgents>(baseOwner, name))
    {
    }
};

/// The node-wide view of the compacted snapshot S of the tiling-s planners: the oldest and the newest S over the node's
/// tables, the clock, and the delays, in seconds. Every planner reports its own S into a registry under a mutex shared
/// by every shard of the node; the adapter throttles the reports that change nothing.
class TCompactedSnapshotCounters {
private:
    /// A planner's last report. A settled planner, nothing outside its line, reports the clock minus the settle time, so
    /// between reports its delay is kept rather than its snapshot; a planner with portions outside keeps its snapshot,
    /// so its delay grows with the clock.
    struct TReport {
        /// The snapshot, or for a settled planner the delay.
        ui64 Seconds = 0;
        bool Settled = false;
    };

    /// Short sections: one planner's report replaced in the hash and the ordered sets, then a few counter stores.
    TAdaptiveLock Mutex;
    THashMap<ui64, TReport> Reports;
    /// The reports in order, so that publishing costs a lookup of the extremes, not a pass over the node's planners.
    std::multiset<ui64> Snapshots;
    std::multiset<ui64> SettledDelays;
    const NMonitoring::TDynamicCounters::TCounterPtr OldestSnapshotSeconds;
    const NMonitoring::TDynamicCounters::TCounterPtr NewestSnapshotSeconds;
    const NMonitoring::TDynamicCounters::TCounterPtr CurrentSnapshotSeconds;
    const NMonitoring::TDynamicCounters::TCounterPtr MaxDelaySeconds;
    const NMonitoring::TDynamicCounters::TCounterPtr MinDelaySeconds;
    const NMonitoring::TDynamicCounters::TCounterPtr Planners;

    void Forget(const ui64 plannerId) {
        const auto it = Reports.find(plannerId);
        if (it == Reports.end()) {
            return;
        }
        auto& ordered = it->second.Settled ? SettledDelays : Snapshots;
        ordered.erase(ordered.find(it->second.Seconds));
        Reports.erase(it);
    }

    /// The oldest and the newest S over the planners and their delays: the band every shard's lag lies in.
    void Publish(const ui64 nowSeconds) {
        ui64 oldest = nowSeconds;
        ui64 newest = Reports.empty() ? nowSeconds : 0;
        if (!Snapshots.empty()) {
            oldest = std::min(oldest, *Snapshots.begin());
            newest = std::max(newest, std::min(nowSeconds, *Snapshots.rbegin()));
        }
        if (!SettledDelays.empty()) {
            oldest = std::min(oldest, nowSeconds - std::min(nowSeconds, *SettledDelays.rbegin()));
            newest = std::max(newest, nowSeconds - std::min(nowSeconds, *SettledDelays.begin()));
        }
        OldestSnapshotSeconds->Set(oldest);
        NewestSnapshotSeconds->Set(newest);
        CurrentSnapshotSeconds->Set(nowSeconds);
        MaxDelaySeconds->Set(nowSeconds - oldest);
        MinDelaySeconds->Set(nowSeconds - newest);
        Planners->Set(Reports.size());
    }

public:
    TCompactedSnapshotCounters(const NColumnShard::TCommonCountersOwner& owner)
        : OldestSnapshotSeconds(owner.GetValue("Snapshot/Compacted/OldestSeconds"))
        , NewestSnapshotSeconds(owner.GetValue("Snapshot/Compacted/NewestSeconds"))
        , CurrentSnapshotSeconds(owner.GetValue("Snapshot/CurrentSeconds"))
        , MaxDelaySeconds(owner.GetValue("Snapshot/Compacted/MaxDelaySeconds"))
        , MinDelaySeconds(owner.GetValue("Snapshot/Compacted/MinDelaySeconds"))
        , Planners(owner.GetValue("Snapshot/Compacted/Planners"))
    {
    }

    void Set(const ui64 plannerId, const ui64 snapshotSeconds, const ui64 nowSeconds, const bool settled = false) {
        TGuard<TAdaptiveLock> guard(Mutex);
        Forget(plannerId);
        const ui64 seconds = settled ? nowSeconds - std::min(nowSeconds, snapshotSeconds) : snapshotSeconds;
        const TReport report{ .Seconds = seconds, .Settled = settled };
        (settled ? SettledDelays : Snapshots).insert(report.Seconds);
        Reports.emplace(plannerId, report);
        Publish(nowSeconds);
    }

    void Remove(const ui64 plannerId, const ui64 nowSeconds) {
        TGuard<TAdaptiveLock> guard(Mutex);
        Forget(plannerId);
        Publish(nowSeconds);
    }

    ui64 GetOldestSeconds() const {
        return OldestSnapshotSeconds->Val();
    }

    ui64 GetCurrentSeconds() const {
        return CurrentSnapshotSeconds->Val();
    }

    ui64 GetMaxDelaySeconds() const {
        return MaxDelaySeconds->Val();
    }

    ui64 GetMinDelaySeconds() const {
        return MinDelaySeconds->Val();
    }
};

/// The node-wide view of how far the compacted snapshots of the tiling-s planners lag, in buckets that double: bucket 0
/// is a lag below the planner's delay trigger, bucket n a lag in [trigger * 2^(n-1), trigger * 2^n), the last one
/// open-ended. A planner whose advance goes by these buckets yields to the planners in higher ones. Counted like the
/// overload levels: atomics shared by the shards of the node, nothing under a lock.
class TDelayBucketAgents {
private:
    static std::set<i64> BucketBorders() {
        std::set<i64> result;
        for (ui32 bucket = 0; bucket < TILING_DELAY_BUCKET_COUNT; ++bucket) {
            result.insert(bucket);
        }
        return result;
    }

public:
    using TNodeCounts = std::array<std::atomic<i64>, TILING_DELAY_BUCKET_COUNT>;

    const std::shared_ptr<TNodeCounts> NodeCounts = std::make_shared<TNodeCounts>();
    const NMonitoring::TDynamicCounters::TCounterPtr MaxBucket;
    /// The planners of the node per bucket, for the graphs: the sensor "(n-1,n]" is bucket n, "(-Inf,0]" is bucket 0.
    const NColumnShard::TIncrementalHistogram Histogram;

    explicit TDelayBucketAgents(const NColumnShard::TCommonCountersOwner& owner)
        : MaxBucket(owner.GetValue("Snapshot/Compacted/MaxDelayBucket"))
        , Histogram(owner.GetModuleId(), "Snapshot/Compacted/DelayBucket", "", BucketBorders())
    {
    }
};

/// One planner's report of its delay bucket.
class TDelayBucketCounters {
private:
    const std::shared_ptr<TDelayBucketAgents::TNodeCounts> NodeCounts;
    const NMonitoring::TDynamicCounters::TCounterPtr MaxBucket;
    /// Takes the planner out of its bucket's sensor when the planner goes.
    const std::shared_ptr<NColumnShard::TIncrementalHistogram::TGuard> Histogram;
    std::optional<ui32> Last;

public:
    explicit TDelayBucketCounters(const TDelayBucketAgents& agents)
        : NodeCounts(agents.NodeCounts)
        , MaxBucket(agents.MaxBucket)
        , Histogram(agents.Histogram.BuildGuard())
    {
    }

    ~TDelayBucketCounters() {
        if (Last) {
            (*NodeCounts)[*Last].fetch_sub(1);
        }
    }

    void Set(const ui32 bucket) {
        const ui32 clamped = std::min<ui32>(bucket, TILING_DELAY_BUCKET_COUNT - 1);
        if (Last == clamped) {
            return;
        }
        // Add before subtracting, as with the overload levels: a reader must not see the planner in no bucket.
        (*NodeCounts)[clamped].fetch_add(1);
        Histogram->Add(clamped, 1);
        if (Last) {
            (*NodeCounts)[*Last].fetch_sub(1);
            Histogram->Sub(*Last, 1);
        }
        Last = clamped;
    }

    /// The highest bucket any planner of the node reports.
    ui32 GetMax() const {
        for (ui32 bucket = TILING_DELAY_BUCKET_COUNT - 1; bucket > 0; --bucket) {
            if ((*NodeCounts)[bucket].load() > 0) {
                MaxBucket->Set(bucket);
                return bucket;
            }
        }
        MaxBucket->Set(0);
        return 0;
    }
};

/// Why the composition of a tiling-s task stopped, per task kind: the portion cap, the byte cap, a run-out of portions,
/// or, for the advance, a line portion another task holds.
class TTaskStopCounters {
public:
    const NMonitoring::TDynamicCounters::TCounterPtr Exhausted;
    const NMonitoring::TDynamicCounters::TCounterPtr PortionsLimit;
    const NMonitoring::TDynamicCounters::TCounterPtr BytesLimit;
    const NMonitoring::TDynamicCounters::TCounterPtr Held;

    explicit TTaskStopCounters(const NColumnShard::TCommonCountersOwner& owner)
        : Exhausted(owner.GetDeriviative("Tasks/Stop/Exhausted/Count"))
        , PortionsLimit(owner.GetDeriviative("Tasks/Stop/PortionsLimit/Count"))
        , BytesLimit(owner.GetDeriviative("Tasks/Stop/BytesLimit/Count"))
        , Held(owner.GetDeriviative("Tasks/Stop/Held/Count"))
    {
    }
};

class TGlobalCounters: public NColumnShard::TCommonCountersOwner {
private:
    using TBase = NColumnShard::TCommonCountersOwner;
    std::vector<std::shared_ptr<TLevelAgents>> Levels;
    std::vector<std::shared_ptr<TLevelAgents>> Accumulators;
    std::shared_ptr<TLevelAgents> LastLevel;
    std::shared_ptr<TLevelAgents> Tiling;
    const NMonitoring::TDynamicCounters::TCounterPtr TasksSkippedByPriorityGap;
    const NMonitoring::THistogramPtr GeneratedTasksPriorityLevel;
    /// What the budget costs the tiling-s advance: the bytes an advance would have taken had the budget not cut its
    /// window, the shortfall summed over cut windows, the number of cut windows, and the windows whose dry sweep stopped
    /// at its cap, so that their ideal is a lower bound.
    const NMonitoring::THistogramPtr AdvanceIdealTaskBytes;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceMemoryShortageBytes;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceBudgetCuts;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceIdealCapped;
    /// Outcome of a committed metadata move: the portion landed in the line, or its place was taken while the move ran
    /// and the arrival rule put it back outside the line.
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceMoveLanded;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceMoveReturned;
    /// Stop causes per task kind, under the subgroup kind=accumulator|level|snapshot.
    const std::shared_ptr<TTaskStopCounters> AccumulatorStops;
    const std::shared_ptr<TTaskStopCounters> LevelStops;
    const std::shared_ptr<TTaskStopCounters> SnapshotStops;
    /// Time spent inside the tiling-s adapter per engine call, in microseconds.
    const NMonitoring::THistogramPtr PlannerModifyPortionsUs;
    const NMonitoring::THistogramPtr PlannerUsefulMetricUs;
    const NMonitoring::THistogramPtr PlannerNextTaskUs;
    const NMonitoring::THistogramPtr PlannerOverloadedUs;
    const std::shared_ptr<TCompactedSnapshotCounters> CompactedSnapshot;
    const std::shared_ptr<TDelayBucketAgents> DelayBuckets;

public:
    TGlobalCounters()
        : TBase("TilingCompactionOptimizer")
        , TasksSkippedByPriorityGap(TBase::GetDeriviative("Tasks/SkippedByPriorityGap/Count"))
        , GeneratedTasksPriorityLevel(TBase::GetHistogram("Tasks/GeneratedByPriorityLevel", NMonitoring::LinearHistogram(12, 0, 1)))
        , AdvanceIdealTaskBytes(TBase::GetHistogram("Advance/IdealTaskBytes", NColumnShard::THistorgamBorders::TaskBytesHistogram()))
        , AdvanceMemoryShortageBytes(TBase::GetDeriviative("Advance/MemoryShortage/Bytes"))
        , AdvanceBudgetCuts(TBase::GetDeriviative("Advance/BudgetCut/Count"))
        , AdvanceIdealCapped(TBase::GetDeriviative("Advance/IdealCapped/Count"))
        , AdvanceMoveLanded(TBase::GetDeriviative("Advance/Move/Landed/Count"))
        , AdvanceMoveReturned(TBase::GetDeriviative("Advance/Move/Returned/Count"))
        , AccumulatorStops(std::make_shared<TTaskStopCounters>(TBase::CreateSubGroup("kind", "accumulator")))
        , LevelStops(std::make_shared<TTaskStopCounters>(TBase::CreateSubGroup("kind", "level")))
        , SnapshotStops(std::make_shared<TTaskStopCounters>(TBase::CreateSubGroup("kind", "snapshot")))
        , PlannerModifyPortionsUs(TBase::GetHistogram("Planner/ModifyPortionsUs", NMonitoring::ExponentialHistogram(22, 2)))
        , PlannerUsefulMetricUs(TBase::GetHistogram("Planner/UsefulMetricUs", NMonitoring::ExponentialHistogram(22, 2)))
        , PlannerNextTaskUs(TBase::GetHistogram("Planner/NextTaskUs", NMonitoring::ExponentialHistogram(22, 2)))
        , PlannerOverloadedUs(TBase::GetHistogram("Planner/OverloadedUs", NMonitoring::ExponentialHistogram(22, 2)))
        , CompactedSnapshot(std::make_shared<TCompactedSnapshotCounters>(*this))
        , DelayBuckets(std::make_shared<TDelayBucketAgents>(*this))
    {
        for (ui32 i = 0; i < TILING_LAYERS_COUNT; ++i) {
            Levels.emplace_back(std::make_shared<TLevelAgents>("level=" + ::ToString(i), *this));
            Accumulators.emplace_back(std::make_shared<TLevelAgents>("acc=" + ::ToString(i), *this));
        }
        LastLevel = std::make_shared<TLevelAgents>("last", *this);
        Tiling = std::make_shared<TLevelAgents>("tiling", *this);
    }

    static std::shared_ptr<TPortionCategoryCounters> BuildClient(
        const std::vector<std::shared_ptr<TLevelAgents>>& agentList, const ui32 idx, const TString& debugName) {
        YDB_LOG_VERIFY(idx < agentList.size(),
            {"idx", idx},
            {"limit", agentList.size()},
            {"type", debugName});
        return std::make_shared<TPortionCategoryCounters>(*agentList[idx]->Portions);
    }

    static std::shared_ptr<TPortionCategoryCounters> BuildLevelClient(const ui32 levelId) {
        return BuildClient(Singleton<TGlobalCounters>()->Levels, levelId, "level");
    }

    static std::shared_ptr<TPortionCategoryCounters> BuildAccumulatorClient(const ui32 accId) {
        return BuildClient(Singleton<TGlobalCounters>()->Accumulators, accId, "accumulator");
    }

    static std::shared_ptr<TPortionCategoryCounters> BuildLastClient() {
        return std::make_shared<TPortionCategoryCounters>(*Singleton<TGlobalCounters>()->LastLevel->Portions);
    }

    static std::shared_ptr<TPortionCategoryCounters> BuildTilingClient() {
        return std::make_shared<TPortionCategoryCounters>(*Singleton<TGlobalCounters>()->Tiling->Portions);
    }

    static const NMonitoring::TDynamicCounters::TCounterPtr& GetTasksSkippedByPriorityGap() {
        return Singleton<TGlobalCounters>()->TasksSkippedByPriorityGap;
    }

    static const NMonitoring::THistogramPtr& GetGeneratedTasksPriorityLevel() {
        return Singleton<TGlobalCounters>()->GeneratedTasksPriorityLevel;
    }

    static const NMonitoring::THistogramPtr& GetAdvanceIdealTaskBytes() {
        return Singleton<TGlobalCounters>()->AdvanceIdealTaskBytes;
    }

    static const NMonitoring::TDynamicCounters::TCounterPtr& GetAdvanceMemoryShortageBytes() {
        return Singleton<TGlobalCounters>()->AdvanceMemoryShortageBytes;
    }

    static const NMonitoring::TDynamicCounters::TCounterPtr& GetAdvanceBudgetCuts() {
        return Singleton<TGlobalCounters>()->AdvanceBudgetCuts;
    }

    static const NMonitoring::TDynamicCounters::TCounterPtr& GetAdvanceIdealCapped() {
        return Singleton<TGlobalCounters>()->AdvanceIdealCapped;
    }

    static const NMonitoring::TDynamicCounters::TCounterPtr& GetAdvanceMoveLanded() {
        return Singleton<TGlobalCounters>()->AdvanceMoveLanded;
    }

    static const NMonitoring::TDynamicCounters::TCounterPtr& GetAdvanceMoveReturned() {
        return Singleton<TGlobalCounters>()->AdvanceMoveReturned;
    }

    static const std::shared_ptr<TTaskStopCounters>& GetAccumulatorStops() {
        return Singleton<TGlobalCounters>()->AccumulatorStops;
    }

    static const std::shared_ptr<TTaskStopCounters>& GetLevelStops() {
        return Singleton<TGlobalCounters>()->LevelStops;
    }

    static const std::shared_ptr<TTaskStopCounters>& GetSnapshotStops() {
        return Singleton<TGlobalCounters>()->SnapshotStops;
    }

    static const NMonitoring::THistogramPtr& GetPlannerModifyPortionsUs() {
        return Singleton<TGlobalCounters>()->PlannerModifyPortionsUs;
    }

    static const NMonitoring::THistogramPtr& GetPlannerUsefulMetricUs() {
        return Singleton<TGlobalCounters>()->PlannerUsefulMetricUs;
    }

    static const NMonitoring::THistogramPtr& GetPlannerNextTaskUs() {
        return Singleton<TGlobalCounters>()->PlannerNextTaskUs;
    }

    static const NMonitoring::THistogramPtr& GetPlannerOverloadedUs() {
        return Singleton<TGlobalCounters>()->PlannerOverloadedUs;
    }

    static const std::shared_ptr<TCompactedSnapshotCounters>& GetCompactedSnapshotCounters() {
        return Singleton<TGlobalCounters>()->CompactedSnapshot;
    }

    static std::shared_ptr<TDelayBucketCounters> BuildDelayBucketClient() {
        return std::make_shared<TDelayBucketCounters>(*Singleton<TGlobalCounters>()->DelayBuckets);
    }
};

class TLevelCounters {
public:
    const std::shared_ptr<TPortionCategoryCounters> Portions;

    explicit TLevelCounters(std::shared_ptr<TPortionCategoryCounters> portions)
        : Portions(std::move(portions))
    {
        YDB_LOG_VERIFY(Portions);
    }
};

class TCounters {
public:
    std::vector<TLevelCounters> Levels;
    std::vector<TLevelCounters> Accumulators;
    TLevelCounters LastLevel;
    TLevelCounters Tiling;
    const NMonitoring::TDynamicCounters::TCounterPtr TasksSkippedByPriorityGap;
    const NMonitoring::THistogramPtr GeneratedTasksPriorityLevel;
    const NMonitoring::THistogramPtr AdvanceIdealTaskBytes;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceMemoryShortageBytes;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceBudgetCuts;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceIdealCapped;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceMoveLanded;
    const NMonitoring::TDynamicCounters::TCounterPtr AdvanceMoveReturned;
    const std::shared_ptr<TTaskStopCounters> AccumulatorStops;
    const std::shared_ptr<TTaskStopCounters> LevelStops;
    const std::shared_ptr<TTaskStopCounters> SnapshotStops;
    const NMonitoring::THistogramPtr PlannerModifyPortionsUs;
    const NMonitoring::THistogramPtr PlannerUsefulMetricUs;
    const NMonitoring::THistogramPtr PlannerNextTaskUs;
    const NMonitoring::THistogramPtr PlannerOverloadedUs;
    const std::shared_ptr<TCompactedSnapshotCounters> CompactedSnapshot;
    /// This planner's delay bucket among the node's, for the tiling-s advance.
    const std::shared_ptr<TDelayBucketCounters> DelayBuckets;

    TCounters()
        : LastLevel(TGlobalCounters::BuildLastClient())
        , Tiling(TGlobalCounters::BuildTilingClient())
        , TasksSkippedByPriorityGap(TGlobalCounters::GetTasksSkippedByPriorityGap())
        , GeneratedTasksPriorityLevel(TGlobalCounters::GetGeneratedTasksPriorityLevel())
        , AdvanceIdealTaskBytes(TGlobalCounters::GetAdvanceIdealTaskBytes())
        , AdvanceMemoryShortageBytes(TGlobalCounters::GetAdvanceMemoryShortageBytes())
        , AdvanceBudgetCuts(TGlobalCounters::GetAdvanceBudgetCuts())
        , AdvanceIdealCapped(TGlobalCounters::GetAdvanceIdealCapped())
        , AdvanceMoveLanded(TGlobalCounters::GetAdvanceMoveLanded())
        , AdvanceMoveReturned(TGlobalCounters::GetAdvanceMoveReturned())
        , AccumulatorStops(TGlobalCounters::GetAccumulatorStops())
        , LevelStops(TGlobalCounters::GetLevelStops())
        , SnapshotStops(TGlobalCounters::GetSnapshotStops())
        , PlannerModifyPortionsUs(TGlobalCounters::GetPlannerModifyPortionsUs())
        , PlannerUsefulMetricUs(TGlobalCounters::GetPlannerUsefulMetricUs())
        , PlannerNextTaskUs(TGlobalCounters::GetPlannerNextTaskUs())
        , PlannerOverloadedUs(TGlobalCounters::GetPlannerOverloadedUs())
        , CompactedSnapshot(TGlobalCounters::GetCompactedSnapshotCounters())
        , DelayBuckets(TGlobalCounters::BuildDelayBucketClient())
    {
        for (ui32 i = 0; i < TILING_LAYERS_COUNT; ++i) {
            Levels.emplace_back(TGlobalCounters::BuildLevelClient(i));
            Accumulators.emplace_back(TGlobalCounters::BuildAccumulatorClient(i));
        }
    }

    const TLevelCounters& GetLevelCounters(const ui32 levelIdx) const {
        YDB_LOG_VERIFY(levelIdx < Levels.size(),
            {"idx", levelIdx},
            {"count", Levels.size()});
        return Levels[levelIdx];
    }

    const TLevelCounters& GetAccumulatorCounters(const ui32 accIdx) const {
        YDB_LOG_VERIFY(accIdx < Accumulators.size(),
            {"idx", accIdx},
            {"count", Accumulators.size()});
        return Accumulators[accIdx];
    }

    const TLevelCounters& GetLastLevelCounters() const {
        return LastLevel;
    }

    const TLevelCounters& GetTilingCounters() const {
        return Tiling;
    }

    TCompactedSnapshotCounters& GetCompactedSnapshotCounters() const {
        return *CompactedSnapshot;
    }
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NTiling
