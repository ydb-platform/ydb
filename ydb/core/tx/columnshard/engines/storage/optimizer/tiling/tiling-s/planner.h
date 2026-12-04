#pragma once

#include "settings.h"

#include <ydb/core/tx/columnshard/common/portion.h>
#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/counters.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/status.h>
#include <ydb/library/intersection_tree/intersection_tree.h>

#include <library/cpp/json/writer/json_value.h>
#include <util/generic/function_ref.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/generic/set.h>
#include <util/string/builder.h>

#include <algorithm>
#include <bitset>
#include <concepts>
#include <iterator>
#include <optional>
#include <tuple>
#include <vector>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

/// Level numbering as in tiling++: 0 is the accumulator, 1 is the line, 2 and up are interval-tree levels.
constexpr ui8 ACCUMULATOR_LEVEL = 0;
constexpr ui8 LINE_LEVEL = 1;
constexpr ui8 FIRST_TREE_LEVEL = 2;

/// Order by (end key, id); heterogeneous lookup by a key finds the first portion ending at or after it.
template <std::totally_ordered TKey, typename TPortion>
struct TByEndKey {
    using is_transparent = void;

    bool operator()(const typename TPortion::TConstPtr& left, const typename TPortion::TConstPtr& right) const {
        return std::tuple(left->IndexKeyEnd(), left->GetPortionId()) < std::tuple(right->IndexKeyEnd(), right->GetPortionId());
    }

    bool operator()(const typename TPortion::TConstPtr& left, const TKey& right) const {
        return left->IndexKeyEnd() < right;
    }

    bool operator()(const TKey& left, const typename TPortion::TConstPtr& right) const {
        return left < right->IndexKeyEnd();
    }
};

/// Order by (start key, end key, id): the sweep order of an advance window among the portions starting inside it;
/// heterogeneous lookup by a key finds the first portion starting at or after it.
template <std::totally_ordered TKey, typename TPortion>
struct TByStartKey {
    using is_transparent = void;

    bool operator()(const typename TPortion::TConstPtr& left, const typename TPortion::TConstPtr& right) const {
        const auto leftStart = left->IndexKeyStart();
        const auto rightStart = right->IndexKeyStart();
        if (leftStart < rightStart) {
            return true;
        }
        if (rightStart < leftStart) {
            return false;
        }
        const auto leftEnd = left->IndexKeyEnd();
        const auto rightEnd = right->IndexKeyEnd();
        if (leftEnd < rightEnd) {
            return true;
        }
        if (rightEnd < leftEnd) {
            return false;
        }
        return left->GetPortionId() < right->GetPortionId();
    }

    bool operator()(const typename TPortion::TConstPtr& left, const TKey& right) const {
        return left->IndexKeyStart() < right;
    }

    bool operator()(const TKey& left, const typename TPortion::TConstPtr& right) const {
        return left < right->IndexKeyStart();
    }
};

/// Order by (RecordSnapshotMin, end key, id). The end keys, which the engine builds as rows on every call, are read only
/// when the snapshots tie.
template <typename TPortion>
struct TBySnapshot {
    template <typename TLeft, typename TRight>
    bool operator()(const TLeft& left, const TRight& right) const {
        const auto leftSnapshot = left->RecordSnapshotMin();
        const auto rightSnapshot = right->RecordSnapshotMin();
        if (leftSnapshot < rightSnapshot) {
            return true;
        }
        if (rightSnapshot < leftSnapshot) {
            return false;
        }
        const auto leftEnd = left->IndexKeyEnd();
        const auto rightEnd = right->IndexKeyEnd();
        if (leftEnd < rightEnd) {
            return true;
        }
        if (rightEnd < leftEnd) {
            return false;
        }
        return left->GetPortionId() < right->GetPortionId();
    }
};

/// The node's time as a snapshot, supplied by the adapter; SettledBefore is Now minus the settle time.
template <std::totally_ordered TSnapshot>
struct TClock {
    /// The engine's snapshot has no default constructor but a Zero(); the tests use plain integers. Before the adapter
    /// sets the clock no real snapshot is settled, so the advance has no target.
    static TSnapshot Origin() {
        if constexpr (requires { TSnapshot::Zero(); }) {
            return TSnapshot::Zero();
        } else {
            return TSnapshot{};
        }
    }

    TSnapshot Now = Origin();
    TSnapshot SettledBefore = Origin();
};

enum class ETaskKind: ui8 {
    Merge,
    /// Change the inputs' level to the line without rewriting them.
    MetadataMove,
};

enum class ETaskReason: ui8 {
    Accumulator,
    Level,
    AdvanceMerge,
    AdvancePrefix,
    AdvanceMove,
};

/// Why the composition of a task stopped taking portions. Held: an advance met a line portion that another task holds.
enum class EStopCause: ui8 {
    Exhausted,
    PortionsLimit,
    BytesLimit,
    Held,
};

template <std::totally_ordered TKey, typename TPortion>
struct TTask {
    /// A cut of the merged output at Key; the key itself goes to the slice on its left or on its right.
    struct TCheckPoint {
        TKey Key;
        bool KeyBelongsToLeft = true;

        bool operator<(const TCheckPoint& other) const {
            return std::tie(Key, KeyBelongsToLeft) < std::tie(other.Key, other.KeyBelongsToLeft);
        }

        bool operator==(const TCheckPoint& other) const {
            return !(*this < other) && !(other < *this);
        }
    };

    std::vector<typename TPortion::TConstPtr> Portions;
    /// Cuts of the merged output, sorted; a slice between two cuts is placed on its own by the arrival rule.
    std::vector<TCheckPoint> CheckPoints;
    ETaskKind Kind = ETaskKind::Merge;
    ETaskReason Reason = ETaskReason::Level;
    /// The level of the unit, or of the advance's target, that the task was built from.
    ui8 SourceLevel = 0;
    /// Persisted as the outputs' CompactionLevel; only 1 has a meaning for placement.
    ui8 TargetLevel = 0;
    TOptimizationPriority Priority = TOptimizationPriority::Zero();
    /// Raw bytes of the inputs: the size the task holds in memory.
    ui64 Bytes = 0;
    /// For an advance merge, the raw bytes the task would have had without the budget; equal to Bytes when the window
    /// was not cut, zero for other tasks.
    ui64 IdealBytes = 0;
    /// The dry sweep behind IdealBytes stopped at its cap with candidates left: IdealBytes is a lower bound.
    bool IdealCapped = false;
    EStopCause StopCause = EStopCause::Exhausted;
};

/// The tiling-s planner: one class owning three kinds of units.
///  - The accumulator (level 0) holds small portions until there are enough of them to merge.
///  - The tree levels (2 and up) hold normal-size portions that may overlap; a level is compacted when too many of its
///    portions cover one key, which is its height.
///  - The line (level 1) holds pairwise disjoint portions: the compacted state.
/// S, the compacted snapshot, is the oldest RecordSnapshotMin outside the line: everything older is in the line. The
/// advance moves S forward by merging the oldest portion outside the line, its target, into the line. Y, the placement
/// threshold, is the newest snapshot the bootstrap or an advance has sent to the line: an arriving portion at most that
/// old that intersects nothing in the line enters the line at once.
/// The inputs of a task are handed out when it is taken: they leave the structures that tasks are composed from until
/// the engine removes them, or until a task request finds them unlocked, which means that the task was aborted.
/// A forced compaction (ALTER TABLE ... COMPACT) puts a marker at the snapshot of its request: until the request is
/// answered the advance works up to the marker whatever the delay settings say.
/// When the advance runs by itself depends on the two delay settings. With a delay overload it is a source like the
/// others, its level rising from the trigger to the overload. With a trigger alone it is the last source of its shard,
/// taken when nothing else is due, and the shards of the node share it by delay buckets: bucket 0 is a lag of S below
/// the trigger, bucket n a lag in [trigger * 2^(n-1), trigger * 2^n). The buckets continue the scale of the overload
/// levels downwards, the node's highest bucket right under level 0, and the gap rule runs across both.
/// TPortion must provide GetPortionId, IndexKeyStart, IndexKeyEnd, GetTotalBlobBytes, GetTotalRawBytes, GetCompactionLevel,
/// GetProduced and RecordSnapshotMin; the unit tests use a plain struct, the engine uses TPortionInfo.
template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
class TSnapshotTiling {
public:
    using TPtr = typename TPortion::TPtr;
    using TConstPtr = typename TPortion::TConstPtr;
    using TSettings = TSnapshotTilingSettings;
    using TClock = NSnapshotTiling::TClock<TSnapshot>;
    using TEndSorted = TSet<TConstPtr, TByEndKey<TKey, TPortion>>;
    using TStartSorted = TSet<TConstPtr, TByStartKey<TKey, TPortion>>;
    using TSnapshotSorted = TSet<TConstPtr, TBySnapshot<TPortion>>;
    using TTask = NSnapshotTiling::TTask<TKey, TPortion>;
    using TIsLocked = TFunctionRef<bool(const TConstPtr&)>;

    struct TEntry {
        TPtr Portion;
        ui8 Level = ACCUMULATOR_LEVEL;
        /// Input of a running task: out of its level's structures, still in the registry; the line keeps it visible so
        /// that nothing is placed over it.
        bool HandedOut = false;
        /// Handed out as the input of a metadata move.
        bool Moving = false;
    };

    struct TTreeLevel {
        /// Unlocked portions by (end key, id), for the width walk.
        TEndSorted Portions;
        /// The same by (start key, end key, id), for the advance window.
        TStartSorted Starts;
        /// The same as intervals: height, overload and stack queries.
        TIntersectionTree<TKey, ui64> Tree;
    };

    /// The units a batch of changes touched; their counters are refreshed once, at the end of the batch.
    using TTouchedLevels = std::bitset<256>;

    TSnapshotTiling(TSettings settings, const NTiling::TCounters& counters)
        : Settings(std::move(settings))
        , Counters(counters)
        , TreeLevels(static_cast<size_t>(Settings.TopLevel()) + 1)
    {
        const auto status = Settings.Validate();
        YDB_LOG_VERIFY(status.IsSuccess(), {"error", status.GetErrorMessage()});
    }

    const TSettings& GetSettings() const {
        return Settings;
    }

    /// Engine entry point: one batch of removals and additions. The first batch is the bootstrap load.
    void ModifyPortions(const std::vector<TPtr>& add, const std::vector<TConstPtr>& remove) {
        UnstallAdvance();
        TTouchedLevels touched;
        for (const auto& p : remove) {
            RemovePortion(p, touched);
        }
        if (FirstLoad) {
            FirstLoad = false;
            InitialAddPortions(add, touched);
        } else {
            for (const auto& p : add) {
                AddPortion(p, touched);
            }
        }
        RefreshCounters(touched);
    }

    /// The advance as a source moves with the clock, so the node's overload level is published again. The targets that
    /// the scan found blocked are asked again once per retry period, stalled or not: a lock released without a portion
    /// change leaves no other trace.
    void UpdateClock(const TClock& clock) {
        Clock = clock;
        if (AdvanceScanFrom && AdvanceScanSince < Clock.Now &&
            SnapshotDistanceSeconds(AdvanceScanSince, Clock.Now) >= Settings.StallRetry.Seconds()) {
            ResetAdvanceScan();
            AdvanceStalled = false;
        }
        PublishHighestLevel();
    }

    /// Handed-out inputs that are no longer locked and that the engine has not removed belong to an aborted task: restore
    /// them. Runs at the start of every task request, the only call where the engine passes its locks.
    void Resync(TIsLocked isLocked) {
        std::vector<ui64> restore;
        for (const auto& [id, p] : HandedOut) {
            if (!isLocked(p)) {
                restore.push_back(id);
            }
        }
        if (restore.empty()) {
            return;
        }
        TTouchedLevels touched;
        for (const ui64 id : restore) {
            Restore(id, touched);
        }
        RefreshCounters(touched);
        UnstallAdvance();
        ResetAdvanceScan();
    }

    /// The next task of the most urgent source at its trigger: a tree level, the accumulator, or the advance once S lags
    /// the clock by the delay trigger or a forced compaction asks for it. The task is handed out at once.
    std::optional<TTask> TakeNextTask(TIsLocked isLocked) {
        const TLockMemo memo(isLocked);
        const TIsLocked cached(memo);
        Resync(cached);

        // The sources in priority order, composed one at a time until one succeeds; at equal priorities the tree levels
        // from the bottom, then the accumulator, then the advance. A source below the node's gap is not composed; the
        // advance is when a forced compaction may be waiting for it, and the gap is asked again once its target is known.
        // The advance by delay buckets has level 0, below every other source at its trigger, and its own reading of the
        // gap.
        struct TSource {
            TOptimizationPriority Priority;
            /// A tree level, ACCUMULATOR_LEVEL, or LINE_LEVEL for the advance.
            ui8 Level = 0;
        };

        std::vector<TSource> sources;
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            if (const auto priority = LevelPriority(level)) {
                sources.push_back(TSource{ .Priority = *priority, .Level = level });
            }
        }
        if (const auto priority = AccumulatorPriority()) {
            sources.push_back(TSource{ .Priority = *priority, .Level = ACCUMULATOR_LEVEL });
        }
        if (const auto priority = AdvancePriority()) {
            sources.push_back(TSource{ .Priority = *priority, .Level = LINE_LEVEL });
        }
        std::stable_sort(sources.begin(), sources.end(), [](const TSource& left, const TSource& right) {
            return right.Priority < left.Priority;
        });
        const i64 maxOverloadLevel = Counters.GetTilingCounters().Portions->GetMaxOverloadLevel();
        const auto belowGap = [&](const TOptimizationPriority& priority) {
            return priority.GetLevel() + static_cast<i64>(Settings.MaxPriorityGap) < maxOverloadLevel;
        };
        const auto advanceBelowGap = [&](const TOptimizationPriority& priority) {
            return AdvancesByBuckets() ? IsBucketAdvanceHeldBack() : belowGap(priority);
        };
        bool heldBack = false;
        for (const TSource& source : sources) {
            std::optional<TTask> task;
            TConstPtr advanceTarget;
            if (source.Level == LINE_LEVEL) {
                if (!IsForcedTarget(*OutsideUnlocked.begin()) && advanceBelowGap(source.Priority)) {
                    heldBack = true;
                    continue;
                }
                // Below the delay trigger only the forced compaction asks for the advance, up to its marker.
                const bool forcedOnly = !IsDelayTriggered();
                if (auto advance = BuildAdvanceTask(cached, forcedOnly)) {
                    task = std::move(advance->first);
                    task->Priority = source.Priority;
                    advanceTarget = advance->second;
                } else {
                    StallAdvance();
                }
            } else if (belowGap(source.Priority)) {
                heldBack = true;
                continue;
            } else if (source.Level == ACCUMULATOR_LEVEL) {
                task = BuildAccumulatorTask(cached);
            } else {
                task = BuildLevelTask(source.Level, cached);
            }
            if (!task) {
                continue;
            }
            const bool forced = advanceTarget && IsForcedTarget(advanceTarget);
            if (!forced && (advanceTarget ? advanceBelowGap(task->Priority) : belowGap(task->Priority))) {
                heldBack = true;
                continue;
            }
            Counters.GeneratedTasksPriorityLevel->Collect(task->Priority.GetLevel());
            if (advanceTarget) {
                RaisePlacementThreshold(advanceTarget->RecordSnapshotMin());
                RecordAdvance(*task);
            }
            RecordStop(*task);
            HandOut(*task);
            return task;
        }
        if (heldBack) {
            Counters.TasksSkippedByPriorityGap->Inc();
        }
        return std::nullopt;
    }

    /// The advance whatever the lag of S: the oldest settled, unlocked portion outside the line, composed into one task
    /// and handed out at once. For the tests; the engine takes the advance through TakeNextTask.
    std::optional<TTask> TakeAdvanceTask(TIsLocked isLocked) {
        const TLockMemo memo(isLocked);
        const TIsLocked cached(memo);
        Resync(cached);
        auto advance = BuildAdvanceTask(cached, /*forcedOnly=*/false);
        if (!advance) {
            StallAdvance();
            return std::nullopt;
        }
        RaisePlacementThreshold(advance->second->RecordSnapshotMin());
        RecordAdvance(advance->first);
        RecordStop(advance->first);
        HandOut(advance->first);
        return std::move(advance->first);
    }

    void RecordAdvance(const TTask& task) const {
        if (task.Kind != ETaskKind::Merge) {
            return;
        }
        Counters.AdvanceIdealTaskBytes->Collect(static_cast<i64>(task.IdealBytes));
        if (task.IdealCapped) {
            Counters.AdvanceIdealCapped->Inc();
        }
        if (task.IdealBytes > task.Bytes) {
            Counters.AdvanceBudgetCuts->Inc();
            if (task.IdealBytes > Settings.SnapshotTaskBytes) {
                Counters.AdvanceMemoryShortageBytes->Add(task.IdealBytes - Settings.SnapshotTaskBytes);
            }
        }
    }

    void RecordStop(const TTask& task) const {
        const NTiling::TTaskStopCounters& counters = StopCountersFor(task);
        switch (task.StopCause) {
            case EStopCause::Exhausted:
                counters.Exhausted->Inc();
                break;
            case EStopCause::PortionsLimit:
                counters.PortionsLimit->Inc();
                break;
            case EStopCause::BytesLimit:
                counters.BytesLimit->Inc();
                break;
            case EStopCause::Held:
                counters.Held->Inc();
                break;
        }
    }

    const NTiling::TTaskStopCounters& StopCountersFor(const TTask& task) const {
        switch (task.Reason) {
            case ETaskReason::Accumulator:
                return *Counters.AccumulatorStops;
            case ETaskReason::Level:
                return *Counters.LevelStops;
            case ETaskReason::AdvanceMerge:
            case ETaskReason::AdvancePrefix:
            case ETaskReason::AdvanceMove:
                return *Counters.SnapshotStops;
        }
        return *Counters.SnapshotStops;
    }

    /// Whether the oldest unlocked portion outside the line is settled: the advance has a target to ask about.
    bool HasAdvanceTarget() const {
        return !IsLoneSmallTable() && !OutsideUnlocked.empty() && !(Clock.SettledBefore < (*OutsideUnlocked.begin())->RecordSnapshotMin());
    }

    /// An advance that was asked for a task and could compose none, every settled target being blocked by held inputs,
    /// stops counting as a source and as overload until a portion changes, an input is restored or the retry period
    /// passes. Otherwise a lag it cannot act on would keep the node's critical bucket raised, and the gap rule would hold
    /// back every other shard of the node.
    void StallAdvance() {
        if (!AdvanceStalled) {
            AdvanceStalled = true;
            PublishHighestLevel();
        }
    }

    void UnstallAdvance() {
        if (AdvanceStalled) {
            AdvanceStalled = false;
            PublishHighestLevel();
        }
    }

    bool IsAdvanceStalled() const {
        return AdvanceStalled;
    }

    /// The highest priority among the sources at or above their triggers, the lag of S included; nothing when none is.
    /// An advance by delay buckets that yields to other shards is not counted: the shard has nothing to ask a slot for.
    std::optional<TOptimizationPriority> GetTaskPriority() const {
        std::optional<TOptimizationPriority> best;
        const auto consider = [&best](const std::optional<TOptimizationPriority>& candidate) {
            if (candidate && (!best || *best < *candidate)) {
                best = candidate;
            }
        };
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            consider(LevelPriority(level));
        }
        consider(AccumulatorPriority());
        if (const auto advance = AdvancePriority()) {
            const bool yields = AdvancesByBuckets() && !IsForcedTarget(*OutsideUnlocked.begin()) && IsBucketAdvanceHeldBack();
            if (!yields) {
                consider(advance);
            }
        }
        return best;
    }

    /// Whether the advance, when not forced, goes by the delay buckets: a delay trigger without a delay overload.
    bool AdvancesByBuckets() const {
        return Settings.DelayTrigger && !Settings.DelayOverload;
    }

    /// The delay bucket this planner reports to the node: 0 for a lag of S below the trigger, n for a lag in
    /// [trigger * 2^(n-1), trigger * 2^n), the last bucket open-ended. Also 0 when the advance does not go by buckets or
    /// cannot act on its lag, stalled or without a settled target: a bucket nobody works on would make every other
    /// shard of the node yield to it.
    ui32 GetDelayBucket() const {
        if (!AdvancesByBuckets() || AdvanceStalled || !HasAdvanceTarget()) {
            return 0;
        }
        const ui64 trigger = std::max<ui64>(1, Settings.DelayTrigger->Seconds());
        ui64 ratio = GetDelaySeconds() / trigger;
        if (!ratio) {
            return 0;
        }
        ui32 bucket = 1;
        while (ratio > 1 && bucket + 1 < NTiling::TILING_DELAY_BUCKET_COUNT) {
            ratio /= 2;
            ++bucket;
        }
        return bucket;
    }

    /// The gap rule for the advance by buckets. The buckets continue the scale of the overload levels downwards, the
    /// node's highest bucket right under level 0, so with the default gap of 3: when no shard of the node has a source at
    /// its trigger, the three highest buckets advance; with level 1 somewhere, the two highest; with level 2, the
    /// highest; with level 3 or more, none.
    bool IsBucketAdvanceHeldBack() const {
        const i64 own = GetDelayBucket();
        const i64 highest = std::max<i64>(own, Counters.DelayBuckets->GetMax());
        const i64 overloadLevel = Counters.GetTilingCounters().Portions->GetMaxOverloadLevel();
        return own + static_cast<i64>(Settings.MaxPriorityGap) < highest + 1 + overloadLevel;
    }

    /// The priority the shard schedules by: the highest source priority, or at least the one remembered from the running
    /// tasks, so that the scheduling pass after an abort still leads to a task request, which restores the inputs.
    std::optional<TOptimizationPriority> GetSchedulingPriority() const {
        auto best = GetTaskPriority();
        if (PendingPriority && (!best || *best < *PendingPriority)) {
            best = PendingPriority;
        }
        return best;
    }

    /// Inputs of running tasks do not count: a level or the accumulator at its overload edge, or S lagging the clock by
    /// the delay overload when one is set.
    bool IsOverloaded() const {
        if (Accumulator.size() >= Settings.AccumulatorOverloadPortions) {
            return true;
        }
        if (const auto advance = AdvancePriority(); advance && advance->IsCritical()) {
            return true;
        }
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            if (GetHeight(level) >= Settings.OverloadHeight) {
                return true;
            }
        }
        return false;
    }

    ui64 GetHandedOutSize() const {
        return HandedOut.size();
    }

    void AddPortion(const TPtr& p) {
        TTouchedLevels touched;
        AddPortion(p, touched);
        RefreshCounters(touched);
    }

    void RemovePortion(const TConstPtr& p) {
        TTouchedLevels touched;
        RemovePortion(p, touched);
        RefreshCounters(touched);
    }

    /// A forced compaction (ALTER TABLE ... COMPACT) puts the marker at the snapshot of its request: while the marker is
    /// there the advance is a source for the targets at or below it whatever the delay trigger, and the gap rule does not
    /// hold it back. The same operation again is a retry and changes nothing, also after its end; another operation
    /// moves the marker.
    void StartForcedCompaction(const ui64 operationId, const TSnapshot& marker) {
        if (ForcedOperationId == operationId) {
            return;
        }
        ForcedOperationId = operationId;
        ForcedMarker = marker;
        // A new request asks the blocked targets again.
        AdvanceStalled = false;
        ResetAdvanceScan();
        PublishHighestLevel();
    }

    /// The request is answered: back to the settings. The requester ends the mode, not the planner, because the request
    /// may wait for more than compaction and get new portions below the marker meanwhile, as a CASCADE rewrite does.
    void FinishForcedCompaction() {
        if (ForcedMarker) {
            ForcedMarker.reset();
            PublishHighestLevel();
        }
    }

    /// Whether the forced compaction has work left: a portion outside the line at or below the marker, inputs of running
    /// tasks included; a lone small portion has nothing to merge with and does not count. Not to be asked in the middle
    /// of a batch of changes, where a task's inputs may be gone while its outputs are still to come.
    bool NeedsForcedCompaction() const {
        return ForcedMarker && !IsSettledForForcedRequest() && !(*ForcedMarker < (*Outside.begin())->RecordSnapshotMin());
    }

    const std::optional<TSnapshot>& GetForcedMarker() const {
        return ForcedMarker;
    }

    /// S for forced requests: the oldest portion outside the line, inputs of running tasks included; nothing when the
    /// table is settled.
    std::optional<TSnapshot> GetForcedCompactedSnapshot() const {
        if (IsSettledForForcedRequest()) {
            return std::nullopt;
        }
        return (*Outside.begin())->RecordSnapshotMin();
    }

    /// A table whose only portion is small has nothing to merge it with, so it counts as settled. Otherwise its lag would
    /// grow without bound, mark the shard overloaded and, through the gap rule, hold back every other shard of the node.
    bool IsLoneSmallTable() const {
        return Line.empty() && Registry.size() == 1 && IsSmall(*Registry.begin()->second.Portion);
    }

    /// Nothing is outside the line, or the table is a lone small portion.
    bool IsSettledForForcedRequest() const {
        return Outside.empty() || IsLoneSmallTable();
    }

    /// S for scheduling: the oldest portion outside the line that no task holds; nothing when there is none.
    std::optional<TSnapshot> GetSchedulingCompactedSnapshot() const {
        if (OutsideUnlocked.empty() || IsLoneSmallTable()) {
            return std::nullopt;
        }
        return (*OutsideUnlocked.begin())->RecordSnapshotMin();
    }

    /// The lag of the scheduling S behind the clock, in seconds; zero when nothing unlocked is outside the line.
    ui64 GetDelaySeconds() const {
        const auto s = GetSchedulingCompactedSnapshot();
        if (!s || !(*s < Clock.Now)) {
            return 0;
        }
        return SnapshotDistanceSeconds(*s, Clock.Now);
    }

    /// Y; empty until the bootstrap or an advance sets it, and until then nothing is old enough for the line.
    const std::optional<TSnapshot>& GetPlacementThreshold() const {
        return Y;
    }

    void RaisePlacementThreshold(const TSnapshot& snapshot) {
        if (!Y || *Y < snapshot) {
            Y = snapshot;
        }
    }

    std::optional<ui8> GetLevelOf(const ui64 portionId) const {
        const auto it = Registry.find(portionId);
        if (it == Registry.end()) {
            return std::nullopt;
        }
        return it->second.Level;
    }

    ui64 GetRegistrySize() const {
        return Registry.size();
    }

    ui64 GetLineSize() const {
        return Line.size();
    }

    ui64 GetAccumulatorSize() const {
        return Accumulator.size();
    }

    ui64 GetTreeLevelSize(const ui8 level) const {
        return TreeLevelAt(level).Portions.size();
    }

    ui64 GetOutsideSize() const {
        return Outside.size();
    }

    /// Height of a tree level: the largest number of unlocked portions covering one key.
    ui64 GetHeight(const ui8 level) const {
        return static_cast<ui64>(std::max<i32>(0, TreeLevelAt(level).Tree.GetMaxCount()));
    }

    /// Width of a portion against a tree level, with the number of examined portions; for the tests.
    ui64 MeasureWidth(const TPortion& p, const ui8 level, ui64* examined = nullptr) const {
        return Width(p, TreeLevelAt(level), examined);
    }

    /// Structural invariants; the tests check them after every step.
    TConclusionStatus CheckInvariants() const {
        ui64 inStructures = Line.size() + Accumulator.size();
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            inStructures += TreeLevelAt(level).Portions.size();
        }
        ui64 handedOutOffStructures = 0;
        ui64 outsideExpected = 0;
        ui64 outsideUnlockedExpected = 0;
        for (const auto& [id, entry] : Registry) {
            if (!entry.Portion || entry.Portion->GetPortionId() != id) {
                return TConclusionStatus::Fail(TStringBuilder() << "registry entry " << id << " holds another portion");
            }
            if (HandedOut.contains(id) != entry.HandedOut) {
                return TConclusionStatus::Fail(TStringBuilder() << "handed-out flag and set disagree for portion " << id);
            }
            const bool expectedInStructure = !entry.HandedOut || entry.Level == LINE_LEVEL;
            if (entry.HandedOut && entry.Level != LINE_LEVEL) {
                ++handedOutOffStructures;
            }
            if (entry.Level != LINE_LEVEL) {
                ++outsideExpected;
                if (!Outside.contains(entry.Portion)) {
                    return TConclusionStatus::Fail(TStringBuilder() << "portion " << id << " is outside the line but not in the S set");
                }
                if (!entry.HandedOut) {
                    ++outsideUnlockedExpected;
                    if (!OutsideUnlocked.contains(entry.Portion)) {
                        return TConclusionStatus::Fail(
                            TStringBuilder() << "portion " << id << " is unlocked outside the line but not in the unlocked S set");
                    }
                } else if (OutsideUnlocked.contains(entry.Portion)) {
                    return TConclusionStatus::Fail(TStringBuilder() << "handed-out portion " << id << " is still in the unlocked S set");
                }
            }
            bool found = false;
            switch (entry.Level) {
                case ACCUMULATOR_LEVEL:
                    found = Accumulator.contains(entry.Portion);
                    break;
                case LINE_LEVEL:
                    found = Line.contains(entry.Portion);
                    break;
                default:
                    if (entry.Level > Settings.TopLevel()) {
                        return TConclusionStatus::Fail(TStringBuilder() << "portion " << id << " has level " << (ui32)entry.Level);
                    }
                    found = TreeLevelAt(entry.Level).Portions.contains(entry.Portion);
                    if (found != TreeLevelAt(entry.Level).Starts.contains(entry.Portion)) {
                        return TConclusionStatus::Fail(
                            TStringBuilder() << "portion " << id << " is in only one of the two sets of level " << (ui32)entry.Level);
                    }
                    break;
            }
            if (found != expectedInStructure) {
                return TConclusionStatus::Fail(TStringBuilder() << "portion " << id << " membership in level " << (ui32)entry.Level << " is "
                                                                << found << ", expected " << expectedInStructure);
            }
        }
        if (inStructures + handedOutOffStructures != Registry.size()) {
            return TConclusionStatus::Fail(TStringBuilder() << "structures hold " << inStructures << " portions plus " << handedOutOffStructures
                                                            << " handed out, registry " << Registry.size());
        }
        if (outsideExpected != Outside.size()) {
            return TConclusionStatus::Fail(TStringBuilder() << "S set holds " << Outside.size() << " portions, expected " << outsideExpected);
        }
        if (outsideUnlockedExpected != OutsideUnlocked.size()) {
            return TConclusionStatus::Fail(
                TStringBuilder() << "unlocked S set holds " << OutsideUnlocked.size() << " portions, expected " << outsideUnlockedExpected);
        }
        if (PendingPriority.has_value() != !HandedOut.empty()) {
            return TConclusionStatus::Fail(TStringBuilder()
                                           << "remembered priority and handed-out set disagree: " << HandedOut.size() << " handed out, priority "
                                           << (PendingPriority ? PendingPriority->DebugString() : "none"));
        }
        const TPortion* previous = nullptr;
        for (const auto& p : Line) {
            if (previous && !(previous->IndexKeyEnd() < p->IndexKeyStart())) {
                return TConclusionStatus::Fail(
                    TStringBuilder() << "line portions " << previous->GetPortionId() << " and " << p->GetPortionId() << " intersect");
            }
            previous = p.get();
        }
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            const auto& treeLevel = TreeLevelAt(level);
            if (treeLevel.Portions.empty() != (treeLevel.Tree.GetMaxCount() == 0)) {
                return TConclusionStatus::Fail(TStringBuilder() << "level " << (ui32)level << " set and tree disagree on emptiness");
            }
            if (treeLevel.Portions.size() != treeLevel.Starts.size()) {
                return TConclusionStatus::Fail(TStringBuilder() << "level " << (ui32)level << " holds " << treeLevel.Portions.size()
                                                                << " portions by end key and " << treeLevel.Starts.size() << " by start key");
            }
        }
        return TConclusionStatus::Success();
    }

    NJson::TJsonValue SerializeToJsonVisual() const {
        NJson::TJsonValue result(NJson::JSON_MAP);
        result.InsertValue("accumulator", Accumulator.size());
        result.InsertValue("line", Line.size());
        NJson::TJsonValue levels(NJson::JSON_ARRAY);
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            NJson::TJsonValue item(NJson::JSON_MAP);
            item.InsertValue("level", (ui64)level);
            item.InsertValue("portions", TreeLevelAt(level).Portions.size());
            item.InsertValue("height", (ui64)std::max<i32>(0, TreeLevelAt(level).Tree.GetMaxCount()));
            levels.AppendValue(std::move(item));
        }
        result.InsertValue("levels", std::move(levels));
        result.InsertValue("outside", Outside.size());
        result.InsertValue("handed_out", HandedOut.size());
        result.InsertValue("pending_priority", PendingPriority ? PendingPriority->DebugString() : TString("none"));
        const auto forced = GetForcedCompactedSnapshot();
        const auto scheduling = GetSchedulingCompactedSnapshot();
        result.InsertValue("s_forced", forced ? TString(TStringBuilder() << *forced) : TString("none"));
        result.InsertValue("s_scheduling", scheduling ? TString(TStringBuilder() << *scheduling) : TString("none"));
        result.InsertValue("y", Y ? TString(TStringBuilder() << *Y) : TString("none"));
        result.InsertValue("forced_marker", ForcedMarker ? TString(TStringBuilder() << *ForcedMarker) : TString("none"));
        result.InsertValue("advance_stalled", AdvanceStalled);
        result.InsertValue("delay_bucket", (ui64)GetDelayBucket());
        return result;
    }

private:
    TSettings Settings;
    const NTiling::TCounters& Counters;

    THashMap<ui64, TEntry> Registry;
    TEndSorted Line;
    TEndSorted Accumulator;
    std::vector<TTreeLevel> TreeLevels;
    /// Every portion outside the line, oldest first: its head is S for forced requests.
    TSnapshotSorted Outside;
    /// The same without the inputs of running tasks: S for scheduling, the delay and the advance targets. A set of its
    /// own, so that no reader walks past a handed-out prefix.
    TSnapshotSorted OutsideUnlocked;
    /// Inputs of running tasks, by id.
    THashMap<ui64, TConstPtr> HandedOut;
    /// The highest priority of the tasks handed out since the set was last empty, at least level 0 with weight 1, since
    /// a task of TakeAdvanceTask has none of its own; empty exactly when nothing is handed out.
    std::optional<TOptimizationPriority> PendingPriority;
    /// The placement threshold, see the class comment.
    std::optional<TSnapshot> Y;
    TClock Clock;
    bool FirstLoad = true;
    /// Set when the advance was asked and composed nothing; cleared by any portion change or restored input, and when
    /// the scan starts over.
    bool AdvanceStalled = false;
    /// The marker of the forced compaction and the operation that put it, see StartForcedCompaction.
    std::optional<TSnapshot> ForcedMarker;
    std::optional<ui64> ForcedOperationId;
    /// The input of a metadata move that the engine has just removed: the same portion arriving next is the move
    /// landing.
    std::optional<ui64> CommittingMove;
    /// Where the advance's scan of the settled targets resumes. Every target before it was found blocked by the last scan
    /// and stays blocked until a removal, a restored input, an addition to the line or an addition that sorts before the
    /// position; each of those resets it. Fresh writes sort after it, so they do not bring the blocked targets back into
    /// the scan. A lock released without any of those events is noticed at the next one, or when the scan starts over,
    /// one retry period after the position was first saved. Mutable: the const composition path sets it.
    mutable std::optional<TConstPtr> AdvanceScanFrom;
    mutable TSnapshot AdvanceScanSince = TClock::Origin();

    static bool IsTracked(const TPortion& p) {
        switch (p.GetProduced()) {
            case NPortion::EVICTED:
                // A portion in a cold tier is outside the planner and outside the completion guarantee.
                return false;
            case NPortion::INACTIVE:
            case NPortion::UNSPECIFIED:
            case NPortion::COMPACTED:
                YDB_LOG_VERIFY(false, {"reason", "tiling-s_unexpected_portion_type"}, {"type", (ui32)p.GetProduced()});
                return false;
            default:
                return true;
        }
    }

    TTreeLevel& TreeLevelAt(const ui8 level) {
        YDB_LOG_VERIFY(level >= FIRST_TREE_LEVEL && level <= Settings.TopLevel(), {"level", (ui32)level});
        return TreeLevels[level];
    }

    const TTreeLevel& TreeLevelAt(const ui8 level) const {
        YDB_LOG_VERIFY(level >= FIRST_TREE_LEVEL && level <= Settings.TopLevel(), {"level", (ui32)level});
        return TreeLevels[level];
    }

    const NTiling::TLevelCounters& LevelCounters(const ui8 level) const {
        if (level == ACCUMULATOR_LEVEL) {
            return Counters.GetAccumulatorCounters(0);
        }
        if (level == LINE_LEVEL) {
            return Counters.GetLastLevelCounters();
        }
        return Counters.GetLevelCounters(level - FIRST_TREE_LEVEL);
    }

    bool IsSmall(const TPortion& p) const {
        return p.GetTotalBlobBytes() < Settings.AccumulatorPortionSizeLimit;
    }

    void AddPortion(const TPtr& p, TTouchedLevels& touched) {
        if (!IsTracked(*p)) {
            return;
        }
        const ui64 id = p->GetPortionId();
        YDB_LOG_VERIFY(!Registry.contains(id), {"portion_id", id}, {"reason", "tiling-s_portion_already_exists"});
        Place(p, touched);
    }

    void RemovePortion(const TConstPtr& p, TTouchedLevels& touched) {
        if (!IsTracked(*p)) {
            return;
        }
        const ui64 id = p->GetPortionId();
        const auto it = Registry.find(id);
        YDB_LOG_VERIFY(it != Registry.end(), {"portion_id", id}, {"reason", "tiling-s_remove_unknown_portion"});
        Erase(it, touched);
        // The removed portion may be the held line portion, or the locked target, that blocked the advance's scan.
        ResetAdvanceScan();
    }

    void ResetAdvanceScan() const {
        AdvanceScanFrom.reset();
    }

    void SaveAdvanceScan(const TConstPtr& position) const {
        if (!AdvanceScanFrom) {
            AdvanceScanSince = Clock.Now;
        }
        AdvanceScanFrom = position;
    }

    /// The answers of the engine's locks manager, kept for one request: the lock state is fixed within it, the same
    /// portion is asked about many times, and every answer is a walk over the process locks.
    class TLockMemo {
        const TIsLocked IsLocked;
        mutable THashMap<ui64, bool> Answers;

    public:
        explicit TLockMemo(TIsLocked isLocked)
            : IsLocked(isLocked)
        {
        }

        bool operator()(const TConstPtr& p) const {
            const auto [it, inserted] = Answers.try_emplace(p->GetPortionId(), false);
            if (inserted) {
                it->second = IsLocked(p);
            }
            return it->second;
        }
    };

    /// Levels 1 to 10 from the trigger to the overload edge, both inclusive; at and above the edge the unit is critical,
    /// level 10, with the raw count as the weight, so that the heavier backlog ranks first.
    static TOptimizationPriority NormalizePriority(const ui64 trigger, const ui64 overload, const ui64 value) {
        const auto priority = TOptimizationPriority::Normalize(trigger, overload, value);
        return priority.IsCritical() ? TOptimizationPriority::Critical(static_cast<i64>(value)) : priority;
    }

    std::optional<TOptimizationPriority> LevelPriority(const ui8 level) const {
        const ui64 height = GetHeight(level);
        if (height < Settings.TriggerHeight) {
            return std::nullopt;
        }
        return NormalizePriority(Settings.TriggerHeight, Settings.OverloadHeight, height);
    }

    std::optional<TOptimizationPriority> AccumulatorPriority() const {
        if (Accumulator.size() < Settings.AccumulatorTriggerPortions) {
            return std::nullopt;
        }
        return NormalizePriority(Settings.AccumulatorTriggerPortions, Settings.AccumulatorOverloadPortions, Accumulator.size());
    }

    /// Plan steps are milliseconds in the engine's snapshot; the tests use plain integers and read them as seconds.
    static ui64 SnapshotDistanceSeconds(const TSnapshot& from, const TSnapshot& to) {
        if constexpr (requires { from.GetPlanStep(); }) {
            return (to.GetPlanStep() - from.GetPlanStep()) / 1000;
        } else {
            return static_cast<ui64>(to - from);
        }
    }

    bool IsForcedTarget(const TConstPtr& p) const {
        return ForcedMarker && !(*ForcedMarker < p->RecordSnapshotMin());
    }

    /// Whether S lags the clock by the delay trigger; never without one.
    bool IsDelayTriggered() const {
        return Settings.DelayTrigger && GetDelaySeconds() >= Settings.DelayTrigger->Seconds();
    }

    /// The advance as a source, while it is not stalled and has a settled target. With a delay overload: from the delay
    /// trigger on, rising linearly from level 1 to critical at the overload. With a trigger alone: from the trigger on,
    /// level 0, below every other source at its trigger, with the delay bucket as its weight, so that among the shards
    /// that ask a slot for nothing else the one furthest behind goes first. Under a forced compaction it is a source
    /// without the trigger too, at level 1, while its target is at or below the marker.
    std::optional<TOptimizationPriority> AdvancePriority() const {
        if (AdvanceStalled || !HasAdvanceTarget()) {
            return std::nullopt;
        }
        const ui64 delay = GetDelaySeconds();
        const bool triggered = IsDelayTriggered();
        if (triggered && Settings.DelayOverload) {
            return NormalizePriority(Settings.DelayTrigger->Seconds(), Settings.DelayOverload->Seconds(), delay);
        }
        if (IsForcedTarget(*OutsideUnlocked.begin())) {
            return TOptimizationPriority::LevelOptimization(static_cast<i64>(delay));
        }
        if (triggered) {
            return TOptimizationPriority::Optimization(std::max<ui32>(1, GetDelayBucket()));
        }
        return std::nullopt;
    }

    struct TBudget {
        ui64 Bytes = 0;
        ui64 Portions = 0;
    };

    TBudget BudgetFor(const TTask& task) const {
        switch (task.Reason) {
            case ETaskReason::Accumulator:
                return TBudget{ .Bytes = Settings.AccumulatorTaskBytes, .Portions = Settings.AccumulatorTaskPortions };
            case ETaskReason::Level:
                return TBudget{ .Bytes = Settings.LevelTaskBytes, .Portions = Settings.LevelTaskPortions };
            case ETaskReason::AdvanceMerge:
            case ETaskReason::AdvancePrefix:
            case ETaskReason::AdvanceMove:
                return TBudget{ .Bytes = Settings.SnapshotTaskBytes, .Portions = Settings.SnapshotTaskPortions };
        }
        YDB_LOG_VERIFY(false, {"reason", (ui32)task.Reason});
        return TBudget{};
    }

    /// Whether the candidate fits the task's budget; when it does not, the task remembers which cap stopped it.
    bool FitsBudget(TTask& task, const TPortion& candidate) const {
        const TBudget budget = BudgetFor(task);
        if (task.Portions.size() >= budget.Portions) {
            task.StopCause = EStopCause::PortionsLimit;
            return false;
        }
        if (task.Bytes + candidate.GetTotalRawBytes() > budget.Bytes) {
            task.StopCause = EStopCause::BytesLimit;
            return false;
        }
        return true;
    }

    /// Whether the task can take nothing more, whatever the candidate. Checked before a scan, so that a full task does
    /// not walk the portions it would reject one by one.
    bool IsFull(TTask& task) const {
        const TBudget budget = BudgetFor(task);
        if (task.Portions.size() >= budget.Portions) {
            task.StopCause = EStopCause::PortionsLimit;
            return true;
        }
        if (task.Bytes >= budget.Bytes) {
            task.StopCause = EStopCause::BytesLimit;
            return true;
        }
        return false;
    }

    static void Append(TTask& task, const TConstPtr& p) {
        task.Bytes += p->GetTotalRawBytes();
        task.Portions.push_back(p);
    }

    /// The unlocked stack at the level's highest point, oldest first, within the budget but at least two portions; then
    /// the top-up.
    std::optional<TTask> BuildLevelTask(const ui8 level, TIsLocked isLocked) const {
        const auto priority = LevelPriority(level);
        if (!priority) {
            return std::nullopt;
        }
        const auto& treeLevel = TreeLevelAt(level);
        std::vector<TConstPtr> stack;
        auto range = treeLevel.Tree.GetMaxRange();
        if (range) {
            range.ForEachValue([&](const ui64 id) {
                const auto& p = Registry.at(id).Portion;
                if (!isLocked(p)) {
                    stack.push_back(p);
                }
                return true;
            });
        }
        if (stack.size() < 2) {
            return std::nullopt;
        }
        std::sort(stack.begin(), stack.end(), TBySnapshot<TPortion>());
        TTask task;
        task.Kind = ETaskKind::Merge;
        task.Reason = ETaskReason::Level;
        task.SourceLevel = level;
        task.TargetLevel = level;
        task.Priority = *priority;
        for (const auto& p : stack) {
            if (task.Portions.size() >= 2 && !FitsBudget(task, *p)) {
                break;
            }
            Append(task, p);
        }
        TopUp(task, level, isLocked);
        return task;
    }

    /// Portions of other tree levels whose whole key range lies inside the task's union range join while the budget
    /// lasts, lower levels first; the line and the accumulator never join.
    void TopUp(TTask& task, const ui8 ownLevel, TIsLocked isLocked) const {
        if (IsFull(task)) {
            return;
        }
        TKey unionStart = task.Portions.front()->IndexKeyStart();
        TKey unionEnd = task.Portions.front()->IndexKeyEnd();
        for (const auto& p : task.Portions) {
            if (p->IndexKeyStart() < unionStart) {
                unionStart = p->IndexKeyStart();
            }
            if (unionEnd < p->IndexKeyEnd()) {
                unionEnd = p->IndexKeyEnd();
            }
        }
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            if (level == ownLevel) {
                continue;
            }
            const auto& portions = TreeLevelAt(level).Portions;
            for (auto it = portions.lower_bound(unionStart); it != portions.end() && !(unionEnd < (*it)->IndexKeyEnd()); ++it) {
                const TConstPtr& p = *it;
                if (p->IndexKeyStart() < unionStart || isLocked(p)) {
                    continue;
                }
                if (!FitsBudget(task, *p)) {
                    return;
                }
                Append(task, p);
            }
        }
    }

    /// The accumulator task: at the trigger, up to the budget, in end-key order so that neighbours meet.
    std::optional<TTask> BuildAccumulatorTask(TIsLocked isLocked) const {
        const auto priority = AccumulatorPriority();
        if (!priority) {
            return std::nullopt;
        }
        TTask task;
        task.Kind = ETaskKind::Merge;
        task.Reason = ETaskReason::Accumulator;
        task.SourceLevel = ACCUMULATOR_LEVEL;
        task.TargetLevel = ACCUMULATOR_LEVEL;
        task.Priority = *priority;
        for (const auto& p : Accumulator) {
            if (task.Portions.size() >= 2 && IsFull(task)) {
                break;
            }
            if (isLocked(p)) {
                continue;
            }
            if (task.Portions.size() >= 2 && !FitsBudget(task, *p)) {
                break;
            }
            Append(task, p);
        }
        if (task.Portions.size() < 2) {
            return std::nullopt;
        }
        return task;
    }

    /// The advance task and its target, not yet handed out: the oldest settled, unlocked portion outside the line whose
    /// composition succeeds; with forcedOnly, at or below the marker of the forced compaction. The scan resumes from
    /// AdvanceScanFrom.
    std::optional<std::pair<TTask, TConstPtr>> BuildAdvanceTask(TIsLocked isLocked, const bool forcedOnly) const {
        auto it = AdvanceScanFrom ? OutsideUnlocked.lower_bound(*AdvanceScanFrom) : OutsideUnlocked.begin();
        for (; it != OutsideUnlocked.end(); ++it) {
            const TConstPtr& candidate = *it;
            if (Clock.SettledBefore < candidate->RecordSnapshotMin()) {
                break;   // ordered by snapshot: nothing from here on is settled
            }
            if (forcedOnly && !IsForcedTarget(candidate)) {
                break;   // nor at or below the marker
            }
            if (isLocked(candidate)) {
                continue;
            }
            if (auto task = ComposeAdvance(Registry.at(candidate->GetPortionId()), isLocked)) {
                SaveAdvanceScan(candidate);
                return std::make_pair(std::move(*task), candidate);
            }
        }
        // Blocked up to the first target that is not settled or is beyond the marker, or to the end: the last one is
        // looked at again, cheaply, so that the position stays inside the set.
        if (it != OutsideUnlocked.end()) {
            SaveAdvanceScan(*it);
        } else if (!OutsideUnlocked.empty()) {
            SaveAdvanceScan(*std::prev(it));
        }
        return std::nullopt;
    }

    using TCheckPoint = typename TTask::TCheckPoint;

    std::optional<TTask> ComposeAdvance(const TEntry& entry, TIsLocked isLocked) const {
        if (entry.Level == ACCUMULATOR_LEVEL) {
            return ComposeSmallAdvance(entry.Portion, isLocked);
        }
        return ComposeLargeAdvance(entry.Portion, entry.Level, isLocked);
    }

    /// The first neighbour always fits, so that a task has at least two inputs; later ones only within the budget.
    bool TryAppend(TTask& task, const TConstPtr& p, bool& neighbourTaken) const {
        if (neighbourTaken && !FitsBudget(task, *p)) {
            return false;
        }
        Append(task, p);
        neighbourTaken = true;
        return true;
    }

    /// Line portions stay in their set while handed out, so availability checks both.
    bool IsAvailable(const TConstPtr& p, TIsLocked isLocked) const {
        return !Registry.at(p->GetPortionId()).HandedOut && !isLocked(p);
    }

    /// The key window of an advance: [Left, Right] inclusive when the sweep ran out of intersecting portions, [Left, Cut)
    /// when the budget or a portion held by another task stopped it.
    struct TWindow {
        TKey Left;
        TKey Right;
        std::optional<TKey> Cut;
        bool Complete = true;
        bool LineTaken = false;
        ui64 IdealBytes = 0;
        bool IdealCapped = false;
    };

    struct TCandidate {
        TConstPtr Portion;
        /// The start clamped to the window's left border: the order of the sweep.
        TKey EffectiveStart;
        /// Read once: the engine's key accessors build a row on every call.
        TKey End;
        ui64 Id = 0;
        bool Line = false;
        /// A locked tree portion or the target: it keeps its place in the order and is passed over there.
        bool Skip = false;
    };

    /// The order of the sweep: the clamped start, line portions first at equal starts, then the end key and the id, which
    /// make the order total. Written out rather than as tuples so that it copies no key.
    static bool SweepsBefore(const TCandidate& a, const TCandidate& b) {
        if (a.EffectiveStart < b.EffectiveStart) {
            return true;
        }
        if (b.EffectiveStart < a.EffectiveStart) {
            return false;
        }
        if (a.Line != b.Line) {
            return a.Line;
        }
        if (a.End < b.End) {
            return true;
        }
        if (b.End < a.End) {
            return false;
        }
        return a.Id < b.Id;
    }

    /// The candidates of a sweep in sweep order, read lazily from three kinds of source: the stack covering the left
    /// border, read once from every level's tree and sorted; the line from the left border on; and every level's
    /// start-ordered set from just beyond the left border. Each source yields its portions in sweep order, so the next
    /// candidate is the least of the sources' heads that starts inside the window; a head beyond the window waits until
    /// the window has grown to it. A step costs the number of sources, not of candidates.
    class TSweepCursors {
        const TSnapshotTiling& Owner;
        const TKey Left;
        const ui64 TargetId;
        const TIsLocked IsLocked;
        std::vector<TCandidate> Stack;
        size_t StackNext = 0;
        typename TEndSorted::const_iterator LineNext;
        std::optional<TCandidate> LineHead;
        std::vector<typename TStartSorted::const_iterator> StartNext;
        std::vector<std::optional<TCandidate>> StartHeads;

        /// How many more heads may be passed over, and the start of the head the walk stopped at when none was left.
        ui64 SkipsLeft;
        std::optional<TKey> SkipLimitAt;

        TCandidate Make(const TConstPtr& p, const bool line) const {
            TKey effectiveStart = p->IndexKeyStart();
            if (effectiveStart < Left) {
                effectiveStart = Left;
            }
            return TCandidate{ .Portion = p, .EffectiveStart = std::move(effectiveStart), .End = p->IndexKeyEnd(), .Id = p->GetPortionId(),
                .Line = line };
        }

        /// Line portions come out whatever their state and are judged when taken: a held one cuts the window.
        void FillLine() {
            if (!LineHead && LineNext != Owner.Line.end()) {
                LineHead = Make(*LineNext, true);
                ++LineNext;
            }
        }

        /// A locked tree portion and the target become heads like any other and are passed over when their turn comes.
        /// Skipping them here would walk every locked portion of the level, however far beyond the window it starts.
        void FillStart(const size_t index) {
            auto& head = StartHeads[index];
            auto& next = StartNext[index];
            const TStartSorted& starts = Owner.TreeLevelAt(static_cast<ui8>(FIRST_TREE_LEVEL + index)).Starts;
            if (!head && next != starts.end()) {
                const TConstPtr& p = *next;
                ++next;
                head = Make(p, false);
                head->Skip = p->GetPortionId() == TargetId || IsLocked(p);
            }
        }

    public:
        TSweepCursors(const TSnapshotTiling& owner, const TKey& left, const ui64 targetId, TIsLocked isLocked)
            : Owner(owner)
            , Left(left)
            , TargetId(targetId)
            , IsLocked(isLocked)
            , LineNext(owner.Line.lower_bound(left))
            , SkipsLeft(owner.IdealSweepSteps())
        {
            for (ui8 level = FIRST_TREE_LEVEL; level <= Owner.Settings.TopLevel(); ++level) {
                const TTreeLevel& treeLevel = Owner.TreeLevelAt(level);
                StartNext.push_back(treeLevel.Starts.upper_bound(left));
                StartHeads.emplace_back();
                if (treeLevel.Portions.empty()) {
                    continue;
                }
                if (auto range = treeLevel.Tree.FindRange(left)) {
                    range.ForEachValue([&](const ui64 id) {
                        if (id != TargetId) {
                            const TConstPtr& p = Owner.Registry.at(id).Portion;
                            if (!IsLocked(p)) {
                                Stack.push_back(Make(p, false));
                            }
                        }
                        return true;
                    });
                }
            }
            std::sort(Stack.begin(), Stack.end(), SweepsBefore);
        }

        const std::optional<TKey>& GetSkipLimitAt() const {
            return SkipLimitAt;
        }

        /// The next candidate starting at or before the border, in sweep order; nothing when every remaining one starts
        /// beyond it.
        std::optional<TCandidate> Next(const TKey& right) {
            while (true) {
                TCandidate* best = nullptr;
                // The source of the least eligible head: -2 the stack, -1 the line, otherwise the index of a tree level.
                i64 source = 0;
                const auto offer = [&](TCandidate& candidate, const i64 from) {
                    if (!(right < candidate.EffectiveStart) && (!best || SweepsBefore(candidate, *best))) {
                        best = &candidate;
                        source = from;
                    }
                };
                if (StackNext < Stack.size()) {
                    offer(Stack[StackNext], -2);
                }
                FillLine();
                if (LineHead) {
                    offer(*LineHead, -1);
                }
                for (size_t index = 0; index < StartHeads.size(); ++index) {
                    FillStart(index);
                    if (StartHeads[index]) {
                        offer(*StartHeads[index], static_cast<i64>(index));
                    }
                }
                if (!best) {
                    return std::nullopt;
                }
                if (best->Skip) {
                    if (SkipsLeft == 0) {
                        SkipLimitAt = best->EffectiveStart;
                        return std::nullopt;
                    }
                    --SkipsLeft;
                    StartHeads[source].reset();
                    continue;
                }
                TCandidate taken = std::move(*best);
                if (source == -2) {
                    ++StackNext;
                } else if (source == -1) {
                    LineHead.reset();
                } else {
                    StartHeads[source].reset();
                }
                return taken;
            }
        }
    };

    /// How far the dry sweep behind IdealBytes goes: ideal_sweep_budgets snapshot byte budgets, saturating.
    ui64 IdealSweepLimit() const {
        const ui64 budget = Settings.SnapshotTaskBytes;
        const ui64 factor = Settings.IdealSweepBudgets;
        return budget > Max<ui64>() / factor ? Max<ui64>() : budget * factor;
    }

    /// The same cap in candidates: the byte cap alone lets the dry sweep walk tens of thousands of small portions.
    ui64 IdealSweepSteps() const {
        const ui64 budget = Settings.SnapshotTaskPortions;
        const ui64 factor = Settings.IdealSweepBudgets;
        return budget > Max<ui64>() / factor ? Max<ui64>() : budget * factor;
    }

    /// The window starts at the target, or at the first line portion the target intersects, and takes every unlocked
    /// portion of the line and of the tree levels that intersects it, in sweep order. A taken portion that reaches further
    /// right grows the window, so overlapping neighbours chain until a gap or the budget. The sweep stops at the first
    /// portion that does not fit or that another task holds, and the window is cut at its start: everything inside is
    /// absorbed whole, so the slice inside can enter the line, and the parts beyond are remainders placed as arrivals.
    /// No cut goes through a taken line portion: where one would, the window closes at the last key of the last taken
    /// line portion instead, so that no row that was in the line leaves it.
    /// A held line portion blocks the target when it covers the left border or is met before anything was taken, since
    /// the cut window would then hold nothing but a prefix of the target. When the portion that does not fit covers the left
    /// border itself and no line portion was taken, no cut leaves a non-empty window, so the window closes before the
    /// first line portion, or at the target's end without the line.
    /// Locked tree portions inside the window are passed over, up to as many as the dry sweep may consider; beyond that
    /// the window is cut too.
    std::optional<TWindow> SweepWindow(TTask& task, const TConstPtr& target, TIsLocked isLocked) const {
        const TKey start = target->IndexKeyStart();
        const TKey end = target->IndexKeyEnd();
        TWindow window{ .Left = start, .Right = end };
        std::optional<TKey> firstLineStart;
        if (const auto first = Line.lower_bound(start); first != Line.end() && !(end < (*first)->IndexKeyStart())) {
            firstLineStart = (*first)->IndexKeyStart();
            if (*firstLineStart < window.Left) {
                window.Left = *firstLineStart;
            }
            // A held line portion covering the left border blocks the target. Judged before the cursors are built:
            // behind one held line portion there may be thousands of blocked targets.
            if (!(window.Left < *firstLineStart) && !IsAvailable(*first, isLocked)) {
                return std::nullopt;
            }
        }
        TSweepCursors cursors(*this, window.Left, target->GetPortionId(), isLocked);
        bool neighbourTaken = false;
        std::optional<TKey> lineEnd;
        std::optional<TCandidate> overBudget;
        while (auto candidate = cursors.Next(window.Right)) {
            const TConstPtr& p = candidate->Portion;
            if (candidate->Line && !IsAvailable(p, isLocked)) {
                if (!neighbourTaken || !(window.Left < p->IndexKeyStart())) {
                    return std::nullopt;
                }
                window.Cut = p->IndexKeyStart();
                window.Complete = false;
                task.StopCause = EStopCause::Held;
                break;
            }
            if (!TryAppend(task, p, neighbourTaken)) {
                window.Cut = p->IndexKeyStart();
                window.Complete = false;
                overBudget = std::move(candidate);
                break;
            }
            if (candidate->Line) {
                window.LineTaken = true;
                if (!lineEnd || *lineEnd < candidate->End) {
                    lineEnd = candidate->End;
                }
            }
            if (window.Right < candidate->End) {
                window.Right = candidate->End;
            }
        }
        // Too many locked portions inside the window to pass over: the window is cut where the walk stopped, which is
        // as good a place as any, since everything that starts before it is taken or locked.
        if (!window.Cut && cursors.GetSkipLimitAt()) {
            if (!neighbourTaken) {
                return std::nullopt;
            }
            window.Cut = *cursors.GetSkipLimitAt();
            window.Complete = false;
            window.IdealCapped = true;
            task.StopCause = EStopCause::PortionsLimit;
        }
        // Sweep on without taking anything, to learn what the uncut window would cost. The walk is diagnostic, hence
        // the caps.
        window.IdealBytes = task.Bytes;
        if (overBudget) {
            const ui64 bytesLimit = IdealSweepLimit();
            const ui64 stepsLimit = IdealSweepSteps();
            ui64 steps = 0;
            TKey dryRight = window.Right;
            const auto consider = [&](const TCandidate& candidate) {
                ++steps;
                window.IdealBytes += candidate.Portion->GetTotalRawBytes();
                if (dryRight < candidate.End) {
                    dryRight = candidate.End;
                }
            };
            consider(*overBudget);
            while (const auto candidate = cursors.Next(dryRight)) {
                if (window.IdealBytes >= bytesLimit || steps >= stepsLimit) {
                    window.IdealCapped = true;
                    break;
                }
                if (candidate->Line && !IsAvailable(candidate->Portion, isLocked)) {
                    break;
                }
                consider(*candidate);
            }
            if (cursors.GetSkipLimitAt()) {
                window.IdealCapped = true;
            }
        }
        if (window.Cut && lineEnd && !(*lineEnd < *window.Cut)) {
            // The cut falls inside a taken line portion, at the start of a tree portion that did not fit or was passed
            // over. Cut there, and the rows of the line portion beyond it would leave the line with the remainder and
            // take S back to their snapshots. The window closes at the portion's last key instead; the portions left
            // out start before that key and go on overlapping the line, as tree portions may.
            window.Cut.reset();
            window.Right = *lineEnd;
        } else if (window.Cut && !(window.Left < *window.Cut)) {
            window.Cut.reset();
            if (firstLineStart && window.Left < *firstLineStart) {
                window.Cut = *firstLineStart;
            } else {
                window.Right = end;
            }
        }
        return window;
    }

    /// The window's borders as checkpoints: the slice inside is absorbed whole and enters the line; a cut window is a prefix.
    static void ApplyWindow(TTask& task, const TWindow& window) {
        task.CheckPoints.push_back(TCheckPoint{ .Key = window.Left, .KeyBelongsToLeft = false });
        if (window.Cut) {
            task.CheckPoints.push_back(TCheckPoint{ .Key = *window.Cut, .KeyBelongsToLeft = false });
        } else {
            task.CheckPoints.push_back(TCheckPoint{ .Key = window.Right, .KeyBelongsToLeft = true });
        }
        if (!window.Complete) {
            task.Reason = ETaskReason::AdvancePrefix;
        }
    }

    /// Drops cuts at the task's outer borders, which would produce empty slices, then sorts and deduplicates.
    static void FinalizeCheckPoints(TTask& task) {
        if (task.CheckPoints.empty()) {
            return;
        }
        TKey spanStart = task.Portions.front()->IndexKeyStart();
        TKey spanEnd = task.Portions.front()->IndexKeyEnd();
        for (const auto& p : task.Portions) {
            if (p->IndexKeyStart() < spanStart) {
                spanStart = p->IndexKeyStart();
            }
            if (spanEnd < p->IndexKeyEnd()) {
                spanEnd = p->IndexKeyEnd();
            }
        }
        std::vector<TCheckPoint> kept;
        for (const auto& cut : task.CheckPoints) {
            if (!cut.KeyBelongsToLeft && !(spanStart < cut.Key)) {
                continue;
            }
            if (cut.KeyBelongsToLeft && !(cut.Key < spanEnd)) {
                continue;
            }
            kept.push_back(cut);
        }
        std::sort(kept.begin(), kept.end());
        kept.erase(std::unique(kept.begin(), kept.end()), kept.end());
        task.CheckPoints = std::move(kept);
    }

    /// A normal-size target: the window swept from the target; a target with nothing to take is a metadata move, and the
    /// line is checked again when the move lands. The
    /// output carries the line's level when line portions were taken, so the slice inside the window enters the line
    /// whatever its snapshot; otherwise it keeps the target's level and the arrival rule admits the slice with the
    /// target's rows, old enough and free of the line.
    std::optional<TTask> ComposeLargeAdvance(const TConstPtr& target, const ui8 level, TIsLocked isLocked) const {
        TTask task;
        task.Kind = ETaskKind::Merge;
        task.Reason = ETaskReason::AdvanceMerge;
        task.SourceLevel = level;
        task.TargetLevel = level;
        Append(task, target);
        const auto window = SweepWindow(task, target, isLocked);
        if (!window) {
            return std::nullopt;
        }
        if (task.Portions.size() == 1) {
            task.Kind = ETaskKind::MetadataMove;
            task.Reason = ETaskReason::AdvanceMove;
            task.TargetLevel = LINE_LEVEL;
            return task;
        }
        if (window->LineTaken) {
            task.TargetLevel = LINE_LEVEL;
        }
        ApplyWindow(task, *window);
        FinalizeCheckPoints(task);
        task.IdealBytes = std::max(window->IdealBytes, task.Bytes);
        task.IdealCapped = window->IdealCapped;
        return task;
    }

    /// The nearest line portion to a range that intersects none: the successor in end-key order, then the predecessor.
    TConstPtr NearestLinePortion(const TKey& start, TIsLocked isLocked) const {
        const auto successor = Line.lower_bound(start);
        if (successor != Line.end() && IsAvailable(*successor, isLocked)) {
            return *successor;
        }
        if (successor != Line.begin()) {
            const auto predecessor = std::prev(successor);
            if (IsAvailable(*predecessor, isLocked)) {
                return *predecessor;
            }
        }
        return nullptr;
    }

    /// The nearest normal-size portion on any tree level: the successor with the smallest end key, then the
    /// predecessor with the largest end key.
    TConstPtr NearestTreePortion(const TKey& start, TIsLocked isLocked) const {
        TConstPtr successor;
        TConstPtr predecessor;
        const auto cmp = TByEndKey<TKey, TPortion>();
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            const auto& portions = TreeLevelAt(level).Portions;
            auto it = portions.lower_bound(start);
            for (auto s = it; s != portions.end(); ++s) {
                if (isLocked(*s)) {
                    continue;
                }
                if (!successor || cmp(*s, successor)) {
                    successor = *s;
                }
                break;
            }
            for (auto p = it; p != portions.begin();) {
                --p;
                if (isLocked(*p)) {
                    continue;
                }
                if (!predecessor || cmp(predecessor, *p)) {
                    predecessor = *p;
                }
                break;
            }
        }
        return successor ? successor : predecessor;
    }

    /// A table without any normal-size portion: the target with its nearest small portions in end-key order, successor
    /// and predecessor in turn, within the budget.
    void TakeNearestSmall(TTask& task, const TConstPtr& target, bool& neighbourTaken, TIsLocked isLocked) const {
        const auto self = Accumulator.find(target);
        YDB_LOG_VERIFY(self != Accumulator.end(), {"portion_id", target->GetPortionId()});
        auto successor = std::next(self);
        auto predecessor = self;
        bool more = true;
        while (more) {
            more = false;
            while (successor != Accumulator.end() && isLocked(*successor)) {
                ++successor;
            }
            if (successor != Accumulator.end()) {
                if (!TryAppend(task, *successor, neighbourTaken)) {
                    return;
                }
                ++successor;
                more = true;
            }
            while (predecessor != Accumulator.begin() && isLocked(*std::prev(predecessor))) {
                --predecessor;
            }
            if (predecessor != Accumulator.begin()) {
                --predecessor;
                if (!TryAppend(task, *predecessor, neighbourTaken)) {
                    return;
                }
                more = true;
            }
        }
    }

    /// A small target: the window swept from the target, line and tree portions alike; when nothing intersects, the
    /// nearest line portion without a separating cut, else the nearest normal-size portion on any level, else the nearest
    /// small portions; then the accumulator portions inside the task's span and before the cut, as many as fit.
    std::optional<TTask> ComposeSmallAdvance(const TConstPtr& target, TIsLocked isLocked) const {
        const TKey start = target->IndexKeyStart();
        const TKey end = target->IndexKeyEnd();
        TTask task;
        task.Kind = ETaskKind::Merge;
        task.Reason = ETaskReason::AdvanceMerge;
        task.SourceLevel = ACCUMULATOR_LEVEL;
        task.TargetLevel = LINE_LEVEL;
        Append(task, target);
        const auto window = SweepWindow(task, target, isLocked);
        if (!window) {
            return std::nullopt;
        }
        // Where the slice that enters the line ends when the window was cut: before the cut, or at the window's last key.
        std::optional<TKey> limit;
        std::optional<TKey> lastKey;
        if (task.Portions.size() > 1) {
            ApplyWindow(task, *window);
            limit = window->Cut;
            if (!window->Complete && !window->Cut) {
                lastKey = window->Right;
            }
        } else {
            bool neighbourTaken = false;
            if (!Line.empty()) {
                const TConstPtr neighbour = NearestLinePortion(start, isLocked);
                if (!neighbour) {
                    return std::nullopt;
                }
                Append(task, neighbour);
                neighbourTaken = true;
            } else if (const TConstPtr neighbour = NearestTreePortion(start, isLocked)) {
                Append(task, neighbour);
                neighbourTaken = true;
            } else {
                task.TargetLevel = ACCUMULATOR_LEVEL;
                TakeNearestSmall(task, target, neighbourTaken, isLocked);
                if (task.Portions.size() < 2) {
                    return std::nullopt;
                }
                task.IdealBytes = task.Bytes;
                return task;
            }
        }

        // The top-up below must not replace the reason the window was cut for.
        const EStopCause windowStop = task.StopCause;
        TKey spanStart = start;
        TKey spanEnd = end;
        for (const auto& p : task.Portions) {
            if (p->IndexKeyStart() < spanStart) {
                spanStart = p->IndexKeyStart();
            }
            if (spanEnd < p->IndexKeyEnd()) {
                spanEnd = p->IndexKeyEnd();
            }
        }
        for (auto it = Accumulator.lower_bound(spanStart); it != Accumulator.end() && !(spanEnd < (*it)->IndexKeyEnd()); ++it) {
            const TConstPtr& p = *it;
            if (IsFull(task) || (limit && !(p->IndexKeyEnd() < *limit)) || (lastKey && *lastKey < p->IndexKeyEnd())) {
                break;
            }
            if (p == target || p->IndexKeyStart() < spanStart || isLocked(p)) {
                continue;
            }
            if (!FitsBudget(task, *p)) {
                break;
            }
            Append(task, p);
        }
        if (windowStop != EStopCause::Exhausted) {
            task.StopCause = windowStop;
        }
        FinalizeCheckPoints(task);
        task.IdealBytes = std::max(window->IdealBytes, task.Bytes);
        task.IdealCapped = window->IdealCapped;
        return task;
    }

    void HandOut(const TTask& task) {
        TTouchedLevels touched;
        for (const auto& p : task.Portions) {
            HandOut(p->GetPortionId(), task.Kind == ETaskKind::MetadataMove, touched);
        }
        RefreshCounters(touched);
        const TOptimizationPriority floor = TOptimizationPriority::Optimization(1);
        const TOptimizationPriority& priority = floor < task.Priority ? task.Priority : floor;
        if (!PendingPriority || *PendingPriority < priority) {
            PendingPriority = priority;
        }
    }

    /// The line and Outside keep a handed-out input; every other structure drops it.
    void HandOut(const ui64 id, const bool moving, TTouchedLevels& touched) {
        auto& entry = Registry.at(id);
        YDB_LOG_VERIFY(!entry.HandedOut, {"portion_id", id}, {"reason", "tiling-s_handed_out_twice"});
        entry.HandedOut = true;
        entry.Moving = moving;
        YDB_LOG_VERIFY(HandedOut.emplace(id, entry.Portion).second, {"portion_id", id});
        if (entry.Level != LINE_LEVEL) {
            YDB_LOG_VERIFY(OutsideUnlocked.erase(entry.Portion), {"portion_id", id});
            Detach(entry.Portion, entry.Level);
            touched.set(entry.Level);
        }
    }

    void Restore(const ui64 id, TTouchedLevels& touched) {
        auto& entry = Registry.at(id);
        YDB_LOG_VERIFY(entry.HandedOut, {"portion_id", id}, {"reason", "tiling-s_restore_not_handed_out"});
        entry.HandedOut = false;
        entry.Moving = false;
        YDB_LOG_VERIFY(HandedOut.erase(id), {"portion_id", id});
        ForgetPendingPriorityWhenIdle();
        if (entry.Level != LINE_LEVEL) {
            YDB_LOG_VERIFY(OutsideUnlocked.insert(entry.Portion).second, {"portion_id", id});
            Attach(entry.Portion, entry.Level);
            touched.set(entry.Level);
        }
    }

    void ForgetPendingPriorityWhenIdle() {
        if (HandedOut.empty()) {
            PendingPriority.reset();
        }
    }

    void Attach(const TPtr& p, const ui8 level) {
        const ui64 id = p->GetPortionId();
        switch (level) {
            case ACCUMULATOR_LEVEL:
                YDB_LOG_VERIFY(Accumulator.insert(p).second, {"portion_id", id});
                break;
            case LINE_LEVEL:
                YDB_LOG_VERIFY(Line.insert(p).second, {"portion_id", id});
                break;
            default: {
                auto& treeLevel = TreeLevelAt(level);
                YDB_LOG_VERIFY(treeLevel.Portions.insert(p).second, {"portion_id", id});
                YDB_LOG_VERIFY(treeLevel.Starts.insert(p).second, {"portion_id", id});
                treeLevel.Tree.Add(id, p->IndexKeyStart(), p->IndexKeyEnd());
                break;
            }
        }
    }

    void Detach(const TConstPtr& p, const ui8 level) {
        const ui64 id = p->GetPortionId();
        switch (level) {
            case ACCUMULATOR_LEVEL:
                YDB_LOG_VERIFY(Accumulator.erase(p), {"portion_id", id});
                break;
            case LINE_LEVEL:
                YDB_LOG_VERIFY(Line.erase(p), {"portion_id", id});
                break;
            default: {
                auto& treeLevel = TreeLevelAt(level);
                YDB_LOG_VERIFY(treeLevel.Portions.erase(p), {"portion_id", id});
                YDB_LOG_VERIFY(treeLevel.Starts.erase(p), {"portion_id", id});
                treeLevel.Tree.Remove(id);
                break;
            }
        }
    }

    /// Height and overload of the touched units, then the planner's highest level in the shared tiling category, which
    /// the gap rule and the node back-off read. Once per batch: a task's inputs leave their unit in one step.
    void RefreshCounters(const TTouchedLevels& touched) const {
        if (touched.none()) {
            return;
        }
        for (ui32 level = 0; level <= Settings.TopLevel(); ++level) {
            if (touched.test(level)) {
                RefreshLevelCounters(static_cast<ui8>(level));
            }
        }
        PublishHighestLevel();
    }

    void RefreshLevelCounters(const ui8 level) const {
        const auto& counters = LevelCounters(level);
        if (level == ACCUMULATOR_LEVEL) {
            const auto priority = AccumulatorPriority();
            counters.Portions->SetHeight(Accumulator.size());
            counters.Portions->SetOverload(priority ? priority->GetLevel() : 0);
        } else if (level == LINE_LEVEL) {
            counters.Portions->SetHeight(Line.size());
            counters.Portions->SetOverload(0);
        } else {
            const auto priority = LevelPriority(level);
            counters.Portions->SetHeight(GetHeight(level));
            counters.Portions->SetOverload(priority ? priority->GetLevel() : 0);
        }
    }

    /// The planner's delay bucket, then its highest source level in the shared tiling category; the delay source moves
    /// with the clock, so this runs on clock updates as well as on portion changes.
    void PublishHighestLevel() const {
        Counters.DelayBuckets->Set(GetDelayBucket());
        const auto highest = GetTaskPriority();
        Counters.GetTilingCounters().Portions->SetOverload(highest ? highest->GetLevel() : 0);
    }

    bool IsOldEnough(const TPortion& p) const {
        return Y && !(*Y < p.RecordSnapshotMin());
    }

    bool IntersectsLine(const TPortion& p) const {
        return IntersectsLine(p.IndexKeyStart(), p.IndexKeyEnd());
    }

    bool IntersectsLine(const TKey& start, const TKey& end) const {
        return IntersectsDisjointSet(Line, start, end);
    }

    /// For a set of pairwise disjoint portions the first one ending at or after the start is the only candidate.
    static bool IntersectsDisjointSet(const TEndSorted& portions, const TKey& start, const TKey& end) {
        const auto it = portions.lower_bound(start);
        return it != portions.end() && !(end < (*it)->IndexKeyStart());
    }

    /// The arrival rule: a portion sent to the line that is free of it enters it; a small portion goes to the
    /// accumulator; a portion old enough and free of the line enters it; the rest go to a tree level by width.
    void Place(const TPtr& p, TTouchedLevels& touched) {
        // A portion arrives with the line's level as a committed metadata move or as the output of an advance that took
        // line portions.
        const bool sentToLine = p->GetCompactionLevel() == LINE_LEVEL;
        ui8 level = ACCUMULATOR_LEVEL;
        if (sentToLine && !IntersectsLine(*p)) {
            level = LINE_LEVEL;
        } else if (IsSmall(*p)) {
            level = ACCUMULATOR_LEVEL;
        } else if (IsOldEnough(*p) && !IntersectsLine(*p)) {
            level = LINE_LEVEL;
        } else {
            level = ChooseTreeLevel(*p);
        }
        // The engine commits a move as a removal and then an addition of the same portion.
        if (CommittingMove == p->GetPortionId()) {
            (level == LINE_LEVEL ? Counters.AdvanceMoveLanded : Counters.AdvanceMoveReturned)->Inc();
        }
        CommittingMove.reset();
        // The advance's scan resumes past this arrival only when it cannot free a blocked target: one that sorts before
        // the position is a target the scan has not judged, one in the line may be the neighbour a small target lacked.
        if (AdvanceScanFrom && (level == LINE_LEVEL || TBySnapshot<TPortion>()(p, *AdvanceScanFrom))) {
            ResetAdvanceScan();
        }
        Insert(p, level, touched);
    }

    /// The descent by width: start at the top, stay on level k when the portion is wider than the threshold against level
    /// k - 1, otherwise descend; an empty level has width zero; level 2 is where the descent stops.
    ui8 ChooseTreeLevel(const TPortion& p) const {
        for (ui8 level = Settings.TopLevel(); level > FIRST_TREE_LEVEL; --level) {
            if (Width(p, TreeLevelAt(level - 1)) > Settings.WidthThreshold) {
                return level;
            }
        }
        return FIRST_TREE_LEVEL;
    }

    /// The greedy maximum non-intersecting subset of the level's portions that intersect p, in end-key order: the portions
    /// ending inside p's range, then the stack covering p's end key, with an early exit above the threshold T. Every
    /// skipped portion covers the last kept end key, so at most (T + 1) * (H + 1) + H portions are examined, H being the
    /// level's height.
    ui64 Width(const TPortion& p, const TTreeLevel& level, ui64* examined = nullptr) const {
        const TKey start = p.IndexKeyStart();
        const TKey end = p.IndexKeyEnd();
        ui64 kept = 0;
        ui64 seen = 0;
        std::optional<TKey> lastKeptEnd;
        const auto consider = [&](const TPortion& candidate) {
            ++seen;
            if (!lastKeptEnd || *lastKeptEnd < candidate.IndexKeyStart()) {
                lastKeptEnd = candidate.IndexKeyEnd();
                ++kept;
            }
            return kept > Settings.WidthThreshold;
        };
        for (auto it = level.Portions.lower_bound(start); it != level.Portions.end() && !(end < (*it)->IndexKeyEnd()); ++it) {
            if (consider(**it)) {
                break;
            }
        }
        if (kept <= Settings.WidthThreshold) {
            std::vector<TConstPtr> tail;
            auto range = level.Tree.FindRange(end);
            if (range) {
                range.ForEachValue([&](const ui64 id) {
                    const auto& candidate = Registry.at(id).Portion;
                    if (end < candidate->IndexKeyEnd()) {
                        tail.push_back(candidate);
                    }
                    return true;
                });
            }
            std::sort(tail.begin(), tail.end(), TByEndKey<TKey, TPortion>());
            for (const auto& candidate : tail) {
                if (consider(*candidate)) {
                    break;
                }
            }
        }
        if (examined) {
            *examined = seen;
        }
        return kept;
    }

    /// Bootstrap: small portions to the accumulator, the rest in snapshot order into the line until the first one that
    /// does not fit, then the tree levels.
    void InitialAddPortions(const std::vector<TPtr>& add, TTouchedLevels& touched) {
        std::vector<TPtr> large;
        for (const auto& p : add) {
            if (!IsTracked(*p)) {
                continue;
            }
            if (IsSmall(*p)) {
                Insert(p, ACCUMULATOR_LEVEL, touched);
            } else {
                large.push_back(p);
            }
        }
        std::sort(large.begin(), large.end(), TBySnapshot<TPortion>());
        bool stopped = false;
        std::vector<TPtr> rest;
        for (const auto& p : large) {
            if (!stopped && !IntersectsLine(*p)) {
                Insert(p, LINE_LEVEL, touched);
                Y = p->RecordSnapshotMin();
            } else {
                stopped = true;
                rest.push_back(p);
            }
        }
        FillTreeLevelsAtBootstrap(std::move(rest), touched);
    }

    /// Bootstrap of the tree levels: for each level from 2 up, seed a non-intersecting layer in snapshot order, then admit
    /// every remaining portion at most the threshold wide against that level; the rest go up. Portions left after the
    /// top level stay on it and show as its height.
    void FillTreeLevelsAtBootstrap(std::vector<TPtr> rest, TTouchedLevels& touched) {
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel() && !rest.empty(); ++level) {
            const auto& treeLevel = TreeLevelAt(level);
            std::vector<TPtr> skipped;
            for (const auto& p : rest) {
                if (!IntersectsDisjointSet(treeLevel.Portions, p->IndexKeyStart(), p->IndexKeyEnd())) {
                    Insert(p, level, touched);
                } else {
                    skipped.push_back(p);
                }
            }
            std::vector<TPtr> next;
            for (const auto& p : skipped) {
                if (Width(*p, treeLevel) <= Settings.WidthThreshold) {
                    Insert(p, level, touched);
                } else {
                    next.push_back(p);
                }
            }
            if (level == Settings.TopLevel()) {
                for (const auto& p : next) {
                    Insert(p, level, touched);
                }
                next.clear();
            }
            rest = std::move(next);
        }
    }

    void Insert(const TPtr& p, const ui8 level, TTouchedLevels& touched) {
        const ui64 id = p->GetPortionId();
        YDB_LOG_VERIFY(Registry.emplace(id, TEntry{ .Portion = p, .Level = level }).second, {"portion_id", id});
        Attach(p, level);
        touched.set(level);
        if (level != LINE_LEVEL) {
            YDB_LOG_VERIFY(Outside.insert(p).second, {"portion_id", id});
            YDB_LOG_VERIFY(OutsideUnlocked.insert(p).second, {"portion_id", id});
        }
        if constexpr (std::is_same_v<TPortion, NOlap::TPortionInfo>) {
            LevelCounters(level).Portions->AddPortion(p);
        }
    }

    void Erase(const typename THashMap<ui64, TEntry>::iterator it, TTouchedLevels& touched) {
        const TEntry entry = it->second;
        Registry.erase(it);
        const TConstPtr p = entry.Portion;
        const ui64 id = p->GetPortionId();
        CommittingMove = entry.Moving ? std::optional<ui64>(id) : std::nullopt;
        if (entry.Level != LINE_LEVEL) {
            YDB_LOG_VERIFY(Outside.erase(p), {"portion_id", id});
            if (!entry.HandedOut) {
                YDB_LOG_VERIFY(OutsideUnlocked.erase(p), {"portion_id", id});
            }
        }
        if (entry.HandedOut) {
            YDB_LOG_VERIFY(HandedOut.erase(id), {"portion_id", id});
            ForgetPendingPriorityWhenIdle();
        }
        if (!entry.HandedOut || entry.Level == LINE_LEVEL) {
            Detach(p, entry.Level);
            touched.set(entry.Level);
        }
        if constexpr (std::is_same_v<TPortion, NOlap::TPortionInfo>) {
            LevelCounters(entry.Level).Portions->RemovePortion(p);
        }
    }
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
