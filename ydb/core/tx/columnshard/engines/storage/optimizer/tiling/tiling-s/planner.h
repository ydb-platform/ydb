#pragma once

#include "advance.h"
#include "layout.h"
#include "placement.h"
#include "settings.h"
#include "tasks.h"

#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/counters.h>

#include <ydb/library/conclusion/status.h>

#include <library/cpp/json/writer/json_value.h>
#include <util/generic/hash.h>
#include <util/generic/noncopyable.h>

#include <concepts>
#include <optional>
#include <utility>
#include <vector>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

/// The node's time as a snapshot, supplied by the adapter; SettledBefore is Now minus the settle time.
template <std::totally_ordered TSnapshot>
struct TClock {
    /// The engine's snapshot has no default constructor but a Zero(); the tests use plain integers. Before the adapter
    /// sets the clock no real snapshot is settled, so the advance has no target.
    static TSnapshot Origin();

    TSnapshot Now = Origin();
    TSnapshot SettledBefore = Origin();
};

/// The tiling-s planner: decides which compaction task a shard runs next. Its parts:
///  - TLayout, layout.h: the portions of the shard in three kinds of units, the accumulator, the line and the tree
///    levels, with S, the compacted snapshot, the oldest RecordSnapshotMin outside the line;
///  - TPlacement, placement.h: the unit an arriving portion goes to, with Y, the placement threshold;
///  - TUnitComposer, tasks.h: the task of a tree level or of the accumulator;
///  - TAdvanceComposer, advance.h: the advance, which moves S forward by merging the oldest portion outside the line,
///    its target, into the line.
/// The planner itself holds the policy: which units are sources of tasks and how urgent each is, how the shards of a
/// node share the compaction slots, and when the advance runs.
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
class TSnapshotTiling: TNonCopyable {
public:
    using TPtr = typename TPortion::TPtr;
    using TConstPtr = typename TPortion::TConstPtr;
    using TSettings = TSnapshotTilingSettings;
    using TClock = NSnapshotTiling::TClock<TSnapshot>;
    using TLayout = NSnapshotTiling::TLayout<TKey, TPortion>;
    using TPlacement = NSnapshotTiling::TPlacement<TKey, TPortion, TSnapshot>;
    using TTask = NSnapshotTiling::TTask<TKey, TPortion>;
    using TIsLocked = NSnapshotTiling::TIsLocked<TPortion>;

    TSnapshotTiling(TSettings settings, const NTiling::TCounters& counters);
    const TLayout& GetLayout() const;
    const TPlacement& GetPlacement() const;

    /// Engine entry point: one batch of removals and additions. The first batch is the bootstrap load.
    void ModifyPortions(const std::vector<TPtr>& add, const std::vector<TConstPtr>& remove);

    /// The advance as a source moves with the clock, so the node's overload level is published again. The targets that
    /// the scan found blocked are asked again once per retry period, stalled or not: a lock released without a portion
    /// change leaves no other trace.
    void UpdateClock(const TClock& clock);

    /// Handed-out inputs that are no longer locked and that the engine has not removed belong to an aborted task: restore
    /// them. Runs at the start of every task request, the only call where the engine passes its locks.
    void Resync(TIsLocked isLocked);

    /// The next task of the most urgent source at its trigger: a tree level, the accumulator, or the advance once S lags
    /// the clock by the delay trigger or a forced compaction asks for it. The sources are tried in priority order until
    /// one composes a task, which is handed out at once.
    std::optional<TTask> TakeNextTask(TIsLocked isLocked);

    /// The advance whatever the lag of S: the oldest settled, unlocked portion outside the line, composed into one task
    /// and handed out at once. For the tests; the engine takes the advance through TakeNextTask.
    std::optional<TTask> TakeAdvanceTask(TIsLocked isLocked);

    /// Whether the oldest unlocked portion outside the line is settled: the advance has a target to ask about.
    bool HasAdvanceTarget() const;
    bool IsAdvanceStalled() const;

    /// The highest priority among the sources at or above their triggers, the lag of S included; nothing when none is.
    /// An advance by delay buckets that yields to other shards is not counted: the shard has nothing to ask a slot for.
    std::optional<TOptimizationPriority> GetTaskPriority() const;

    /// The delay bucket this planner reports to the node: 0 for a lag of S below the trigger, n for a lag in
    /// [trigger * 2^(n-1), trigger * 2^n), the last bucket open-ended. Also 0 when the advance does not go by buckets or
    /// cannot act on its lag, stalled or without a settled target: a bucket nobody works on would make every other
    /// shard of the node yield to it.
    ui32 GetDelayBucket() const;

    /// The priority the shard schedules by: the highest source priority, or at least the one remembered from the running
    /// tasks, so that the scheduling pass after an abort still leads to a task request, which restores the inputs.
    std::optional<TOptimizationPriority> GetSchedulingPriority() const;

    /// Inputs of running tasks do not count: a level or the accumulator at its overload edge, or S lagging the clock by
    /// the delay overload when one is set.
    bool IsOverloaded() const;

    /// A forced compaction (ALTER TABLE ... COMPACT) puts the marker at the snapshot of its request: while the marker is
    /// there the advance is a source for the targets at or below it whatever the delay trigger, and the gap rule does not
    /// hold it back. The same operation again is a retry and changes nothing, also after its end; another operation
    /// moves the marker.
    void StartForcedCompaction(const ui64 operationId, const TSnapshot& marker);

    /// The request is answered: back to the settings. The requester ends the mode, not the planner, because the request
    /// may wait for more than compaction and get new portions below the marker meanwhile, as a CASCADE rewrite does.
    void FinishForcedCompaction();

    /// Whether the forced compaction has work left: a portion outside the line at or below the marker, inputs of running
    /// tasks included; a lone small portion has nothing to merge with and does not count. Not to be asked in the middle
    /// of a batch of changes, where a task's inputs may be gone while its outputs are still to come.
    bool NeedsForcedCompaction() const;
    const std::optional<TSnapshot>& GetForcedMarker() const;

    /// S includes inputs of running tasks and is empty when the table is settled.
    std::optional<TSnapshot> GetCompactedSnapshot() const;

    /// A table whose only portion is small has nothing to merge it with, so it counts as settled. Otherwise its lag would
    /// grow without bound, mark the shard overloaded and, through the gap rule, hold back every other shard of the node.
    bool IsLoneSmallTable() const;

    /// Nothing is outside the line, or the table is a lone small portion.
    bool IsSettled() const;

    /// S for scheduling: the oldest portion outside the line that no task holds; nothing when there is none.
    std::optional<TSnapshot> GetSchedulingCompactedSnapshot() const;

    /// The lag of the scheduling S behind the clock, in seconds; zero when nothing unlocked is outside the line.
    ui64 GetDelaySeconds() const;

    /// Y, see TPlacement.
    const std::optional<TSnapshot>& GetPlacementThreshold() const;
    void RaisePlacementThreshold(const TSnapshot& snapshot);

    /// Structural invariants; the tests check them after every step.
    TConclusionStatus CheckInvariants() const;

    NJson::TJsonValue SerializeToJsonVisual() const;

private:
    TSettings Settings;
    const NTiling::TCounters& Counters;
    TLayout Layout;
    /// Refers to Settings and Layout above, which is why a planner is neither copied nor moved.
    TPlacement Placement;
    /// The highest priority of the tasks handed out since the set was last empty, at least level 0 with weight 1, since
    /// a task of TakeAdvanceTask has none of its own; empty exactly when nothing is handed out.
    std::optional<TOptimizationPriority> PendingPriority;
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
    /// one retry period after the position was first saved.
    std::optional<TConstPtr> AdvanceScanFrom;
    TSnapshot AdvanceScanSince = TClock::Origin();

    const NTiling::TLevelCounters& LevelCounters(const ui8 level) const;
    void AddPortion(const TPtr& p);
    void RemovePortion(const TConstPtr& p);

    /// An arriving portion goes where the arrival rule sends it.
    void Place(const TPtr& p);
    void Insert(const TPtr& p, const ui8 level);
    void ResetAdvanceScan();
    void SaveAdvanceScan(const TConstPtr& position);

    /// An advance that was asked for a task and could compose none, every settled target being blocked by held inputs,
    /// stops counting as a source and as overload until a portion changes, an input is restored or the retry period
    /// passes. Otherwise a lag it cannot act on would keep the node's critical bucket raised, and the gap rule would hold
    /// back every other shard of the node.
    void StallAdvance();
    void UnstallAdvance();

    /// The answers of the engine's locks manager, kept for one request: the lock state is fixed within it, the same
    /// portion is asked about many times, and every answer is a walk over the process locks.
    class TLockMemo {
        const TIsLocked IsLocked;
        mutable THashMap<ui64, bool> Answers;

    public:
        explicit TLockMemo(TIsLocked isLocked);
        bool operator()(const TConstPtr& p) const;
    };

    /// Levels 1 to 10 from the trigger to the overload edge, both inclusive; at and above the edge the unit is critical,
    /// level 10, with the raw count as the weight, so that the heavier backlog ranks first.
    static TOptimizationPriority NormalizePriority(const ui64 trigger, const ui64 overload, const ui64 value);
    std::optional<TOptimizationPriority> LevelPriority(const ui8 level) const;
    std::optional<TOptimizationPriority> AccumulatorPriority() const;

    /// Plan steps are milliseconds in the engine's snapshot; the tests use plain integers and read them as seconds.
    static ui64 SnapshotDistanceSeconds(const TSnapshot& from, const TSnapshot& to);
    bool IsForcedTarget(const TConstPtr& p) const;

    /// Whether S lags the clock by the delay trigger; never without one.
    bool IsDelayTriggered() const;

    /// The advance as a source, while it is not stalled and has a settled target. With a delay overload: from the delay
    /// trigger on, rising linearly from level 1 to critical at the overload. With a trigger alone: from the trigger on,
    /// level 0, below every other source at its trigger, with the delay bucket as its weight, so that among the shards
    /// that ask a slot for nothing else the one furthest behind goes first. Under a forced compaction it is a source
    /// without the trigger too, at level 1, while its target is at or below the marker.
    std::optional<TOptimizationPriority> AdvancePriority() const;

    /// Whether the advance, when not forced, goes by the delay buckets: a delay trigger without a delay overload.
    bool AdvancesByBuckets() const;

    /// The gap rule for the advance by buckets. The buckets continue the scale of the overload levels downwards, the
    /// node's highest bucket right under level 0, so with the default gap of 3: when no shard of the node has a source at
    /// its trigger, the three highest buckets advance; with level 1 somewhere, the two highest; with level 2, the
    /// highest; with level 3 or more, none.
    bool IsBucketAdvanceHeldBack() const;

    /// A source at its trigger.
    struct TSource {
        TOptimizationPriority Priority;
        /// A tree level, ACCUMULATOR_LEVEL, or LINE_LEVEL for the advance.
        ui8 Level = 0;
    };

    /// One task request: the engine's locks, the node's overload level, read once, and whether the gap rule held a
    /// source back.
    struct TRequest {
        const TIsLocked IsLocked;
        const i64 NodeOverloadLevel;
        bool HeldBack = false;
    };

    /// The sources at their triggers, the most urgent first; at equal priorities the tree levels from the bottom, then
    /// the accumulator, then the advance. The advance by delay buckets has level 0, below every other source at its
    /// trigger.
    std::vector<TSource> CollectSources() const;

    /// The node gap rule: a source more than the gap below the node's highest overload level is held back.
    bool IsBelowGap(const TOptimizationPriority& priority, const TRequest& request) const;

    /// The same for the advance, which by delay buckets has its own reading of the gap.
    bool IsAdvanceBelowGap(const TOptimizationPriority& priority, const TRequest& request) const;

    /// A task of a tree level or of the accumulator. A source below the node's gap is not composed.
    std::optional<TTask> TakeFromUnit(const TSource& source, TRequest& request);

    /// The advance as a source. The gap rule does not hold back a forced compaction, so it is asked twice: about the
    /// oldest target before the scan, and about the target the scan settled on, which may lie beyond the marker.
    std::optional<TTask> TakeFromAdvance(const TSource& source, TRequest& request);

    /// The advance task and its target, not yet handed out: the oldest settled, unlocked portion outside the line whose
    /// composition succeeds; with forcedOnly, at or below the marker of the forced compaction. The scan resumes from
    /// AdvanceScanFrom.
    std::optional<std::pair<TTask, TConstPtr>> BuildAdvanceTask(TIsLocked isLocked, const bool forcedOnly);

    /// The task leaves the planner: its inputs are handed out. An advance also raises the placement threshold to its
    /// target.
    void Issue(const TTask& task, const TConstPtr& advanceTarget = nullptr);
    void HandOut(const TTask& task);
    void ForgetPendingPriorityWhenIdle();

    /// Height and overload of the units changed since the last call, then the planner's highest level in the shared
    /// tiling category, which the gap rule and the node back-off read. Once per batch: a task's inputs leave their unit
    /// in one step.
    void RefreshCounters();
    void RefreshLevelCounters(const ui8 level) const;

    /// The planner's delay bucket, then its highest source level in the shared tiling category; the delay source moves
    /// with the clock, so this runs on clock updates as well as on portion changes.
    void PublishHighestLevel() const;
    void RecordAdvance(const TTask& task) const;
    void RecordStop(const TTask& task) const;
    const NTiling::TTaskStopCounters& StopCountersFor(const TTask& task) const;
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling

#include "planner-inl.h"
