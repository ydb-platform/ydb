#pragma once

#include "advance.h"
#include "layout.h"
#include "placement.h"
#include "settings.h"
#include "tasks.h"

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>
#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/counters.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/status.h>

#include <library/cpp/json/writer/json_value.h>
#include <util/generic/hash.h>
#include <util/generic/noncopyable.h>
#include <util/string/builder.h>

#include <algorithm>
#include <concepts>
#include <iterator>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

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

    TSnapshotTiling(TSettings settings, const NTiling::TCounters& counters)
        : Settings(std::move(settings))
        , Counters(counters)
        , Layout(Settings.TopLevel())
        , Placement(Settings, Layout)
    {
        const auto status = Settings.Validate();
        YDB_LOG_VERIFY(status.IsSuccess(), {"error", status.GetErrorMessage()});
    }

    const TLayout& GetLayout() const {
        return Layout;
    }

    const TPlacement& GetPlacement() const {
        return Placement;
    }

    /// Engine entry point: one batch of removals and additions. The first batch is the bootstrap load.
    void ModifyPortions(const std::vector<TPtr>& add, const std::vector<TConstPtr>& remove) {
        UnstallAdvance();
        for (const auto& p : remove) {
            RemovePortion(p);
        }
        if (FirstLoad) {
            FirstLoad = false;
            Placement.Bootstrap(add, [this](const TPtr& p, const ui8 level) {
                Insert(p, level);
            });
        } else {
            for (const auto& p : add) {
                AddPortion(p);
            }
        }
        RefreshCounters();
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
        for (const auto& [id, p] : Layout.GetHandedOut()) {
            if (!isLocked(p)) {
                restore.push_back(id);
            }
        }
        if (restore.empty()) {
            return;
        }
        for (const ui64 id : restore) {
            Layout.Restore(id);
        }
        ForgetPendingPriorityWhenIdle();
        RefreshCounters();
        UnstallAdvance();
        ResetAdvanceScan();
    }

    /// The next task of the most urgent source at its trigger: a tree level, the accumulator, or the advance once S lags
    /// the clock by the delay trigger or a forced compaction asks for it. The sources are tried in priority order until
    /// one composes a task, which is handed out at once.
    std::optional<TTask> TakeNextTask(TIsLocked isLocked) {
        const TLockMemo memo(isLocked);
        const TIsLocked cached(memo);
        Resync(cached);
        const std::vector<TSource> sources = CollectSources();
        TRequest request{ .IsLocked = cached, .NodeOverloadLevel = Counters.GetTilingCounters().Portions->GetMaxOverloadLevel() };
        for (const TSource& source : sources) {
            auto task = source.Level == LINE_LEVEL ? TakeFromAdvance(source, request) : TakeFromUnit(source, request);
            if (task) {
                return task;
            }
        }
        if (request.HeldBack) {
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
        Issue(advance->first, advance->second);
        return std::move(advance->first);
    }

    /// Whether the oldest unlocked portion outside the line is settled: the advance has a target to ask about.
    bool HasAdvanceTarget() const {
        const auto& targets = Layout.GetOutsideUnlocked();
        return !IsLoneSmallTable() && !targets.empty() && !(Clock.SettledBefore < (*targets.begin())->RecordSnapshotMin());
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
            const bool yields = AdvancesByBuckets() && !IsForcedTarget(*Layout.GetOutsideUnlocked().begin()) && IsBucketAdvanceHeldBack();
            if (!yields) {
                consider(advance);
            }
        }
        return best;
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
        if (Layout.GetAccumulator().size() >= Settings.AccumulatorOverloadPortions) {
            return true;
        }
        if (const auto advance = AdvancePriority(); advance && advance->IsCritical()) {
            return true;
        }
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            if (Layout.GetHeight(level) >= Settings.OverloadHeight) {
                return true;
            }
        }
        return false;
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
        return ForcedMarker && !IsSettledForForcedRequest() && !(*ForcedMarker < (*Layout.GetOutside().begin())->RecordSnapshotMin());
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
        return (*Layout.GetOutside().begin())->RecordSnapshotMin();
    }

    /// A table whose only portion is small has nothing to merge it with, so it counts as settled. Otherwise its lag would
    /// grow without bound, mark the shard overloaded and, through the gap rule, hold back every other shard of the node.
    bool IsLoneSmallTable() const {
        const auto& registry = Layout.GetRegistry();
        return Layout.GetLine().empty() && registry.size() == 1 && Placement.IsSmall(*registry.begin()->second.Portion);
    }

    /// Nothing is outside the line, or the table is a lone small portion.
    bool IsSettledForForcedRequest() const {
        return Layout.GetOutside().empty() || IsLoneSmallTable();
    }

    /// S for scheduling: the oldest portion outside the line that no task holds; nothing when there is none.
    std::optional<TSnapshot> GetSchedulingCompactedSnapshot() const {
        if (Layout.GetOutsideUnlocked().empty() || IsLoneSmallTable()) {
            return std::nullopt;
        }
        return (*Layout.GetOutsideUnlocked().begin())->RecordSnapshotMin();
    }

    /// The lag of the scheduling S behind the clock, in seconds; zero when nothing unlocked is outside the line.
    ui64 GetDelaySeconds() const {
        const auto s = GetSchedulingCompactedSnapshot();
        if (!s || !(*s < Clock.Now)) {
            return 0;
        }
        return SnapshotDistanceSeconds(*s, Clock.Now);
    }

    /// Y, see TPlacement.
    const std::optional<TSnapshot>& GetPlacementThreshold() const {
        return Placement.GetThreshold();
    }

    void RaisePlacementThreshold(const TSnapshot& snapshot) {
        Placement.RaiseThreshold(snapshot);
    }

    /// Structural invariants; the tests check them after every step.
    TConclusionStatus CheckInvariants() const {
        if (const auto status = Layout.CheckInvariants(); status.IsFail()) {
            return status;
        }
        if (PendingPriority.has_value() != !Layout.GetHandedOut().empty()) {
            return TConclusionStatus::Fail(TStringBuilder()
                                           << "remembered priority and handed-out set disagree: " << Layout.GetHandedOut().size()
                                           << " handed out, priority " << (PendingPriority ? PendingPriority->DebugString() : "none"));
        }
        return TConclusionStatus::Success();
    }

    NJson::TJsonValue SerializeToJsonVisual() const {
        NJson::TJsonValue result(NJson::JSON_MAP);
        result.InsertValue("accumulator", Layout.GetAccumulator().size());
        result.InsertValue("line", Layout.GetLine().size());
        NJson::TJsonValue levels(NJson::JSON_ARRAY);
        for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
            NJson::TJsonValue item(NJson::JSON_MAP);
            item.InsertValue("level", (ui64)level);
            item.InsertValue("portions", Layout.GetTreeLevel(level).Portions.size());
            item.InsertValue("height", (ui64)std::max<i32>(0, Layout.GetTreeLevel(level).Tree.GetMaxCount()));
            levels.AppendValue(std::move(item));
        }
        result.InsertValue("levels", std::move(levels));
        result.InsertValue("outside", Layout.GetOutside().size());
        result.InsertValue("handed_out", Layout.GetHandedOut().size());
        result.InsertValue("pending_priority", PendingPriority ? PendingPriority->DebugString() : TString("none"));
        const auto forced = GetForcedCompactedSnapshot();
        const auto scheduling = GetSchedulingCompactedSnapshot();
        result.InsertValue("s_forced", forced ? TString(TStringBuilder() << *forced) : TString("none"));
        result.InsertValue("s_scheduling", scheduling ? TString(TStringBuilder() << *scheduling) : TString("none"));
        const auto& y = Placement.GetThreshold();
        result.InsertValue("y", y ? TString(TStringBuilder() << *y) : TString("none"));
        result.InsertValue("forced_marker", ForcedMarker ? TString(TStringBuilder() << *ForcedMarker) : TString("none"));
        result.InsertValue("advance_stalled", AdvanceStalled);
        result.InsertValue("delay_bucket", (ui64)GetDelayBucket());
        return result;
    }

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

    const NTiling::TLevelCounters& LevelCounters(const ui8 level) const {
        if (level == ACCUMULATOR_LEVEL) {
            return Counters.GetAccumulatorCounters(0);
        }
        if (level == LINE_LEVEL) {
            return Counters.GetLastLevelCounters();
        }
        return Counters.GetLevelCounters(level - FIRST_TREE_LEVEL);
    }

    void AddPortion(const TPtr& p) {
        if (!IsTracked(*p)) {
            return;
        }
        const ui64 id = p->GetPortionId();
        YDB_LOG_VERIFY(!Layout.GetRegistry().contains(id), {"portion_id", id}, {"reason", "tiling-s_portion_already_exists"});
        Place(p);
    }

    void RemovePortion(const TConstPtr& p) {
        if (!IsTracked(*p)) {
            return;
        }
        const ui64 id = p->GetPortionId();
        const auto erased = Layout.Erase(id);
        // The engine commits a move as a removal and then an addition of the same portion.
        CommittingMove = erased.Moving ? std::optional<ui64>(id) : std::nullopt;
        if (erased.HandedOut) {
            ForgetPendingPriorityWhenIdle();
        }
        if constexpr (std::is_same_v<TPortion, NOlap::TPortionInfo>) {
            LevelCounters(erased.Level).Portions->RemovePortion(erased.Portion);
        }
        // The removed portion may be the held line portion, or the locked target, that blocked the advance's scan.
        ResetAdvanceScan();
    }

    /// An arriving portion goes where the arrival rule sends it.
    void Place(const TPtr& p) {
        const ui8 level = Placement.ChooseLevel(*p);
        if (CommittingMove == p->GetPortionId()) {
            (level == LINE_LEVEL ? Counters.AdvanceMoveLanded : Counters.AdvanceMoveReturned)->Inc();
        }
        CommittingMove.reset();
        // The advance's scan resumes past this arrival only when it cannot free a blocked target: one that sorts before
        // the position is a target the scan has not judged, one in the line may be the neighbour a small target lacked.
        if (AdvanceScanFrom && (level == LINE_LEVEL || TBySnapshot<TPortion>()(p, *AdvanceScanFrom))) {
            ResetAdvanceScan();
        }
        Insert(p, level);
    }

    void Insert(const TPtr& p, const ui8 level) {
        Layout.Insert(p, level);
        if constexpr (std::is_same_v<TPortion, NOlap::TPortionInfo>) {
            // Only a portion of the line may leave for an external tier (ICSController::CheckPortionForEvict): the rest is
            // still to be merged. The flag is not stored, every insertion sets it anew.
            p->InitRuntimeFeature(NOlap::TPortionInfo::ERuntimeFeature::Optimized, level == LINE_LEVEL);
            LevelCounters(level).Portions->AddPortion(p);
        }
    }

    void ResetAdvanceScan() {
        AdvanceScanFrom.reset();
    }

    void SaveAdvanceScan(const TConstPtr& position) {
        if (!AdvanceScanFrom) {
            AdvanceScanSince = Clock.Now;
        }
        AdvanceScanFrom = position;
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
        const ui64 height = Layout.GetHeight(level);
        if (height < Settings.TriggerHeight) {
            return std::nullopt;
        }
        return NormalizePriority(Settings.TriggerHeight, Settings.OverloadHeight, height);
    }

    std::optional<TOptimizationPriority> AccumulatorPriority() const {
        const ui64 size = Layout.GetAccumulator().size();
        if (size < Settings.AccumulatorTriggerPortions) {
            return std::nullopt;
        }
        return NormalizePriority(Settings.AccumulatorTriggerPortions, Settings.AccumulatorOverloadPortions, size);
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
        if (IsForcedTarget(*Layout.GetOutsideUnlocked().begin())) {
            return TOptimizationPriority::LevelOptimization(static_cast<i64>(delay));
        }
        if (triggered) {
            return TOptimizationPriority::Optimization(std::max<ui32>(1, GetDelayBucket()));
        }
        return std::nullopt;
    }

    /// Whether the advance, when not forced, goes by the delay buckets: a delay trigger without a delay overload.
    bool AdvancesByBuckets() const {
        return Settings.DelayTrigger && !Settings.DelayOverload;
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
    std::vector<TSource> CollectSources() const {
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
        return sources;
    }

    /// The node gap rule: a source more than the gap below the node's highest overload level is held back.
    bool IsBelowGap(const TOptimizationPriority& priority, const TRequest& request) const {
        return priority.GetLevel() + static_cast<i64>(Settings.MaxPriorityGap) < request.NodeOverloadLevel;
    }

    /// The same for the advance, which by delay buckets has its own reading of the gap.
    bool IsAdvanceBelowGap(const TOptimizationPriority& priority, const TRequest& request) const {
        return AdvancesByBuckets() ? IsBucketAdvanceHeldBack() : IsBelowGap(priority, request);
    }

    /// A task of a tree level or of the accumulator. A source below the node's gap is not composed.
    std::optional<TTask> TakeFromUnit(const TSource& source, TRequest& request) {
        if (IsBelowGap(source.Priority, request)) {
            request.HeldBack = true;
            return std::nullopt;
        }
        const TUnitComposer<TKey, TPortion> composer(Settings, Layout, request.IsLocked);
        auto task = source.Level == ACCUMULATOR_LEVEL ? composer.BuildAccumulatorTask() : composer.BuildLevelTask(source.Level);
        if (!task) {
            return std::nullopt;
        }
        task->Priority = source.Priority;
        Counters.GeneratedTasksPriorityLevel->Collect(task->Priority.GetLevel());
        Issue(*task);
        return task;
    }

    /// The advance as a source. The gap rule does not hold back a forced compaction, so it is asked twice: about the
    /// oldest target before the scan, and about the target the scan settled on, which may lie beyond the marker.
    std::optional<TTask> TakeFromAdvance(const TSource& source, TRequest& request) {
        if (!IsForcedTarget(*Layout.GetOutsideUnlocked().begin()) && IsAdvanceBelowGap(source.Priority, request)) {
            request.HeldBack = true;
            return std::nullopt;
        }
        // Below the delay trigger only the forced compaction asks for the advance, up to its marker.
        auto advance = BuildAdvanceTask(request.IsLocked, /*forcedOnly=*/!IsDelayTriggered());
        if (!advance) {
            StallAdvance();
            return std::nullopt;
        }
        auto& [task, target] = *advance;
        task.Priority = source.Priority;
        if (!IsForcedTarget(target) && IsAdvanceBelowGap(task.Priority, request)) {
            request.HeldBack = true;
            return std::nullopt;
        }
        Counters.GeneratedTasksPriorityLevel->Collect(task.Priority.GetLevel());
        Issue(task, target);
        return std::move(task);
    }

    /// The advance task and its target, not yet handed out: the oldest settled, unlocked portion outside the line whose
    /// composition succeeds; with forcedOnly, at or below the marker of the forced compaction. The scan resumes from
    /// AdvanceScanFrom.
    std::optional<std::pair<TTask, TConstPtr>> BuildAdvanceTask(TIsLocked isLocked, const bool forcedOnly) {
        const TAdvanceComposer<TKey, TPortion> composer(Settings, Layout, isLocked);
        const auto& targets = Layout.GetOutsideUnlocked();
        auto it = AdvanceScanFrom ? targets.lower_bound(*AdvanceScanFrom) : targets.begin();
        for (; it != targets.end(); ++it) {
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
            if (auto task = composer.Compose(Layout.GetRegistry().at(candidate->GetPortionId()))) {
                SaveAdvanceScan(candidate);
                return std::make_pair(std::move(*task), candidate);
            }
        }
        // Blocked up to the first target that is not settled or is beyond the marker, or to the end: the last one is
        // looked at again, cheaply, so that the position stays inside the set.
        if (it != targets.end()) {
            SaveAdvanceScan(*it);
        } else if (!targets.empty()) {
            SaveAdvanceScan(*std::prev(it));
        }
        return std::nullopt;
    }

    /// The task leaves the planner: its inputs are handed out. An advance also raises the placement threshold to its
    /// target.
    void Issue(const TTask& task, const TConstPtr& advanceTarget = nullptr) {
        if (advanceTarget) {
            RaisePlacementThreshold(advanceTarget->RecordSnapshotMin());
            RecordAdvance(task);
        }
        RecordStop(task);
        HandOut(task);
    }

    void HandOut(const TTask& task) {
        for (const auto& p : task.Portions) {
            Layout.HandOut(p->GetPortionId(), task.Kind == ETaskKind::MetadataMove);
        }
        RefreshCounters();
        const TOptimizationPriority floor = TOptimizationPriority::Optimization(1);
        const TOptimizationPriority& priority = floor < task.Priority ? task.Priority : floor;
        if (!PendingPriority || *PendingPriority < priority) {
            PendingPriority = priority;
        }
    }

    void ForgetPendingPriorityWhenIdle() {
        if (Layout.GetHandedOut().empty()) {
            PendingPriority.reset();
        }
    }

    /// Height and overload of the units changed since the last call, then the planner's highest level in the shared
    /// tiling category, which the gap rule and the node back-off read. Once per batch: a task's inputs leave their unit
    /// in one step.
    void RefreshCounters() {
        const auto touched = Layout.TakeTouched();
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
            counters.Portions->SetHeight(Layout.GetAccumulator().size());
            counters.Portions->SetOverload(priority ? priority->GetLevel() : 0);
        } else if (level == LINE_LEVEL) {
            counters.Portions->SetHeight(Layout.GetLine().size());
            counters.Portions->SetOverload(0);
        } else {
            const auto priority = LevelPriority(level);
            counters.Portions->SetHeight(Layout.GetHeight(level));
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
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
