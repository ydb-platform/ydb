#pragma once

#include <ydb/core/tx/columnshard/engines/portions/portion_info.h>

#include <ydb/library/actors/core/log.h>

#include <util/string/builder.h>

#include <algorithm>
#include <iterator>
#include <type_traits>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

template <std::totally_ordered TSnapshot>
TSnapshot TClock<TSnapshot>::Origin() {
    if constexpr (requires { TSnapshot::Zero(); }) {
        return TSnapshot::Zero();
    } else {
        return TSnapshot{};
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
TSnapshotTiling<TKey, TPortion, TSnapshot>::TSnapshotTiling(TSettings settings, const NTiling::TCounters& counters)
    : Settings(std::move(settings))
    , Counters(counters)
    , Layout(Settings.TopLevel())
    , Placement(Settings, Layout)
{
    const auto status = Settings.Validate();
    YDB_LOG_VERIFY(status.IsSuccess(), {"error", status.GetErrorMessage()});
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::GetLayout() const -> const TLayout& {
    return Layout;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::GetPlacement() const -> const TPlacement& {
    return Placement;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::ModifyPortions(const std::vector<TPtr>& add, const std::vector<TConstPtr>& remove) {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::UpdateClock(const TClock& clock) {
    Clock = clock;
    if (AdvanceScanFrom && AdvanceScanSince < Clock.Now &&
        SnapshotDistanceSeconds(AdvanceScanSince, Clock.Now) >= Settings.StallRetry.Seconds()) {
        ResetAdvanceScan();
        AdvanceStalled = false;
    }
    PublishHighestLevel();
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::Resync(TIsLocked isLocked) {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::TakeNextTask(TIsLocked isLocked) -> std::optional<TTask> {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::TakeAdvanceTask(TIsLocked isLocked) -> std::optional<TTask> {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::HasAdvanceTarget() const {
    const auto& targets = Layout.GetOutsideUnlocked();
    return !IsLoneSmallTable() && !targets.empty() && !(Clock.SettledBefore < (*targets.begin())->RecordSnapshotMin());
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsAdvanceStalled() const {
    return AdvanceStalled;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
std::optional<TOptimizationPriority> TSnapshotTiling<TKey, TPortion, TSnapshot>::GetTaskPriority() const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
ui32 TSnapshotTiling<TKey, TPortion, TSnapshot>::GetDelayBucket() const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
std::optional<TOptimizationPriority> TSnapshotTiling<TKey, TPortion, TSnapshot>::GetSchedulingPriority() const {
    auto best = GetTaskPriority();
    if (PendingPriority && (!best || *best < *PendingPriority)) {
        best = PendingPriority;
    }
    return best;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsOverloaded() const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::StartForcedCompaction(const ui64 operationId, const TSnapshot& marker) {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::FinishForcedCompaction() {
    if (ForcedMarker) {
        ForcedMarker.reset();
        PublishHighestLevel();
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::NeedsForcedCompaction() const {
    return ForcedMarker && !IsSettled() && !(*ForcedMarker < (*Layout.GetOutside().begin())->RecordSnapshotMin());
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
const std::optional<TSnapshot>& TSnapshotTiling<TKey, TPortion, TSnapshot>::GetForcedMarker() const {
    return ForcedMarker;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
std::optional<TSnapshot> TSnapshotTiling<TKey, TPortion, TSnapshot>::GetCompactedSnapshot() const {
    if (IsSettled()) {
        return std::nullopt;
    }
    return (*Layout.GetOutside().begin())->RecordSnapshotMin();
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsLoneSmallTable() const {
    const auto& registry = Layout.GetRegistry();
    return Layout.GetLine().empty() && registry.size() == 1 && Placement.IsSmall(*registry.begin()->second.Portion);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsSettled() const {
    return Layout.GetOutside().empty() || IsLoneSmallTable();
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
std::optional<TSnapshot> TSnapshotTiling<TKey, TPortion, TSnapshot>::GetSchedulingCompactedSnapshot() const {
    if (Layout.GetOutsideUnlocked().empty() || IsLoneSmallTable()) {
        return std::nullopt;
    }
    return (*Layout.GetOutsideUnlocked().begin())->RecordSnapshotMin();
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
ui64 TSnapshotTiling<TKey, TPortion, TSnapshot>::GetDelaySeconds() const {
    const auto s = GetSchedulingCompactedSnapshot();
    if (!s || !(*s < Clock.Now)) {
        return 0;
    }
    return SnapshotDistanceSeconds(*s, Clock.Now);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
const std::optional<TSnapshot>& TSnapshotTiling<TKey, TPortion, TSnapshot>::GetPlacementThreshold() const {
    return Placement.GetThreshold();
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::RaisePlacementThreshold(const TSnapshot& snapshot) {
    Placement.RaiseThreshold(snapshot);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
TConclusionStatus TSnapshotTiling<TKey, TPortion, TSnapshot>::CheckInvariants() const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
NJson::TJsonValue TSnapshotTiling<TKey, TPortion, TSnapshot>::SerializeToJsonVisual() const {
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
    const auto compacted = GetCompactedSnapshot();
    const auto scheduling = GetSchedulingCompactedSnapshot();
    result.InsertValue("s", compacted ? TString(TStringBuilder() << *compacted) : TString("none"));
    result.InsertValue("s_scheduling", scheduling ? TString(TStringBuilder() << *scheduling) : TString("none"));
    const auto& y = Placement.GetThreshold();
    result.InsertValue("y", y ? TString(TStringBuilder() << *y) : TString("none"));
    result.InsertValue("forced_marker", ForcedMarker ? TString(TStringBuilder() << *ForcedMarker) : TString("none"));
    result.InsertValue("advance_stalled", AdvanceStalled);
    result.InsertValue("delay_bucket", (ui64)GetDelayBucket());
    return result;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
const NTiling::TLevelCounters& TSnapshotTiling<TKey, TPortion, TSnapshot>::LevelCounters(const ui8 level) const {
    if (level == ACCUMULATOR_LEVEL) {
        return Counters.GetAccumulatorCounters(0);
    }
    if (level == LINE_LEVEL) {
        return Counters.GetLastLevelCounters();
    }
    return Counters.GetLevelCounters(level - FIRST_TREE_LEVEL);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::AddPortion(const TPtr& p) {
    if (!IsTracked(*p)) {
        return;
    }
    const ui64 id = p->GetPortionId();
    YDB_LOG_VERIFY(!Layout.GetRegistry().contains(id), {"portion_id", id}, {"reason", "tiling-s_portion_already_exists"});
    Place(p);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::RemovePortion(const TConstPtr& p) {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::Place(const TPtr& p) {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::Insert(const TPtr& p, const ui8 level) {
    Layout.Insert(p, level);
    if constexpr (std::is_same_v<TPortion, NOlap::TPortionInfo>) {
        // Only a portion of the line may leave for an external tier (ICSController::CheckPortionForEvict): the rest is
        // still to be merged. The flag is not stored, every insertion sets it anew.
        p->InitRuntimeFeature(NOlap::TPortionInfo::ERuntimeFeature::Optimized, level == LINE_LEVEL);
        LevelCounters(level).Portions->AddPortion(p);
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::ResetAdvanceScan() {
    AdvanceScanFrom.reset();
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::SaveAdvanceScan(const TConstPtr& position) {
    if (!AdvanceScanFrom) {
        AdvanceScanSince = Clock.Now;
    }
    AdvanceScanFrom = position;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::StallAdvance() {
    if (!AdvanceStalled) {
        AdvanceStalled = true;
        PublishHighestLevel();
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::UnstallAdvance() {
    if (AdvanceStalled) {
        AdvanceStalled = false;
        PublishHighestLevel();
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
TSnapshotTiling<TKey, TPortion, TSnapshot>::TLockMemo::TLockMemo(TIsLocked isLocked)
    : IsLocked(isLocked)
{
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::TLockMemo::operator()(const TConstPtr& p) const {
    const auto [it, inserted] = Answers.try_emplace(p->GetPortionId(), false);
    if (inserted) {
        it->second = IsLocked(p);
    }
    return it->second;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
TOptimizationPriority TSnapshotTiling<TKey, TPortion, TSnapshot>::NormalizePriority(const ui64 trigger, const ui64 overload, const ui64 value) {
    const auto priority = TOptimizationPriority::Normalize(trigger, overload, value);
    return priority.IsCritical() ? TOptimizationPriority::Critical(static_cast<i64>(value)) : priority;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
std::optional<TOptimizationPriority> TSnapshotTiling<TKey, TPortion, TSnapshot>::LevelPriority(const ui8 level) const {
    const ui64 height = Layout.GetHeight(level);
    if (height < Settings.TriggerHeight) {
        return std::nullopt;
    }
    return NormalizePriority(Settings.TriggerHeight, Settings.OverloadHeight, height);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
std::optional<TOptimizationPriority> TSnapshotTiling<TKey, TPortion, TSnapshot>::AccumulatorPriority() const {
    const ui64 size = Layout.GetAccumulator().size();
    if (size < Settings.AccumulatorTriggerPortions) {
        return std::nullopt;
    }
    return NormalizePriority(Settings.AccumulatorTriggerPortions, Settings.AccumulatorOverloadPortions, size);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
ui64 TSnapshotTiling<TKey, TPortion, TSnapshot>::SnapshotDistanceSeconds(const TSnapshot& from, const TSnapshot& to) {
    if constexpr (requires { from.GetPlanStep(); }) {
        return (to.GetPlanStep() - from.GetPlanStep()) / 1000;
    } else {
        return static_cast<ui64>(to - from);
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsForcedTarget(const TConstPtr& p) const {
    return ForcedMarker && !(*ForcedMarker < p->RecordSnapshotMin());
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsDelayTriggered() const {
    return Settings.DelayTrigger && GetDelaySeconds() >= Settings.DelayTrigger->Seconds();
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
std::optional<TOptimizationPriority> TSnapshotTiling<TKey, TPortion, TSnapshot>::AdvancePriority() const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::AdvancesByBuckets() const {
    return Settings.DelayTrigger && !Settings.DelayOverload;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsBucketAdvanceHeldBack() const {
    const i64 own = GetDelayBucket();
    const i64 highest = std::max<i64>(own, Counters.DelayBuckets->GetMax());
    const i64 overloadLevel = Counters.GetTilingCounters().Portions->GetMaxOverloadLevel();
    return own + static_cast<i64>(Settings.MaxPriorityGap) < highest + 1 + overloadLevel;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::CollectSources() const -> std::vector<TSource> {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsBelowGap(const TOptimizationPriority& priority, const TRequest& request) const {
    return priority.GetLevel() + static_cast<i64>(Settings.MaxPriorityGap) < request.NodeOverloadLevel;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TSnapshotTiling<TKey, TPortion, TSnapshot>::IsAdvanceBelowGap(const TOptimizationPriority& priority, const TRequest& request) const {
    return AdvancesByBuckets() ? IsBucketAdvanceHeldBack() : IsBelowGap(priority, request);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::TakeFromUnit(const TSource& source, TRequest& request) -> std::optional<TTask> {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::TakeFromAdvance(const TSource& source, TRequest& request) -> std::optional<TTask> {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
auto TSnapshotTiling<TKey, TPortion, TSnapshot>::BuildAdvanceTask(
    TIsLocked isLocked, const bool forcedOnly) -> std::optional<std::pair<TTask, TConstPtr>> {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::Issue(const TTask& task, const TConstPtr& advanceTarget) {
    if (advanceTarget) {
        RaisePlacementThreshold(advanceTarget->RecordSnapshotMin());
        RecordAdvance(task);
    }
    RecordStop(task);
    HandOut(task);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::HandOut(const TTask& task) {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::ForgetPendingPriorityWhenIdle() {
    if (Layout.GetHandedOut().empty()) {
        PendingPriority.reset();
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::RefreshCounters() {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::RefreshLevelCounters(const ui8 level) const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::PublishHighestLevel() const {
    Counters.DelayBuckets->Set(GetDelayBucket());
    const auto highest = GetTaskPriority();
    Counters.GetTilingCounters().Portions->SetOverload(highest ? highest->GetLevel() : 0);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::RecordAdvance(const TTask& task) const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TSnapshotTiling<TKey, TPortion, TSnapshot>::RecordStop(const TTask& task) const {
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
const NTiling::TTaskStopCounters& TSnapshotTiling<TKey, TPortion, TSnapshot>::StopCountersFor(const TTask& task) const {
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

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
