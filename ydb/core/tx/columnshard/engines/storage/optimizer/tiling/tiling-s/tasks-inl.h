#pragma once

#include <ydb/library/actors/core/log.h>

#include <algorithm>
#include <tuple>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

inline TTaskBudget TTaskBudget::For(const TSnapshotTilingSettings& settings, const ETaskReason reason) {
    switch (reason) {
        case ETaskReason::Accumulator:
            return TTaskBudget{ .Bytes = settings.AccumulatorTaskBytes, .Portions = settings.AccumulatorTaskPortions };
        case ETaskReason::Level:
            return TTaskBudget{ .Bytes = settings.LevelTaskBytes, .Portions = settings.LevelTaskPortions };
        case ETaskReason::AdvanceMerge:
        case ETaskReason::AdvancePrefix:
        case ETaskReason::AdvanceMove:
            return TTaskBudget{ .Bytes = settings.SnapshotTaskBytes, .Portions = settings.SnapshotTaskPortions };
    }
    YDB_LOG_VERIFY(false, {"reason", (ui32)reason});
    return TTaskBudget{};
}

template <std::totally_ordered TKey, typename TPortion>
bool TTask<TKey, TPortion>::TCheckPoint::operator<(const TCheckPoint& other) const {
    return std::tie(Key, KeyBelongsToLeft) < std::tie(other.Key, other.KeyBelongsToLeft);
}

template <std::totally_ordered TKey, typename TPortion>
void TTask<TKey, TPortion>::Append(const typename TPortion::TConstPtr& p) {
    Bytes += p->GetTotalRawBytes();
    Portions.push_back(p);
}

template <std::totally_ordered TKey, typename TPortion>
bool TTask<TKey, TPortion>::Fits(const TSnapshotTilingSettings& settings, const TPortion& candidate) {
    const TTaskBudget budget = TTaskBudget::For(settings, Reason);
    if (Portions.size() >= budget.Portions) {
        StopCause = EStopCause::PortionsLimit;
        return false;
    }
    if (Bytes + candidate.GetTotalRawBytes() > budget.Bytes) {
        StopCause = EStopCause::BytesLimit;
        return false;
    }
    return true;
}

template <std::totally_ordered TKey, typename TPortion>
bool TTask<TKey, TPortion>::IsFull(const TSnapshotTilingSettings& settings) {
    const TTaskBudget budget = TTaskBudget::For(settings, Reason);
    if (Portions.size() >= budget.Portions) {
        StopCause = EStopCause::PortionsLimit;
        return true;
    }
    if (Bytes >= budget.Bytes) {
        StopCause = EStopCause::BytesLimit;
        return true;
    }
    return false;
}

template <std::totally_ordered TKey, typename TPortion>
std::pair<TKey, TKey> TTask<TKey, TPortion>::Span() const {
    TKey start = Portions.front()->IndexKeyStart();
    TKey end = Portions.front()->IndexKeyEnd();
    for (const auto& p : Portions) {
        if (p->IndexKeyStart() < start) {
            start = p->IndexKeyStart();
        }
        if (end < p->IndexKeyEnd()) {
            end = p->IndexKeyEnd();
        }
    }
    return { std::move(start), std::move(end) };
}

template <std::totally_ordered TKey, typename TPortion>
TUnitComposer<TKey, TPortion>::TUnitComposer(const TSnapshotTilingSettings& settings, const TLayout& layout, TIsLocked isLocked)
    : Settings(settings)
    , Layout(layout)
    , IsLocked(isLocked)
{
}

template <std::totally_ordered TKey, typename TPortion>
auto TUnitComposer<TKey, TPortion>::BuildLevelTask(const ui8 level) const -> std::optional<TTask> {
    const auto& treeLevel = Layout.GetTreeLevel(level);
    std::vector<TConstPtr> stack;
    auto range = treeLevel.Tree.GetMaxRange();
    if (range) {
        range.ForEachValue([&](const ui64 id) {
            const auto& p = Layout.GetRegistry().at(id).Portion;
            if (!IsLocked(p)) {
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
    for (const auto& p : stack) {
        if (task.Portions.size() >= 2 && !task.Fits(Settings, *p)) {
            break;
        }
        task.Append(p);
    }
    TopUp(task, level);
    return task;
}

template <std::totally_ordered TKey, typename TPortion>
auto TUnitComposer<TKey, TPortion>::BuildAccumulatorTask() const -> std::optional<TTask> {
    TTask task;
    task.Kind = ETaskKind::Merge;
    task.Reason = ETaskReason::Accumulator;
    task.SourceLevel = ACCUMULATOR_LEVEL;
    task.TargetLevel = ACCUMULATOR_LEVEL;
    for (const auto& p : Layout.GetAccumulator()) {
        if (task.Portions.size() >= 2 && task.IsFull(Settings)) {
            break;
        }
        if (IsLocked(p)) {
            continue;
        }
        if (task.Portions.size() >= 2 && !task.Fits(Settings, *p)) {
            break;
        }
        task.Append(p);
    }
    if (task.Portions.size() < 2) {
        return std::nullopt;
    }
    return task;
}

template <std::totally_ordered TKey, typename TPortion>
void TUnitComposer<TKey, TPortion>::TopUp(TTask& task, const ui8 ownLevel) const {
    if (task.IsFull(Settings)) {
        return;
    }
    const auto [unionStart, unionEnd] = task.Span();
    for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
        if (level == ownLevel) {
            continue;
        }
        const auto& portions = Layout.GetTreeLevel(level).Portions;
        for (auto it = portions.lower_bound(unionStart); it != portions.end() && !(unionEnd < (*it)->IndexKeyEnd()); ++it) {
            const TConstPtr& p = *it;
            if (p->IndexKeyStart() < unionStart || IsLocked(p)) {
                continue;
            }
            if (!task.Fits(Settings, *p)) {
                return;
            }
            task.Append(p);
        }
    }
}

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
