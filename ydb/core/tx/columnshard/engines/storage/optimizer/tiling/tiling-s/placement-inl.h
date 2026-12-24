#pragma once

#include <ydb/core/tx/columnshard/common/portion.h>

#include <ydb/library/actors/core/log.h>

#include <algorithm>
#include <utility>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

template <typename TPortion>
bool IsTracked(const TPortion& p) {
    switch (p.GetProduced()) {
        case NPortion::EVICTED:
            // The planner ignores portions in cold tiers.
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
TPlacement<TKey, TPortion, TSnapshot>::TPlacement(const TSnapshotTilingSettings& settings, const TLayout& layout)
    : Settings(settings)
    , Layout(layout)
{
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
const std::optional<TSnapshot>& TPlacement<TKey, TPortion, TSnapshot>::GetThreshold() const {
    return Y;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TPlacement<TKey, TPortion, TSnapshot>::RaiseThreshold(const TSnapshot& snapshot) {
    if (!Y || *Y < snapshot) {
        Y = snapshot;
    }
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TPlacement<TKey, TPortion, TSnapshot>::IsSmall(const TPortion& p) const {
    return p.GetTotalBlobBytes() < Settings.AccumulatorPortionSizeLimit;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
ui8 TPlacement<TKey, TPortion, TSnapshot>::ChooseLevel(const TPortion& p) const {
    // A portion arrives with the line's level as a committed metadata move or as the output of an advance that took
    // line portions.
    const bool sentToLine = p.GetCompactionLevel() == LINE_LEVEL;
    if (sentToLine && !Layout.IntersectsLine(p)) {
        return LINE_LEVEL;
    }
    if (IsSmall(p)) {
        return ACCUMULATOR_LEVEL;
    }
    if (IsOldEnough(p) && !Layout.IntersectsLine(p)) {
        return LINE_LEVEL;
    }
    return ChooseTreeLevel(p);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
ui64 TPlacement<TKey, TPortion, TSnapshot>::Width(const TPortion& p, const ui8 level, ui64* examined) const {
    return Width(p, Layout.GetTreeLevel(level), examined);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TPlacement<TKey, TPortion, TSnapshot>::Bootstrap(const std::vector<TPtr>& add, TInsert insert) {
    std::vector<TPtr> large;
    for (const auto& p : add) {
        if (!IsTracked(*p)) {
            continue;
        }
        if (IsSmall(*p)) {
            insert(p, ACCUMULATOR_LEVEL);
        } else {
            large.push_back(p);
        }
    }
    std::sort(large.begin(), large.end(), TBySnapshot<TPortion>());
    bool stopped = false;
    std::vector<TPtr> rest;
    for (const auto& p : large) {
        if (!stopped && !Layout.IntersectsLine(*p)) {
            insert(p, LINE_LEVEL);
            Y = p->RecordSnapshotMin();
        } else {
            stopped = true;
            rest.push_back(p);
        }
    }
    FillTreeLevels(std::move(rest), insert);
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
bool TPlacement<TKey, TPortion, TSnapshot>::IsOldEnough(const TPortion& p) const {
    return Y && !(*Y < p.RecordSnapshotMin());
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
ui8 TPlacement<TKey, TPortion, TSnapshot>::ChooseTreeLevel(const TPortion& p) const {
    for (ui8 level = Settings.TopLevel(); level > FIRST_TREE_LEVEL; --level) {
        if (Width(p, Layout.GetTreeLevel(level - 1)) > Settings.WidthThreshold) {
            return level;
        }
    }
    return FIRST_TREE_LEVEL;
}

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
ui64 TPlacement<TKey, TPortion, TSnapshot>::Width(const TPortion& p, const TTreeLevel& level, ui64* examined) const {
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
                const auto& candidate = Layout.GetRegistry().at(id).Portion;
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

template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
void TPlacement<TKey, TPortion, TSnapshot>::FillTreeLevels(std::vector<TPtr> rest, TInsert insert) const {
    for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel() && !rest.empty(); ++level) {
        const auto& treeLevel = Layout.GetTreeLevel(level);
        std::vector<TPtr> skipped;
        for (const auto& p : rest) {
            if (!TLayout::IntersectsDisjointSet(treeLevel.Portions, p->IndexKeyStart(), p->IndexKeyEnd())) {
                insert(p, level);
            } else {
                skipped.push_back(p);
            }
        }
        std::vector<TPtr> next;
        for (const auto& p : skipped) {
            if (Width(*p, treeLevel) <= Settings.WidthThreshold) {
                insert(p, level);
            } else {
                next.push_back(p);
            }
        }
        if (level == Settings.TopLevel()) {
            for (const auto& p : next) {
                insert(p, level);
            }
            next.clear();
        }
        rest = std::move(next);
    }
}

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
