#pragma once

#include "layout.h"
#include "settings.h"

#include <ydb/core/tx/columnshard/common/portion.h>

#include <ydb/library/actors/core/log.h>

#include <util/generic/function_ref.h>

#include <algorithm>
#include <concepts>
#include <optional>
#include <utility>
#include <vector>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

/// Whether the planner keeps the portion at all.
template <typename TPortion>
bool IsTracked(const TPortion& p) {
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

/// Where a portion goes when it arrives: the arrival rule for a running shard and the bootstrap for the first load.
/// Y, the placement threshold, is the newest snapshot the bootstrap or an advance has sent to the line: an arriving
/// portion at most that old that intersects nothing in the line enters the line at once. Empty until one of the two
/// sets it, and until then nothing is old enough for the line.
template <std::totally_ordered TKey, typename TPortion, std::totally_ordered TSnapshot>
class TPlacement {
public:
    using TPtr = typename TPortion::TPtr;
    using TConstPtr = typename TPortion::TConstPtr;
    using TLayout = NSnapshotTiling::TLayout<TKey, TPortion>;
    using TTreeLevel = typename TLayout::TTreeLevel;
    /// Puts a portion on a level of the layout.
    using TInsert = TFunctionRef<void(const TPtr&, ui8)>;

    /// The settings and the layout are borrowed and must outlive the placement.
    TPlacement(const TSnapshotTilingSettings& settings, const TLayout& layout)
        : Settings(settings)
        , Layout(layout)
    {
    }

    const std::optional<TSnapshot>& GetThreshold() const {
        return Y;
    }

    void RaiseThreshold(const TSnapshot& snapshot) {
        if (!Y || *Y < snapshot) {
            Y = snapshot;
        }
    }

    bool IsSmall(const TPortion& p) const {
        return p.GetTotalBlobBytes() < Settings.AccumulatorPortionSizeLimit;
    }

    /// The arrival rule: a portion sent to the line that is free of it enters it; a small portion goes to the
    /// accumulator; a portion old enough and free of the line enters it; the rest go to a tree level by width.
    ui8 ChooseLevel(const TPortion& p) const {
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

    /// Width of a portion against a tree level, counted no further than the threshold plus one, with the number of
    /// examined portions; for the tests.
    ui64 Width(const TPortion& p, const ui8 level, ui64* examined = nullptr) const {
        return Width(p, Layout.GetTreeLevel(level), examined);
    }

    /// Bootstrap: small portions to the accumulator, the rest in snapshot order into the line until the first one that
    /// does not fit, then the tree levels. Each portion is inserted as soon as its level is known: the next decision
    /// reads the structures as the earlier ones left them.
    void Bootstrap(const std::vector<TPtr>& add, TInsert insert) {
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

private:
    const TSnapshotTilingSettings& Settings;
    const TLayout& Layout;
    std::optional<TSnapshot> Y;

    bool IsOldEnough(const TPortion& p) const {
        return Y && !(*Y < p.RecordSnapshotMin());
    }

    /// The descent by width: start at the top, stay on level k when the portion is wider than the threshold against level
    /// k - 1, otherwise descend; an empty level has width zero; level 2 is where the descent stops.
    ui8 ChooseTreeLevel(const TPortion& p) const {
        for (ui8 level = Settings.TopLevel(); level > FIRST_TREE_LEVEL; --level) {
            if (Width(p, Layout.GetTreeLevel(level - 1)) > Settings.WidthThreshold) {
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

    /// Bootstrap of the tree levels: for each level from 2 up, seed a non-intersecting layer in snapshot order, then admit
    /// every remaining portion at most the threshold wide against that level; the rest go up. Portions left after the
    /// top level stay on it and show as its height.
    void FillTreeLevels(std::vector<TPtr> rest, TInsert insert) const {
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
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
