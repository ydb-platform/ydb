#pragma once

#include "layout.h"
#include "settings.h"

#include <util/generic/function_ref.h>

#include <concepts>
#include <optional>
#include <vector>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

/// Whether the planner keeps the portion at all.
template <typename TPortion>
bool IsTracked(const TPortion& p);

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
    TPlacement(const TSnapshotTilingSettings& settings, const TLayout& layout);
    const std::optional<TSnapshot>& GetThreshold() const;
    void RaiseThreshold(const TSnapshot& snapshot);
    bool IsSmall(const TPortion& p) const;

    /// The arrival rule: a portion sent to the line that is free of it enters it; a small portion goes to the
    /// accumulator; a portion old enough and free of the line enters it; the rest go to a tree level by width.
    ui8 ChooseLevel(const TPortion& p) const;

    /// Width of a portion against a tree level, counted no further than the threshold plus one, with the number of
    /// examined portions; for the tests.
    ui64 Width(const TPortion& p, const ui8 level, ui64* examined = nullptr) const;

    /// Bootstrap: small portions to the accumulator, the rest in snapshot order into the line until the first one that
    /// does not fit, then the tree levels. Each portion is inserted as soon as its level is known: the next decision
    /// reads the structures as the earlier ones left them.
    void Bootstrap(const std::vector<TPtr>& add, TInsert insert);

private:
    const TSnapshotTilingSettings& Settings;
    const TLayout& Layout;
    std::optional<TSnapshot> Y;

    bool IsOldEnough(const TPortion& p) const;

    /// The descent by width: start at the top, stay on level k when the portion is wider than the threshold against level
    /// k - 1, otherwise descend; an empty level has width zero; level 2 is where the descent stops.
    ui8 ChooseTreeLevel(const TPortion& p) const;

    /// The greedy maximum non-intersecting subset of the level's portions that intersect p, in end-key order: the portions
    /// ending inside p's range, then the stack covering p's end key, with an early exit above the threshold T. Every
    /// skipped portion covers the last kept end key, so at most (T + 1) * (H + 1) + H portions are examined, H being the
    /// level's height.
    ui64 Width(const TPortion& p, const TTreeLevel& level, ui64* examined = nullptr) const;

    /// Bootstrap of the tree levels: for each level from 2 up, seed a non-intersecting layer in snapshot order, then admit
    /// every remaining portion at most the threshold wide against that level; the rest go up. Portions left after the
    /// top level stay on it and show as its height.
    void FillTreeLevels(std::vector<TPtr> rest, TInsert insert) const;
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling

#include "placement-inl.h"
