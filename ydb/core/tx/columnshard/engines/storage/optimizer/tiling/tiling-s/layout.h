#pragma once

#include <ydb/library/conclusion/status.h>
#include <ydb/library/intersection_tree/intersection_tree.h>

#include <util/generic/hash.h>
#include <util/generic/set.h>

#include <bitset>
#include <concepts>
#include <optional>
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
    bool operator()(const typename TPortion::TConstPtr& left, const typename TPortion::TConstPtr& right) const;
    bool operator()(const typename TPortion::TConstPtr& left, const TKey& right) const;
    bool operator()(const TKey& left, const typename TPortion::TConstPtr& right) const;
};

/// Order by (start key, end key, id): the sweep order of an advance window among the portions starting inside it;
/// heterogeneous lookup by a key finds the first portion starting at or after it.
template <std::totally_ordered TKey, typename TPortion>
struct TByStartKey {
    using is_transparent = void;
    bool operator()(const typename TPortion::TConstPtr& left, const typename TPortion::TConstPtr& right) const;
    bool operator()(const typename TPortion::TConstPtr& left, const TKey& right) const;
    bool operator()(const TKey& left, const typename TPortion::TConstPtr& right) const;
};

/// Order by (RecordSnapshotMin, end key, id). The end keys, which the engine builds as rows on every call, are read only
/// when the snapshots tie.
template <typename TPortion>
struct TBySnapshot {
    template <typename TLeft, typename TRight>
    bool operator()(const TLeft& left, const TRight& right) const;
};

/// The portions of a shard as the tiling-s planner arranges them; what to do with them is decided elsewhere.
///  - The accumulator (level 0) holds small portions until there are enough of them to merge.
///  - The line (level 1) holds pairwise disjoint portions: the compacted state.
///  - The tree levels (2 and up) hold normal-size portions that may overlap; the largest number of them covering one
///    key is the height of the level.
/// The portions outside the line are also kept oldest first: the head is S, the compacted snapshot.
/// The inputs of a task are handed out when it is taken: they leave the structures that tasks are composed from until
/// the engine removes them or, the task having been aborted, they are restored. The registry keeps them, and so does
/// the line, so that nothing is placed over them.
template <std::totally_ordered TKey, typename TPortion>
class TLayout {
public:
    using TPtr = typename TPortion::TPtr;
    using TConstPtr = typename TPortion::TConstPtr;
    using TEndSorted = TSet<TConstPtr, TByEndKey<TKey, TPortion>>;
    using TStartSorted = TSet<TConstPtr, TByStartKey<TKey, TPortion>>;
    using TSnapshotSorted = TSet<TConstPtr, TBySnapshot<TPortion>>;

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

    explicit TLayout(const ui8 topLevel);
    ui8 GetTopLevel() const;
    const THashMap<ui64, TEntry>& GetRegistry() const;
    const TEndSorted& GetLine() const;
    const TEndSorted& GetAccumulator() const;
    const TTreeLevel& GetTreeLevel(const ui8 level) const;

    /// Every portion outside the line, oldest first: its head is S, including inputs of running tasks.
    const TSnapshotSorted& GetOutside() const;

    /// The same without the inputs of running tasks: S for scheduling, the delay and the advance targets. A set of its
    /// own, so that no reader walks past a handed-out prefix.
    const TSnapshotSorted& GetOutsideUnlocked() const;

    /// Inputs of running tasks, by id.
    const THashMap<ui64, TConstPtr>& GetHandedOut() const;
    std::optional<ui8> GetLevelOf(const ui64 portionId) const;

    /// Height of a tree level: the largest number of unlocked portions covering one key.
    ui64 GetHeight(const ui8 level) const;
    bool IntersectsLine(const TPortion& p) const;

    /// For a set of pairwise disjoint portions the first one ending at or after the start is the only candidate.
    static bool IntersectsDisjointSet(const TEndSorted& portions, const TKey& start, const TKey& end);
    void Insert(const TPtr& p, const ui8 level);

    /// Takes the portion out of every structure; returns what the registry held about it.
    TEntry Erase(const ui64 id);

    /// The line and Outside keep a handed-out input; every other structure drops it.
    void HandOut(const ui64 id, const bool moving);

    /// The input of a task that was aborted goes back to where it was handed out from.
    void Restore(const ui64 id);

    /// The units changed since the last call.
    TTouchedLevels TakeTouched();

    /// Structural invariants; the tests check them after every step.
    TConclusionStatus CheckInvariants() const;

private:
    const ui8 TopLevel;
    THashMap<ui64, TEntry> Registry;
    TEndSorted Line;
    TEndSorted Accumulator;
    std::vector<TTreeLevel> TreeLevels;
    TSnapshotSorted Outside;
    TSnapshotSorted OutsideUnlocked;
    THashMap<ui64, TConstPtr> HandedOut;
    TTouchedLevels Touched;

    TTreeLevel& TreeLevelAt(const ui8 level);
    void Attach(const TPtr& p, const ui8 level);
    void Detach(const TConstPtr& p, const ui8 level);

    /// Every portion of the registry is where its entry says, and the sets hold nothing else.
    TConclusionStatus CheckRegistry() const;
    TConclusionStatus CheckEntry(const ui64 id, const TEntry& entry) const;
    TConclusionStatus CheckLine() const;
    TConclusionStatus CheckTreeLevels() const;
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling

#include "layout-inl.h"
