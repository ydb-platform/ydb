#pragma once

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/status.h>
#include <ydb/library/intersection_tree/intersection_tree.h>

#include <util/generic/hash.h>
#include <util/generic/set.h>
#include <util/string/builder.h>

#include <algorithm>
#include <bitset>
#include <concepts>
#include <optional>
#include <tuple>
#include <utility>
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
        return std::forward_as_tuple(left->IndexKeyEnd(), left->GetPortionId()) <
               std::forward_as_tuple(right->IndexKeyEnd(), right->GetPortionId());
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
        return std::forward_as_tuple(left->IndexKeyEnd(), left->GetPortionId()) <
               std::forward_as_tuple(right->IndexKeyEnd(), right->GetPortionId());
    }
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

    explicit TLayout(const ui8 topLevel)
        : TopLevel(topLevel)
        , TreeLevels(static_cast<size_t>(topLevel) + 1)
    {
    }

    ui8 GetTopLevel() const {
        return TopLevel;
    }

    const THashMap<ui64, TEntry>& GetRegistry() const {
        return Registry;
    }

    const TEndSorted& GetLine() const {
        return Line;
    }

    const TEndSorted& GetAccumulator() const {
        return Accumulator;
    }

    const TTreeLevel& GetTreeLevel(const ui8 level) const {
        YDB_LOG_VERIFY(level >= FIRST_TREE_LEVEL && level <= TopLevel, {"level", (ui32)level});
        return TreeLevels[level];
    }

    /// Every portion outside the line, oldest first: its head is S for forced requests.
    const TSnapshotSorted& GetOutside() const {
        return Outside;
    }

    /// The same without the inputs of running tasks: S for scheduling, the delay and the advance targets. A set of its
    /// own, so that no reader walks past a handed-out prefix.
    const TSnapshotSorted& GetOutsideUnlocked() const {
        return OutsideUnlocked;
    }

    /// Inputs of running tasks, by id.
    const THashMap<ui64, TConstPtr>& GetHandedOut() const {
        return HandedOut;
    }

    std::optional<ui8> GetLevelOf(const ui64 portionId) const {
        const auto it = Registry.find(portionId);
        if (it == Registry.end()) {
            return std::nullopt;
        }
        return it->second.Level;
    }

    /// Height of a tree level: the largest number of unlocked portions covering one key.
    ui64 GetHeight(const ui8 level) const {
        return static_cast<ui64>(std::max<i32>(0, GetTreeLevel(level).Tree.GetMaxCount()));
    }

    bool IntersectsLine(const TPortion& p) const {
        return IntersectsDisjointSet(Line, p.IndexKeyStart(), p.IndexKeyEnd());
    }

    /// For a set of pairwise disjoint portions the first one ending at or after the start is the only candidate.
    static bool IntersectsDisjointSet(const TEndSorted& portions, const TKey& start, const TKey& end) {
        const auto it = portions.lower_bound(start);
        return it != portions.end() && !(end < (*it)->IndexKeyStart());
    }

    void Insert(const TPtr& p, const ui8 level) {
        const ui64 id = p->GetPortionId();
        YDB_LOG_VERIFY(Registry.emplace(id, TEntry{ .Portion = p, .Level = level }).second, {"portion_id", id});
        Attach(p, level);
        Touched.set(level);
        if (level != LINE_LEVEL) {
            YDB_LOG_VERIFY(Outside.insert(p).second, {"portion_id", id});
            YDB_LOG_VERIFY(OutsideUnlocked.insert(p).second, {"portion_id", id});
        }
    }

    /// Takes the portion out of every structure; returns what the registry held about it.
    TEntry Erase(const ui64 id) {
        const auto it = Registry.find(id);
        YDB_LOG_VERIFY(it != Registry.end(), {"portion_id", id}, {"reason", "tiling-s_remove_unknown_portion"});
        const TEntry entry = it->second;
        Registry.erase(it);
        const TConstPtr p = entry.Portion;
        if (entry.Level != LINE_LEVEL) {
            YDB_LOG_VERIFY(Outside.erase(p), {"portion_id", id});
            if (!entry.HandedOut) {
                YDB_LOG_VERIFY(OutsideUnlocked.erase(p), {"portion_id", id});
            }
        }
        if (entry.HandedOut) {
            YDB_LOG_VERIFY(HandedOut.erase(id), {"portion_id", id});
        }
        if (!entry.HandedOut || entry.Level == LINE_LEVEL) {
            Detach(p, entry.Level);
            Touched.set(entry.Level);
        }
        return entry;
    }

    /// The line and Outside keep a handed-out input; every other structure drops it.
    void HandOut(const ui64 id, const bool moving) {
        auto& entry = Registry.at(id);
        YDB_LOG_VERIFY(!entry.HandedOut, {"portion_id", id}, {"reason", "tiling-s_handed_out_twice"});
        entry.HandedOut = true;
        entry.Moving = moving;
        YDB_LOG_VERIFY(HandedOut.emplace(id, entry.Portion).second, {"portion_id", id});
        if (entry.Level != LINE_LEVEL) {
            YDB_LOG_VERIFY(OutsideUnlocked.erase(entry.Portion), {"portion_id", id});
            Detach(entry.Portion, entry.Level);
            Touched.set(entry.Level);
        }
    }

    /// The input of a task that was aborted goes back to where it was handed out from.
    void Restore(const ui64 id) {
        auto& entry = Registry.at(id);
        YDB_LOG_VERIFY(entry.HandedOut, {"portion_id", id}, {"reason", "tiling-s_restore_not_handed_out"});
        entry.HandedOut = false;
        entry.Moving = false;
        YDB_LOG_VERIFY(HandedOut.erase(id), {"portion_id", id});
        if (entry.Level != LINE_LEVEL) {
            YDB_LOG_VERIFY(OutsideUnlocked.insert(entry.Portion).second, {"portion_id", id});
            Attach(entry.Portion, entry.Level);
            Touched.set(entry.Level);
        }
    }

    /// The units changed since the last call.
    TTouchedLevels TakeTouched() {
        return std::exchange(Touched, TTouchedLevels());
    }

    /// Structural invariants; the tests check them after every step.
    TConclusionStatus CheckInvariants() const {
        if (const auto status = CheckRegistry(); status.IsFail()) {
            return status;
        }
        if (const auto status = CheckLine(); status.IsFail()) {
            return status;
        }
        return CheckTreeLevels();
    }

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

    TTreeLevel& TreeLevelAt(const ui8 level) {
        YDB_LOG_VERIFY(level >= FIRST_TREE_LEVEL && level <= TopLevel, {"level", (ui32)level});
        return TreeLevels[level];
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

    /// Every portion of the registry is where its entry says, and the sets hold nothing else.
    TConclusionStatus CheckRegistry() const {
        ui64 inStructures = Line.size() + Accumulator.size();
        for (ui8 level = FIRST_TREE_LEVEL; level <= TopLevel; ++level) {
            inStructures += GetTreeLevel(level).Portions.size();
        }
        ui64 handedOutOffStructures = 0;
        ui64 outsideExpected = 0;
        ui64 outsideUnlockedExpected = 0;
        for (const auto& [id, entry] : Registry) {
            if (const auto status = CheckEntry(id, entry); status.IsFail()) {
                return status;
            }
            if (entry.Level == LINE_LEVEL) {
                continue;
            }
            ++outsideExpected;
            ++(entry.HandedOut ? handedOutOffStructures : outsideUnlockedExpected);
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
        return TConclusionStatus::Success();
    }

    TConclusionStatus CheckEntry(const ui64 id, const TEntry& entry) const {
        if (!entry.Portion || entry.Portion->GetPortionId() != id) {
            return TConclusionStatus::Fail(TStringBuilder() << "registry entry " << id << " holds another portion");
        }
        if (HandedOut.contains(id) != entry.HandedOut) {
            return TConclusionStatus::Fail(TStringBuilder() << "handed-out flag and set disagree for portion " << id);
        }
        if (entry.Level != LINE_LEVEL) {
            if (!Outside.contains(entry.Portion)) {
                return TConclusionStatus::Fail(TStringBuilder() << "portion " << id << " is outside the line but not in the S set");
            }
            if (!entry.HandedOut) {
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
                if (entry.Level > TopLevel) {
                    return TConclusionStatus::Fail(TStringBuilder() << "portion " << id << " has level " << (ui32)entry.Level);
                }
                found = GetTreeLevel(entry.Level).Portions.contains(entry.Portion);
                if (found != GetTreeLevel(entry.Level).Starts.contains(entry.Portion)) {
                    return TConclusionStatus::Fail(
                        TStringBuilder() << "portion " << id << " is in only one of the two sets of level " << (ui32)entry.Level);
                }
                break;
        }
        // A handed-out input stays in the line and leaves every other structure.
        const bool expectedInStructure = !entry.HandedOut || entry.Level == LINE_LEVEL;
        if (found != expectedInStructure) {
            return TConclusionStatus::Fail(TStringBuilder() << "portion " << id << " membership in level " << (ui32)entry.Level << " is "
                                                            << found << ", expected " << expectedInStructure);
        }
        return TConclusionStatus::Success();
    }

    TConclusionStatus CheckLine() const {
        const TPortion* previous = nullptr;
        for (const auto& p : Line) {
            if (previous && !(previous->IndexKeyEnd() < p->IndexKeyStart())) {
                return TConclusionStatus::Fail(
                    TStringBuilder() << "line portions " << previous->GetPortionId() << " and " << p->GetPortionId() << " intersect");
            }
            previous = p.get();
        }
        return TConclusionStatus::Success();
    }

    TConclusionStatus CheckTreeLevels() const {
        for (ui8 level = FIRST_TREE_LEVEL; level <= TopLevel; ++level) {
            const auto& treeLevel = GetTreeLevel(level);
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
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
