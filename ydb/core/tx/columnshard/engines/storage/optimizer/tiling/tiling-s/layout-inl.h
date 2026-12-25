#pragma once

#include <ydb/library/actors/core/log.h>

#include <util/string/builder.h>

#include <algorithm>
#include <tuple>
#include <utility>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

template <std::totally_ordered TKey, typename TPortion>
bool TByEndKey<TKey, TPortion>::operator()(const typename TPortion::TConstPtr& left, const typename TPortion::TConstPtr& right) const {
    return std::tuple(left->IndexKeyEnd(), left->GetPortionId()) < std::tuple(right->IndexKeyEnd(), right->GetPortionId());
}

template <std::totally_ordered TKey, typename TPortion>
bool TByEndKey<TKey, TPortion>::operator()(const typename TPortion::TConstPtr& left, const TKey& right) const {
    return left->IndexKeyEnd() < right;
}

template <std::totally_ordered TKey, typename TPortion>
bool TByEndKey<TKey, TPortion>::operator()(const TKey& left, const typename TPortion::TConstPtr& right) const {
    return left < right->IndexKeyEnd();
}

template <std::totally_ordered TKey, typename TPortion>
bool TByStartKey<TKey, TPortion>::operator()(const typename TPortion::TConstPtr& left, const typename TPortion::TConstPtr& right) const {
    const auto leftStart = left->IndexKeyStart();
    const auto rightStart = right->IndexKeyStart();
    if (leftStart < rightStart) {
        return true;
    }
    if (rightStart < leftStart) {
        return false;
    }
    return std::forward_as_tuple(left->IndexKeyEnd(), left->GetPortionId()) < std::forward_as_tuple(right->IndexKeyEnd(), right->GetPortionId());
}

template <std::totally_ordered TKey, typename TPortion>
bool TByStartKey<TKey, TPortion>::operator()(const typename TPortion::TConstPtr& left, const TKey& right) const {
    return left->IndexKeyStart() < right;
}

template <std::totally_ordered TKey, typename TPortion>
bool TByStartKey<TKey, TPortion>::operator()(const TKey& left, const typename TPortion::TConstPtr& right) const {
    return left < right->IndexKeyStart();
}

template <typename TPortion>
template <typename TLeft, typename TRight>
bool TBySnapshot<TPortion>::operator()(const TLeft& left, const TRight& right) const {
    const auto leftSnapshot = left->RecordSnapshotMin();
    const auto rightSnapshot = right->RecordSnapshotMin();
    if (leftSnapshot < rightSnapshot) {
        return true;
    }
    if (rightSnapshot < leftSnapshot) {
        return false;
    }
    return std::forward_as_tuple(left->IndexKeyEnd(), left->GetPortionId()) < std::forward_as_tuple(right->IndexKeyEnd(), right->GetPortionId());
}

template <std::totally_ordered TKey, typename TPortion>
TLayout<TKey, TPortion>::TLayout(const ui8 topLevel)
    : TopLevel(topLevel)
    , TreeLevels(static_cast<size_t>(topLevel) + 1)
{
}

template <std::totally_ordered TKey, typename TPortion>
ui8 TLayout<TKey, TPortion>::GetTopLevel() const {
    return TopLevel;
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::GetRegistry() const -> const THashMap<ui64, TEntry>& {
    return Registry;
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::GetLine() const -> const TEndSorted& {
    return Line;
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::GetAccumulator() const -> const TEndSorted& {
    return Accumulator;
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::GetTreeLevel(const ui8 level) const -> const TTreeLevel& {
    YDB_LOG_VERIFY(level >= FIRST_TREE_LEVEL && level <= TopLevel, {"level", (ui32)level});
    return TreeLevels[level];
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::GetOutside() const -> const TSnapshotSorted& {
    return Outside;
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::GetOutsideUnlocked() const -> const TSnapshotSorted& {
    return OutsideUnlocked;
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::GetHandedOut() const -> const THashMap<ui64, TConstPtr>& {
    return HandedOut;
}

template <std::totally_ordered TKey, typename TPortion>
std::optional<ui8> TLayout<TKey, TPortion>::GetLevelOf(const ui64 portionId) const {
    const auto it = Registry.find(portionId);
    if (it == Registry.end()) {
        return std::nullopt;
    }
    return it->second.Level;
}

template <std::totally_ordered TKey, typename TPortion>
ui64 TLayout<TKey, TPortion>::GetHeight(const ui8 level) const {
    return static_cast<ui64>(std::max<i32>(0, GetTreeLevel(level).Tree.GetMaxCount()));
}

template <std::totally_ordered TKey, typename TPortion>
bool TLayout<TKey, TPortion>::IntersectsLine(const TPortion& p) const {
    return IntersectsDisjointSet(Line, p.IndexKeyStart(), p.IndexKeyEnd());
}

template <std::totally_ordered TKey, typename TPortion>
bool TLayout<TKey, TPortion>::IntersectsDisjointSet(const TEndSorted& portions, const TKey& start, const TKey& end) {
    const auto it = portions.lower_bound(start);
    return it != portions.end() && !(end < (*it)->IndexKeyStart());
}

template <std::totally_ordered TKey, typename TPortion>
void TLayout<TKey, TPortion>::Insert(const TPtr& p, const ui8 level) {
    const ui64 id = p->GetPortionId();
    YDB_LOG_VERIFY(Registry.emplace(id, TEntry{ .Portion = p, .Level = level }).second, {"portion_id", id});
    Attach(p, level);
    Touched.set(level);
    if (level != LINE_LEVEL) {
        YDB_LOG_VERIFY(Outside.insert(p).second, {"portion_id", id});
        YDB_LOG_VERIFY(OutsideUnlocked.insert(p).second, {"portion_id", id});
    }
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::Erase(const ui64 id) -> TEntry {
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

template <std::totally_ordered TKey, typename TPortion>
void TLayout<TKey, TPortion>::HandOut(const ui64 id, const bool moving) {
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

template <std::totally_ordered TKey, typename TPortion>
void TLayout<TKey, TPortion>::Restore(const ui64 id) {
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

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::TakeTouched() -> TTouchedLevels {
    return std::exchange(Touched, TTouchedLevels());
}

template <std::totally_ordered TKey, typename TPortion>
TConclusionStatus TLayout<TKey, TPortion>::CheckInvariants() const {
    if (const auto status = CheckRegistry(); status.IsFail()) {
        return status;
    }
    if (const auto status = CheckLine(); status.IsFail()) {
        return status;
    }
    return CheckTreeLevels();
}

template <std::totally_ordered TKey, typename TPortion>
auto TLayout<TKey, TPortion>::TreeLevelAt(const ui8 level) -> TTreeLevel& {
    YDB_LOG_VERIFY(level >= FIRST_TREE_LEVEL && level <= TopLevel, {"level", (ui32)level});
    return TreeLevels[level];
}

template <std::totally_ordered TKey, typename TPortion>
void TLayout<TKey, TPortion>::Attach(const TPtr& p, const ui8 level) {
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

template <std::totally_ordered TKey, typename TPortion>
void TLayout<TKey, TPortion>::Detach(const TConstPtr& p, const ui8 level) {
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

template <std::totally_ordered TKey, typename TPortion>
TConclusionStatus TLayout<TKey, TPortion>::CheckRegistry() const {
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

template <std::totally_ordered TKey, typename TPortion>
TConclusionStatus TLayout<TKey, TPortion>::CheckEntry(const ui64 id, const TEntry& entry) const {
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
        return TConclusionStatus::Fail(TStringBuilder() << "portion " << id << " membership in level " << (ui32)entry.Level << " is " << found
                                                        << ", expected " << expectedInStructure);
    }
    return TConclusionStatus::Success();
}

template <std::totally_ordered TKey, typename TPortion>
TConclusionStatus TLayout<TKey, TPortion>::CheckLine() const {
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

template <std::totally_ordered TKey, typename TPortion>
TConclusionStatus TLayout<TKey, TPortion>::CheckTreeLevels() const {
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

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
