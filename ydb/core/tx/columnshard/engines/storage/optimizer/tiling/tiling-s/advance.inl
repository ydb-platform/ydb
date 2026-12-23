#pragma once

#include <ydb/library/actors/core/log.h>

#include <util/generic/ylimits.h>

#include <algorithm>
#include <iterator>
#include <tuple>
#include <utility>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

template <std::totally_ordered TKey, typename TPortion>
TAdvanceComposer<TKey, TPortion>::TAdvanceComposer(const TSnapshotTilingSettings& settings, const TLayout& layout, TIsLocked isLocked)
    : Settings(settings)
    , Layout(layout)
    , IsLocked(isLocked)
{
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::Compose(const TEntry& entry) const -> std::optional<TTask> {
    if (entry.Level == ACCUMULATOR_LEVEL) {
        return ComposeSmallAdvance(entry.Portion);
    }
    return ComposeLargeAdvance(entry.Portion, entry.Level);
}

template <std::totally_ordered TKey, typename TPortion>
bool TAdvanceComposer<TKey, TPortion>::SweepsBefore(const TCandidate& a, const TCandidate& b) {
    return std::tie(a.EffectiveStart, b.Line, a.End, a.Id) < std::tie(b.EffectiveStart, a.Line, b.End, b.Id);
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::TSweepCursors::Make(const TConstPtr& p, const bool line) const -> TCandidate {
    TKey effectiveStart = p->IndexKeyStart();
    if (effectiveStart < Left) {
        effectiveStart = Left;
    }
    return TCandidate{ .Portion = p, .EffectiveStart = std::move(effectiveStart), .End = p->IndexKeyEnd(), .Id = p->GetPortionId(),
        .Line = line };
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::TSweepCursors::FillLine() {
    if (!LineHead && LineNext != Layout.GetLine().end()) {
        LineHead = Make(*LineNext, true);
        ++LineNext;
    }
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::TSweepCursors::FillStart(const size_t index) {
    auto& head = StartHeads[index];
    auto& next = StartNext[index];
    const TStartSorted& starts = Layout.GetTreeLevel(static_cast<ui8>(FIRST_TREE_LEVEL + index)).Starts;
    if (!head && next != starts.end()) {
        const TConstPtr& p = *next;
        ++next;
        head = Make(p, false);
        head->Skip = p->GetPortionId() == TargetId || IsLocked(p);
    }
}

template <std::totally_ordered TKey, typename TPortion>
TAdvanceComposer<TKey, TPortion>::TSweepCursors::TSweepCursors(
    const TLayout& layout, const TKey& left, const ui64 targetId, TIsLocked isLocked, const ui64 skipsLimit)
    : Layout(layout)
    , Left(left)
    , TargetId(targetId)
    , IsLocked(isLocked)
    , LineNext(layout.GetLine().lower_bound(left))
    , SkipsLeft(skipsLimit)
{
    for (ui8 level = FIRST_TREE_LEVEL; level <= Layout.GetTopLevel(); ++level) {
        const TTreeLevel& treeLevel = Layout.GetTreeLevel(level);
        StartNext.push_back(treeLevel.Starts.upper_bound(left));
        StartHeads.emplace_back();
        if (treeLevel.Portions.empty()) {
            continue;
        }
        if (auto range = treeLevel.Tree.FindRange(left)) {
            range.ForEachValue([&](const ui64 id) {
                if (id != TargetId) {
                    const TConstPtr& p = Layout.GetRegistry().at(id).Portion;
                    if (!IsLocked(p)) {
                        Stack.push_back(Make(p, false));
                    }
                }
                return true;
            });
        }
    }
    std::sort(Stack.begin(), Stack.end(), SweepsBefore);
}

template <std::totally_ordered TKey, typename TPortion>
const std::optional<TKey>& TAdvanceComposer<TKey, TPortion>::TSweepCursors::GetSkipLimitAt() const {
    return SkipLimitAt;
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::TSweepCursors::Next(const TKey& right) -> std::optional<TCandidate> {
    while (true) {
        TCandidate* best = nullptr;
        // The source of the least eligible head: -2 the stack, -1 the line, otherwise the index of a tree level.
        i64 source = 0;
        const auto offer = [&](TCandidate& candidate, const i64 from) {
            if (!(right < candidate.EffectiveStart) && (!best || SweepsBefore(candidate, *best))) {
                best = &candidate;
                source = from;
            }
        };
        if (StackNext < Stack.size()) {
            offer(Stack[StackNext], -2);
        }
        FillLine();
        if (LineHead) {
            offer(*LineHead, -1);
        }
        for (size_t index = 0; index < StartHeads.size(); ++index) {
            FillStart(index);
            if (StartHeads[index]) {
                offer(*StartHeads[index], static_cast<i64>(index));
            }
        }
        if (!best) {
            return std::nullopt;
        }
        if (best->Skip) {
            if (SkipsLeft == 0) {
                SkipLimitAt = best->EffectiveStart;
                return std::nullopt;
            }
            --SkipsLeft;
            StartHeads[source].reset();
            continue;
        }
        TCandidate taken = std::move(*best);
        if (source == -2) {
            ++StackNext;
        } else if (source == -1) {
            LineHead.reset();
        } else {
            StartHeads[source].reset();
        }
        return taken;
    }
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::ComposeLargeAdvance(const TConstPtr& target, const ui8 level) const -> std::optional<TTask> {
    TTask task;
    task.Kind = ETaskKind::Merge;
    task.Reason = ETaskReason::AdvanceMerge;
    task.SourceLevel = level;
    task.TargetLevel = level;
    task.Append(target);
    const auto window = SweepWindow(task, target);
    if (!window) {
        return std::nullopt;
    }
    if (task.Portions.size() == 1) {
        task.Kind = ETaskKind::MetadataMove;
        task.Reason = ETaskReason::AdvanceMove;
        task.TargetLevel = LINE_LEVEL;
        return task;
    }
    if (window->LineTaken) {
        task.TargetLevel = LINE_LEVEL;
    }
    ApplyWindow(task, *window);
    FinalizeCheckPoints(task);
    task.IdealBytes = std::max(window->IdealBytes, task.Bytes);
    task.IdealCapped = window->IdealCapped;
    return task;
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::ComposeSmallAdvance(const TConstPtr& target) const -> std::optional<TTask> {
    TTask task;
    task.Kind = ETaskKind::Merge;
    task.Reason = ETaskReason::AdvanceMerge;
    task.SourceLevel = ACCUMULATOR_LEVEL;
    task.TargetLevel = LINE_LEVEL;
    task.Append(target);
    const auto window = SweepWindow(task, target);
    if (!window) {
        return std::nullopt;
    }
    // Where the slice that enters the line ends when the window was cut: before the cut, or at the window's last key.
    std::optional<TKey> limit;
    std::optional<TKey> lastKey;
    if (task.Portions.size() > 1) {
        ApplyWindow(task, *window);
        limit = window->Cut;
        if (!window->Complete && !window->Cut) {
            lastKey = window->Right;
        }
    } else if (!Layout.GetLine().empty()) {
        const TConstPtr neighbour = NearestLinePortion(target->IndexKeyStart());
        if (!neighbour) {
            return std::nullopt;
        }
        task.Append(neighbour);
    } else if (const TConstPtr neighbour = NearestTreePortion(target->IndexKeyStart())) {
        task.Append(neighbour);
    } else {
        task.TargetLevel = ACCUMULATOR_LEVEL;
        TakeNearestSmall(task, target);
        if (task.Portions.size() < 2) {
            return std::nullopt;
        }
        task.IdealBytes = task.Bytes;
        return task;
    }
    TopUpFromAccumulator(task, target, limit, lastKey);
    FinalizeCheckPoints(task);
    task.IdealBytes = std::max(window->IdealBytes, task.Bytes);
    task.IdealCapped = window->IdealCapped;
    return task;
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::SweepWindow(TTask& task, const TConstPtr& target) const -> std::optional<TWindow> {
    const TEndSorted& line = Layout.GetLine();
    const TKey start = target->IndexKeyStart();
    const TKey end = target->IndexKeyEnd();
    TWindow window{ .Left = start, .Right = end };
    std::optional<TKey> firstLineStart;
    if (const auto first = line.lower_bound(start); first != line.end() && !(end < (*first)->IndexKeyStart())) {
        firstLineStart = (*first)->IndexKeyStart();
        if (*firstLineStart < window.Left) {
            window.Left = *firstLineStart;
        }
        // A held line portion covering the left border blocks the target. Judged before the cursors are built:
        // behind one held line portion there may be thousands of blocked targets.
        if (!(window.Left < *firstLineStart) && !IsAvailable(*first)) {
            return std::nullopt;
        }
    }
    TSweepCursors cursors(Layout, window.Left, target->GetPortionId(), IsLocked, IdealSweepSteps());
    bool neighbourTaken = false;
    std::optional<TKey> lineEnd;
    std::optional<TCandidate> overBudget;
    while (auto candidate = cursors.Next(window.Right)) {
        const TConstPtr& p = candidate->Portion;
        if (candidate->Line && !IsAvailable(p)) {
            if (!neighbourTaken || !(window.Left < p->IndexKeyStart())) {
                return std::nullopt;
            }
            window.Cut = p->IndexKeyStart();
            window.Complete = false;
            task.StopCause = EStopCause::Held;
            break;
        }
        if (!TryAppend(task, p, neighbourTaken)) {
            window.Cut = p->IndexKeyStart();
            window.Complete = false;
            overBudget = std::move(candidate);
            break;
        }
        if (candidate->Line) {
            window.LineTaken = true;
            if (!lineEnd || *lineEnd < candidate->End) {
                lineEnd = candidate->End;
            }
        }
        if (window.Right < candidate->End) {
            window.Right = candidate->End;
        }
    }
    // Too many locked portions inside the window to pass over: the window is cut where the walk stopped, which is
    // as good a place as any, since everything that starts before it is taken or locked.
    if (!window.Cut && cursors.GetSkipLimitAt()) {
        if (!neighbourTaken) {
            return std::nullopt;
        }
        window.Cut = *cursors.GetSkipLimitAt();
        window.Complete = false;
        window.IdealCapped = true;
        task.StopCause = EStopCause::PortionsLimit;
    }
    window.IdealBytes = task.Bytes;
    if (overBudget) {
        DrySweep(window, cursors, *overBudget);
    }
    SettleCut(window, lineEnd, firstLineStart, end);
    return window;
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::DrySweep(TWindow& window, TSweepCursors& cursors, const TCandidate& overBudget) const {
    const ui64 bytesLimit = IdealSweepLimit();
    const ui64 stepsLimit = IdealSweepSteps();
    ui64 steps = 0;
    TKey dryRight = window.Right;
    const auto consider = [&](const TCandidate& candidate) {
        ++steps;
        window.IdealBytes += candidate.Portion->GetTotalRawBytes();
        if (dryRight < candidate.End) {
            dryRight = candidate.End;
        }
    };
    consider(overBudget);
    while (const auto candidate = cursors.Next(dryRight)) {
        if (window.IdealBytes >= bytesLimit || steps >= stepsLimit) {
            window.IdealCapped = true;
            break;
        }
        if (candidate->Line && !IsAvailable(candidate->Portion)) {
            break;
        }
        consider(*candidate);
    }
    if (cursors.GetSkipLimitAt()) {
        window.IdealCapped = true;
    }
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::SettleCut(
    TWindow& window, const std::optional<TKey>& lineEnd, const std::optional<TKey>& firstLineStart, const TKey& targetEnd) {
    if (!window.Cut) {
        return;
    }
    if (lineEnd && !(*lineEnd < *window.Cut)) {
        // The cut falls inside a taken line portion, at the start of a tree portion that did not fit or was passed
        // over. Cut there, and the rows of the line portion beyond it would leave the line with the remainder and
        // take S back to their snapshots. The window closes at the portion's last key instead; the portions left
        // out start before that key and go on overlapping the line, as tree portions may.
        window.Cut.reset();
        window.Right = *lineEnd;
    } else if (!(window.Left < *window.Cut)) {
        window.Cut.reset();
        if (firstLineStart && window.Left < *firstLineStart) {
            window.Cut = *firstLineStart;
        } else {
            window.Right = targetEnd;
        }
    }
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::ApplyWindow(TTask& task, const TWindow& window) {
    task.CheckPoints.push_back(TCheckPoint{ .Key = window.Left, .KeyBelongsToLeft = false });
    if (window.Cut) {
        task.CheckPoints.push_back(TCheckPoint{ .Key = *window.Cut, .KeyBelongsToLeft = false });
    } else {
        task.CheckPoints.push_back(TCheckPoint{ .Key = window.Right, .KeyBelongsToLeft = true });
    }
    if (!window.Complete) {
        task.Reason = ETaskReason::AdvancePrefix;
    }
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::FinalizeCheckPoints(TTask& task) {
    if (task.CheckPoints.empty()) {
        return;
    }
    const auto [spanStart, spanEnd] = task.Span();
    std::vector<TCheckPoint> kept;
    for (const auto& cut : task.CheckPoints) {
        if (!cut.KeyBelongsToLeft && !(spanStart < cut.Key)) {
            continue;
        }
        if (cut.KeyBelongsToLeft && !(cut.Key < spanEnd)) {
            continue;
        }
        kept.push_back(cut);
    }
    std::sort(kept.begin(), kept.end());
    kept.erase(std::unique(kept.begin(), kept.end()), kept.end());
    task.CheckPoints = std::move(kept);
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::NearestLinePortion(const TKey& start) const -> TConstPtr {
    const TEndSorted& line = Layout.GetLine();
    const auto successor = line.lower_bound(start);
    if (successor != line.end() && IsAvailable(*successor)) {
        return *successor;
    }
    if (successor != line.begin()) {
        const auto predecessor = std::prev(successor);
        if (IsAvailable(*predecessor)) {
            return *predecessor;
        }
    }
    return nullptr;
}

template <std::totally_ordered TKey, typename TPortion>
auto TAdvanceComposer<TKey, TPortion>::NearestTreePortion(const TKey& start) const -> TConstPtr {
    TConstPtr successor;
    TConstPtr predecessor;
    const auto cmp = TByEndKey<TKey, TPortion>();
    for (ui8 level = FIRST_TREE_LEVEL; level <= Settings.TopLevel(); ++level) {
        const auto& portions = Layout.GetTreeLevel(level).Portions;
        auto it = portions.lower_bound(start);
        for (auto s = it; s != portions.end(); ++s) {
            if (IsLocked(*s)) {
                continue;
            }
            if (!successor || cmp(*s, successor)) {
                successor = *s;
            }
            break;
        }
        for (auto p = it; p != portions.begin();) {
            --p;
            if (IsLocked(*p)) {
                continue;
            }
            if (!predecessor || cmp(predecessor, *p)) {
                predecessor = *p;
            }
            break;
        }
    }
    return successor ? successor : predecessor;
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::TakeNearestSmall(TTask& task, const TConstPtr& target) const {
    const TEndSorted& accumulator = Layout.GetAccumulator();
    const auto self = accumulator.find(target);
    YDB_LOG_VERIFY(self != accumulator.end(), {"portion_id", target->GetPortionId()});
    auto successor = std::next(self);
    auto predecessor = self;
    bool neighbourTaken = false;
    bool more = true;
    while (more) {
        more = false;
        while (successor != accumulator.end() && IsLocked(*successor)) {
            ++successor;
        }
        if (successor != accumulator.end()) {
            if (!TryAppend(task, *successor, neighbourTaken)) {
                return;
            }
            ++successor;
            more = true;
        }
        while (predecessor != accumulator.begin() && IsLocked(*std::prev(predecessor))) {
            --predecessor;
        }
        if (predecessor != accumulator.begin()) {
            --predecessor;
            if (!TryAppend(task, *predecessor, neighbourTaken)) {
                return;
            }
            more = true;
        }
    }
}

template <std::totally_ordered TKey, typename TPortion>
void TAdvanceComposer<TKey, TPortion>::TopUpFromAccumulator(
    TTask& task, const TConstPtr& target, const std::optional<TKey>& limit, const std::optional<TKey>& lastKey) const {
    const TEndSorted& accumulator = Layout.GetAccumulator();
    const EStopCause windowStop = task.StopCause;
    const auto [spanStart, spanEnd] = task.Span();
    for (auto it = accumulator.lower_bound(spanStart); it != accumulator.end() && !(spanEnd < (*it)->IndexKeyEnd()); ++it) {
        const TConstPtr& p = *it;
        if (task.IsFull(Settings) || (limit && !(p->IndexKeyEnd() < *limit)) || (lastKey && *lastKey < p->IndexKeyEnd())) {
            break;
        }
        if (p == target || p->IndexKeyStart() < spanStart || IsLocked(p)) {
            continue;
        }
        if (!task.Fits(Settings, *p)) {
            break;
        }
        task.Append(p);
    }
    if (windowStop != EStopCause::Exhausted) {
        task.StopCause = windowStop;
    }
}

template <std::totally_ordered TKey, typename TPortion>
bool TAdvanceComposer<TKey, TPortion>::TryAppend(TTask& task, const TConstPtr& p, bool& neighbourTaken) const {
    if (neighbourTaken && !task.Fits(Settings, *p)) {
        return false;
    }
    task.Append(p);
    neighbourTaken = true;
    return true;
}

template <std::totally_ordered TKey, typename TPortion>
bool TAdvanceComposer<TKey, TPortion>::IsAvailable(const TConstPtr& p) const {
    return !Layout.GetRegistry().at(p->GetPortionId()).HandedOut && !IsLocked(p);
}

template <std::totally_ordered TKey, typename TPortion>
ui64 TAdvanceComposer<TKey, TPortion>::IdealSweepLimit() const {
    const ui64 budget = Settings.SnapshotTaskBytes;
    const ui64 factor = Settings.IdealSweepBudgets;
    return budget > Max<ui64>() / factor ? Max<ui64>() : budget * factor;
}

template <std::totally_ordered TKey, typename TPortion>
ui64 TAdvanceComposer<TKey, TPortion>::IdealSweepSteps() const {
    const ui64 budget = Settings.SnapshotTaskPortions;
    const ui64 factor = Settings.IdealSweepBudgets;
    return budget > Max<ui64>() / factor ? Max<ui64>() : budget * factor;
}

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
