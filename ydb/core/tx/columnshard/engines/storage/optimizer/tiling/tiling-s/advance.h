#pragma once

#include "layout.h"
#include "settings.h"
#include "tasks.h"

#include <ydb/library/actors/core/log.h>

#include <util/generic/ylimits.h>

#include <algorithm>
#include <concepts>
#include <iterator>
#include <optional>
#include <tuple>
#include <utility>
#include <vector>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

/// Composes the advance: the task that merges a target, a portion outside the line, into the line, and so moves S
/// forward. Lives for one task request.
/// The task is cut out of the key space by a window. The window opens at the target and takes every portion of the line
/// and of the tree levels that intersects it, growing to the right as it does, until nothing more intersects or the
/// budget is spent; in the second case it is cut, and what the merge produces beyond the cut is placed as an arrival.
template <std::totally_ordered TKey, typename TPortion>
class TAdvanceComposer {
public:
    using TConstPtr = typename TPortion::TConstPtr;
    using TLayout = NSnapshotTiling::TLayout<TKey, TPortion>;
    using TEntry = typename TLayout::TEntry;
    using TTask = NSnapshotTiling::TTask<TKey, TPortion>;
    using TIsLocked = NSnapshotTiling::TIsLocked<TPortion>;

    /// For one task request: the settings, the layout and the lock callback are borrowed and must outlive the composer.
    TAdvanceComposer(const TSnapshotTilingSettings& settings, const TLayout& layout, TIsLocked isLocked)
        : Settings(settings)
        , Layout(layout)
        , IsLocked(isLocked)
    {
    }

    /// The advance task of the target; nothing when inputs held by other tasks block it.
    std::optional<TTask> Compose(const TEntry& entry) const {
        if (entry.Level == ACCUMULATOR_LEVEL) {
            return ComposeSmallAdvance(entry.Portion);
        }
        return ComposeLargeAdvance(entry.Portion, entry.Level);
    }

private:
    using TCheckPoint = typename TTask::TCheckPoint;
    using TEndSorted = typename TLayout::TEndSorted;
    using TStartSorted = typename TLayout::TStartSorted;
    using TTreeLevel = typename TLayout::TTreeLevel;

    const TSnapshotTilingSettings& Settings;
    const TLayout& Layout;
    const TIsLocked IsLocked;

    /// The key window of an advance: [Left, Right] inclusive when the sweep ran out of intersecting portions, [Left, Cut)
    /// when the budget or a portion held by another task stopped it.
    struct TWindow {
        TKey Left;
        TKey Right;
        std::optional<TKey> Cut;
        bool Complete = true;
        bool LineTaken = false;
        ui64 IdealBytes = 0;
        bool IdealCapped = false;
    };

    struct TCandidate {
        TConstPtr Portion;
        /// The start clamped to the window's left border: the order of the sweep.
        TKey EffectiveStart;
        /// Read once: the engine's key accessors build a row on every call.
        TKey End;
        ui64 Id = 0;
        bool Line = false;
        /// A locked tree portion or the target: it keeps its place in the order and is passed over there.
        bool Skip = false;
    };

    /// The order of the sweep: the clamped start, line portions first at equal starts, then the end key and the id, which
    /// make the order total. The two Line flags are crossed over, so that a line portion sorts before a tree one.
    static bool SweepsBefore(const TCandidate& a, const TCandidate& b) {
        return std::tie(a.EffectiveStart, b.Line, a.End, a.Id) < std::tie(b.EffectiveStart, a.Line, b.End, b.Id);
    }

    /// The candidates of a sweep in sweep order, read lazily from three kinds of source: the stack covering the left
    /// border, read once from every level's tree and sorted; the line from the left border on; and every level's
    /// start-ordered set from just beyond the left border. Each source yields its portions in sweep order, so the next
    /// candidate is the least of the sources' heads that starts inside the window; a head beyond the window waits until
    /// the window has grown to it. A step costs the number of sources, not of candidates.
    class TSweepCursors {
        const TLayout& Layout;
        const TKey Left;
        const ui64 TargetId;
        const TIsLocked IsLocked;
        std::vector<TCandidate> Stack;
        size_t StackNext = 0;
        typename TEndSorted::const_iterator LineNext;
        std::optional<TCandidate> LineHead;
        std::vector<typename TStartSorted::const_iterator> StartNext;
        std::vector<std::optional<TCandidate>> StartHeads;

        /// How many more heads may be passed over, and the start of the head the walk stopped at when none was left.
        ui64 SkipsLeft;
        std::optional<TKey> SkipLimitAt;

        TCandidate Make(const TConstPtr& p, const bool line) const {
            TKey effectiveStart = p->IndexKeyStart();
            if (effectiveStart < Left) {
                effectiveStart = Left;
            }
            return TCandidate{ .Portion = p, .EffectiveStart = std::move(effectiveStart), .End = p->IndexKeyEnd(), .Id = p->GetPortionId(),
                .Line = line };
        }

        /// Line portions come out whatever their state and are judged when taken: a held one cuts the window.
        void FillLine() {
            if (!LineHead && LineNext != Layout.GetLine().end()) {
                LineHead = Make(*LineNext, true);
                ++LineNext;
            }
        }

        /// A locked tree portion and the target become heads like any other and are passed over when their turn comes.
        /// Skipping them here would walk every locked portion of the level, however far beyond the window it starts.
        void FillStart(const size_t index) {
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

    public:
        TSweepCursors(const TLayout& layout, const TKey& left, const ui64 targetId, TIsLocked isLocked, const ui64 skipsLimit)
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

        const std::optional<TKey>& GetSkipLimitAt() const {
            return SkipLimitAt;
        }

        /// The next candidate starting at or before the border, in sweep order; nothing when every remaining one starts
        /// beyond it.
        std::optional<TCandidate> Next(const TKey& right) {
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
    };

    /// A normal-size target: the window swept from the target; a target with nothing to take is a metadata move, and the
    /// line is checked again when the move lands. The output carries the line's level when line portions were taken, so
    /// the slice inside the window enters the line whatever its snapshot; otherwise it keeps the target's level and the
    /// arrival rule admits the slice with the target's rows, old enough and free of the line.
    std::optional<TTask> ComposeLargeAdvance(const TConstPtr& target, const ui8 level) const {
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

    /// A small target: the window swept from the target, line and tree portions alike; when nothing intersects, the
    /// nearest line portion without a separating cut, else the nearest normal-size portion on any level, else the nearest
    /// small portions; then the accumulator portions inside the task's span and before the cut, as many as fit.
    std::optional<TTask> ComposeSmallAdvance(const TConstPtr& target) const {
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

    /// The window starts at the target, or at the first line portion the target intersects, and takes every unlocked
    /// portion of the line and of the tree levels that intersects it, in sweep order. A taken portion that reaches further
    /// right grows the window, so overlapping neighbours chain until a gap or the budget. The sweep stops at the first
    /// portion that does not fit or that another task holds, and the window is cut at its start: everything inside is
    /// absorbed whole, so the slice inside can enter the line, and the parts beyond are remainders placed as arrivals.
    /// A held line portion blocks the target when it covers the left border or is met before anything was taken, since
    /// the cut window would then hold nothing but a prefix of the target.
    /// Locked tree portions inside the window are passed over, up to as many as the dry sweep may consider; beyond that
    /// the window is cut too. Where a cut may fall is settled last, see SettleCut.
    std::optional<TWindow> SweepWindow(TTask& task, const TConstPtr& target) const {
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

    /// Sweeps on from the candidate that did not fit, without taking anything, to learn what the uncut window would
    /// cost. The walk is diagnostic, hence the caps.
    void DrySweep(TWindow& window, TSweepCursors& cursors, const TCandidate& overBudget) const {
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

    /// Where a cut window ends. No cut goes through a taken line portion: where one would, the window closes at the last
    /// key of the last taken line portion instead, so that no row that was in the line leaves it. When the portion that
    /// does not fit covers the left border itself and no line portion was taken, no cut leaves a non-empty window, so
    /// the window closes before the first line portion, or at the target's end without the line.
    static void SettleCut(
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

    /// The window's borders as checkpoints: the slice inside is absorbed whole and enters the line; a cut window is a prefix.
    static void ApplyWindow(TTask& task, const TWindow& window) {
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

    /// Drops cuts at the task's outer borders, which would produce empty slices, then sorts and deduplicates.
    static void FinalizeCheckPoints(TTask& task) {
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

    /// The nearest line portion to a range that intersects none: the successor in end-key order, then the predecessor.
    TConstPtr NearestLinePortion(const TKey& start) const {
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

    /// The nearest normal-size portion on any tree level: the successor with the smallest end key, then the
    /// predecessor with the largest end key.
    TConstPtr NearestTreePortion(const TKey& start) const {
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

    /// A table without any normal-size portion: the target with its nearest small portions in end-key order, successor
    /// and predecessor in turn, within the budget.
    void TakeNearestSmall(TTask& task, const TConstPtr& target) const {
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

    /// The accumulator portions inside the task's span join it while the budget lasts: those ending before the limit,
    /// and not beyond the last key. The reason the window was cut for stays the task's stop cause.
    void TopUpFromAccumulator(TTask& task, const TConstPtr& target, const std::optional<TKey>& limit, const std::optional<TKey>& lastKey) const {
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

    /// The first neighbour always fits, so that a task has at least two inputs; later ones only within the budget.
    bool TryAppend(TTask& task, const TConstPtr& p, bool& neighbourTaken) const {
        if (neighbourTaken && !task.Fits(Settings, *p)) {
            return false;
        }
        task.Append(p);
        neighbourTaken = true;
        return true;
    }

    /// Line portions stay in their set while handed out, so availability checks both.
    bool IsAvailable(const TConstPtr& p) const {
        return !Layout.GetRegistry().at(p->GetPortionId()).HandedOut && !IsLocked(p);
    }

    /// How far the dry sweep behind IdealBytes goes: ideal_sweep_budgets snapshot byte budgets, saturating.
    ui64 IdealSweepLimit() const {
        const ui64 budget = Settings.SnapshotTaskBytes;
        const ui64 factor = Settings.IdealSweepBudgets;
        return budget > Max<ui64>() / factor ? Max<ui64>() : budget * factor;
    }

    /// The same cap in candidates: the byte cap alone lets the dry sweep walk tens of thousands of small portions.
    ui64 IdealSweepSteps() const {
        const ui64 budget = Settings.SnapshotTaskPortions;
        const ui64 factor = Settings.IdealSweepBudgets;
        return budget > Max<ui64>() / factor ? Max<ui64>() : budget * factor;
    }
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
