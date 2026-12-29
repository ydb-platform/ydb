#pragma once

#include "layout.h"
#include "settings.h"
#include "tasks.h"

#include <concepts>
#include <optional>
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
    TAdvanceComposer(const TSnapshotTilingSettings& settings, const TLayout& layout, TIsLocked isLocked);

    /// The advance task of the target; nothing when inputs held by other tasks block it.
    std::optional<TTask> Compose(const TEntry& entry) const;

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
    static bool SweepsBefore(const TCandidate& a, const TCandidate& b);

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

        TCandidate Make(const TConstPtr& p, const bool line) const;

        /// Line portions come out whatever their state and are judged when taken: a held one cuts the window.
        void FillLine();

        /// A locked tree portion and the target become heads like any other and are passed over when their turn comes.
        /// Skipping them here would walk every locked portion of the level, however far beyond the window it starts.
        void FillStart(const size_t index);

    public:
        TSweepCursors(const TLayout& layout, const TKey& left, const ui64 targetId, TIsLocked isLocked, const ui64 skipsLimit);
        const std::optional<TKey>& GetSkipLimitAt() const;

        /// The next candidate starting at or before the border, in sweep order; nothing when every remaining one starts
        /// beyond it.
        std::optional<TCandidate> Next(const TKey& right);
    };

    /// A normal-size target: the window swept from the target; a target with nothing to take is a metadata move, and the
    /// line is checked again when the move lands. The output carries the line's level when line portions were taken, so
    /// the slice inside the window enters the line whatever its snapshot; otherwise it keeps the target's level and the
    /// arrival rule admits the slice with the target's rows, old enough and free of the line.
    std::optional<TTask> ComposeLargeAdvance(const TConstPtr& target, const ui8 level) const;

    /// A small target: the window swept from the target, line and tree portions alike; when nothing intersects, the
    /// nearest line portion without a separating cut, else the nearest normal-size portion on any level, else the nearest
    /// small portions; then the accumulator portions inside the task's span and before the cut, as many as fit.
    std::optional<TTask> ComposeSmallAdvance(const TConstPtr& target) const;

    /// The window starts at the target, or at the first line portion the target intersects, and takes every unlocked
    /// portion of the line and of the tree levels that intersects it, in sweep order. A taken portion that reaches further
    /// right grows the window, so overlapping neighbours chain until a gap or the budget. The sweep stops at the first
    /// portion that does not fit or that another task holds, and the window is cut at its start: everything inside is
    /// absorbed whole, so the slice inside can enter the line, and the parts beyond are remainders placed as arrivals.
    /// A held line portion blocks the target when it covers the left border or is met before anything was taken, since
    /// the cut window would then hold nothing but a prefix of the target.
    /// Locked tree portions inside the window are passed over, up to as many as the dry sweep may consider; beyond that
    /// the window is cut too. Where a cut may fall is settled last, see SettleCut.
    std::optional<TWindow> SweepWindow(TTask& task, const TConstPtr& target) const;

    /// Sweeps on from the candidate that did not fit, without taking anything, to learn what the uncut window would
    /// cost. The walk is diagnostic, hence the caps.
    void DrySweep(TWindow& window, TSweepCursors& cursors, const TCandidate& overBudget) const;

    /// Where a cut window ends. No cut goes through a taken line portion: where one would, the window closes at the last
    /// key of the last taken line portion instead, so that no row that was in the line leaves it. When the portion that
    /// does not fit covers the left border itself and no line portion was taken, no cut leaves a non-empty window, so
    /// the window closes before the first line portion, or at the target's end without the line.
    static void SettleCut(TWindow& window, const std::optional<TKey>& lineEnd, const std::optional<TKey>& firstLineStart, const TKey& targetEnd);

    /// The window's borders as checkpoints: the slice inside is absorbed whole and enters the line; a cut window is a prefix.
    static void ApplyWindow(TTask& task, const TWindow& window);

    /// Drops cuts at the task's outer borders, which would produce empty slices, then sorts and deduplicates.
    static void FinalizeCheckPoints(TTask& task);

    /// The nearest line portion to a range that intersects none: the successor in end-key order, then the predecessor.
    TConstPtr NearestLinePortion(const TKey& start) const;

    /// The nearest normal-size portion on any tree level: the successor with the smallest end key, then the
    /// predecessor with the largest end key.
    TConstPtr NearestTreePortion(const TKey& start) const;

    /// A table without any normal-size portion: the target with its nearest small portions in end-key order, successor
    /// and predecessor in turn, within the budget.
    void TakeNearestSmall(TTask& task, const TConstPtr& target) const;

    /// The accumulator portions inside the task's span join it while the budget lasts: those ending before the limit,
    /// and not beyond the last key. The reason the window was cut for stays the task's stop cause.
    void TopUpFromAccumulator(TTask& task, const TConstPtr& target, const std::optional<TKey>& limit, const std::optional<TKey>& lastKey) const;

    /// The first neighbour always fits, so that a task has at least two inputs; later ones only within the budget.
    bool TryAppend(TTask& task, const TConstPtr& p, bool& neighbourTaken) const;

    /// Line portions stay in their set while handed out, so availability checks both.
    bool IsAvailable(const TConstPtr& p) const;

    /// How far the dry sweep behind IdealBytes goes: ideal_sweep_budgets snapshot byte budgets, saturating.
    ui64 IdealSweepLimit() const;

    /// The same cap in candidates: the byte cap alone lets the dry sweep walk tens of thousands of small portions.
    ui64 IdealSweepSteps() const;
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling

#include "advance-inl.h"
