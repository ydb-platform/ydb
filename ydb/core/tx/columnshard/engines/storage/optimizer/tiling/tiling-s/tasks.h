#pragma once

#include "layout.h"
#include "settings.h"

#include <ydb/core/tx/columnshard/engines/storage/optimizer/abstract/optimizer.h>

#include <util/generic/function_ref.h>

#include <concepts>
#include <optional>
#include <utility>
#include <vector>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

enum class ETaskKind: ui8 {
    Merge,
    /// Change the inputs' level to the line without rewriting them.
    MetadataMove,
};

enum class ETaskReason: ui8 {
    Accumulator,
    Level,
    AdvanceMerge,
    AdvancePrefix,
    AdvanceMove,
};

/// Why the composition of a task stopped taking portions. Held: an advance met a line portion that another task holds.
enum class EStopCause: ui8 {
    Exhausted,
    PortionsLimit,
    BytesLimit,
    Held,
};

/// The caps of a task: raw bytes of its inputs and their number.
struct TTaskBudget {
    ui64 Bytes = 0;
    ui64 Portions = 0;
    static TTaskBudget For(const TSnapshotTilingSettings& settings, const ETaskReason reason);
};

template <std::totally_ordered TKey, typename TPortion>
struct TTask {
    /// A cut of the merged output at Key; the key itself goes to the slice on its left or on its right.
    struct TCheckPoint {
        TKey Key;
        bool KeyBelongsToLeft = true;

        bool operator<(const TCheckPoint& other) const;

        bool operator==(const TCheckPoint& other) const = default;
    };

    std::vector<typename TPortion::TConstPtr> Portions;
    /// Cuts of the merged output, sorted; a slice between two cuts is placed on its own by the arrival rule.
    std::vector<TCheckPoint> CheckPoints;
    ETaskKind Kind = ETaskKind::Merge;
    ETaskReason Reason = ETaskReason::Level;
    /// The level of the unit, or of the advance's target, that the task was built from.
    ui8 SourceLevel = 0;
    /// Persisted as the outputs' CompactionLevel; only 1 has a meaning for placement.
    ui8 TargetLevel = 0;
    TOptimizationPriority Priority = TOptimizationPriority::Zero();
    /// Raw bytes of the inputs: the size the task holds in memory.
    ui64 Bytes = 0;
    /// For an advance merge, the raw bytes the task would have had without the budget; equal to Bytes when the window
    /// was not cut, zero for other tasks.
    ui64 IdealBytes = 0;
    /// The dry sweep behind IdealBytes stopped at its cap with candidates left: IdealBytes is a lower bound.
    bool IdealCapped = false;
    EStopCause StopCause = EStopCause::Exhausted;

    void Append(const typename TPortion::TConstPtr& p);

    /// Whether the candidate fits the budget of the task's reason; when it does not, the task remembers which cap
    /// stopped it.
    bool Fits(const TSnapshotTilingSettings& settings, const TPortion& candidate);

    /// Whether the task can take nothing more, whatever the candidate. Checked before a scan, so that a full task does
    /// not walk the portions it would reject one by one.
    bool IsFull(const TSnapshotTilingSettings& settings);

    /// The key range that encloses the inputs, from the smallest start to the largest end; the task is not empty.
    std::pair<TKey, TKey> Span() const;
};

/// The engine's locks as a task request sees them: whether another process holds the portion.
template <typename TPortion>
using TIsLocked = TFunctionRef<bool(const typename TPortion::TConstPtr&)>;

/// Composes the tasks of the units that are compacted within themselves, a tree level and the accumulator, during one
/// task request. Whether the unit is due and at what priority is the planner's decision: a task is composed whatever
/// the unit's trigger says and comes without a priority. The settings, the layout and the lock callback are borrowed
/// and must outlive the composer.
template <std::totally_ordered TKey, typename TPortion>
class TUnitComposer {
public:
    using TConstPtr = typename TPortion::TConstPtr;
    using TLayout = NSnapshotTiling::TLayout<TKey, TPortion>;
    using TTask = NSnapshotTiling::TTask<TKey, TPortion>;
    using TIsLocked = NSnapshotTiling::TIsLocked<TPortion>;

    TUnitComposer(const TSnapshotTilingSettings& settings, const TLayout& layout, TIsLocked isLocked);

    /// The unlocked stack at the level's highest point, oldest first, within the budget but at least two portions; then
    /// the top-up.
    std::optional<TTask> BuildLevelTask(const ui8 level) const;

    /// The accumulator task: up to the budget, in end-key order so that neighbours meet.
    std::optional<TTask> BuildAccumulatorTask() const;

private:
    const TSnapshotTilingSettings& Settings;
    const TLayout& Layout;
    const TIsLocked IsLocked;

    /// Portions of other tree levels whose whole key range lies inside the task's union range join while the budget
    /// lasts, lower levels first; the line and the accumulator never join.
    void TopUp(TTask& task, const ui8 ownLevel) const;
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling

#include "tasks-inl.h"
