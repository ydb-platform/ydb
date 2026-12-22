#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>

#include <ydb/library/conclusion/status.h>

#include <library/cpp/json/writer/json_value.h>
#include <util/datetime/base.h>
#include <util/system/types.h>

#include <optional>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

/// Settings of the tiling-s planner.
struct TSnapshotTilingSettings {
    /// The message the settings are stored in.
    using TProto = NKikimrSchemeOp::TCompactionPlannerConstructorContainer::TSnapshotTilingOptimizer;

    /// Portions below this blob size go to the accumulator.
    ui64 AccumulatorPortionSizeLimit = 512ULL * 1024;
    /// Width threshold T: wider than T against the level below stays on the current level.
    ui8 WidthThreshold = 10;
    /// Interval-tree levels, numbered from 2 up to 1 + TreeLevelsCount.
    ui8 TreeLevelsCount = 10;
    /// Height at which a tree level produces a task (inclusive).
    ui64 TriggerHeight = 10;
    /// Height at which a tree level reports overload (inclusive).
    ui64 OverloadHeight = 15;
    /// Accumulator task trigger and overload, in portions.
    ui64 AccumulatorTriggerPortions = 1'000;
    ui64 AccumulatorOverloadPortions = 10'000;
    /// Budget of each task kind. Bytes are raw, uncompressed: what a task holds in memory; the small-portion limit above
    /// is in blob bytes. A task takes two inputs even beyond the bytes.
    ui64 AccumulatorTaskBytes = 256ULL * 1024 * 1024;
    ui64 LevelTaskBytes = 256ULL * 1024 * 1024;
    ui64 SnapshotTaskBytes = 256ULL * 1024 * 1024;
    ui64 AccumulatorTaskPortions = 10'000;
    ui64 LevelTaskPortions = 1'000;
    ui64 SnapshotTaskPortions = 1'000;
    /// How far the diagnostic sweep behind an advance's IdealBytes goes, in snapshot budgets; without the cap it would
    /// walk every portion the window chains to.
    ui32 IdealSweepBudgets = 8;
    /// Expected blob size of an output portion; every byte budget must hold at least MinTaskPortionsFactor of them.
    ui64 PortionExpectedSize = 4ULL * 1024 * 1024;
    ui32 MinTaskPortionsFactor = 16;
    /// Settle time: the advance ignores younger portions.
    TDuration SettleTime = TDuration::Seconds(10);
    /// Lag of the compacted snapshot S behind the clock from which the advance runs by itself. Without a delay overload
    /// it is then the last source of its shard, taken when nothing else is due, and the shards of the node share it by
    /// delay buckets: bucket n is a lag in [trigger * 2^(n-1), trigger * 2^n), and a shard yields to the shards in higher
    /// buckets. Not set: only a forced compaction runs the advance, which it does below the trigger too.
    std::optional<TDuration> DelayTrigger = TDuration::Minutes(15);
    /// Lag at which the advance is critical and the planner reports overload. When set, the advance is a source like the
    /// others, its level rising linearly from the trigger. Not set, the default: the lag is never an overload. Needs a
    /// trigger below it.
    std::optional<TDuration> DelayOverload;
    /// An advance whose every target is blocked is asked again after this long, in case a lock was released without a
    /// portion change.
    TDuration StallRetry = TDuration::Minutes(1);
    ui32 CompactionThreads = 2;
    /// Node gap rule: a source more than this many levels below the node's highest overload level is held back, except
    /// the advance of a forced compaction. For the advance by delay buckets the scale goes on below level 0, the node's
    /// highest bucket first: with 3, the three highest buckets advance while no shard has a source at its trigger, one
    /// bucket fewer for every level some shard is at, none from level 3.
    ui32 MaxPriorityGap = 3;

    ui8 TopLevel() const {
        return static_cast<ui8>(1 + TreeLevelsCount);
    }

    TConclusionStatus Validate() const;

    /// The stored form: every setting, so that a later change of a default leaves the table as it was set up; a delay
    /// that is not set is stored as zero.
    void SerializeToProto(TProto& proto) const;

    /// A field that is absent leaves its setting as it is; task_bytes and task_portions set the budget of all three task
    /// kinds at once, unless a kind has a field of its own. A value beyond the range of its setting is an error. Ends
    /// with Validate.
    TConclusionStatus DeserializeFromProto(const TProto& proto);

    /// The stored form as JSON. The keys are the field names of the message in snake case; durations end in _seconds:
    /// settle_time_seconds, delay_trigger_seconds, delay_overload_seconds, stall_retry_seconds.
    NJson::TJsonValue SerializeToJson() const;

    /// The same keys, converted to the message and read from it; the two delays take null, or zero, for not set, and a
    /// key that is absent means the default. Strict: an unknown key is an error, except the two keys of the planner
    /// container itself, node_portions_count_limit and weight_kff, which the container reads before it hands the same
    /// object down. Not strict, unknown keys are ignored: settings that were stored as JSON text are read that way.
    TConclusionStatus DeserializeFromJson(const NJson::TJsonValue& json, const bool strict = true);
};

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
