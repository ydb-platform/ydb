#include "settings.h"

#include <ydb/core/tx/columnshard/engines/storage/optimizer/tiling/counters.h>

#include <library/cpp/protobuf/json/json2proto.h>
#include <library/cpp/protobuf/json/proto2json.h>
#include <util/string/builder.h>

#include <concepts>
#include <exception>
#include <optional>
#include <tuple>

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

namespace {

/// A setting takes the value of its field, which is 64 bits wide whatever the setting is; the range is checked before.
template <std::unsigned_integral T>
void Assign(T& setting, const ui64 value) {
    setting = static_cast<T>(value);
}

void Assign(TDuration& setting, const ui64 seconds) {
    setting = TDuration::Seconds(seconds);
}

/// Zero seconds: the delay is not set.
void Assign(std::optional<TDuration>& setting, const ui64 seconds) {
    setting = seconds ? std::optional<TDuration>(TDuration::Seconds(seconds)) : std::nullopt;
}

}   // namespace

TConclusionStatus TSnapshotTilingSettings::Validate() const {
    if (WidthThreshold < 1) {
        return TConclusionStatus::Fail("tiling-s: width_threshold must be at least 1");
    }
    if (TreeLevelsCount < 1 || TreeLevelsCount > NTiling::TILING_LAYERS_COUNT) {
        return TConclusionStatus::Fail(TStringBuilder() << "tiling-s: tree_levels_count must be in [1, " << NTiling::TILING_LAYERS_COUNT << "]");
    }
    if (TriggerHeight < 2 || OverloadHeight <= TriggerHeight) {
        return TConclusionStatus::Fail("tiling-s: trigger_height must be at least 2 and below overload_height");
    }
    if (AccumulatorTriggerPortions < 2 || AccumulatorOverloadPortions <= AccumulatorTriggerPortions) {
        return TConclusionStatus::Fail("tiling-s: accumulator_trigger_portions must be at least 2 and below accumulator_overload_portions");
    }
    for (const auto& [name, portions] :
        std::initializer_list<std::pair<const char*, ui64>>{ { "accumulator_task_portions", AccumulatorTaskPortions },
            { "level_task_portions", LevelTaskPortions }, { "snapshot_task_portions", SnapshotTaskPortions } }) {
        if (portions < 2) {
            return TConclusionStatus::Fail(TStringBuilder() << "tiling-s: " << name << " must be at least 2");
        }
    }
    if (PortionExpectedSize == 0) {
        return TConclusionStatus::Fail("tiling-s: portion_expected_size must be positive");
    }
    if (AccumulatorPortionSizeLimit > PortionExpectedSize) {
        return TConclusionStatus::Fail("tiling-s: accumulator_portion_size_limit must not exceed portion_expected_size");
    }
    if (MinTaskPortionsFactor > 0 && PortionExpectedSize > Max<ui64>() / MinTaskPortionsFactor) {
        return TConclusionStatus::Fail("tiling-s: portion_expected_size times min_task_portions_factor is out of range");
    }
    for (const auto& [name, bytes] : std::initializer_list<std::pair<const char*, ui64>>{ { "accumulator_task_bytes", AccumulatorTaskBytes },
             { "level_task_bytes", LevelTaskBytes }, { "snapshot_task_bytes", SnapshotTaskBytes } }) {
        if (bytes < static_cast<ui64>(MinTaskPortionsFactor) * PortionExpectedSize) {
            return TConclusionStatus::Fail(TStringBuilder() << "tiling-s: " << name << " (" << bytes << ") must hold at least "
                                                            << MinTaskPortionsFactor << " expected portions of " << PortionExpectedSize
                                                            << " bytes; raise it or lower portion_expected_size");
        }
    }
    if (IdealSweepBudgets < 1) {
        return TConclusionStatus::Fail("tiling-s: ideal_sweep_budgets must be at least 1");
    }
    if (SettleTime == TDuration::Zero()) {
        return TConclusionStatus::Fail("tiling-s: settle_time must be positive");
    }
    if (DelayTrigger && *DelayTrigger == TDuration::Zero()) {
        return TConclusionStatus::Fail("tiling-s: delay_trigger_seconds must be positive or null");
    }
    if (DelayOverload && (!DelayTrigger || *DelayOverload <= *DelayTrigger)) {
        return TConclusionStatus::Fail("tiling-s: delay_overload_seconds needs delay_trigger_seconds set and below it");
    }
    if (StallRetry == TDuration::Zero()) {
        return TConclusionStatus::Fail("tiling-s: stall_retry_seconds must be positive");
    }
    return TConclusionStatus::Success();
}

void TSnapshotTilingSettings::SerializeToProto(TProto& proto) const {
    proto.SetAccumulatorPortionSizeLimit(AccumulatorPortionSizeLimit);
    proto.SetWidthThreshold(WidthThreshold);
    proto.SetTreeLevelsCount(TreeLevelsCount);
    proto.SetTriggerHeight(TriggerHeight);
    proto.SetOverloadHeight(OverloadHeight);
    proto.SetAccumulatorTriggerPortions(AccumulatorTriggerPortions);
    proto.SetAccumulatorOverloadPortions(AccumulatorOverloadPortions);
    proto.SetAccumulatorTaskBytes(AccumulatorTaskBytes);
    proto.SetLevelTaskBytes(LevelTaskBytes);
    proto.SetSnapshotTaskBytes(SnapshotTaskBytes);
    proto.SetAccumulatorTaskPortions(AccumulatorTaskPortions);
    proto.SetLevelTaskPortions(LevelTaskPortions);
    proto.SetSnapshotTaskPortions(SnapshotTaskPortions);
    proto.SetIdealSweepBudgets(IdealSweepBudgets);
    proto.SetPortionExpectedSize(PortionExpectedSize);
    proto.SetMinTaskPortionsFactor(MinTaskPortionsFactor);
    proto.SetSettleTimeSeconds(SettleTime.Seconds());
    // Not set is stored as zero: an absent field would read back as the default.
    proto.SetDelayTriggerSeconds(DelayTrigger ? DelayTrigger->Seconds() : 0);
    proto.SetDelayOverloadSeconds(DelayOverload ? DelayOverload->Seconds() : 0);
    proto.SetStallRetrySeconds(StallRetry.Seconds());
    proto.SetCompactionThreads(CompactionThreads);
    proto.SetMaxPriorityGap(MaxPriorityGap);
}

TConclusionStatus TSnapshotTilingSettings::DeserializeFromProto(const TProto& proto) {
    // A duration is kept in microseconds.
    const ui64 maxSeconds = Max<ui64>() / 1'000'000;
    for (const auto& [name, value, max] : std::initializer_list<std::tuple<const char*, ui64, ui64>>{
             { "width_threshold", proto.GetWidthThreshold(), Max<ui8>() },
             { "tree_levels_count", proto.GetTreeLevelsCount(), Max<ui8>() },
             { "ideal_sweep_budgets", proto.GetIdealSweepBudgets(), Max<ui32>() },
             { "min_task_portions_factor", proto.GetMinTaskPortionsFactor(), Max<ui32>() },
             { "settle_time_seconds", proto.GetSettleTimeSeconds(), maxSeconds },
             { "delay_trigger_seconds", proto.GetDelayTriggerSeconds(), maxSeconds },
             { "delay_overload_seconds", proto.GetDelayOverloadSeconds(), maxSeconds },
             { "stall_retry_seconds", proto.GetStallRetrySeconds(), maxSeconds },
             { "compaction_threads", proto.GetCompactionThreads(), Max<ui32>() },
             { "max_priority_gap", proto.GetMaxPriorityGap(), Max<ui32>() },
         }) {
        if (value > max) {
            return TConclusionStatus::Fail(TStringBuilder() << "tiling-s: " << name << " must not exceed " << max);
        }
    }
    // The shorthands first: a kind with a field of its own takes that one below.
    if (proto.HasTaskBytes()) {
        AccumulatorTaskBytes = LevelTaskBytes = SnapshotTaskBytes = proto.GetTaskBytes();
    }
    if (proto.HasTaskPortions()) {
        AccumulatorTaskPortions = LevelTaskPortions = SnapshotTaskPortions = proto.GetTaskPortions();
    }
    const auto take = [](const bool has, const ui64 value, auto& setting) {
        if (has) {
            Assign(setting, value);
        }
    };
    take(proto.HasAccumulatorPortionSizeLimit(), proto.GetAccumulatorPortionSizeLimit(), AccumulatorPortionSizeLimit);
    take(proto.HasWidthThreshold(), proto.GetWidthThreshold(), WidthThreshold);
    take(proto.HasTreeLevelsCount(), proto.GetTreeLevelsCount(), TreeLevelsCount);
    take(proto.HasTriggerHeight(), proto.GetTriggerHeight(), TriggerHeight);
    take(proto.HasOverloadHeight(), proto.GetOverloadHeight(), OverloadHeight);
    take(proto.HasAccumulatorTriggerPortions(), proto.GetAccumulatorTriggerPortions(), AccumulatorTriggerPortions);
    take(proto.HasAccumulatorOverloadPortions(), proto.GetAccumulatorOverloadPortions(), AccumulatorOverloadPortions);
    take(proto.HasAccumulatorTaskBytes(), proto.GetAccumulatorTaskBytes(), AccumulatorTaskBytes);
    take(proto.HasLevelTaskBytes(), proto.GetLevelTaskBytes(), LevelTaskBytes);
    take(proto.HasSnapshotTaskBytes(), proto.GetSnapshotTaskBytes(), SnapshotTaskBytes);
    take(proto.HasAccumulatorTaskPortions(), proto.GetAccumulatorTaskPortions(), AccumulatorTaskPortions);
    take(proto.HasLevelTaskPortions(), proto.GetLevelTaskPortions(), LevelTaskPortions);
    take(proto.HasSnapshotTaskPortions(), proto.GetSnapshotTaskPortions(), SnapshotTaskPortions);
    take(proto.HasIdealSweepBudgets(), proto.GetIdealSweepBudgets(), IdealSweepBudgets);
    take(proto.HasPortionExpectedSize(), proto.GetPortionExpectedSize(), PortionExpectedSize);
    take(proto.HasMinTaskPortionsFactor(), proto.GetMinTaskPortionsFactor(), MinTaskPortionsFactor);
    take(proto.HasSettleTimeSeconds(), proto.GetSettleTimeSeconds(), SettleTime);
    take(proto.HasDelayTriggerSeconds(), proto.GetDelayTriggerSeconds(), DelayTrigger);
    take(proto.HasDelayOverloadSeconds(), proto.GetDelayOverloadSeconds(), DelayOverload);
    take(proto.HasStallRetrySeconds(), proto.GetStallRetrySeconds(), StallRetry);
    take(proto.HasCompactionThreads(), proto.GetCompactionThreads(), CompactionThreads);
    take(proto.HasMaxPriorityGap(), proto.GetMaxPriorityGap(), MaxPriorityGap);
    return Validate();
}

NJson::TJsonValue TSnapshotTilingSettings::SerializeToJson() const {
    TProto proto;
    SerializeToProto(proto);
    NJson::TJsonValue json;
    NProtobufJson::Proto2Json(
        proto, json, NProtobufJson::TProto2JsonConfig().SetFieldNameMode(NProtobufJson::TProto2JsonConfig::FieldNameSnakeCaseDense));
    return json;
}

TConclusionStatus TSnapshotTilingSettings::DeserializeFromJson(const NJson::TJsonValue& json, const bool strict) {
    if (!json.IsMap()) {
        return TConclusionStatus::Fail("tiling-s: FEATURES must be a JSON object");
    }
    // The planner container's own keys (IOptimizerPlannerConstructor::DeserializeFromJson).
    NJson::TJsonValue settings = json;
    settings.EraseValue("node_portions_count_limit");
    settings.EraseValue("weight_kff");
    // The converter takes null for an absent key. Only for the two delays null has a meaning: not set.
    if (strict) {
        for (const auto& [key, value] : settings.GetMap()) {
            if (value.IsNull() && key != "delay_trigger_seconds" && key != "delay_overload_seconds") {
                return TConclusionStatus::Fail(TStringBuilder() << "tiling-s: " << key << " must not be null");
            }
        }
    }
    TProto proto;
    try {
        NProtobufJson::Json2Proto(settings, proto,
            NProtobufJson::TJson2ProtoConfig()
                .SetFieldNameMode(NProtobufJson::TJson2ProtoConfig::FieldNameSnakeCaseDense)
                .SetAllowUnknownFields(!strict));
    } catch (const std::exception& e) {
        return TConclusionStatus::Fail(TStringBuilder() << "tiling-s: " << e.what());
    }
    // Taken for absent by the converter, a null delay would stay at its default.
    if (json["delay_trigger_seconds"].IsNull()) {
        proto.SetDelayTriggerSeconds(0);
    }
    if (json["delay_overload_seconds"].IsNull()) {
        proto.SetDelayOverloadSeconds(0);
    }
    return DeserializeFromProto(proto);
}

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
