#include "key_range_autopartitioning_manager.h"
#include "key_range_partition_key.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/persqueue/common/partitioning_keys_manager.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/library/actors/core/log.h>

#include <library/cpp/time_provider/time_provider.h>

#include <util/generic/utility.h>

#include <map>
#include <optional>

namespace NKikimr::NPQ {

namespace {

using TSlidingWindow = NSlidingWindow::TSlidingWindow<NSlidingWindow::TSumOperation<ui64>>;

TPartitionKeyRange GetPartitionKeyRange(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId) {
    const auto* partition = GetPartitionConfig(config, partitionId);
    AFL_ENSURE(partition)("partition_id", partitionId);
    return TPartitionKeyRange::Parse(partition->GetKeyRange());
}

std::optional<TKeyRangePartitionKey> FindBalancedSplitKey(
    const std::map<TKeyRangePartitionKey, ui64>& keyToWeight,
    const TPartitionKeyRange& range,
    double writeLoadPercent,
    double scaleUpThresholdPercent)
{
    ui64 weightAfter = 0;
    for (const auto& [key, weight] : keyToWeight) {
        weightAfter += weight;
    }

    if (!keyToWeight.empty()) {
        const auto& [firstKey, firstWeight] = *keyToWeight.begin();
        if (firstWeight >= weightAfter - firstWeight
            && firstWeight * writeLoadPercent >= weightAfter * scaleUpThresholdPercent
            && !firstKey.IsStrictlyInside(range))
        {
            return std::nullopt;
        }
    }

    ui64 weightBefore = 0;
    for (const auto& [key, weight] : keyToWeight) {
        weightAfter -= weight;
        if (weightBefore >= weightAfter) {
            return key;
        }
        weightBefore += weight;
    }
    return std::nullopt;
}

class TKeyRangeAutopartitioningManager : public IAutopartitioningManager {
    static constexpr size_t Precision = 100;
    static constexpr size_t MaxSketchCount = 10;
    static constexpr TDuration SplitBoundaryTtl = TDuration::Seconds(1);

public:
    TKeyRangeAutopartitioningManager(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId)
        : Config(config)
        , KeyTypes(MakePartitionKeyTypes(config))
        , Range(GetPartitionKeyRange(config, partitionId))
    {
        RecreateWindows();
    }

    void OnWrite(const TString&, ui64 bytes, ui64, const TString& key) override {
        const auto now = TAppData::TimeProvider->Now();
        WrittenBytes->Update(bytes, now);
        auto partitionKey = TKeyRangePartitionKey::Parse(key, KeyTypes);
        if (partitionKey && partitionKey->IsInside(Range)) {
            WrittenKeys->Add(std::move(*partitionKey), bytes, now);
        }
    }

    void AddKeysStats(ETag, const NPQ::TPartitioningKeysManager&) override {
    }

    void CleanUp() override {
        WrittenKeys->RemoveOldSketches(TAppData::TimeProvider->Now());
    }

    NKikimrPQ::EScaleStatus GetScaleStatus(NKikimrPQ::EScaleStatus) override {
        if (!CanSplit()) {
            return NKikimrPQ::EScaleStatus::NORMAL;
        }
        const double writeLoadPercent = GetWriteLoadPercent();
        const auto scaleUpThresholdPercent = Config.GetPartitionStrategy().GetScaleUpPartitionWriteSpeedThresholdPercent();
        if (writeLoadPercent < scaleUpThresholdPercent) {
            return NKikimrPQ::EScaleStatus::NORMAL;
        }
        const auto now = TAppData::TimeProvider->Now();
        if (BoundaryTime + SplitBoundaryTtl <= now) {
            Boundary = FindSplitBoundary(now, writeLoadPercent, scaleUpThresholdPercent);
            BoundaryTime = now;
        }
        return Boundary ? NKikimrPQ::EScaleStatus::NEED_SPLIT : NKikimrPQ::EScaleStatus::NORMAL;
    }

    std::optional<TString> SplitBoundary() override {
        return Boundary;
    }

    TAutopartitioningManagerSnapshot GetSnapshot() override {
        return {};
    }

    void UpdateConfig(const NKikimrPQ::TPQTabletConfig& config) override {
        if (GetWindow(config) != WrittenBytes->GetDuration()) {
            RecreateWindows();
        }
    }

private:
    static TDuration GetWindow(const NKikimrPQ::TPQTabletConfig& config) {
        return TDuration::Seconds(Max<ui32>(1, config.GetPartitionStrategy().GetScaleThresholdSeconds()));
    }

    bool CanSplit() const {
        const auto& strategy = Config.GetPartitionStrategy();
        const auto strategyType = strategy.GetPartitionStrategyType();
        return (strategyType == NKikimrPQ::TPQTabletConfig::CAN_SPLIT || strategyType == NKikimrPQ::TPQTabletConfig::CAN_SPLIT_AND_MERGE)
            && Config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond()
            && strategy.GetScaleThresholdSeconds();
    }

    double GetWriteLoadPercent() const {
        return WrittenBytes->GetValue() * 100.0 / Config.GetPartitionStrategy().GetScaleThresholdSeconds()
            / Config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond();
    }

    std::optional<TString> FindSplitBoundary(TInstant now, double writeLoadPercent, double scaleUpThresholdPercent) {
        if (!WrittenKeys->MoreThanOneKey(now - GetWindow(Config))) {
            return std::nullopt;
        }
        const auto splitKey = FindBalancedSplitKey(
            WrittenKeys->SumWeightsByKey(now), Range, writeLoadPercent, scaleUpThresholdPercent);
        if (!splitKey || !splitKey->IsStrictlyInside(Range)) {
            return std::nullopt;
        }
        return splitKey->Key.GetBuffer();
    }

    void RecreateWindows() {
        const auto window = GetWindow(Config);
        WrittenBytes.ConstructInPlace(window, Precision);
        WrittenKeys.ConstructInPlace(Max<size_t>(1, Min<size_t>(MaxSketchCount, window.Seconds())), window);
    }

    const NKikimrPQ::TPQTabletConfig& Config;
    const TVector<NScheme::TTypeInfo> KeyTypes;
    const TPartitionKeyRange Range;

    TMaybe<TSlidingWindow> WrittenBytes;
    TMaybe<TBasicPartitioningKeysManager<TKeyRangePartitionKey>> WrittenKeys;

    std::optional<TString> Boundary;
    TInstant BoundaryTime;
};

} // anonymous

IAutopartitioningManager* CreateKeyRangeAutopartitioningManager(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId) {
    return new TKeyRangeAutopartitioningManager(config, partitionId);
}

}
