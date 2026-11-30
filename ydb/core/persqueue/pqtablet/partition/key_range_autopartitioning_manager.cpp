#include "key_range_autopartitioning_manager.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/persqueue/common/partitioning_keys_manager.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/scheme/scheme_borders.h>
#include <ydb/core/scheme/scheme_types_defs.h>
#include <ydb/library/actors/core/log.h>

#include <library/cpp/time_provider/time_provider.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

#include <optional>

namespace NKikimr::NPQ {

namespace {

using TSlidingWindow = NSlidingWindow::TSlidingWindow<NSlidingWindow::TSumOperation<ui64>>;

constexpr size_t MaxPartitionKeySize = 1_KB;

struct TPartitionKey {
    TSerializedCellVec Key;
    TConstArrayRef<NScheme::TTypeInfo> KeyTypes;

    int Compare(const TSerializedCellVec& bound) const {
        return ComparePrefixBorders(KeyTypes,
            Key.GetCells(), PrefixModeLeftBorderInclusive,
            bound.GetCells(), PrefixModeLeftBorderInclusive);
    }

    friend bool operator<(const TPartitionKey& lhs, const TPartitionKey& rhs) {
        return lhs.Compare(rhs.Key) < 0;
    }

    friend bool operator==(const TPartitionKey& lhs, const TPartitionKey& rhs) {
        return lhs.Compare(rhs.Key) == 0;
    }
};

std::optional<TPartitionKey> ParsePartitionKey(const TString& key, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    TSerializedCellVec cells;
    if (key.empty() || key.size() > MaxPartitionKeySize || !TSerializedCellVec::TryParse(key, cells)
        || cells.GetCells().size() != keyTypes.size())
    {
        return std::nullopt;
    }
    for (size_t i = 0; i < keyTypes.size(); ++i) {
        if (NScheme::HasUnexpectedValueSize(cells.GetCells()[i], keyTypes[i])) {
            return std::nullopt;
        }
    }
    return TPartitionKey{std::move(cells), keyTypes};
}

bool IsInside(const TPartitionKey& key, const TPartitionKeyRange& range) {
    return (!range.FromBound || range.FromBound->GetCells().empty() || key.Compare(*range.FromBound) >= 0)
        && (!range.ToBound || range.ToBound->GetCells().empty() || key.Compare(*range.ToBound) < 0);
}

TPartitionKeyRange GetPartitionKeyRange(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId) {
    const auto* partition = GetPartitionConfig(config, partitionId);
    AFL_ENSURE(partition)("partition_id", partitionId);
    return TPartitionKeyRange::Parse(partition->GetKeyRange());
}

std::optional<TString> FindSplitBoundary(TVector<std::pair<TPartitionKey, ui64>> keys) {
    Sort(keys);
    ui64 totalBytes = 0;
    for (const auto& [_, bytes] : keys) {
        totalBytes += bytes;
    }

    std::optional<TString> boundary;
    ui64 bestHeavierBytes = totalBytes;
    ui64 leftBytes = 0;
    for (size_t i = 0; i < keys.size(); ++i) {
        const ui64 heavierBytes = Max(leftBytes, totalBytes - leftBytes);
        if (leftBytes && keys[i - 1].first < keys[i].first && heavierBytes < bestHeavierBytes) {
            boundary = keys[i].first.Key.GetBuffer();
            bestHeavierBytes = heavierBytes;
        }
        leftBytes += keys[i].second;
    }
    return boundary;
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

    void OnWrite(const TString& /*sourceId*/, ui64 bytes, ui64 /*messages*/, const TString& key) override {
        const auto now = TAppData::TimeProvider->Now();
        WrittenBytes->Update(bytes, now);
        auto partitionKey = ParsePartitionKey(key, KeyTypes);
        if (partitionKey && IsInside(*partitionKey, Range)) {
            WrittenKeys->Add(std::move(*partitionKey), bytes, now);
        }
    }

    void AddKeysStats(ETag /*tag*/, const NPQ::TPartitioningKeysManager& /*keysManager*/) override {
    }

    void CleanUp() override {
    }

    NKikimrPQ::EScaleStatus GetScaleStatus(NKikimrPQ::EScaleStatus /*currentState*/) override {
        if (!CanSplit() || !IsOverloaded()) {
            return NKikimrPQ::EScaleStatus::NORMAL;
        }
        const auto now = TAppData::TimeProvider->Now();
        if (BoundaryTime + SplitBoundaryTtl <= now) {
            Boundary = FindSplitBoundary(WrittenKeys->GetKeys(now));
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

    bool IsOverloaded() const {
        const auto& strategy = Config.GetPartitionStrategy();
        const double writeLoadPercent = WrittenBytes->GetValue() * 100.0 / strategy.GetScaleThresholdSeconds()
            / Config.GetPartitionConfig().GetWriteSpeedInBytesPerSecond();
        return writeLoadPercent >= strategy.GetScaleUpPartitionWriteSpeedThresholdPercent();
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
    TMaybe<TBasicPartitioningKeysManager<TPartitionKey>> WrittenKeys;

    std::optional<TString> Boundary;
    TInstant BoundaryTime;
};

} // anonymous

IAutopartitioningManager* CreateKeyRangeAutopartitioningManager(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId) {
    return new TKeyRangeAutopartitioningManager(config, partitionId);
}

}
