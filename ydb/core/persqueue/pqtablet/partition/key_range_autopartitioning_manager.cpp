#include "key_range_autopartitioning_manager.h"
#include "sourceid.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/persqueue/common/partitioning_keys_manager.h>
#include <ydb/core/persqueue/pqtablet/common/logging.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/scheme/scheme_borders.h>
#include <ydb/core/scheme/scheme_types_defs.h>

#include <library/cpp/time_provider/time_provider.h>

#include <util/generic/algorithm.h>
#include <util/generic/size_literals.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PERSQUEUE

namespace NKikimr::NPQ {

namespace {

using TSlidingWindow = NSlidingWindow::TSlidingWindow<NSlidingWindow::TSumOperation<ui64>>;

constexpr size_t MaxPartitionKeySize = 1_KB;

int CompareBounds(const TSerializedCellVec& lhs, const TSerializedCellVec& rhs, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    return ComparePrefixBorders(keyTypes,
        lhs.GetCells(), PrefixModeLeftBorderInclusive,
        rhs.GetCells(), PrefixModeLeftBorderInclusive);
}

bool HasValidCells(const TSerializedCellVec& key, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    const auto cells = key.GetCells();
    if (cells.size() > keyTypes.size()) {
        return false;
    }
    for (size_t i = 0; i < cells.size(); ++i) {
        if (NScheme::HasUnexpectedValueSize(cells[i], keyTypes[i])) {
            return false;
        }
    }
    return true;
}

bool IsValidKeyRange(const TPartitionKeyRange& range, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    return (!range.FromBound || HasValidCells(*range.FromBound, keyTypes))
        && (!range.ToBound || HasValidCells(*range.ToBound, keyTypes));
}

bool IsUnbounded(const TMaybe<TSerializedCellVec>& bound) {
    return !bound || bound->GetCells().empty();
}

bool IsInside(const TSerializedCellVec& key, const TPartitionKeyRange& range, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    return (IsUnbounded(range.FromBound) || CompareBounds(key, *range.FromBound, keyTypes) >= 0)
        && (IsUnbounded(range.ToBound) || CompareBounds(key, *range.ToBound, keyTypes) < 0);
}

bool IsStrictlyInside(const TSerializedCellVec& boundary, const TPartitionKeyRange& range, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    return (IsUnbounded(range.FromBound) || CompareBounds(boundary, *range.FromBound, keyTypes) > 0)
        && (IsUnbounded(range.ToBound) || CompareBounds(boundary, *range.ToBound, keyTypes) < 0);
}

TSerializedCellVec MakeFullKey(const TSerializedCellVec& bound, size_t keySize) {
    TVector<TCell> cells(bound.GetCells().begin(), bound.GetCells().end());
    cells.resize(keySize);
    return TSerializedCellVec(TSerializedCellVec::Serialize(cells));
}

struct TPartitionKey {
    TSerializedCellVec Key;
    TConstArrayRef<NScheme::TTypeInfo> KeyTypes;

    friend bool operator<(const TPartitionKey& lhs, const TPartitionKey& rhs) {
        return CompareBounds(lhs.Key, rhs.Key, lhs.KeyTypes) < 0;
    }

    friend bool operator==(const TPartitionKey& lhs, const TPartitionKey& rhs) {
        return CompareBounds(lhs.Key, rhs.Key, lhs.KeyTypes) == 0;
    }
};

std::optional<TPartitionKey> ParsePartitionKey(const TString& key, TConstArrayRef<NScheme::TTypeInfo> keyTypes) {
    TSerializedCellVec cells;
    if (key.empty() || key.size() > MaxPartitionKeySize || !TSerializedCellVec::TryParse(key, cells)
        || cells.GetCells().size() != keyTypes.size() || !HasValidCells(cells, keyTypes))
    {
        return std::nullopt;
    }
    return TPartitionKey{std::move(cells), keyTypes};
}

class TPartitionKeyLoad {
public:
    TPartitionKeyLoad(TVector<std::pair<TPartitionKey, ui64>> keys, const TPartitionKeyRange& range,
        TConstArrayRef<NScheme::TTypeInfo> keyTypes)
        : KeyTypes(keyTypes)
    {
        EraseIf(keys, [&](const auto& key) {
            return !key.second || !IsInside(key.first.Key, range, keyTypes);
        });
        Sort(keys, [](const auto& lhs, const auto& rhs) {
            return lhs.first < rhs.first;
        });

        ui64 bytes = 0;
        for (auto& [key, weight] : keys) {
            bytes += weight;
            Keys.push_back(std::move(key.Key));
            BytesUpTo.push_back(bytes);
        }
    }

    ui64 GetTotalBytes() const {
        return BytesUpTo.empty() ? 0 : BytesUpTo.back();
    }

    ui64 GetBytesBefore(const TSerializedCellVec& boundary) const {
        const auto it = LowerBound(Keys.begin(), Keys.end(), boundary, [&](const auto& key, const auto& value) {
            return CompareBounds(key, value, KeyTypes) < 0;
        });
        return it == Keys.begin() ? 0 : BytesUpTo[it - Keys.begin() - 1];
    }

    TVector<TSerializedCellVec> GetMedianKeys() const {
        TVector<TSerializedCellVec> result;
        const auto median = LowerBound(BytesUpTo.begin(), BytesUpTo.end(), GetTotalBytes(), [](ui64 bytes, ui64 total) {
            return bytes * 2 < total;
        });
        if (median == BytesUpTo.end()) {
            return result;
        }
        const auto medianKey = Keys.begin() + (median - BytesUpTo.begin());
        result.push_back(*medianKey);
        const auto nextKey = UpperBound(medianKey, Keys.end(), *medianKey, [&](const auto& value, const auto& key) {
            return CompareBounds(value, key, KeyTypes) < 0;
        });
        if (nextKey != Keys.end()) {
            result.push_back(*nextKey);
        }
        return result;
    }

private:
    const TConstArrayRef<NScheme::TTypeInfo> KeyTypes;
    TVector<TSerializedCellVec> Keys;
    TVector<ui64> BytesUpTo;
};

struct TSplitPlan {
    TSerializedCellVec Boundary;
    ui64 LeftBytes = 0;
    ui64 RightBytes = 0;
};

std::optional<TSplitPlan> PlanSplit(const TPartitionKeyRange& range, TConstArrayRef<NScheme::TTypeInfo> keyTypes,
    const TPartitionKeyLoad& load, TConstArrayRef<TSerializedCellVec> sourceBoundaries)
{
    std::optional<TSplitPlan> best;
    bool bestIsSourceBoundary = false;
    auto consider = [&](const TSerializedCellVec& boundary, bool isSourceBoundary) {
        if (!IsStrictlyInside(boundary, range, keyTypes)) {
            return;
        }
        const ui64 leftBytes = load.GetBytesBefore(boundary);
        const ui64 rightBytes = load.GetTotalBytes() - leftBytes;
        if (!leftBytes || !rightBytes) {
            return;
        }
        const ui64 heavierPart = Max(leftBytes, rightBytes);
        const ui64 bestHeavierPart = best ? Max(best->LeftBytes, best->RightBytes) : 0;
        if (!best || heavierPart < bestHeavierPart
            || (heavierPart == bestHeavierPart && isSourceBoundary && !bestIsSourceBoundary))
        {
            best = TSplitPlan{boundary, leftBytes, rightBytes};
            bestIsSourceBoundary = isSourceBoundary;
        }
    };

    for (const auto& key : load.GetMedianKeys()) {
        consider(key, false);
    }
    for (const auto& boundary : sourceBoundaries) {
        consider(boundary, true);
    }
    return best;
}

class TKeyRangeAutopartitioningManager : public IAutopartitioningManager, public TLogPrefix {
    static constexpr size_t Precision = 100;
    static constexpr size_t MaxSketchCount = 10;
    static constexpr TDuration SplitBoundaryTtl = TDuration::Seconds(1);

public:
    TKeyRangeAutopartitioningManager(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId, const TSourceIdStorage& sourceIds)
        : Config(config)
        , PartitionId(partitionId)
        , Sources(sourceIds)
        , KeyTypes(MakePartitionKeyTypes(config))
    {
        RecreateWindows();
    }

    TStructuredMessage LogPrefix() const override {
        return YDB_LOG_CREATE_MESSAGE(
            {"className", "TKeyRangeAutopartitioningManager"},
            {"partition", PartitionId});
    }

    void OnWrite(const TString& sourceId, ui64 bytes, ui64 messages, const TString& key) override {
        Y_UNUSED(sourceId);
        Y_UNUSED(messages);
        const auto now = TAppData::TimeProvider->Now();
        WrittenBytes->Update(bytes, now);
        if (auto partitionKey = ParsePartitionKey(key, KeyTypes)) {
            WrittenPartitionKeys->Add(std::move(*partitionKey), bytes, now);
        }
    }

    void AddKeysStats(ETag tag, const NPQ::TPartitioningKeysManager& keysManager) override {
        Y_UNUSED(tag);
        Y_UNUSED(keysManager);
    }

    void CleanUp() override {
    }

    NKikimrPQ::EScaleStatus GetScaleStatus(NKikimrPQ::EScaleStatus) override {
        if (!CanSplit() || !IsOverloaded()) {
            return NKikimrPQ::EScaleStatus::NORMAL;
        }
        RefreshSplitBoundary(TAppData::TimeProvider->Now());
        return SplitBoundaryCache ? NKikimrPQ::EScaleStatus::NEED_SPLIT : NKikimrPQ::EScaleStatus::NORMAL;
    }

    std::optional<TString> SplitBoundary() override {
        return SplitBoundaryCache;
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
        WrittenPartitionKeys.ConstructInPlace(Max<size_t>(1, Min<size_t>(MaxSketchCount, window.Seconds())), window);
    }

    void RefreshSplitBoundary(TInstant now) {
        if (SplitBoundaryTime + SplitBoundaryTtl > now) {
            return;
        }
        SplitBoundaryCache = PlanSplitBoundary(now);
        SplitBoundaryTime = now;
    }

    std::optional<TString> PlanSplitBoundary(TInstant now) {
        const auto range = GetPartitionKeyRange();
        if (!IsValidKeyRange(range, KeyTypes)) {
            return std::nullopt;
        }
        const TPartitionKeyLoad load(WrittenPartitionKeys->GetKeys(now), range, KeyTypes);
        const auto plan = PlanSplit(range, KeyTypes, load, GetSourceBoundaries());
        if (!plan) {
            return std::nullopt;
        }

        LOG_D("TKeyRangeAutopartitioningManager::PlanSplitBoundary",
            {"leftBytes", plan->LeftBytes},
            {"rightBytes", plan->RightBytes});
        return plan->Boundary.GetBuffer();
    }

    TPartitionKeyRange GetPartitionKeyRange() const {
        const auto* partition = GetPartitionConfig(Config, PartitionId);
        AFL_ENSURE(partition)("partition_id", PartitionId);
        return TPartitionKeyRange::Parse(partition->GetKeyRange());
    }

    TVector<TSerializedCellVec> GetSourceBoundaries() const {
        TVector<TSerializedCellVec> boundaries;
        for (const auto& [_, sourceIdInfo] : Sources.GetInMemorySourceIds()) {
            if (!sourceIdInfo.KeyRange || !IsValidKeyRange(*sourceIdInfo.KeyRange, KeyTypes)) {
                continue;
            }
            for (const auto* bound : {sourceIdInfo.KeyRange->FromBound.Get(), sourceIdInfo.KeyRange->ToBound.Get()}) {
                if (bound && !bound->GetCells().empty()) {
                    boundaries.push_back(MakeFullKey(*bound, KeyTypes.size()));
                }
            }
        }
        return boundaries;
    }

    const NKikimrPQ::TPQTabletConfig& Config;
    const ui32 PartitionId;
    const TSourceIdStorage& Sources;
    const TVector<NScheme::TTypeInfo> KeyTypes;

    TMaybe<TSlidingWindow> WrittenBytes;
    TMaybe<TBasicPartitioningKeysManager<TPartitionKey>> WrittenPartitionKeys;

    std::optional<TString> SplitBoundaryCache;
    TInstant SplitBoundaryTime;
};

} // anonymous

std::unique_ptr<IAutopartitioningManager> CreateKeyRangeAutopartitioningManager(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId,
    const TSourceIdStorage& sourceIds)
{
    return std::make_unique<TKeyRangeAutopartitioningManager>(config, partitionId, sourceIds);
}

}
