#include "key_range_autopartitioning_manager.h"
#include "key_range_partition_key.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/persqueue/common/partitioning_keys_manager_impl.h>
#include <ydb/core/persqueue/pqtablet/common/logging.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/scheme/scheme_tablecell.h>
#include <ydb/library/actors/core/log.h>

#include <library/cpp/time_provider/time_provider.h>

#include <util/generic/utility.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PERSQUEUE

namespace NKikimr::NPQ {

namespace {

using TSlidingWindow = NSlidingWindow::TSlidingWindow<NSlidingWindow::TSumOperation<ui64>>;

TPartitionKeyRange GetPartitionKeyRange(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId) {
    const auto* partition = GetPartitionConfig(config, partitionId);
    AFL_ENSURE(partition)("partition_id", partitionId);
    return TPartitionKeyRange::Parse(partition->GetKeyRange());
}

TString PrintKey(TConstArrayRef<TCell> cells, TConstArrayRef<NScheme::TTypeInfo> types) {
    TString result = "(";
    for (size_t i = 0; i < cells.size(); ++i) {
        if (i) {
            result += ", ";
        }
        DbgPrintValue(result, cells[i], types[i]);
    }
    result += ")";
    return result;
}

class TKeyRangeAutopartitioningManager : public IAutopartitioningManager, public TLogPrefix {
    static constexpr size_t Precision = 100;
    static constexpr size_t MaxSketchCount = 10;
    static constexpr TDuration SplitBoundaryTtl = TDuration::Seconds(1);

public:
    TKeyRangeAutopartitioningManager(const NKikimrPQ::TPQTabletConfig& config, ui32 partitionId)
        : Config(config)
        , PartitionId(partitionId)
        , KeyTypes(MakePartitionKeyTypes(config))
        , Range(GetPartitionKeyRange(config, partitionId))
    {
        RecreateWindows();
    }

    TStructuredMessage LogPrefix() const override {
        return YDB_LOG_CREATE_MESSAGE(
            {"className", "TKeyRangeAutopartitioningManager"},
            {"partition", PartitionId});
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
        WrittenKeys->CleanUp(TAppData::TimeProvider->Now());
    }

    NKikimrPQ::EScaleStatus GetScaleStatus(NKikimrPQ::EScaleStatus) override {
        if (!CanSplit()) {
            ResetSplitBoundary();
            return NKikimrPQ::EScaleStatus::NORMAL;
        }
        const auto now = TAppData::TimeProvider->Now();
        WrittenBytes->Update(now);
        const double writeLoadPercent = GetWriteLoadPercent();
        const auto scaleUpThresholdPercent = Config.GetPartitionStrategy().GetScaleUpPartitionWriteSpeedThresholdPercent();
        const bool overloaded = writeLoadPercent >= scaleUpThresholdPercent;
        LOG_D("TKeyRangeAutopartitioningManager::GetScaleStatus",
            {"writtenBytes", WrittenBytes->GetValue()},
            {"writeLoadPercent", writeLoadPercent},
            {"scaleUpThresholdPercent", scaleUpThresholdPercent},
            {"overloaded", overloaded});
        if (!overloaded) {
            ResetSplitBoundary();
            return NKikimrPQ::EScaleStatus::NORMAL;
        }
        if (BoundaryTime + SplitBoundaryTtl <= now) {
            Boundary = FindSplitBoundary(now);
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

    std::optional<TString> FindSplitBoundary(TInstant now) {
        if (!WrittenKeys->MoreThanOneKey(now - GetWindow(Config))) {
            LOG_D("TKeyRangeAutopartitioningManager::FindSplitBoundary fewer than two keys in the window");
            return std::nullopt;
        }
        const auto splitKey = WrittenKeys->FindBalancedSplitKey(now);
        if (!splitKey) {
            LOG_D("TKeyRangeAutopartitioningManager::FindSplitBoundary no balanced split key among the sampled keys");
            return std::nullopt;
        }
        if (!splitKey->IsStrictlyInside(Range)) {
            LOG_D("TKeyRangeAutopartitioningManager::FindSplitBoundary split key is not strictly inside the partition range",
                {"splitKey", PrintKey(splitKey->GetCells(), KeyTypes)});
            return std::nullopt;
        }
        LOG_D("TKeyRangeAutopartitioningManager::FindSplitBoundary split at the balanced key",
            {"splitKey", PrintKey(splitKey->GetCells(), KeyTypes)});
        return splitKey->GetBuffer();
    }

    void ResetSplitBoundary() {
        Boundary.reset();
        BoundaryTime = TInstant::Zero();
    }

    void RecreateWindows() {
        const auto window = GetWindow(Config);
        WrittenBytes.ConstructInPlace(window, Precision);
        WrittenKeys.ConstructInPlace(Max<size_t>(1, Min<size_t>(MaxSketchCount, window.Seconds())), window);
    }

    const NKikimrPQ::TPQTabletConfig& Config;
    const ui32 PartitionId;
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
