#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/persqueue/pqtablet/partition/key_range_autopartitioning_manager.h>
#include <ydb/core/persqueue/pqtablet/partition/sourceid.h>
#include <ydb/core/protos/pqconfig.pb.h>

#include <library/cpp/testing/gtest/gtest.h>
#include <library/cpp/time_provider/time_provider.h>

#include <optional>

using namespace NKikimr;
using namespace NKikimr::NPQ;

namespace {

struct TMockTimeProvider : public ITimeProvider {
    TInstant Now() override {
        return Value;
    }

    TInstant Value = TInstant::Seconds(1761034384);
};

TSerializedCellVec MakeKey(ui64 value) {
    const TVector<TCell> cells = {TCell::Make<ui64>(value)};
    return TSerializedCellVec(TSerializedCellVec::Serialize(cells));
}

TSerializedCellVec MakePairKey(std::optional<ui64> first, std::optional<ui64> second) {
    const TVector<TCell> cells = {
        first ? TCell::Make<ui64>(*first) : TCell(),
        second ? TCell::Make<ui64>(*second) : TCell(),
    };
    return TSerializedCellVec(TSerializedCellVec::Serialize(cells));
}

TPartitionKeyRange MakeRange(std::optional<ui64> from, std::optional<ui64> to) {
    TPartitionKeyRange range;
    if (from) {
        range.FromBound = MakeKey(*from);
    }
    if (to) {
        range.ToBound = MakeKey(*to);
    }
    return range;
}

class TKeyRangeAutopartitioningManagerTest : public ::testing::Test {
protected:
    void SetUp() override {
        PreviousTimeProvider = TAppData::TimeProvider;
        TAppData::TimeProvider = TimeProvider;
        SetPartition(MakeRange(std::nullopt, std::nullopt), 1);
    }

    void TearDown() override {
        TAppData::TimeProvider = PreviousTimeProvider;
    }

    void SetPartition(const TPartitionKeyRange& range, size_t keySize) {
        Config.Clear();
        for (size_t i = 0; i < keySize; ++i) {
            Config.AddPartitionKeySchema()->SetTypeId(NScheme::NTypeIds::Uint64);
        }
        auto* strategy = Config.MutablePartitionStrategy();
        strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);
        strategy->SetScaleThresholdSeconds(10);
        strategy->SetScaleUpPartitionWriteSpeedThresholdPercent(90);
        Config.MutablePartitionConfig()->SetWriteSpeedInBytesPerSecond(100);
        auto* partition = Config.AddPartitions();
        partition->SetPartitionId(0);
        range.Serialize(*partition->MutableKeyRange());
    }

    void RegisterSource(const TString& sourceId, TPartitionKeyRange range) {
        Sources.RegisterSourceId(sourceId, 0, 0, TimeProvider->Now(), MakeMaybe(std::move(range)));
    }

    std::unique_ptr<IAutopartitioningManager> CreateManager() {
        return std::unique_ptr<IAutopartitioningManager>(CreateKeyRangeAutopartitioningManager(Config, 0, Sources));
    }

    static void WriteKeys(IAutopartitioningManager& manager, ui64 from, ui64 to, ui64 bytesPerKey) {
        for (ui64 key = from; key < to; ++key) {
            manager.OnWrite("ds1", bytesPerKey, 1, MakeKey(key).GetBuffer());
        }
    }

    TIntrusivePtr<TMockTimeProvider> TimeProvider = MakeIntrusive<TMockTimeProvider>();
    TIntrusivePtr<ITimeProvider> PreviousTimeProvider;
    NKikimrPQ::TPQTabletConfig Config;
    TSourceIdStorage Sources;
};

} // anonymous

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldSplitAtMedianKeyWhenPartitionHasOneSource) {
    // given
    RegisterSource("ds1", MakeRange(std::nullopt, std::nullopt));
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(51).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldSplitAtSourceBoundaryWhenItHalvesLoad) {
    // given
    RegisterSource("ds1", MakeRange(std::nullopt, 100));
    RegisterSource("ds2", MakeRange(100, 200));
    RegisterSource("ds3", MakeRange(200, std::nullopt));
    auto manager = CreateManager();
    WriteKeys(*manager, 10, 20, 32);
    WriteKeys(*manager, 110, 120, 48);
    WriteKeys(*manager, 210, 220, 80);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(200).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenAllLoadIsOnOneKey) {
    // given
    RegisterSource("ds1", MakeRange(std::nullopt, 100));
    RegisterSource("ds2", MakeRange(100, std::nullopt));
    auto manager = CreateManager();
    WriteKeys(*manager, 150, 151, 1024);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldIgnoreKeysOutsidePartitionRange) {
    // given
    SetPartition(MakeRange(100, 300), 1);
    RegisterSource("ds1", MakeRange(100, 300));
    auto manager = CreateManager();
    WriteKeys(*manager, 50, 51, 1024);
    WriteKeys(*manager, 150, 151, 16);
    WriteKeys(*manager, 250, 251, 16);
    WriteKeys(*manager, 300, 301, 1024);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(250).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldOrderKeysByTypeWhenBytesOrderDiffers) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 256, 257, 512);
    WriteKeys(*manager, 2, 3, 512);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(256).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldPadSourceBoundaryWithNullsWhenItIsKeyPrefix) {
    // given
    SetPartition(MakeRange(std::nullopt, std::nullopt), 2);
    RegisterSource("ds1", MakeRange(std::nullopt, 5));
    RegisterSource("ds2", MakeRange(5, std::nullopt));
    auto manager = CreateManager();
    manager->OnWrite("ds1", 512, 1, MakePairKey(4, 1).GetBuffer());
    manager->OnWrite("ds2", 512, 1, MakePairKey(6, 1).GetBuffer());

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakePairKey(5, std::nullopt).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenWrittenKeysAreNotPartitionKeys) {
    // given
    auto manager = CreateManager();
    manager->OnWrite("ds1", 1024, 1, MakePairKey(1, 2).GetBuffer());
    manager->OnWrite("ds1", 1024, 1, "garbage");
    manager->OnWrite("ds1", 1024, 1, "");

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenLoadIsBelowThreshold) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 11, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenStrategyDisablesSplit) {
    // given
    Config.MutablePartitionStrategy()->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::DISABLED);
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenWrittenKeysLeftWindow) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);
    TimeProvider->Value += TDuration::Seconds(12);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldKeepSplitBoundaryWithinOneSecond) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);
    manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);
    TimeProvider->Value += TDuration::MilliSeconds(500);
    WriteKeys(*manager, 1001, 1061, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NEED_SPLIT);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(51).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldRefreshSplitBoundaryAfterOneSecond) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);
    manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);
    TimeProvider->Value += TDuration::Seconds(1);
    WriteKeys(*manager, 1001, 1101, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NEED_SPLIT);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(1001).GetBuffer());
}
