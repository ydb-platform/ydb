#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/persqueue/common/partition_id.h>
#include <ydb/core/persqueue/pqtablet/partition/key_range_autopartitioning_manager.h>
#include <ydb/core/persqueue/public/partition_key_range/partition_key_range.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/scheme/protos/type_info.pb.h>

#include <yql/essentials/parser/pg_wrapper/interface/type_desc.h>

#include <library/cpp/testing/gtest/gtest.h>
#include <library/cpp/time_provider/time_provider.h>

#include <util/string/cast.h>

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

const NPg::ITypeDesc* GetPgNumericTypeDesc() {
    return NPg::TypeDescFromPgTypeName("pgnumeric");
}

TSerializedCellVec MakePgKey(const TString& binary) {
    const TVector<TCell> cells = {TCell(binary.data(), binary.size())};
    return TSerializedCellVec(TSerializedCellVec::Serialize(cells));
}

TSerializedCellVec MakePgNumericKey(ui64 value) {
    const auto binary = NPg::PgNativeBinaryFromNativeText(ToString(value), GetPgNumericTypeDesc());
    Y_ENSURE(!binary.Error, *binary.Error);
    return MakePgKey(binary.Str);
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

    std::unique_ptr<IAutopartitioningManager> CreateManager() {
        return std::unique_ptr<IAutopartitioningManager>(CreateKeyRangeAutopartitioningManager(Config, 0));
    }

    static void WriteKeys(IAutopartitioningManager& manager, ui64 from, ui64 to, ui64 bytesPerKey) {
        for (ui64 key = from; key < to; ++key) {
            manager.OnWrite("ds1", bytesPerKey, 1, MakeKey(key).GetBuffer());
        }
    }

    void SetPgNumericKeySchema() {
        auto* keyComponent = Config.MutablePartitionKeySchema(0);
        keyComponent->SetTypeId(NScheme::NTypeIds::Pg);
        keyComponent->MutableTypeInfo()->SetPgTypeId(NPg::PgTypeIdFromTypeDesc(GetPgNumericTypeDesc()));
    }

    static void WritePgNumericKeys(IAutopartitioningManager& manager, ui64 from, ui64 to, ui64 bytesPerKey) {
        for (ui64 key = from; key < to; ++key) {
            manager.OnWrite("ds1", bytesPerKey, 1, MakePgNumericKey(key).GetBuffer());
        }
    }

    TIntrusivePtr<TMockTimeProvider> TimeProvider = MakeIntrusive<TMockTimeProvider>();
    TIntrusivePtr<ITimeProvider> PreviousTimeProvider;
    NKikimrPQ::TPQTabletConfig Config;
};

} // anonymous

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldSplitAtKeyBalancingWrittenBytes) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(51).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenAllLoadIsOnOneKey) {
    // given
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
    auto manager = CreateManager();
    WriteKeys(*manager, 150, 151, 16);
    WriteKeys(*manager, 200, 201, 16);
    WriteKeys(*manager, 250, 251, 16);
    WriteKeys(*manager, 300, 301, 1024);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(200).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenMedianIsPartitionLowerBound) {
    // given
    SetPartition(MakeRange(100, 300), 1);
    auto manager = CreateManager();
    WriteKeys(*manager, 100, 101, 1024);
    WriteKeys(*manager, 200, 201, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitFirstPartitionWhenMedianIsAllNull) {
    // given
    SetPartition(MakeRange(std::nullopt, std::nullopt), 2);
    auto manager = CreateManager();
    manager->OnWrite("ds1", 1024, 1, MakePairKey(std::nullopt, std::nullopt).GetBuffer());
    manager->OnWrite("ds1", 16, 1, MakePairKey(1, 2).GetBuffer());

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldSplitAfterPartitionLowerBoundWhenItCarriesMostLoad) {
    // given
    SetPartition(MakeRange(100, 300), 1);
    auto manager = CreateManager();
    WriteKeys(*manager, 100, 101, 576);
    WriteKeys(*manager, 200, 201, 384);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(200).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenHotKeyInsideRangeCarriesOverNinetyPercent) {
    // given
    SetPartition(MakeRange(100, 200), 1);
    auto manager = CreateManager();
    WriteKeys(*manager, 120, 121, 960);
    WriteKeys(*manager, 150, 151, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
    EXPECT_EQ(manager->SplitBoundary(), std::nullopt);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldSplitAtLastKeyWhenItCarriesMostLoad) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 100, 101, 384);
    WriteKeys(*manager, 200, 201, 576);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(200).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldSplitAfterHotMiddleKeyWhenThatCutIsMoreBalanced) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 100, 101, 176);
    WriteKeys(*manager, 200, 201, 512);
    WriteKeys(*manager, 300, 301, 272);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(300).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldSplitAtHotMiddleKeyWhenThatCutIsMoreBalanced) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 100, 101, 272);
    WriteKeys(*manager, 200, 201, 512);
    WriteKeys(*manager, 300, 301, 176);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(200).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldOrderKeysByTypeWhenBytesOrderDiffers) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 256, 257, 512);
    WriteKeys(*manager, 2, 3, 512);
    WriteKeys(*manager, 1000, 1001, 512);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(256).GetBuffer());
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

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldIgnoreMalformedPgKeyWhenChoosingSplitBoundary) {
    // given
    SetPgNumericKeySchema();
    auto manager = CreateManager();
    WritePgNumericKeys(*manager, 1, 50, 16);
    manager->OnWrite("ds1", 1024, 1, MakePgKey("\xff\xff\xff").GetBuffer());
    WritePgNumericKeys(*manager, 50, 100, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakePgNumericKey(50).GetBuffer());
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

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenKeysAreCountedButNoLongerSampled) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 2, 16);
    TimeProvider->Value += TDuration::MilliSeconds(900);
    WriteKeys(*manager, 2, 101, 16);
    TimeProvider->Value += TDuration::MilliSeconds(9600);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenOldBytesLeaveWindowBeforeScaleCheck) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 100, 101, 960);
    TimeProvider->Value += TDuration::MilliSeconds(9950);
    WriteKeys(*manager, 200, 202, 16);
    TimeProvider->Value += TDuration::MilliSeconds(150);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
    EXPECT_EQ(manager->SplitBoundary(), std::nullopt);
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

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldResetSplitBoundaryWhenLoadDrops) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);
    manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);
    TimeProvider->Value += TDuration::Seconds(12);
    WriteKeys(*manager, 1, 2, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NEED_SPLIT);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
    EXPECT_EQ(manager->SplitBoundary(), std::nullopt);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldFindSplitBoundaryWhenLoadReturnsWithinOneSecond) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);
    TimeProvider->Value += TDuration::MilliSeconds(9800);
    manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);
    TimeProvider->Value += TDuration::MilliSeconds(400);
    WriteKeys(*manager, 1001, 1002, 16);
    manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NEED_SPLIT);
    TimeProvider->Value += TDuration::MilliSeconds(200);
    WriteKeys(*manager, 1002, 1101, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(1051).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldFindSplitBoundaryWhenSplitIsResumedWithinOneSecond) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);
    manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);
    Config.MutablePartitionStrategy()->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::PAUSED);
    manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NEED_SPLIT);
    WriteKeys(*manager, 1001, 1061, 16);
    Config.MutablePartitionStrategy()->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NEED_SPLIT);
    EXPECT_EQ(manager->SplitBoundary(), MakeKey(81).GetBuffer());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotSplitWhenMedianEqualsPrefixLowerBound) {
    // given
    SetPartition(MakeRange(5, std::nullopt), 2);
    auto manager = CreateManager();
    manager->OnWrite("ds1", 1024, 1, MakePairKey(5, std::nullopt).GetBuffer());
    manager->OnWrite("ds1", 16, 1, MakePairKey(6, 1).GetBuffer());

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldResetWrittenBytesWhenScaleThresholdChanges) {
    // given
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 101, 16);
    Config.MutablePartitionStrategy()->SetScaleThresholdSeconds(15);
    manager->UpdateConfig(Config);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotCollectStatsInSupportivePartition) {
    // given
    Config.SetSplitByPartitionKey(true);
    const TPartitionId supportivePartitionId(0, TWriteId(1, 1), 100'000);

    // when
    const auto manager = std::unique_ptr<IAutopartitioningManager>(CreateAutopartitioningManager(Config, supportivePartitionId));

    // then
    EXPECT_TRUE(manager->GetSnapshot().PerSourceMetrics.empty());
}

TEST_F(TKeyRangeAutopartitioningManagerTest, ShouldNotRequestMergeWhenStrategyAllowsMerge) {
    // given
    auto* strategy = Config.MutablePartitionStrategy();
    strategy->SetPartitionStrategyType(NKikimrPQ::TPQTabletConfig::CAN_SPLIT_AND_MERGE);
    strategy->SetScaleDownPartitionWriteSpeedThresholdPercent(30);
    auto manager = CreateManager();
    WriteKeys(*manager, 1, 3, 16);

    // when
    const auto status = manager->GetScaleStatus(NKikimrPQ::EScaleStatus::NORMAL);

    // then
    EXPECT_EQ(status, NKikimrPQ::EScaleStatus::NORMAL);
}
