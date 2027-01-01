#include <ydb/core/persqueue/common/partition_id.h>
#include <ydb/core/persqueue/pqtablet/partition/message_id_deduplicator.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/protos/pqdata_mlp.pb.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <util/string/builder.h>

using namespace NKikimr::NPQ;

struct MockTimeProvider : public ITimeProvider {

    MockTimeProvider() {
        Value = TInstant::Seconds(1761034384);
    }

    TInstant Now() override {
        return Value;
    }

    void Tick(TDuration duration) {
        Value += duration;
    }

    TInstant Value;
};

struct TestScenario {
    TPartitionId PartitionId = TPartitionId(1);

    TestScenario()
        : TimeProvider(MakeIntrusive<MockTimeProvider>())
        , Deduplicator(PartitionId, TimeProvider, TDuration::Seconds(10))
    {
    }

    std::optional<ui64> AddMessage(const TString& messageId, ui64 offset) {
        return Deduplicator.AddMessage(messageId, offset);
    }

    void CreateWAL() {
        Deduplicator.Compact();

        NKikimrPQ::TMessageDeduplicationIdWAL wal;
        if (auto key = Deduplicator.SerializeTo(wal); key) {
            Cerr << "Append WAL: " << key.value() << Endl;
            if (!WALs.empty() && WALs.back().first == key.value()) {
                WALs.back().second = std::move(wal);
            } else {
                WALs.push_back({std::move(key.value()), std::move(wal)});
            }

            Deduplicator.Commit();
        }
    }

    void AssertWALLoad() {
        TMessageIdDeduplicator target(PartitionId, TimeProvider, TDuration::Seconds(10));
        for (auto& wal : WALs) {
            target.ApplyWAL(std::move(wal.first), std::move(wal.second));
        }
        WALs.clear();

        EXPECT_EQ(target.GetQueue(), Deduplicator.GetQueue());
    }

    TIntrusivePtr<MockTimeProvider> TimeProvider;
    TMessageIdDeduplicator Deduplicator;
    std::deque<std::pair<TString, NKikimrPQ::TMessageDeduplicationIdWAL>> WALs;
};


TEST(TDeduplicatorTest, AddMessage) {
    TestScenario scenario;

    EXPECT_FALSE(scenario.AddMessage("message1", 1).has_value());
    scenario.CreateWAL();
    EXPECT_EQ(scenario.WALs.size(), 1ul);

    scenario.AssertWALLoad();
}

TEST(TDeduplicatorTest, AddTwoMessages) {
    TestScenario scenario;

    EXPECT_FALSE(scenario.AddMessage("message1", 1).has_value());
    scenario.CreateWAL();
    EXPECT_FALSE(scenario.AddMessage("message2", 2).has_value());
    scenario.CreateWAL();

    EXPECT_EQ(scenario.WALs.size(), 1ul);

    scenario.AssertWALLoad();
}

TEST(TDeduplicatorTest, AddDeduplicatedMessages) {
    TestScenario scenario;

    EXPECT_FALSE(scenario.AddMessage("message1", 3).has_value());
    scenario.CreateWAL();
    auto r = scenario.AddMessage("message1", 7);
    EXPECT_TRUE(r.has_value());
    EXPECT_EQ(r.value(), 3ul);
    scenario.CreateWAL();

    EXPECT_EQ(scenario.WALs.size(), 1ul);

    scenario.AssertWALLoad();
}

TEST(TDeduplicatorTest, AddTwoMessages_DifferentTime_OneBucket) {
    TestScenario scenario;

    EXPECT_FALSE(scenario.AddMessage("message1", 1).has_value());
    scenario.TimeProvider->Tick(TDuration::MilliSeconds(110));
    EXPECT_FALSE(scenario.AddMessage("message2", 2).has_value());
    scenario.CreateWAL();

    EXPECT_EQ(scenario.WALs.size(), 1ul);

    scenario.AssertWALLoad();
}

TEST(TDeduplicatorTest, AddManyMessages_SameTime_DifferentBucket) {
    TestScenario scenario;

    for (size_t i = 0; i < 999; ++i) {
        EXPECT_FALSE(scenario.AddMessage(TStringBuilder() << "message" << i, i).has_value());
    }
    scenario.CreateWAL();

    for (size_t i = 999; i < 2000; ++i) {
        EXPECT_FALSE(scenario.AddMessage(TStringBuilder() << "message" << i, i).has_value());
    }
    scenario.CreateWAL();

    EXPECT_EQ(scenario.WALs.size(), 2ul);

    scenario.AssertWALLoad();
}

TEST(TDeduplicatorTest, MemoryUsageIncludesIds) {
    constexpr size_t count = 100;
    constexpr size_t extraLength = 128;

    TestScenario shortIds;
    TestScenario longIds;
    EXPECT_EQ(shortIds.Deduplicator.GetMemoryUsage(), 0ul);

    for (size_t i = 0; i < count; ++i) {
        const TString id = TStringBuilder() << "message" << i;
        EXPECT_FALSE(shortIds.AddMessage(id, i).has_value());
        EXPECT_FALSE(longIds.AddMessage(id + TString(extraLength, 'x'), i).has_value());
    }
    const ui64 usage = longIds.Deduplicator.GetMemoryUsage();
    EXPECT_EQ(usage, shortIds.Deduplicator.GetMemoryUsage() + count * extraLength);

    // A duplicate is not stored
    EXPECT_TRUE(shortIds.AddMessage("message0", count).has_value());
    EXPECT_EQ(usage, shortIds.Deduplicator.GetMemoryUsage() + count * extraLength);

    // Ids loaded from WAL are counted too
    auto load = [](TestScenario& scenario, TMessageIdDeduplicator& target) {
        scenario.CreateWAL();
        for (auto& [key, wal] : scenario.WALs) {
            target.ApplyWAL(std::move(key), std::move(wal));
        }
    };
    TMessageIdDeduplicator loadedShort(shortIds.PartitionId, shortIds.TimeProvider, TDuration::Seconds(10));
    TMessageIdDeduplicator loadedLong(longIds.PartitionId, longIds.TimeProvider, TDuration::Seconds(10));
    load(shortIds, loadedShort);
    load(longIds, loadedLong);
    EXPECT_EQ(loadedLong.GetQueue().size(), count);
    EXPECT_EQ(loadedLong.GetMemoryUsage(), loadedShort.GetMemoryUsage() + count * extraLength);

    // Expired ids are not counted
    for (auto* scenario : {&shortIds, &longIds}) {
        scenario->TimeProvider->Tick(TDuration::Seconds(20));
        EXPECT_EQ(scenario->Deduplicator.Compact(), count);
    }
    EXPECT_EQ(longIds.Deduplicator.GetMemoryUsage(), shortIds.Deduplicator.GetMemoryUsage());
}
