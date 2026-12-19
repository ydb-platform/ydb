#include <ydb/library/signals/agent.h>
#include <ydb/library/signals/owner.h>

#include <library/cpp/testing/gtest/gtest.h>

namespace NKikimr::NColumnShard {

class TValueAggregationAgentTestPeer {
public:
    static void FinishIdleCleanup(TValueAggregationAgent& agent) {
        TGuard<TMutex> guard(agent.Mutex);
        agent.DropReleasedClients();
    }
};

namespace {

void ExpectGaugeValue(const NMonitoring::TDynamicCounterPtr& group, const char* name, i64 expected) {
    ASSERT_TRUE(group);
    auto counter = group->FindCounter(name);
    ASSERT_TRUE(counter) << name;
    EXPECT_EQ(counter->Val(), expected) << name;
}

} // namespace

TEST(TValueAggregationAgentTest, MinMaxSum) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TCommonCountersOwner owner("test", root);
    TValueAggregationAgent agent("Value", owner);
    // Released at once: the agent holds the last reference and must skip it.
    agent.GetClient()->SetValue(100);
    auto low = agent.GetClient();
    auto high = agent.GetClient();
    low->SetValue(3);
    high->SetValue(7);
    agent.ResendStatus();
    auto group = root->FindSubgroup("module_id", "test");
    ExpectGaugeValue(group, "Aggregation/MIN/Value", 3);
    ExpectGaugeValue(group, "Aggregation/MAX/Value", 7);
    ExpectGaugeValue(group, "Aggregation/SUM/Value", 10);
}

TEST(TValueAggregationAgentTest, RegistersAfterClientWrite) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TCommonCountersOwner owner("test", root);
    TValueAggregationAgent agent("Value", owner);
    auto client = agent.GetClient();
    agent.ResendStatus();
    auto group = root->FindSubgroup("module_id", "test");
    ASSERT_TRUE(group);
    EXPECT_FALSE(group->FindCounter("Aggregation/SUM/Value"));

    client->SetValue(5);
    agent.ResendStatus();
    ExpectGaugeValue(group, "Aggregation/SUM/Value", 5);
    ExpectGaugeValue(group, "Aggregation/MAX/Value", 5);

    client.reset();
    agent.ResendStatus();
    ExpectGaugeValue(group, "Aggregation/SUM/Value", 0);
}

TEST(TValueAggregationAgentTest, RegistersAfterClientReleasedBeforeStatus) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TCommonCountersOwner owner("test", root);
    TValueAggregationAgent agent("Value", owner);
    agent.GetClient()->SetValue(5);
    agent.ResendStatus();
    auto group = root->FindSubgroup("module_id", "test");
    ExpectGaugeValue(group, "Aggregation/SUM/Value", 0);
}

TEST(TValueAggregationAgentTest, DropsReleasedClientsBeforeExport) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TCommonCountersOwner owner("test", root);
    TValueAggregationAgent agent("Value", owner);
    std::weak_ptr<TValueAggregationClient> released = agent.GetClient();
    agent.ResendStatus();
    EXPECT_TRUE(released.expired());
    auto group = root->FindSubgroup("module_id", "test");
    ASSERT_TRUE(group);
    EXPECT_FALSE(group->FindCounter("Aggregation/SUM/Value"));
    EXPECT_FALSE(group->FindCounter("Aggregation/MIN/Value"));
    EXPECT_FALSE(group->FindCounter("Aggregation/MAX/Value"));
}

TEST(TValueAggregationAgentTest, WrittenClientRemovedByIdleCleanup) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TCommonCountersOwner owner("test", root);
    TValueAggregationAgent agent("Value", owner);

    // A status tick has already chosen the idle path when the client writes and releases.
    auto client = agent.GetClient();
    std::weak_ptr<TValueAggregationClient> released = client;
    client->Add(0);
    client.reset();
    TValueAggregationAgentTestPeer::FinishIdleCleanup(agent);
    ASSERT_TRUE(released.expired());

    agent.ResendStatus();
    auto group = root->FindSubgroup("module_id", "test");
    ExpectGaugeValue(group, "Aggregation/SUM/Value", 0);
}

TEST(TLazyValueTest, RegistersOnFirstSet) {
    auto root = MakeIntrusive<NMonitoring::TDynamicCounters>();
    TCommonCountersOwner owner("test", root);
    auto value = owner.GetLazyValue("Max");
    auto group = root->FindSubgroup("module_id", "test");
    ASSERT_TRUE(group);
    EXPECT_FALSE(group->FindCounter("Value/Max"));
    value->Set(3);
    ExpectGaugeValue(group, "Value/Max", 3);
}

} // namespace NKikimr::NColumnShard
