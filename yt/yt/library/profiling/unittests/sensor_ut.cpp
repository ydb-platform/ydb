#include <gtest/gtest.h>

#include <yt/yt/library/profiling/sensor.h>
#include <yt/yt/library/profiling/testing.h>

#include <yt/yt/library/profiling/solomon/registry.h>

namespace NYT::NProfiling {
namespace {

////////////////////////////////////////////////////////////////////////////////

TProfiler EventQueue{"/event_queue"};

auto GlobalEventCounter = EventQueue.Counter("/event_counter");
auto GlobalQueueSize = EventQueue.Gauge("/queue_size");

TEST(TSensorTest, TestingApi)
{
    GlobalEventCounter.Increment();
    ASSERT_EQ(1, TTesting::ReadCounter(GlobalEventCounter));

    GlobalQueueSize.Update(10);
    ASSERT_EQ(10, TTesting::ReadGauge(GlobalQueueSize));
}

TEST(TSensorTest, RecordBatchRejectsNegativeCount)
{
    auto registry = New<TSolomonRegistry>();
    auto summary = TProfiler(registry, /*prefix*/ "").Summary("/summary", ESummaryPolicy::Sum | ESummaryPolicy::Count);

    EXPECT_DEATH({ summary.RecordBatch(/*count*/ -1, /*sum*/ 6.0, /*min*/ 0.0, /*max*/ 0.0, /*last*/ 0.0); }, "count >= 0");
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT::NProfiling
