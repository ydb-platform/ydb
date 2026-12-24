#include <yt/yt/core/test_framework/framework.h>

#include <yt/yt/core/misc/ema_counter.h>

#include <random>

namespace NYT {
namespace {

////////////////////////////////////////////////////////////////////////////////

TEST(TEmaCounterTest, Simple)
{
    const auto min = TDuration::Minutes(1);

    TEmaCounter<i64> counter({min});

    EXPECT_EQ(std::nullopt, counter.LastTimestamp);
    EXPECT_EQ(std::nullopt, counter.StartTimestamp);
    EXPECT_EQ(0, counter.Count);
    EXPECT_EQ(0.0, counter.ImmediateRate);
    EXPECT_EQ(0.0, counter.WindowRates[0]);

    counter.Update(10, TInstant::Zero());

    EXPECT_EQ(TInstant::Zero(), counter.LastTimestamp);
    EXPECT_EQ(TInstant::Zero(), counter.StartTimestamp);
    EXPECT_EQ(10, counter.Count);
    // Still no information about rates.
    EXPECT_EQ(0.0, counter.ImmediateRate);
    EXPECT_EQ(0.0, counter.WindowRates[0]);

    counter.Update(20, TInstant::Zero() + min);

    EXPECT_EQ(TInstant::Zero() + min, counter.LastTimestamp);
    EXPECT_EQ(TInstant::Zero(), counter.StartTimestamp);
    EXPECT_EQ(20, counter.Count);
    EXPECT_DOUBLE_EQ(10.0 / 60.0, counter.ImmediateRate);
    // One window gives the new rate weight 1 - e^-2 and the previous estimate weight e^-2.
    EXPECT_DOUBLE_EQ(10.0 / 60.0 * (1 - std::exp(-2)) + 0.0 * std::exp(-2), counter.WindowRates[0]);
}

TEST(TEmaCounterTest, MockTime)
{
    const auto sec = TDuration::Seconds(1), min = TDuration::Minutes(1);

    TEmaCounter<i64> counter({min});

    int obsoleteRate = 1;
    int actualRate = 10;

    // Set up some history.

    i64 currentCount = 0;
    TInstant currentTimestamp = TInstant::Zero();

    for (int index = 0; index < 300; ++index, currentTimestamp += sec) {
        currentCount += obsoleteRate;
        counter.Update(currentCount, currentTimestamp);

        if (index < 60) {
            EXPECT_FALSE(counter.GetDecayedRate(0, TInstant::Zero() + index * sec));
        }
    }

    EXPECT_DOUBLE_EQ(1.0, counter.ImmediateRate);
    // Result should be almost 1 (recall that the initial rate value of 0
    // is remembered by EMA for some time).
    EXPECT_NEAR(1.0, counter.WindowRates[0], 1e-3);
    ASSERT_TRUE(counter.GetDecayedRate(0, currentTimestamp));
    EXPECT_NEAR(1.0, *counter.GetDecayedRate(0, currentTimestamp - sec), 1e-3);
    // Five windows reduce the rate by e^-10.
    EXPECT_NEAR(std::exp(-10.0), *counter.GetDecayedRate(0, currentTimestamp - sec + 5 * min), 1e-6);

    for (int index = 300; index < 360; ++index, currentTimestamp += sec) {
        currentCount += actualRate;
        counter.Update(currentCount, currentTimestamp);
    }

    EXPECT_DOUBLE_EQ(10.0, counter.ImmediateRate);
    // Actual value would be 8.78, which is quite close to 10.0.
    EXPECT_NEAR(10.0, counter.WindowRates[0], 2.0);
    EXPECT_TRUE(counter.GetDecayedRate(0, currentTimestamp));

    for (int index = 360; index < 420; ++index, currentTimestamp += sec) {
        currentCount += actualRate;
        counter.Update(currentCount, currentTimestamp);
    }

    EXPECT_DOUBLE_EQ(10.0, counter.ImmediateRate);
    // Actual value would be 9.83, which is notably close to 10.0.
    EXPECT_NEAR(10.0, counter.WindowRates[0], 0.2);
    EXPECT_TRUE(counter.GetDecayedRate(0, currentTimestamp));
}

TEST(TEmaCounterTest, RealTime)
{
    const auto quant = TDuration::MilliSeconds(10), sec = TDuration::Seconds(1);

    TEmaCounter<i64> counter({sec});

    const int valueCount = 200;
    std::mt19937 generator(/*seed*/ 42);
    const int maxValue = 200'000;
    std::uniform_int_distribution<int> valueDistribution(0, maxValue);
    std::vector<i64> values;
    values.reserve(valueCount);
    for (int index = 0; index < valueCount; ++index) {
        values.push_back(valueDistribution(generator));
    }
    std::sort(values.begin(), values.end());

    auto start = TInstant::Now();

    for (int index = 0; index < valueCount; ++index) {
        counter.Update(values[index]);
        Sleep(quant);
        if (TInstant::Now() - start < sec * 0.9) {
            EXPECT_FALSE(counter.GetDecayedRate(0));
        }
    }

    auto end = TInstant::Now();

    auto testDuration = end - start;
    auto expectedRate = counter.Count / (testDuration).SecondsFloat();

    const double relativeTolerance = 0.2;

    Cerr << "Test duration = " << testDuration << " sec" << Endl;
    Cerr << "Expected rate = " << expectedRate << Endl;
    Cerr << "Window rate = " << counter.WindowRates[0] << Endl;
    Cerr << "Relative error = " << counter.WindowRates[0] / expectedRate - 1.0 << Endl;

    EXPECT_NEAR(1, counter.WindowRates[0] / expectedRate, relativeTolerance);
    EXPECT_TRUE(counter.GetDecayedRate(0));
}

TEST(TEmaCounterTest, MergeMatchesCombinedStream)
{
    auto start = TInstant::Seconds(1000);

    TEmaCounter<i64> first({TDuration::Minutes(1), TDuration::Hours(1)});
    first.Update(0, start);

    auto second = first;
    auto combined = first;

    first.Update(60, start + TDuration::Seconds(60));
    second.Update(120, start + TDuration::Seconds(30));

    // The combined rate is 5/s for 30 seconds, then 1/s for 30 seconds, then zero.
    combined.Update(150, start + TDuration::Seconds(30));
    combined.Update(180, start + TDuration::Seconds(60));

    auto now = start + TDuration::Seconds(90);

    combined.Update(180, now);
    first.Merge(second, now);

    EXPECT_EQ(combined.Count, first.Count);
    for (int index = 0; index < std::ssize(first.WindowRates); ++index) {
        EXPECT_NEAR(combined.WindowRates[index], first.WindowRates[index], 1e-12);
    }
}

TEST(TEmaCounterTest, MergeAfterClockRollback)
{
    auto start = TInstant::Seconds(1000);

    TEmaCounter<i64> first({TDuration::Minutes(1)});
    first.Update(0, start);

    auto second = first;

    first.Update(20, start + TDuration::Seconds(20));
    second.Update(60, start + TDuration::Seconds(30));

    // At t=30, the first rate decays for ten seconds; the second rate stays unchanged.
    auto rate = first.WindowRates[0] * std::exp(-10.0 / 30) + second.WindowRates[0];

    auto reverse = second;
    reverse.Merge(first, start + TDuration::Seconds(25));

    first.Merge(second, start + TDuration::Seconds(25));

    EXPECT_EQ(80, first.Count);
    EXPECT_NEAR(rate, first.WindowRates[0], 1e-12);
    EXPECT_NEAR(rate, reverse.WindowRates[0], 1e-12);
    first.Update(90, start + TDuration::Seconds(40));
    // The interval starts at t=30, so the rate is (90 - 80) / (40 - 30) = 1.
    EXPECT_EQ(1, first.ImmediateRate);
}

TEST(TEmaCounterTest, MergeEmptyHistoryAdvancesToTarget)
{
    auto start = TInstant::Seconds(1000);
    auto window = TDuration::Minutes(1);

    TEmaCounter<i64> counter({window});
    auto empty = counter;

    counter.Update(0, start);
    counter.Update(100, start + window);

    auto rate = counter.GetLastRate(0).value();

    counter.Merge(empty, start);
    EXPECT_EQ(rate, counter.GetLastRate(0));
    EXPECT_EQ(0, counter.ImmediateRate);

    auto reverse = empty;
    reverse.Merge(counter, start + 2 * window);
    counter.Merge(empty, start + 2 * window);

    EXPECT_EQ(100, counter.Count);
    EXPECT_EQ(100, reverse.Count);

    EXPECT_NEAR(rate * std::exp(-2.0), counter.GetLastRate(0).value(), 1e-12);
    EXPECT_EQ(counter.GetLastRate(0), reverse.GetLastRate(0));

    counter.Update(160, start + 3 * window);
    EXPECT_EQ(1, counter.ImmediateRate);
}

TEST(TEmaCounterTest, MergingEmptyCountersDoesNotStartObservation)
{
    auto start = TInstant::Seconds(1000);
    auto window = TDuration::Minutes(1);

    TEmaCounter<i64> counter({window});
    auto empty = counter;

    counter.Merge(empty, start);
    EXPECT_FALSE(counter.LastTimestamp);

    counter.Update(100, start + 2 * window);
    EXPECT_EQ(0, counter.ImmediateRate);
    EXPECT_FALSE(counter.GetLastRate(0));

    counter.Update(160, start + 3 * window);
    EXPECT_EQ(1, counter.ImmediateRate);
}

TEST(TEmaCounterTest, MergeKeepsLatestWarmupStart)
{
    auto start = TInstant::Seconds(1000);

    TEmaCounter<i64> counter({TDuration::Minutes(1)});
    auto other = counter;

    counter.Update(0, start);
    other.Update(0, start + TDuration::Seconds(50));

    counter.Update(100, start + TDuration::Seconds(60));
    counter.Merge(other, start + TDuration::Seconds(60));

    EXPECT_FALSE(counter.GetLastRate(0));
    EXPECT_TRUE(counter.GetDecayedRate(0, start + TDuration::Seconds(110)));
}

TEST(TEmaCounterTest, ScalePreservesRateAndCountConsistency)
{
    auto start = TInstant::Seconds(1000);

    TEmaCounter<double> counter({TDuration::Minutes(1)});
    counter.Update(0, start);
    counter.Update(100, start + TDuration::Seconds(10));

    auto rate = counter.WindowRates[0];

    counter.Scale(0.5);
    EXPECT_EQ(50, counter.Count);
    EXPECT_EQ(5, counter.ImmediateRate);
    EXPECT_EQ(rate * 0.5, counter.WindowRates[0]);

    counter.Update(60, start + TDuration::Seconds(10));
    EXPECT_EQ(6, counter.ImmediateRate);
}

TEST(TEmaCounterTest, ScaleOnePreservesLargeIntegerCount)
{
    auto start = TInstant::Seconds(1000);
    i64 count = (static_cast<i64>(1) << 53) + 1;

    TEmaCounter<i64> counter({TDuration::Minutes(1)});

    counter.Update(count, start);
    counter.Scale(1.0);
    EXPECT_EQ(count, counter.Count);

    counter.Update(count, start + TDuration::Seconds(10));
    EXPECT_EQ(0, counter.ImmediateRate);
}

TEST(TEmaCounterTest, ReadingRatesDoesNotChangeObservations)
{
    auto start = TInstant::Seconds(1000);
    auto window = TDuration::Minutes(1);

    TEmaCounter<i64> counter({window});
    counter.Update(0, start);
    counter.Update(100, start + window);

    auto observed = counter.GetLastRate(0).value();

    EXPECT_NEAR(observed * std::exp(-2.0), counter.GetDecayedRate(0, start + 2 * window).value(), 1e-12);
    // Earlier read timestamps are clamped to the last observation, so there is no additional decay.
    EXPECT_EQ(observed, counter.GetDecayedRate(0, start));
    EXPECT_EQ(observed, counter.GetLastRate(0));
}

TEST(TEmaCounterTest, SameTimestampUpdatesMatchOneBatch)
{
    TEmaCounter<i64> incremental({TDuration::Seconds(30), TDuration::Minutes(5)});
    auto batched = incremental;
    auto now = TInstant::Seconds(1000);
    incremental.Update(0, now);
    batched.Update(0, now);
    i64 count = 0;
    for (int batch = 1; batch <= 100; ++batch) {
        now += TDuration::Seconds(batch % 7 + 1);
        for (int row = 0; row < batch; ++row) {
            incremental.Update(++count, now);
        }
        batched.Update(count, now);
        EXPECT_EQ(incremental.Count, batched.Count);
        EXPECT_NEAR(incremental.ImmediateRate, batched.ImmediateRate, 1e-10);
        for (int window = 0; window < std::ssize(incremental.WindowDurations); ++window) {
            EXPECT_NEAR(incremental.WindowRates[window], batched.WindowRates[window], 1e-10);
        }
    }
    // The same increments must not leak into the next empty interval.
    now += TDuration::Seconds(30);
    incremental.Update(count, now);
    batched.Update(count, now);
    EXPECT_EQ(incremental.ImmediateRate, 0);
    ASSERT_TRUE(incremental.GetDecayedRate(0, now));
    ASSERT_TRUE(batched.GetDecayedRate(0, now));
    EXPECT_NEAR(*incremental.GetDecayedRate(0, now), *batched.GetDecayedRate(0, now), 1e-10);
}

TEST(TEmaCounterTest, SameTimestampAtInitializationAndObsoleteUpdates)
{
    auto start = TInstant::Seconds(1000);

    TEmaCounter<i64> counter({TDuration::Seconds(30)});
    counter.Update(10, start);
    counter.Update(20, start);
    EXPECT_EQ(20, counter.Count);
    EXPECT_EQ(0, counter.ImmediateRate);
    EXPECT_EQ(0, counter.WindowRates[0]);

    counter.Update(50, start + TDuration::Seconds(30));
    auto rate = counter.WindowRates[0];

    counter.Update(500, start);
    EXPECT_EQ(50, counter.Count);
    EXPECT_EQ(1, counter.ImmediateRate);
    EXPECT_DOUBLE_EQ(rate, counter.WindowRates[0]);

    counter.Update(80, start + TDuration::Seconds(30));
    EXPECT_EQ(2, counter.ImmediateRate);
}

TEST(TEmaCounterTest, SameTimestampFloatingPointAndCounterReset)
{
    auto start = TInstant::Seconds(1000);

    TEmaCounter<double> counter({TDuration::Seconds(30)});
    counter.Update(0, start);
    counter.Update(30, start + TDuration::Seconds(30));
    auto reference = counter;

    counter.Update(0, start + TDuration::Seconds(60));
    EXPECT_EQ(0, counter.ImmediateRate);

    counter.Update(0.5, start + TDuration::Seconds(60));
    reference.Update(30.5, start + TDuration::Seconds(60));
    EXPECT_DOUBLE_EQ(0.5 / 30, counter.ImmediateRate);
    EXPECT_DOUBLE_EQ(reference.WindowRates[0], counter.WindowRates[0]);

    counter.Update(1.5, start + TDuration::Seconds(90));
    EXPECT_DOUBLE_EQ(1.0 / 30, counter.ImmediateRate);
}

TEST(TEmaCounterTest, SameTimestampAfterMerging)
{
    auto start = TInstant::Seconds(1000);

    TEmaCounter<i64> counter({TDuration::Seconds(30)});
    counter.Update(0, start);
    auto other = counter;

    counter.Update(30, start + TDuration::Seconds(30));
    other.Update(15, start + TDuration::Seconds(15));
    counter.Merge(other, start + TDuration::Seconds(30));
    auto rate = counter.WindowRates[0];

    // Merge clears the observed interval, so this update only sets a new baseline.
    // The increment from 45 to 55 does not contribute to the rates.
    counter.Update(55, start + TDuration::Seconds(30));
    EXPECT_EQ(55, counter.Count);
    EXPECT_EQ(0, counter.ImmediateRate);
    EXPECT_DOUBLE_EQ(rate, counter.WindowRates[0]);

    counter.Update(75, start + TDuration::Seconds(60));
    EXPECT_DOUBLE_EQ(20.0 / 30, counter.ImmediateRate);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace
} // namespace NYT
