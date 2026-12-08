#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <ydb/public/sdk/cpp/tests/common/otel_metric_reader.h>

#include <opentelemetry/metrics/async_instruments.h>
#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/meter_provider.h>
#include <opentelemetry/metrics/sync_instruments.h>
#include <opentelemetry/sdk/metrics/data/metric_data.h>
#include <opentelemetry/sdk/metrics/data/point_data.h>
#include <opentelemetry/sdk/metrics/export/metric_producer.h>
#include <opentelemetry/sdk/metrics/instruments.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <opentelemetry/sdk/metrics/metric_reader.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace nostd       = opentelemetry::nostd;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace otmetrics   = opentelemetry::metrics;

using namespace NYdb;
using namespace NYdb::NMetrics;
using namespace NYdb::NTests;

namespace {
// Forwards every call to the SDK meter and counts the observable gauge instruments created through it.
class TCountingMeter final : public otmetrics::Meter {
public:
    TCountingMeter(nostd::shared_ptr<otmetrics::Meter> meter, int& observableGaugeCreations)
        : Meter_(std::move(meter))
        , ObservableGaugeCreations_(observableGaugeCreations)
    {}

    nostd::unique_ptr<otmetrics::Counter<std::uint64_t>> CreateUInt64Counter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateUInt64Counter(name, description, unit);
    }

    nostd::unique_ptr<otmetrics::Counter<double>> CreateDoubleCounter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateDoubleCounter(name, description, unit);
    }

    nostd::shared_ptr<otmetrics::ObservableInstrument> CreateInt64ObservableCounter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateInt64ObservableCounter(name, description, unit);
    }

    nostd::shared_ptr<otmetrics::ObservableInstrument> CreateDoubleObservableCounter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateDoubleObservableCounter(name, description, unit);
    }

    nostd::unique_ptr<otmetrics::Histogram<std::uint64_t>> CreateUInt64Histogram(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateUInt64Histogram(name, description, unit);
    }

    nostd::unique_ptr<otmetrics::Histogram<double>> CreateDoubleHistogram(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateDoubleHistogram(name, description, unit);
    }

#if OPENTELEMETRY_ABI_VERSION_NO >= 2
    nostd::unique_ptr<otmetrics::Gauge<std::int64_t>> CreateInt64Gauge(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateInt64Gauge(name, description, unit);
    }

    nostd::unique_ptr<otmetrics::Gauge<double>> CreateDoubleGauge(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateDoubleGauge(name, description, unit);
    }
#endif

    nostd::shared_ptr<otmetrics::ObservableInstrument> CreateInt64ObservableGauge(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateInt64ObservableGauge(name, description, unit);
    }

    nostd::shared_ptr<otmetrics::ObservableInstrument> CreateDoubleObservableGauge(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        ++ObservableGaugeCreations_;
        return Meter_->CreateDoubleObservableGauge(name, description, unit);
    }

    nostd::unique_ptr<otmetrics::UpDownCounter<std::int64_t>> CreateInt64UpDownCounter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateInt64UpDownCounter(name, description, unit);
    }

    nostd::unique_ptr<otmetrics::UpDownCounter<double>> CreateDoubleUpDownCounter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateDoubleUpDownCounter(name, description, unit);
    }

    nostd::shared_ptr<otmetrics::ObservableInstrument> CreateInt64ObservableUpDownCounter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateInt64ObservableUpDownCounter(name, description, unit);
    }

    nostd::shared_ptr<otmetrics::ObservableInstrument> CreateDoubleObservableUpDownCounter(
        nostd::string_view name, nostd::string_view description, nostd::string_view unit) noexcept override
    {
        return Meter_->CreateDoubleObservableUpDownCounter(name, description, unit);
    }

#if OPENTELEMETRY_ABI_VERSION_NO >= 2
    std::uintptr_t RegisterCallback(otmetrics::MultiObservableCallbackPtr callback, void* state,
        nostd::span<otmetrics::ObservableInstrument*> instruments) noexcept override
    {
        return Meter_->RegisterCallback(callback, state, instruments);
    }

    void DeregisterCallback(std::uintptr_t callbackId) noexcept override {
        Meter_->DeregisterCallback(callbackId);
    }
#endif

private:
    const nostd::shared_ptr<otmetrics::Meter> Meter_;
    int& ObservableGaugeCreations_;
};

class TCountingMeterProvider final : public otmetrics::MeterProvider {
public:
    TCountingMeterProvider(std::shared_ptr<otmetrics::MeterProvider> provider, int& observableGaugeCreations)
        : Provider_(std::move(provider))
        , ObservableGaugeCreations_(observableGaugeCreations)
    {}

#if OPENTELEMETRY_ABI_VERSION_NO >= 2
    nostd::shared_ptr<otmetrics::Meter> GetMeter(nostd::string_view name, nostd::string_view version,
        nostd::string_view schemaUrl, const opentelemetry::common::KeyValueIterable* attributes) noexcept override
    {
        return Wrap(Provider_->GetMeter(name, version, schemaUrl, attributes));
    }

    void RemoveMeter(nostd::string_view name, nostd::string_view version, nostd::string_view schemaUrl) noexcept override {
        Provider_->RemoveMeter(name, version, schemaUrl);
    }
#else
    nostd::shared_ptr<otmetrics::Meter> GetMeter(nostd::string_view name, nostd::string_view version,
        nostd::string_view schemaUrl) noexcept override
    {
        return Wrap(Provider_->GetMeter(name, version, schemaUrl));
    }
#endif

private:
    nostd::shared_ptr<otmetrics::Meter> Wrap(nostd::shared_ptr<otmetrics::Meter> meter) const {
        return nostd::shared_ptr<otmetrics::Meter>(std::shared_ptr<otmetrics::Meter>(
            std::make_shared<TCountingMeter>(std::move(meter), ObservableGaugeCreations_)));
    }

    const std::shared_ptr<otmetrics::MeterProvider> Provider_;
    int& ObservableGaugeCreations_;
};

std::optional<double> ReadSumPointDouble(TInMemoryMetricReader* reader, const std::string& name) {
    std::optional<double> result;
    reader->Collect([&](sdkmetrics::ResourceMetrics& rm) -> bool {
        for (const auto& sm : rm.scope_metric_data_) {
            for (const auto& md : sm.metric_data_) {
                if (md.instrument_descriptor.name_ != name) {
                    continue;
                }
                EXPECT_EQ(md.point_data_attr_.size(), 1u)
                    << "expected single time series for " << name;
                if (md.point_data_attr_.empty()) {
                    continue;
                }
                const auto& point = md.point_data_attr_.front().point_data;
                if (auto* sum = nostd::get_if<sdkmetrics::SumPointData>(&point)) {
                    if (auto* dv = nostd::get_if<double>(&sum->value_)) {
                        result = *dv;
                    }
                }
            }
        }
        return true;
    });
    return result;
}

void ReleasedGaugeReportsZeroOnce(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    int calls = 0;
    const auto token = std::make_shared<int>(0);
    auto gauge = registry->ObservableGauge(PartitionSessionCountName,
        [&calls, token] { ++calls; return 5.0; }, {{"topic", "orders"}});
    ASSERT_NE(gauge, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 5}}, {}, false));

    gauge.reset();
    EXPECT_EQ(token.use_count(), 1); // destroyed by the release, not by the collection of the 0
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 0}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false));
    EXPECT_EQ(calls, 1);
}

void GaugeReleasedBeforeCollectionLeavesNoPoint(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    int calls = 0;
    auto gauge = registry->ObservableGauge(PartitionSessionCountName,
        [&calls] { ++calls; return 5.0; }, {{"topic", "orders"}});
    ASSERT_NE(gauge, nullptr);
    gauge.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {}, {}, false));
    EXPECT_EQ(calls, 0);
}

void ReregisteredSeriesOwesNoZero(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    auto first = registry->ObservableGauge(PartitionSessionCountName, [] { return 5.0; }, {{"topic", "orders"}});
    ASSERT_NE(first, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 5}}, {}, false));

    first.reset();
    auto second = registry->ObservableGauge(PartitionSessionCountName, [] { return 7.0; }, {{"topic", "orders"}});
    ASSERT_NE(second, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 7}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 7}}, {}, false));
}

// The new generation of a released series is released, or omits, before any collection has observed the 0
// that the released one owes.
void ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality temporality, bool releaseReplacement) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    auto first = registry->ObservableGauge(PartitionSessionCountName, [] { return 5.0; }, {{"topic", "orders"}});
    ASSERT_NE(first, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 5}}, {}, false));

    first.reset();
    auto replacement = registry->ObservableGauge(PartitionSessionCountName,
        []() -> std::optional<double> { return std::nullopt; }, {{"topic", "orders"}});
    ASSERT_NE(replacement, nullptr);
    if (releaseReplacement) {
        replacement.reset();
    }
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 0}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false));
}

void NewGenerationRegisteredBeforeOldReleaseOwnsSeries(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    int oldCalls = 0;
    auto old = registry->ObservableGauge(PartitionSessionCountName,
        [&oldCalls] { ++oldCalls; return 5.0; }, {{"topic", "orders"}});
    ASSERT_NE(old, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 5}}, {}, false));

    auto fresh = registry->ObservableGauge(PartitionSessionCountName, [] { return 7.0; }, {{"topic", "orders"}});
    ASSERT_NE(fresh, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 7}}, {}, false));
    EXPECT_EQ(oldCalls, 1);

    old.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 7}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 7}}, {}, false));
    fresh.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 0}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false));
}

// Four generations of one key overlap and the second one's callback owns the first. Released in the middle (taking
// the oldest with it), then the newest, then the last: the newest live generation reports and the key owes one 0.
void OverlappingGenerationsReleasedOutOfOrder(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    auto oldest = registry->ObservableGauge(PartitionSessionCountName, [] { return 10.0; }, {{"topic", "orders"}});
    ASSERT_NE(oldest, nullptr);
    auto owner = registry->ObservableGauge(PartitionSessionCountName,
        [handle = std::move(oldest)] { return handle ? 11.0 : 0.0; }, {{"topic", "orders"}});
    auto newer = registry->ObservableGauge(PartitionSessionCountName, [] { return 12.0; }, {{"topic", "orders"}});
    auto newest = registry->ObservableGauge(PartitionSessionCountName, [] { return 13.0; }, {{"topic", "orders"}});
    ASSERT_TRUE(owner && newer && newest);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 13}}, {}, false));

    owner.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 13}}, {}, false));
    newest.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 12}}, {}, false));
    newer.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 0}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false));
}

void ThrowingCallbackReportsNoPoint(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    int step = 0;
    auto gauge = registry->ObservableGauge(PartitionSessionCountName, [&step]() -> std::optional<double> {
        if (step == 1) {
            throw std::runtime_error("collection failed");
        }
        return 5.0 + step;
    }, {{"topic", "orders"}});
    ASSERT_NE(gauge, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 5}}, {}, false));
    step = 1;
    ASSERT_TRUE(AssignmentGaugesAre(f, cumulative ? TPoints{{"orders", 5}} : TPoints{}, {}, false));

    gauge.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"orders", 0}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false));
}

} // namespace

TEST(OtelRegistryCaching, GaugeReturnsSameInstanceForSameKey) {
    auto f = MakeFixture();

    auto g1 = f.Registry->Gauge("test.gauge", {{"k", "v"}}, "desc", "1");
    auto g2 = f.Registry->Gauge("test.gauge", {{"k", "v"}}, "desc", "1");
    ASSERT_NE(g1, nullptr);
    EXPECT_EQ(g1.get(), g2.get())
        << "TOtelMetricRegistry must reuse IGauge wrappers, otherwise Set() accumulates";
}

TEST(OtelRegistryCaching, DifferentLabelsYieldDistinctInstances) {
    auto f = MakeFixture();

    auto g1 = f.Registry->Gauge("test.gauge", {{"state", "idle"}}, "d", "1");
    auto g2 = f.Registry->Gauge("test.gauge", {{"state", "used"}}, "d", "1");
    ASSERT_NE(g1, nullptr);
    ASSERT_NE(g2, nullptr);
    EXPECT_NE(g1.get(), g2.get());
}

TEST(OtelRegistryCaching, CounterAndHistogramAreAlsoCached) {
    auto f = MakeFixture();

    auto c1 = f.Registry->Counter("test.counter", {{"k", "v"}}, "d", "1");
    auto c2 = f.Registry->Counter("test.counter", {{"k", "v"}}, "d", "1");
    EXPECT_EQ(c1.get(), c2.get());

    auto h1 = f.Registry->Histogram("test.hist", {0.001, 0.01, 0.1}, {{"k", "v"}}, "d", "s");
    auto h2 = f.Registry->Histogram("test.hist", {0.001, 0.01, 0.1}, {{"k", "v"}}, "d", "s");
    EXPECT_EQ(h1.get(), h2.get());
}


TEST(OtelRegistryGaugeBehaviour, RepeatedSetReplacesUnderlyingValue) {
    auto f = MakeFixture();

    auto gauge = f.Registry->Gauge(
        "db.client.connection.count",
        {{"db.client.connection.state", "idle"}, {"db.client.connection.pool.name", "Query"}},
        "Number of connections currently in the pool",
        "{connection}");

    gauge->Set(5);
    gauge->Set(3);
    gauge->Set(8);

    auto value = ReadSumPointDouble(f.Reader, "db.client.connection.count");
    ASSERT_TRUE(value.has_value()) << "metric was not produced by reader";
    EXPECT_DOUBLE_EQ(*value, 8.0)
        << "Gauge with cached wrapper must converge to the last Set() value, not the sum";
}

TEST(OtelRegistryGaugeBehaviour, ZigZagSetsNeverDriveValueAboveLastSet) {
    auto f = MakeFixture();

    auto gauge = f.Registry->Gauge(
        "test.zigzag.gauge", {{"k", "v"}}, "d", "1");

    const std::vector<double> writes = {1, 7, 2, 9, 4, 6, 3, 11, 0, 5};
    for (double v : writes) {
        gauge->Set(v);
        auto current = ReadSumPointDouble(f.Reader, "test.zigzag.gauge");
        ASSERT_TRUE(current.has_value());
        EXPECT_DOUBLE_EQ(*current, v)
            << "after Set(" << v << ") the exposed value must be " << v
            << ", not a running sum";
    }
}

TEST(OtelRegistryGaugeBehaviour, IndependentGaugesDoNotCrossTalk) {
    auto f = MakeFixture();

    auto idle = f.Registry->Gauge(
        "db.client.connection.count",
        {{"db.client.connection.state", "idle"}, {"db.client.connection.pool.name", "Query"}},
        "d", "{connection}");
    auto used = f.Registry->Gauge(
        "db.client.connection.count",
        {{"db.client.connection.state", "used"}, {"db.client.connection.pool.name", "Query"}},
        "d", "{connection}");

    idle->Set(10);
    used->Set(2);
    idle->Set(7);
    used->Set(5);
    idle->Set(4);

    std::map<std::string, double> byState;
    f.Reader->Collect([&](sdkmetrics::ResourceMetrics& rm) -> bool {
        for (const auto& sm : rm.scope_metric_data_) {
            for (const auto& md : sm.metric_data_) {
                if (md.instrument_descriptor.name_ != "db.client.connection.count") {
                    continue;
                }
                for (const auto& pa : md.point_data_attr_) {
                    auto stateIt = pa.attributes.find("db.client.connection.state");
                    if (stateIt == pa.attributes.end()) {
                        continue;
                    }
                    const auto* state = nostd::get_if<std::string>(&stateIt->second);
                    const auto* sum = nostd::get_if<sdkmetrics::SumPointData>(&pa.point_data);
                    if (!state || !sum) {
                        continue;
                    }
                    const auto* dv = nostd::get_if<double>(&sum->value_);
                    if (!dv) {
                        continue;
                    }
                    byState[*state] = *dv;
                }
            }
        }
        return true;
    });

    EXPECT_EQ(byState.size(), 2u);
    EXPECT_DOUBLE_EQ(byState["idle"], 4.0);
    EXPECT_DOUBLE_EQ(byState["used"], 5.0);
}

TEST(OtelRegistryGaugeBehaviour, AddAndSetInteroperateWithoutAccumulation) {
    auto f = MakeFixture();

    auto gauge = f.Registry->Gauge("test.add_set", {{"k", "v"}}, "d", "1");

    gauge->Set(10);
    gauge->Add(2);   // 10 -> 12
    gauge->Add(-5);  // 12 -> 7
    gauge->Set(4);   // -> 4

    auto value = ReadSumPointDouble(f.Reader, "test.add_set");
    ASSERT_TRUE(value.has_value());
    EXPECT_DOUBLE_EQ(*value, 4.0);
}

TEST(OtelObservableGauge, InvalidInstrumentReturnsEmptyHandle) {
    auto f = MakeFixture();
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    EXPECT_EQ(registry->ObservableGauge("invalid gauge name", [] { return 1.0; }), nullptr);
}

TEST(OtelObservableGauge, ThrowingCallbackDoesNotPreventOtherObservations) {
    auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    auto failing = registry->ObservableGauge(PartitionSessionCountName,
        []() -> std::optional<double> { throw std::runtime_error("collection failed"); },
        {{"topic", "failing"}});
    auto active = registry->ObservableGauge(PartitionSessionCountName,
        [] { return 1.0; }, {{"topic", "active"}});
    ASSERT_TRUE(failing && active);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"active", 1}}, {}, false));
    active.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"active", 0}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, {}, {}, false));
}

TEST(OtelObservableGauge, ReleasedGaugeReportsZeroOnceCumulative) {
    ReleasedGaugeReportsZeroOnce(sdkmetrics::AggregationTemporality::kCumulative);
}

TEST(OtelObservableGauge, ReleasedGaugeReportsZeroOnceDelta) {
    ReleasedGaugeReportsZeroOnce(sdkmetrics::AggregationTemporality::kDelta);
}

TEST(OtelObservableGauge, GaugeReleasedBeforeCollectionLeavesNoPointCumulative) {
    GaugeReleasedBeforeCollectionLeavesNoPoint(sdkmetrics::AggregationTemporality::kCumulative);
}

TEST(OtelObservableGauge, GaugeReleasedBeforeCollectionLeavesNoPointDelta) {
    GaugeReleasedBeforeCollectionLeavesNoPoint(sdkmetrics::AggregationTemporality::kDelta);
}

TEST(OtelObservableGauge, ReregisteredSeriesOwesNoZeroCumulative) {
    ReregisteredSeriesOwesNoZero(sdkmetrics::AggregationTemporality::kCumulative);
}

TEST(OtelObservableGauge, ReregisteredSeriesOwesNoZeroDelta) {
    ReregisteredSeriesOwesNoZero(sdkmetrics::AggregationTemporality::kDelta);
}

TEST(OtelObservableGauge, ReleasedReplacementReportsPendingZeroCumulative) {
    ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kCumulative, true);
}

TEST(OtelObservableGauge, ReleasedReplacementReportsPendingZeroDelta) {
    ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kDelta, true);
}

TEST(OtelObservableGauge, OmittingReplacementReportsPendingZeroCumulative) {
    ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kCumulative, false);
}

TEST(OtelObservableGauge, OmittingReplacementReportsPendingZeroDelta) {
    ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kDelta, false);
}

TEST(OtelObservableGauge, OneInstrumentPerGaugeDescriptor) {
    auto f = MakeFixture();
    int observableGaugeCreations = 0;
    const auto registry = CreateOtelMetricRegistry(nostd::shared_ptr<otmetrics::MeterProvider>(
        std::shared_ptr<otmetrics::MeterProvider>(
            std::make_shared<TCountingMeterProvider>(f.RawProvider, observableGaugeCreations))));
    auto* gauges = dynamic_cast<IObservableGaugeRegistry*>(registry.get());
    ASSERT_NE(gauges, nullptr);
    std::vector<std::shared_ptr<IObservableGauge>> handles;
    for (const char* readerName : {"first", "second", "third"}) {
        for (const char* topic : {"orders", "returns"}) {
            handles.push_back(gauges->ObservableGauge(PartitionSessionCountName, [] { return 1.0; },
                {{"reader.name", readerName}, {"topic", topic}}));
            ASSERT_NE(handles.back(), nullptr);
        }
    }
    EXPECT_EQ(observableGaugeCreations, 1);

    handles.push_back(gauges->ObservableGauge(CommitOffsetLagMaxName, [] { return 2.0; },
        {{"reader.name", "first"}, {"topic", "orders"}}));
    ASSERT_NE(handles.back(), nullptr);
    EXPECT_EQ(observableGaugeCreations, 2);
    ASSERT_TRUE(AssignmentGaugesAre(f,
        {{"first/orders", 1}, {"first/returns", 1}, {"second/orders", 1}, {"second/returns", 1},
         {"third/orders", 1}, {"third/returns", 1}},
        {{"first/orders", 2}}, false, true));
}

TEST(OtelObservableGauge, ReleaseDoesNotWaitForARunningCollection) {
    auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    std::atomic<bool> block = false;
    std::promise<void> entered;
    std::promise<void> proceed;
    auto proceeded = proceed.get_future();
    auto blocking = registry->ObservableGauge(PartitionSessionCountName, [&] {
        if (block.exchange(false)) {
            entered.set_value();
            proceeded.wait();
        }
        return 1.0;
    }, {{"topic", "blocking"}});
    auto released = registry->ObservableGauge(PartitionSessionCountName, [] { return 1.0; }, {{"topic", "released"}});
    auto zero = registry->ObservableGauge(PartitionSessionCountName, [] { return 0.0; }, {{"topic", "zero"}});
    ASSERT_TRUE(blocking && released && zero);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"blocking", 1}, {"released", 1}, {"zero", 0}}, {}, false));

    block = true;
    // The released series owes its 0 in the collection the release overlaps; the zero-valued one owes nothing.
    auto collection = std::async(std::launch::async, [&] {
        return AssignmentGaugesAre(f, {{"blocking", 1}, {"released", 0}}, {}, false);
    });
    ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(30)), std::future_status::ready);
    auto release = std::async(std::launch::async, [&] { released.reset(); zero.reset(); });
    const bool releasedDuringCollection = release.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
    proceed.set_value();
    EXPECT_TRUE(collection.get());
    release.get();
    EXPECT_TRUE(releasedDuringCollection);
}

TEST(OtelObservableGauge, NewGenerationRegisteredBeforeOldReleaseOwnsSeriesCumulative) {
    NewGenerationRegisteredBeforeOldReleaseOwnsSeries(sdkmetrics::AggregationTemporality::kCumulative);
}

TEST(OtelObservableGauge, NewGenerationRegisteredBeforeOldReleaseOwnsSeriesDelta) {
    NewGenerationRegisteredBeforeOldReleaseOwnsSeries(sdkmetrics::AggregationTemporality::kDelta);
}

TEST(OtelObservableGauge, OverlappingGenerationsReleasedOutOfOrderCumulative) {
    OverlappingGenerationsReleasedOutOfOrder(sdkmetrics::AggregationTemporality::kCumulative);
}

TEST(OtelObservableGauge, OverlappingGenerationsReleasedOutOfOrderDelta) {
    OverlappingGenerationsReleasedOutOfOrder(sdkmetrics::AggregationTemporality::kDelta);
}

TEST(OtelObservableGauge, ThrowingCallbackReportsNoPointCumulative) {
    ThrowingCallbackReportsNoPoint(sdkmetrics::AggregationTemporality::kCumulative);
}

TEST(OtelObservableGauge, ThrowingCallbackReportsNoPointDelta) {
    ThrowingCallbackReportsNoPoint(sdkmetrics::AggregationTemporality::kDelta);
}

TEST(OtelObservableGauge, ReleasedCallbackReleasesTheGaugeItOwns) {
    auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    ASSERT_NE(registry, nullptr);
    auto owned = registry->ObservableGauge(PartitionSessionCountName, [] { return 1.0; }, {{"topic", "owned"}});
    ASSERT_NE(owned, nullptr);
    auto owner = registry->ObservableGauge(PartitionSessionCountName,
        [handle = std::move(owned)] { return handle ? 2.0 : 0.0; }, {{"topic", "owner"}});
    ASSERT_NE(owner, nullptr);
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"owned", 1}, {"owner", 2}}, {}, false));

    // Releasing the owner destroys its callback, which releases the owned gauge.
    owner.reset();
    ASSERT_TRUE(AssignmentGaugesAre(f, {{"owned", 0}, {"owner", 0}}, {}, false));
    ASSERT_TRUE(AssignmentGaugesAre(f, {}, {}, false));
}
