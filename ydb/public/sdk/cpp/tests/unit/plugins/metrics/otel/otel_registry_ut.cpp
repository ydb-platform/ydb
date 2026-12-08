#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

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
#include <opentelemetry/sdk/metrics/view/view_registry.h>
#include <opentelemetry/sdk/resource/resource.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/scope.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace nostd       = opentelemetry::nostd;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace sdkresource = opentelemetry::sdk::resource;
namespace otmetrics   = opentelemetry::metrics;

using namespace NYdb;
using namespace NYdb::NMetrics;

namespace {

class TInMemoryMetricReader : public sdkmetrics::MetricReader {
public:
    explicit TInMemoryMetricReader(sdkmetrics::AggregationTemporality temporality)
        : Temporality(temporality)
    {}

    sdkmetrics::AggregationTemporality GetAggregationTemporality(
        sdkmetrics::InstrumentType /*instrumentType*/) const noexcept override
    {
        return Temporality;
    }

private:
    bool OnForceFlush(std::chrono::microseconds /*timeout*/) noexcept override { return true; }
    bool OnShutDown(std::chrono::microseconds /*timeout*/) noexcept override { return true; }

    const sdkmetrics::AggregationTemporality Temporality;
};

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

// Forwards to the OTel registry and counts the observable gauges registered and released through it,
// so that a test can wait for the export thread of a reader.
class TNotifyingGauges final : public IMetricRegistry, public IObservableGaugeRegistry {
    struct TState {
        NYdb::NTests::TFakeMetricUpdates Updates;
        std::atomic<int> Registrations = 0;
        std::atomic<int> Releases = 0;
    };

    struct TCountedGauge final : IObservableGauge {
        TCountedGauge(std::shared_ptr<IObservableGauge> gauge, std::shared_ptr<TState> state)
            : Gauge(std::move(gauge))
            , State(std::move(state))
        {}

        ~TCountedGauge() override {
            Gauge.reset();
            ++State->Releases;
            State->Updates.Notify();
        }

        std::shared_ptr<IObservableGauge> Gauge;
        const std::shared_ptr<TState> State;
    };

public:
    explicit TNotifyingGauges(std::shared_ptr<IMetricRegistry> registry)
        : Registry_(std::move(registry))
    {}

    std::shared_ptr<ICounter> Counter(const std::string& name, const TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        return Registry_->Counter(name, labels, description, unit);
    }

    std::shared_ptr<IGauge> Gauge(const std::string& name, const TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        return Registry_->Gauge(name, labels, description, unit);
    }

    std::shared_ptr<IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const TLabels& labels, const std::string& description, const std::string& unit) override
    {
        return Registry_->Histogram(name, buckets, labels, description, unit);
    }

    std::shared_ptr<IObservableGauge> ObservableGauge(const std::string& name, TObservableGaugeCallback callback,
        const TLabels& labels, const std::string& description, const std::string& unit) override
    {
        auto gauge = dynamic_cast<IObservableGaugeRegistry&>(*Registry_).ObservableGauge(
            name, std::move(callback), labels, description, unit);
        // Every reader state also registers its buffer age gauge, which the counts leave out.
        if (!gauge || name == "ydb.topic.reader.local_buffer.message_age.max") {
            return gauge;
        }
        ++State_->Registrations;
        State_->Updates.Notify();
        return std::make_shared<TCountedGauge>(std::move(gauge), State_);
    }

    // False when the counts are not reached within 30 s.
    bool Wait(int registrations, int releases) const {
        std::unique_lock lock(State_->Updates.Mutex);
        return State_->Updates.Changed.wait_for(lock, std::chrono::seconds(30), [&] {
            return State_->Registrations == registrations && State_->Releases == releases;
        });
    }

private:
    const std::shared_ptr<IMetricRegistry> Registry_;
    const std::shared_ptr<TState> State_ = std::make_shared<TState>();
};

struct TFixture {
    std::shared_ptr<sdkmetrics::MeterProvider> RawProvider;
    TInMemoryMetricReader* Reader = nullptr;
    std::shared_ptr<IMetricRegistry> Registry;
    std::shared_ptr<TNotifyingGauges> Gauges; // Registry as seen by reader states
};

TFixture MakeFixture(sdkmetrics::AggregationTemporality temporality = sdkmetrics::AggregationTemporality::kCumulative) {
    TFixture f;

    auto reader = std::make_unique<TInMemoryMetricReader>(temporality);
    f.Reader = reader.get();

    f.RawProvider = std::make_shared<sdkmetrics::MeterProvider>(
        std::unique_ptr<sdkmetrics::ViewRegistry>(new sdkmetrics::ViewRegistry()),
        sdkresource::Resource::Create({}));
    f.RawProvider->AddMetricReader(std::move(reader));

    nostd::shared_ptr<otmetrics::MeterProvider> apiProvider(
        std::shared_ptr<otmetrics::MeterProvider>(f.RawProvider));
    f.Registry = CreateOtelMetricRegistry(apiProvider);
    f.Gauges = std::make_shared<TNotifyingGauges>(f.Registry);
    return f;
}

// The caller stops it before the reader states it exports are dropped for good.
std::shared_ptr<NObservability::TMetricExporter> StartExporter() {
    auto exporter = std::make_shared<NObservability::TMetricExporter>(
        NObservability::TMetricExporter::TScope{}, std::chrono::milliseconds(1));
    exporter->Start();
    return exporter;
}

constexpr auto PartitionSessionCountName = "ydb.topic.reader.partition_session.count";
constexpr auto CommitOffsetLagMaxName = "ydb.topic.reader.commit_offset.lag.max";

using TPoints = std::map<std::string, double>;

// One collection; returns the points of both assignment gauges by gauge name, keyed by topic.
std::map<std::string, TPoints> CollectAssignmentGauges(TInMemoryMetricReader* reader, bool withConsumer,
                                                       bool includeReaderName) {
    std::map<std::string, TPoints> result;
    bool valid = true;
    reader->Collect([&](sdkmetrics::ResourceMetrics& rm) -> bool {
        for (const auto& sm : rm.scope_metric_data_) {
            for (const auto& md : sm.metric_data_) {
                const auto& name = md.instrument_descriptor.name_;
                if (name != PartitionSessionCountName && name != CommitOffsetLagMaxName) {
                    continue;
                }
                for (const auto& point : md.point_data_attr_) {
                    const auto label = point.attributes.find("topic");
                    const auto* topic = label == point.attributes.end()
                                            ? nullptr
                                            : nostd::get_if<std::string>(&label->second);
                    const auto* gauge = nostd::get_if<sdkmetrics::LastValuePointData>(&point.point_data);
                    const auto* value = gauge ? nostd::get_if<double>(&gauge->value_) : nullptr;
                    const bool hasConsumer = point.attributes.find("consumer") != point.attributes.end();
                    if (!topic || !value || hasConsumer != withConsumer) {
                        valid = false;
                        continue;
                    }
                    std::string key = *topic;
                    if (includeReaderName) {
                        const auto label = point.attributes.find("reader.name");
                        const auto* readerName = label == point.attributes.end()
                            ? nullptr : nostd::get_if<std::string>(&label->second);
                        if (!readerName) {
                            valid = false;
                            continue;
                        }
                        key = *readerName + "/" + key;
                    }
                    if (!result[name].emplace(std::move(key), *value).second) {
                        valid = false;
                    }
                }
            }
        }
        return true;
    });
    UNIT_ASSERT(valid);
    return result;
}

std::shared_ptr<NTopic::TReaderMetrics> MakeReaderMetrics(const TFixture& fixture,
    std::shared_ptr<NObservability::TMetricExporter> exporter, const std::string& readerName)
{
    return NTopic::TReaderMetrics::Create(std::move(exporter), fixture.Gauges, TLabels{
        {"endpoint", "endpoint:2135"}, {"database", "/Root"}, {"consumer", "consumer"}, {"reader.name", readerName}});
}

void ExpectAssignmentGauges(const TFixture& fixture, const TPoints& counts, const TPoints& lags,
                            bool withConsumer = true, bool includeReaderName = false) {
    auto points = CollectAssignmentGauges(fixture.Reader, withConsumer, includeReaderName);
    UNIT_ASSERT(points[PartitionSessionCountName] == counts);
    UNIT_ASSERT(points[CommitOffsetLagMaxName] == lags);
}

std::optional<double> ReadSumPointDouble(TInMemoryMetricReader* reader, const std::string& name) {
    std::optional<double> result;
    size_t pointCount = 0;
    reader->Collect([&](sdkmetrics::ResourceMetrics& rm) -> bool {
        for (const auto& sm : rm.scope_metric_data_) {
            for (const auto& md : sm.metric_data_) {
                if (md.instrument_descriptor.name_ != name) {
                    continue;
                }
                pointCount += md.point_data_attr_.size();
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
    UNIT_ASSERT_VALUES_EQUAL_C(pointCount, 1u, name);
    return result;
}

void RevokedTopicReportsZeroOnce(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    const auto exporter = StartExporter();
    Y_DEFER { exporter->Stop(); };
    auto reader = MakeReaderMetrics(f, exporter, "reader");
    auto orders = reader->GetTopic("orders");
    auto returns = reader->GetTopic("returns");
    orders->StartPartitionAssignment(1, 10);
    orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 15);
    returns->StartPartitionAssignment(2, 20);
    returns->UpdateCommitOffsetLagMaxRequestedEnd(2, 22);
    UNIT_ASSERT(f.Gauges->Wait(4, 0));
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 5}, {"returns", 2}});

    // The reader callback omits the topic once its last partition is gone, or the pass has released it.
    orders->RemovePartitionAssignment(1);
    ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
    ExpectAssignmentGauges(f,
        cumulative ? TPoints{{"orders", 0}, {"returns", 1}} : TPoints{{"returns", 1}},
        cumulative ? TPoints{{"orders", 0}, {"returns", 2}} : TPoints{{"returns", 2}});
    UNIT_ASSERT(f.Gauges->Wait(4, 2));

    // The export pass releases the handles before any collection has seen the revocation.
    orders->StartPartitionAssignment(3, 30);
    orders->UpdateCommitOffsetLagMaxRequestedEnd(3, 34);
    UNIT_ASSERT(f.Gauges->Wait(6, 2));
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}});
    orders->RemovePartitionAssignment(3);
    UNIT_ASSERT(f.Gauges->Wait(6, 4));
    ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
    ExpectAssignmentGauges(f,
        cumulative ? TPoints{{"orders", 0}, {"returns", 1}} : TPoints{{"returns", 1}},
        cumulative ? TPoints{{"orders", 0}, {"returns", 2}} : TPoints{{"returns", 2}});
}

void ReleasedGaugeReportsZeroOnce(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    UNIT_ASSERT(registry);
    int calls = 0;
    auto gauge = registry->ObservableGauge(PartitionSessionCountName,
        [&calls] { ++calls; return 5.0; }, {{"topic", "orders"}});
    UNIT_ASSERT(gauge);
    ExpectAssignmentGauges(f, {{"orders", 5}}, {}, false);

    gauge.reset();
    ExpectAssignmentGauges(f, {{"orders", 0}}, {}, false);
    ExpectAssignmentGauges(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false);
    UNIT_ASSERT_VALUES_EQUAL(calls, 1);
}

void GaugeReleasedBeforeCollectionLeavesNoPoint(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    UNIT_ASSERT(registry);
    int calls = 0;
    auto gauge = registry->ObservableGauge(PartitionSessionCountName,
        [&calls] { ++calls; return 5.0; }, {{"topic", "orders"}});
    UNIT_ASSERT(gauge);
    gauge.reset();
    ExpectAssignmentGauges(f, {}, {}, false);
    UNIT_ASSERT_VALUES_EQUAL(calls, 0);
}

void ReregisteredSeriesSupersedesRetiringOne(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    UNIT_ASSERT(registry);
    auto first = registry->ObservableGauge(PartitionSessionCountName, [] { return 5.0; }, {{"topic", "orders"}});
    UNIT_ASSERT(first);
    ExpectAssignmentGauges(f, {{"orders", 5}}, {}, false);

    first.reset();
    auto second = registry->ObservableGauge(PartitionSessionCountName, [] { return 7.0; }, {{"topic", "orders"}});
    UNIT_ASSERT(second);
    ExpectAssignmentGauges(f, {{"orders", 7}}, {}, false);
    ExpectAssignmentGauges(f, {{"orders", 7}}, {}, false);
}

// The replacement of a retiring series is released, or omits, before any collection has observed the old series' 0.
void ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality temporality, bool releaseReplacement) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    UNIT_ASSERT(registry);
    auto first = registry->ObservableGauge(PartitionSessionCountName, [] { return 5.0; }, {{"topic", "orders"}});
    UNIT_ASSERT(first);
    ExpectAssignmentGauges(f, {{"orders", 5}}, {}, false);

    first.reset();
    auto replacement = registry->ObservableGauge(PartitionSessionCountName,
        []() -> std::optional<double> { return std::nullopt; }, {{"topic", "orders"}});
    UNIT_ASSERT(replacement);
    if (releaseReplacement) {
        replacement.reset();
    }
    ExpectAssignmentGauges(f, {{"orders", 0}}, {}, false);
    ExpectAssignmentGauges(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false);
}

void ReleaseDestroysTheCallbackAtOnce(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    UNIT_ASSERT(registry);
    const auto token = std::make_shared<int>(5);
    auto gauge = registry->ObservableGauge(PartitionSessionCountName, [token] { return static_cast<double>(*token); }, {{"topic", "orders"}});
    UNIT_ASSERT(gauge);
    ExpectAssignmentGauges(f, {{"orders", 5}}, {}, false);

    gauge.reset();
    UNIT_ASSERT_VALUES_EQUAL(token.use_count(), 1);
    ExpectAssignmentGauges(f, {{"orders", 0}}, {}, false);
    ExpectAssignmentGauges(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false);
}

void NewGenerationRegisteredBeforeOldReleaseOwnsSeries(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    UNIT_ASSERT(registry);
    int oldCalls = 0;
    auto old = registry->ObservableGauge(PartitionSessionCountName,
        [&oldCalls] { ++oldCalls; return 5.0; }, {{"topic", "orders"}});
    UNIT_ASSERT(old);
    ExpectAssignmentGauges(f, {{"orders", 5}}, {}, false);

    auto fresh = registry->ObservableGauge(PartitionSessionCountName, [] { return 7.0; }, {{"topic", "orders"}});
    UNIT_ASSERT(fresh);
    ExpectAssignmentGauges(f, {{"orders", 7}}, {}, false);
    UNIT_ASSERT_VALUES_EQUAL(oldCalls, 1);

    old.reset();
    ExpectAssignmentGauges(f, {{"orders", 7}}, {}, false);
    ExpectAssignmentGauges(f, {{"orders", 7}}, {}, false);
    fresh.reset();
    ExpectAssignmentGauges(f, {{"orders", 0}}, {}, false);
    ExpectAssignmentGauges(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false);
}

void ThrowingCallbackReportsNoPoint(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const bool cumulative = temporality == sdkmetrics::AggregationTemporality::kCumulative;
    auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
    UNIT_ASSERT(registry);
    int step = 0;
    auto gauge = registry->ObservableGauge(PartitionSessionCountName, [&step]() -> std::optional<double> {
        if (step == 1) {
            throw std::runtime_error("collection failed");
        }
        return 5.0 + step;
    }, {{"topic", "orders"}});
    UNIT_ASSERT(gauge);
    ExpectAssignmentGauges(f, {{"orders", 5}}, {}, false);
    step = 1;
    ExpectAssignmentGauges(f, cumulative ? TPoints{{"orders", 5}} : TPoints{}, {}, false);
    step = 2;
    ExpectAssignmentGauges(f, {{"orders", 7}}, {}, false);
    step = 1;
    ExpectAssignmentGauges(f, cumulative ? TPoints{{"orders", 7}} : TPoints{}, {}, false);

    gauge.reset();
    ExpectAssignmentGauges(f, {{"orders", 0}}, {}, false);
    ExpectAssignmentGauges(f, cumulative ? TPoints{{"orders", 0}} : TPoints{}, {}, false);
}

// Two drivers share the registry: the new reader registers its gauges before the old state releases its own.
void ReaderNameReuseBeforeOldGaugesAreReleased(sdkmetrics::AggregationTemporality temporality) {
    auto f = MakeFixture(temporality);
    const auto oldExporter = StartExporter();
    const auto newExporter = StartExporter();
    Y_DEFER {
        newExporter->Stop();
        oldExporter->Stop();
    };
    auto old = MakeReaderMetrics(f, oldExporter, "reader");
    old->GetTopic("orders")->StartPartitionAssignment(1, 10);
    UNIT_ASSERT(f.Gauges->Wait(2, 0));
    ExpectAssignmentGauges(f, {{"reader/orders", 1}}, {{"reader/orders", 0}}, true, true);

    auto fresh = MakeReaderMetrics(f, newExporter, "reader");
    const auto topic = fresh->GetTopic("orders");
    topic->StartPartitionAssignment(2, 20);
    topic->StartPartitionAssignment(3, 30);
    UNIT_ASSERT(f.Gauges->Wait(4, 0));
    old->ResetPartitionAssignments();
    old.reset();
    oldExporter->Stop();
    UNIT_ASSERT(f.Gauges->Wait(4, 2));
    ExpectAssignmentGauges(f, {{"reader/orders", 2}}, {{"reader/orders", 0}}, true, true);
    ExpectAssignmentGauges(f, {{"reader/orders", 2}}, {{"reader/orders", 0}}, true, true);
}

} // namespace

Y_UNIT_TEST_SUITE(OtelRegistryCaching) {
    Y_UNIT_TEST(GaugeReturnsSameInstanceForSameKey) {
        auto f = MakeFixture();

        auto g1 = f.Registry->Gauge("test.gauge", {{"k", "v"}}, "desc", "1");
        auto g2 = f.Registry->Gauge("test.gauge", {{"k", "v"}}, "desc", "1");
        UNIT_ASSERT(g1 != nullptr);
        UNIT_ASSERT(g1 == g2);
    }

    Y_UNIT_TEST(DifferentLabelsYieldDistinctInstances) {
        auto f = MakeFixture();

        auto g1 = f.Registry->Gauge("test.gauge", {{"state", "idle"}}, "d", "1");
        auto g2 = f.Registry->Gauge("test.gauge", {{"state", "used"}}, "d", "1");
        UNIT_ASSERT(g1 != nullptr);
        UNIT_ASSERT(g2 != nullptr);
        UNIT_ASSERT(g1.get() != g2.get());
    }

    Y_UNIT_TEST(CounterAndHistogramAreAlsoCached) {
        auto f = MakeFixture();

        auto c1 = f.Registry->Counter("test.counter", {{"k", "v"}}, "d", "1");
        auto c2 = f.Registry->Counter("test.counter", {{"k", "v"}}, "d", "1");
        UNIT_ASSERT_VALUES_EQUAL(c1.get(), c2.get());

        auto h1 = f.Registry->Histogram("test.hist", {0.001, 0.01, 0.1}, {{"k", "v"}}, "d", "s");
        auto h2 = f.Registry->Histogram("test.hist", {0.001, 0.01, 0.1}, {{"k", "v"}}, "d", "s");
        UNIT_ASSERT_VALUES_EQUAL(h1.get(), h2.get());
    }
}

Y_UNIT_TEST_SUITE(OtelRegistryGaugeBehaviour) {
    Y_UNIT_TEST(RepeatedSetReplacesUnderlyingValue) {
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
        UNIT_ASSERT(value);
        UNIT_ASSERT_VALUES_EQUAL(*value, 8.0);
    }

    Y_UNIT_TEST(ZigZagSetsNeverDriveValueAboveLastSet) {
        auto f = MakeFixture();

        auto gauge = f.Registry->Gauge(
            "test.zigzag.gauge", {{"k", "v"}}, "d", "1");

        const std::vector<double> writes = {1, 7, 2, 9, 4, 6, 3, 11, 0, 5};
        for (double v : writes) {
            gauge->Set(v);
            auto current = ReadSumPointDouble(f.Reader, "test.zigzag.gauge");
            UNIT_ASSERT(current.has_value());
            UNIT_ASSERT_VALUES_EQUAL(*current, v);
        }
    }

    Y_UNIT_TEST(IndependentGaugesDoNotCrossTalk) {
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

        UNIT_ASSERT_VALUES_EQUAL(byState.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(byState["idle"], 4.0);
        UNIT_ASSERT_VALUES_EQUAL(byState["used"], 5.0);
    }

    Y_UNIT_TEST(AddAndSetInteroperateWithoutAccumulation) {
        auto f = MakeFixture();

        auto gauge = f.Registry->Gauge("test.add_set", {{"k", "v"}}, "d", "1");

        gauge->Set(10);
        gauge->Add(2);   // 10 -> 12
        gauge->Add(-5);  // 12 -> 7
        gauge->Set(4);   // -> 4

        auto value = ReadSumPointDouble(f.Reader, "test.add_set");
        UNIT_ASSERT(value.has_value());
        UNIT_ASSERT_VALUES_EQUAL(*value, 4.0);
    }
}

Y_UNIT_TEST_SUITE(OtelObservableGauge) {
    Y_UNIT_TEST(InvalidInstrumentReturnsEmptyHandle) {
        auto f = MakeFixture();
        auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
        UNIT_ASSERT(registry);
        UNIT_ASSERT(!registry->ObservableGauge("invalid gauge name", [] { return 1.0; }));
    }

    Y_UNIT_TEST(ThrowingCallbackDoesNotPreventOtherObservations) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
        UNIT_ASSERT(registry);
        auto failing = registry->ObservableGauge(PartitionSessionCountName,
            []() -> std::optional<double> { throw std::runtime_error("collection failed"); },
            {{"topic", "failing"}});
        auto active = registry->ObservableGauge(PartitionSessionCountName,
            [] { return 1.0; }, {{"topic", "active"}});
        UNIT_ASSERT(failing && active);
        ExpectAssignmentGauges(f, {{"active", 1}}, {}, false);
        active.reset();
        ExpectAssignmentGauges(f, {{"active", 0}}, {}, false);
        ExpectAssignmentGauges(f, {}, {}, false);
    }

    Y_UNIT_TEST(ReleasedGaugeReportsZeroOnceCumulative) {
        ReleasedGaugeReportsZeroOnce(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(ReleasedGaugeReportsZeroOnceDelta) {
        ReleasedGaugeReportsZeroOnce(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(GaugeReleasedBeforeCollectionLeavesNoPointCumulative) {
        GaugeReleasedBeforeCollectionLeavesNoPoint(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(GaugeReleasedBeforeCollectionLeavesNoPointDelta) {
        GaugeReleasedBeforeCollectionLeavesNoPoint(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(ReregisteredSeriesSupersedesRetiringOneCumulative) {
        ReregisteredSeriesSupersedesRetiringOne(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(ReregisteredSeriesSupersedesRetiringOneDelta) {
        ReregisteredSeriesSupersedesRetiringOne(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(ReleasedReplacementReportsPendingZeroCumulative) {
        ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kCumulative, true);
    }

    Y_UNIT_TEST(ReleasedReplacementReportsPendingZeroDelta) {
        ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kDelta, true);
    }

    Y_UNIT_TEST(OmittingReplacementReportsPendingZeroCumulative) {
        ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kCumulative, false);
    }

    Y_UNIT_TEST(OmittingReplacementReportsPendingZeroDelta) {
        ReplacementReportsPendingZero(sdkmetrics::AggregationTemporality::kDelta, false);
    }

    Y_UNIT_TEST(OneInstrumentPerGaugeDescriptor) {
        auto f = MakeFixture();
        int observableGaugeCreations = 0;
        const auto registry = CreateOtelMetricRegistry(nostd::shared_ptr<otmetrics::MeterProvider>(
            std::shared_ptr<otmetrics::MeterProvider>(
                std::make_shared<TCountingMeterProvider>(f.RawProvider, observableGaugeCreations))));
        auto* gauges = dynamic_cast<IObservableGaugeRegistry*>(registry.get());
        UNIT_ASSERT(gauges);
        std::vector<std::shared_ptr<IObservableGauge>> handles;
        for (const char* readerName : {"first", "second", "third"}) {
            for (const char* topic : {"orders", "returns"}) {
                handles.push_back(gauges->ObservableGauge(PartitionSessionCountName, [] { return 1.0; },
                    {{"reader.name", readerName}, {"topic", topic}}));
                UNIT_ASSERT(handles.back());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(observableGaugeCreations, 1);

        handles.push_back(gauges->ObservableGauge(CommitOffsetLagMaxName, [] { return 2.0; },
            {{"reader.name", "first"}, {"topic", "orders"}}));
        UNIT_ASSERT(handles.back());
        UNIT_ASSERT_VALUES_EQUAL(observableGaugeCreations, 2);
        ExpectAssignmentGauges(f,
            {{"first/orders", 1}, {"first/returns", 1}, {"second/orders", 1}, {"second/returns", 1},
             {"third/orders", 1}, {"third/returns", 1}},
            {{"first/orders", 2}}, false, true);
    }

    Y_UNIT_TEST(ReleaseDestroysTheCallbackAtOnceCumulative) {
        ReleaseDestroysTheCallbackAtOnce(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(ReleaseDestroysTheCallbackAtOnceDelta) {
        ReleaseDestroysTheCallbackAtOnce(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(ReleasedSeriesAreErasedAfterTheirZero) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
        UNIT_ASSERT(registry);
        std::vector<std::shared_ptr<IObservableGauge>> gauges;
        TPoints ones;
        TPoints zeros;
        for (int i = 0; i < 1000; ++i) {
            const auto topic = std::to_string(i);
            gauges.push_back(registry->ObservableGauge(PartitionSessionCountName, [] { return 1.0; }, {{"topic", topic}}));
            UNIT_ASSERT(gauges.back());
            ones[topic] = 1;
            zeros[topic] = 0;
        }
        ExpectAssignmentGauges(f, ones, {}, false);

        gauges.clear();
        ExpectAssignmentGauges(f, zeros, {}, false);
        ExpectAssignmentGauges(f, {}, {}, false);
    }

    Y_UNIT_TEST(ReleaseDoesNotWaitForARunningCollection) {
        auto f = MakeFixture();
        auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
        UNIT_ASSERT(registry);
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
        auto released = registry->ObservableGauge(PartitionSessionCountName, [] { return 0.0; }, {{"topic", "released"}});
        UNIT_ASSERT(blocking && released);
        ExpectAssignmentGauges(f, {{"blocking", 1}, {"released", 0}}, {}, false);

        block = true;
        auto collection = std::async(std::launch::async, [&] { CollectAssignmentGauges(f.Reader, false, false); });
        UNIT_ASSERT(entered.get_future().wait_for(std::chrono::seconds(30)) == std::future_status::ready);
        auto release = std::async(std::launch::async, [&] { released.reset(); });
        const bool releasedDuringCollection = release.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
        proceed.set_value();
        collection.get();
        release.get();
        UNIT_ASSERT(releasedDuringCollection);
    }

    Y_UNIT_TEST(NewGenerationRegisteredBeforeOldReleaseOwnsSeriesCumulative) {
        NewGenerationRegisteredBeforeOldReleaseOwnsSeries(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(NewGenerationRegisteredBeforeOldReleaseOwnsSeriesDelta) {
        NewGenerationRegisteredBeforeOldReleaseOwnsSeries(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(ThrowingCallbackReportsNoPointCumulative) {
        ThrowingCallbackReportsNoPoint(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(ThrowingCallbackReportsNoPointDelta) {
        ThrowingCallbackReportsNoPoint(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(ReleasedCallbackReleasesTheGaugeItOwns) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
        UNIT_ASSERT(registry);
        auto owned = registry->ObservableGauge(PartitionSessionCountName, [] { return 1.0; }, {{"topic", "owned"}});
        UNIT_ASSERT(owned);
        auto owner = registry->ObservableGauge(PartitionSessionCountName,
            [handle = std::move(owned)] { return handle ? 2.0 : 0.0; }, {{"topic", "owner"}});
        UNIT_ASSERT(owner);
        ExpectAssignmentGauges(f, {{"owned", 1}, {"owner", 2}}, {}, false);

        // Releasing the owner destroys its callback, which releases the owned gauge.
        owner.reset();
        ExpectAssignmentGauges(f, {{"owned", 0}, {"owner", 0}}, {}, false);
        ExpectAssignmentGauges(f, {}, {}, false);
    }
}

Y_UNIT_TEST_SUITE(OtelTopicReaderMetricsIntegration) {
    Y_UNIT_TEST(RevokedTopicReportsZeroOnceCumulative) {
        RevokedTopicReportsZeroOnce(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(RevokedTopicReportsZeroOnceDelta) {
        RevokedTopicReportsZeroOnce(sdkmetrics::AggregationTemporality::kDelta);
    }

    Y_UNIT_TEST(AssignmentGaugesFollowPartitionSessions) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        const auto exporter = StartExporter();
        Y_DEFER { exporter->Stop(); };

        auto neverAssigned = MakeReaderMetrics(f, exporter, "reader");
        neverAssigned->GetTopic("orders");
        ExpectAssignmentGauges(f, {}, {});
        neverAssigned.reset();

        auto reader = MakeReaderMetrics(f, exporter, "reader");
        auto orders = reader->GetTopic("orders");
        auto returns = reader->GetTopic("returns");

        orders->StartPartitionAssignment(1, 10);
        UNIT_ASSERT(f.Gauges->Wait(2, 0));
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 0}});
        orders->StartPartitionAssignment(2, 20);
        returns->StartPartitionAssignment(3, 30);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 17);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(2, 24);
        returns->UpdateCommitOffsetLagMaxRequestedEnd(3, 32);
        UNIT_ASSERT(f.Gauges->Wait(4, 0));
        ExpectAssignmentGauges(f, {{"orders", 2}, {"returns", 1}}, {{"orders", 7}, {"returns", 2}});

        orders->RemovePartitionAssignment(1);
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}});
        orders->RemovePartitionAssignment(2);
        ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
        UNIT_ASSERT(f.Gauges->Wait(4, 2));
        ExpectAssignmentGauges(f, {{"returns", 1}}, {{"returns", 2}});

        orders->StartPartitionAssignment(4, 100);
        UNIT_ASSERT(f.Gauges->Wait(6, 2));
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
        orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 106);
        orders->UpdateCommitOffsetLagMaxAcknowledged(4, 103);
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 3}, {"returns", 2}});

        reader->ResetPartitionAssignments();
        ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 0}}, {{"orders", 0}, {"returns", 0}});
        ExpectAssignmentGauges(f, {}, {});
        UNIT_ASSERT(f.Gauges->Wait(6, 6));
        orders->StartPartitionAssignment(5, 103);
        UNIT_ASSERT(f.Gauges->Wait(8, 6));
        orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 999);
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 0}});

        reader->ResetPartitionAssignments();
        ExpectAssignmentGauges(f, {{"orders", 0}}, {});
        orders.reset();
        returns.reset();
        reader.reset();
        ExpectAssignmentGauges(f, {}, {});
    }

    Y_UNIT_TEST(AssignmentGaugesForNamedReadersOnTheSameTopicAreIndependent) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        const auto exporter = StartExporter();
        Y_DEFER { exporter->Stop(); };
        auto first = MakeReaderMetrics(f, exporter, "first");
        auto second = MakeReaderMetrics(f, exporter, "second");
        auto firstTopic = first->GetTopic("orders");
        auto secondTopic = second->GetTopic("orders");
        firstTopic->StartPartitionAssignment(11, 100);
        secondTopic->StartPartitionAssignment(22, 50);
        firstTopic->UpdateCommitOffsetLagMaxRequestedEnd(11, 107);
        secondTopic->UpdateCommitOffsetLagMaxRequestedEnd(22, 53);
        UNIT_ASSERT(f.Gauges->Wait(4, 0));
        ExpectAssignmentGauges(f, {{"first/orders", 1}, {"second/orders", 1}},
            {{"first/orders", 7}, {"second/orders", 3}}, true, true);

        first->ResetPartitionAssignments();
        ExpectAssignmentGauges(f, {{"first/orders", 0}, {"second/orders", 1}},
            {{"first/orders", 0}, {"second/orders", 3}}, true, true);
        UNIT_ASSERT(f.Gauges->Wait(4, 2));
        firstTopic.reset();
        first.reset();
        ExpectAssignmentGauges(f, {{"second/orders", 1}}, {{"second/orders", 3}}, true, true);

        auto replacement = MakeReaderMetrics(f, exporter, "first");
        const auto topic = replacement->GetTopic("orders");
        topic->StartPartitionAssignment(23, 50);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(23, 56);
        UNIT_ASSERT(f.Gauges->Wait(6, 2));
        ExpectAssignmentGauges(f, {{"first/orders", 1}, {"second/orders", 1}},
            {{"first/orders", 6}, {"second/orders", 3}}, true, true);
    }

    Y_UNIT_TEST(ReaderNameReuseBeforeOldGaugesAreReleasedCumulative) {
        ReaderNameReuseBeforeOldGaugesAreReleased(sdkmetrics::AggregationTemporality::kCumulative);
    }

    Y_UNIT_TEST(ReaderNameReuseBeforeOldGaugesAreReleasedDelta) {
        ReaderNameReuseBeforeOldGaugesAreReleased(sdkmetrics::AggregationTemporality::kDelta);
    }
}
