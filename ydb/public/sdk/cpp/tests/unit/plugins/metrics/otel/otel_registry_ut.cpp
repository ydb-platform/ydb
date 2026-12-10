#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_buffer.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/writer_metrics.h>

#include <opentelemetry/sdk/common/global_log_handler.h>
#include <opentelemetry/sdk/metrics/data/metric_data.h>
#include <opentelemetry/sdk/metrics/data/point_data.h>
#include <opentelemetry/sdk/metrics/export/metric_producer.h>
#include <opentelemetry/sdk/metrics/instruments.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <opentelemetry/sdk/metrics/metric_reader.h>
#include <opentelemetry/sdk/metrics/view/view_registry.h>
#include <opentelemetry/sdk/resource/resource.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <chrono>
#include <functional>
#include <future>
#include <utility>
#include <thread>

namespace nostd       = opentelemetry::nostd;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace sdklog      = opentelemetry::sdk::common::internal_log;
namespace sdkresource = opentelemetry::sdk::resource;
namespace otmetrics   = opentelemetry::metrics;

using namespace NYdb;
using namespace NYdb::NMetrics;

namespace {
class TInMemoryMetricReader : public sdkmetrics::MetricReader {
public:
    sdkmetrics::AggregationTemporality GetAggregationTemporality(
        sdkmetrics::InstrumentType /*instrument_type*/) const noexcept override
    {
        return sdkmetrics::AggregationTemporality::kCumulative;
    }

private:
    bool OnForceFlush(std::chrono::microseconds /*timeout*/) noexcept override { return true; }
    bool OnShutDown(std::chrono::microseconds /*timeout*/) noexcept override { return true; }
};

class TInstrumentLogHandler final : public sdklog::LogHandler {
public:
    TInstrumentLogHandler(sdklog::LogLevel level, std::string_view marker, std::function<void()> callback)
        : Level(level)
        , Marker(marker)
        , Callback(std::move(callback))
    {}

    void Handle(sdklog::LogLevel level, const char*, int, const char* message,
                const opentelemetry::sdk::common::AttributeMap&) noexcept override
    {
        if (level == Level && std::string_view(message).find(Marker) != std::string_view::npos) {
            Callback();
        }
    }

private:
    const sdklog::LogLevel Level;
    const std::string_view Marker;
    const std::function<void()> Callback;
};

struct TFixture {
    std::shared_ptr<sdkmetrics::MeterProvider> RawProvider;
    TInMemoryMetricReader* Reader = nullptr;
    std::shared_ptr<IMetricRegistry> Registry;
};

TFixture MakeFixture() {
    TFixture f;

    auto reader = std::make_unique<TInMemoryMetricReader>();
    f.Reader = reader.get();

    f.RawProvider = std::make_shared<sdkmetrics::MeterProvider>(
        std::unique_ptr<sdkmetrics::ViewRegistry>(new sdkmetrics::ViewRegistry()),
        sdkresource::Resource::Create({}));
    f.RawProvider->AddMetricReader(std::move(reader));

    nostd::shared_ptr<otmetrics::MeterProvider> apiProvider(
        std::shared_ptr<otmetrics::MeterProvider>(f.RawProvider));
    f.Registry = CreateOtelMetricRegistry(apiProvider);
    return f;
}

template <typename T>
std::optional<T> ReadSumPoint(TInMemoryMetricReader* reader, const std::string& name) {
    std::optional<T> result;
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
                    if (auto* value = nostd::get_if<T>(&sum->value_)) {
                        result = *value;
                    }
                }
            }
        }
        return true;
    });
    return result;
}

void AssertRegistrationDuringInstrumentCallback(sdklog::LogLevel level, std::string_view marker,
    const std::function<void()>& triggerCallback, const std::function<void()>& registerInstrument)
{
    std::promise<void> start;
    std::promise<void> completed;
    auto finished = completed.get_future();
    std::thread worker([&, ready = start.get_future()] {
        ready.wait();
        registerInstrument();
        completed.set_value();
    });

    bool callbackRan = false;
    bool registeredDuringCallback = false;
    nostd::shared_ptr<sdklog::LogHandler> handler(std::make_shared<TInstrumentLogHandler>(level, marker, [&] {
        if (!std::exchange(callbackRan, true)) {
            start.set_value();
            registeredDuringCallback = finished.wait_for(std::chrono::seconds(3)) == std::future_status::ready;
        }
    }));
    const auto previousHandler = sdklog::GlobalLogHandler::GetLogHandler();
    const auto previousLevel = sdklog::GlobalLogHandler::GetLogLevel();
    sdklog::GlobalLogHandler::SetLogHandler(handler);
    sdklog::GlobalLogHandler::SetLogLevel(level);
    triggerCallback();
    sdklog::GlobalLogHandler::SetLogHandler(previousHandler);
    sdklog::GlobalLogHandler::SetLogLevel(previousLevel);

    if (!callbackRan) {
        start.set_value();
    }
    worker.join();
    EXPECT_TRUE(callbackRan);
    EXPECT_TRUE(registeredDuringCallback);
}

void AssertRegistrationDuringInvalidInstrumentCallback(const std::shared_ptr<IMetricRegistry>& registry,
    TInMemoryMetricReader* reader, const std::function<void()>& reportInvalidInstrument)
{
    AssertRegistrationDuringInstrumentCallback(sdklog::LogLevel::Error, "!registration.gate",
        reportInvalidInstrument, [&] {
            registry->Counter("test.registration.independent")->Add(1);
        });
    EXPECT_EQ(ReadSumPoint<std::int64_t>(reader, "test.registration.independent"), 1);
}

#if OPENTELEMETRY_ABI_VERSION_NO >= 2
std::optional<std::vector<double>> ReadHistogramBoundaries(TInMemoryMetricReader* reader, const std::string& name) {
    std::optional<std::vector<double>> observed;
    reader->Collect([&](sdkmetrics::ResourceMetrics& metrics) {
        for (const auto& scope : metrics.scope_metric_data_) {
            for (const auto& data : scope.metric_data_) {
                if (data.instrument_descriptor.name_ != name) {
                    continue;
                }
                for (const auto& point : data.point_data_attr_) {
                    if (const auto* histogram = nostd::get_if<sdkmetrics::HistogramPointData>(&point.point_data)) {
                        observed = histogram->boundaries_;
                    }
                }
            }
        }
        return true;
    });
    return observed;
}

std::shared_ptr<IMetricRegistry> RecreateMeterRegistry(const TFixture& fixture) {
    fixture.RawProvider->RemoveMeter(std::string(NObservability::Meter::kSdkName), GetSdkSemver(), "");
    return CreateOtelMetricRegistry(nostd::shared_ptr<otmetrics::MeterProvider>(
        std::shared_ptr<otmetrics::MeterProvider>(fixture.RawProvider)));
}

void AssertRegistrationOnRecreatedMeter(const TFixture& fixture, const std::function<void()>& registerInstrument) {
    fixture.Registry->Counter("test.registration.CaseGate");
    AssertRegistrationDuringInstrumentCallback(sdklog::LogLevel::Warning, "test.registration.casegate", [&] {
        fixture.Registry->Counter("test.registration.casegate");
    }, registerInstrument);
}

template <typename T>
concept CSupportsConcurrentAddView = requires {
    requires T::kSupportsConcurrentAddView;
};
#endif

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

    for (const auto* name : {"test.counter", "ydb.topic.writer.sending.bytes"}) {
        auto c1 = f.Registry->Counter(name, {{"k", "v"}}, "d", "1");
        auto c2 = f.Registry->Counter(name, {{"k", "v"}}, "d", "1");
        EXPECT_EQ(c1.get(), c2.get());
    }

    auto h1 = f.Registry->Histogram("test.hist", {0.001, 0.01, 0.1}, {{"k", "v"}}, "d", "s");
    auto h2 = f.Registry->Histogram("test.hist", {0.001, 0.01, 0.1}, {{"k", "v"}}, "d", "s");
    EXPECT_EQ(h1.get(), h2.get());
}

TEST(OtelRegistryCaching, OtelCounterIsADeltaCounter) {
    auto f = MakeFixture();

    EXPECT_NE(std::dynamic_pointer_cast<IDeltaCounter>(f.Registry->Counter("test.counter", {}, "d", "1")), nullptr);
}


TEST(OtelRegistryCaching, WriterCounterHandlesExpireWhilePointsRemainCollectible) {
    auto f = MakeFixture();
    const std::string name(NObservability::MetricName::kTopicWriterSendingBytes);
    const std::map<std::string, std::int64_t> bytesByWriter{{"first", 3}, {"second", 7}};
    for (const auto& [writer, bytes] : bytesByWriter) {
        auto counter = NObservability::RegisterCounterWithoutMetricBuffer(
            *f.Registry, name, {{"writer.name", writer}, {"topic", "/Root/topic"}}, "", "By");
        ASSERT_NE(counter, nullptr);
        counter->Add(bytes);
        std::weak_ptr<ICounter> handle = counter;
        counter.reset();
        EXPECT_TRUE(handle.expired());
    }

    std::map<std::string, std::int64_t> observed;
    f.Reader->Collect([&](sdkmetrics::ResourceMetrics& metrics) {
        for (const auto& scope : metrics.scope_metric_data_) {
            for (const auto& data : scope.metric_data_) {
                if (data.instrument_descriptor.name_ != name) {
                    continue;
                }
                for (const auto& point : data.point_data_attr_) {
                    const auto label = point.attributes.find("writer.name");
                    const auto* sum = nostd::get_if<sdkmetrics::SumPointData>(&point.point_data);
                    if (label != point.attributes.end() && sum) {
                        const auto* writer = nostd::get_if<std::string>(&label->second);
                        const auto* bytes = nostd::get_if<std::int64_t>(&sum->value_);
                        if (writer && bytes) {
                            observed.emplace(*writer, *bytes);
                        }
                    }
                }
            }
        }
        return true;
    });
    EXPECT_EQ(observed, bytesByWriter);
}

TEST(OtelRegistryCounterBehaviour, PublicZeroDeltaDoesNotPublishAPoint) {
    auto f = MakeFixture();
    const std::string name = "app.requests";
    auto counter = f.Registry->Counter(name);
    ASSERT_NE(counter, nullptr);
    counter->Add(0);
    EXPECT_FALSE(ReadSumPoint<std::int64_t>(f.Reader, name).has_value());
}

TEST(OtelRegistryCounterBehaviour, WriterPublishesInitialZeroForAnAcceptedEmptyBody) {
    auto f = MakeFixture();
    const std::string name(NObservability::MetricName::kTopicWriterSendingBytes);
    auto counter = f.Registry->Counter(name, {{"writer.name", "empty"}, {"topic", "/Root/topic"}},
        "Uncompressed body bytes accepted by the Topic Writer.", "By");
    ASSERT_NE(counter, nullptr);
    counter->Add(0);
    EXPECT_FALSE(ReadSumPoint<std::int64_t>(f.Reader, name).has_value());

    auto executor = NTopic::TWriterMetrics::CreateExecutor();
    NTopic::TWriteSessionSettings settings;
    settings.Path("/Root/topic").WriterName("empty");
    auto writerMetrics = NTopic::TWriterMetrics::Create(settings, f.Registry, executor);
    ASSERT_NE(writerMetrics, nullptr);

    writerMetrics->RecordAccepted(0);
    ASSERT_TRUE(NTopic::TWriterMetrics::Flush(executor, TDuration::Seconds(5)));
    EXPECT_EQ(ReadSumPoint<std::int64_t>(f.Reader, name), 0);

    writerMetrics->RecordAccepted(7);
    ASSERT_TRUE(NTopic::TWriterMetrics::Flush(executor, TDuration::Seconds(5)));
    EXPECT_EQ(ReadSumPoint<std::int64_t>(f.Reader, name), 7);
}

TEST(OtelRegistryCaching, ConcurrentInstrumentRegistrationAcrossRegistries) {
    auto f = MakeFixture();
    nostd::shared_ptr<otmetrics::MeterProvider> provider(
        std::shared_ptr<otmetrics::MeterProvider>(f.RawProvider));
    auto otherRegistry = CreateOtelMetricRegistry(provider);
    constexpr int instrumentCount = 32;

    std::promise<void> start;
    std::thread registerHistograms([&, ready = start.get_future()] {
        ready.wait();
        for (int i = 0; i < instrumentCount; ++i) {
            f.Registry->Histogram("test.registration.histogram." + std::to_string(i), {1.0, 3.0})->Record(2.0);
        }
    });
    start.set_value();
    for (int i = 0; i < instrumentCount; ++i) {
        otherRegistry->Counter("test.registration.counter." + std::to_string(i))->Add(1);
    }
    registerHistograms.join();

    for (int i = 0; i < instrumentCount; ++i) {
        const auto value = ReadSumPoint<std::int64_t>(f.Reader, "test.registration.counter." + std::to_string(i));
        ASSERT_TRUE(value.has_value());
        EXPECT_EQ(*value, 1);
    }
}

TEST(OtelRegistryCaching, IndependentProviderRegistersDuringStockProviderCallback) {
    auto first = MakeFixture();
    auto second = MakeFixture();
    AssertRegistrationDuringInvalidInstrumentCallback(second.Registry, second.Reader, [&] {
        first.Registry->Counter("!registration.gate");
    });
}

TEST(OtelRegistryCaching, SameProviderRegistersDuringInvalidCounterCallback) {
    auto f = MakeFixture();
    nostd::shared_ptr<otmetrics::MeterProvider> provider(
        std::shared_ptr<otmetrics::MeterProvider>(f.RawProvider));
    auto otherRegistry = CreateOtelMetricRegistry(provider);
    AssertRegistrationDuringInvalidInstrumentCallback(otherRegistry, f.Reader, [&] {
        f.Registry->Counter("!registration.gate");
    });
}

TEST(OtelRegistryCaching, SameProviderRegistersDuringInvalidHistogramCallback) {
    auto f = MakeFixture();
    nostd::shared_ptr<otmetrics::MeterProvider> provider(
        std::shared_ptr<otmetrics::MeterProvider>(f.RawProvider));
    auto otherRegistry = CreateOtelMetricRegistry(provider);
    AssertRegistrationDuringInvalidInstrumentCallback(otherRegistry, f.Reader, [&] {
        f.Registry->Histogram("!registration.gate", {1.0, 3.0});
    });
}

#if OPENTELEMETRY_ABI_VERSION_NO >= 2
TEST(OtelRegistryCaching, HistogramCacheHitConfiguresViewForRecreatedMeter) {
    auto f = MakeFixture();
    const std::string name = "test.registration.cached.histogram";
    const std::vector<double> boundaries{0.5, 2.0, 7.0};
    const auto cached = f.Registry->Histogram(name, {});
    ASSERT_NE(cached, nullptr);
    EXPECT_EQ(f.Registry->Histogram(name, boundaries).get(), cached.get());

    auto replacement = RecreateMeterRegistry(f);
    replacement->Histogram(name, {})->Record(1.0);
    EXPECT_EQ(ReadHistogramBoundaries(f.Reader, name), boundaries);
}

TEST(OtelRegistryCaching, RecreatedMeterRegistersDuringValidCounterCallback) {
    auto f = MakeFixture();
    AssertRegistrationOnRecreatedMeter(f, [&] {
        auto replacement = RecreateMeterRegistry(f);
        replacement->Counter("test.registration.recreated")->Add(1);
    });
    EXPECT_EQ(ReadSumPoint<std::int64_t>(f.Reader, "test.registration.recreated"), 1);
}

TEST(OtelRegistryCaching, RecreatedMeterConfiguresHistogramDuringValidCounterCallback) {
    if constexpr (!CSupportsConcurrentAddView<sdkmetrics::ViewRegistry>) {
        GTEST_SKIP() << "The ViewRegistry snapshot is required for reentrant AddView";
    }
    auto f = MakeFixture();
    const std::vector<double> boundaries{0.5, 2.0, 7.0};
    AssertRegistrationOnRecreatedMeter(f, [&] {
        auto replacement = RecreateMeterRegistry(f);
        replacement->Histogram("test.registration.recreated.histogram", boundaries)->Record(1.0);
    });

    EXPECT_EQ(ReadHistogramBoundaries(f.Reader, "test.registration.recreated.histogram"), boundaries);
}
#endif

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

    auto value = ReadSumPoint<double>(f.Reader, "db.client.connection.count");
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
        auto current = ReadSumPoint<double>(f.Reader, "test.zigzag.gauge");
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

    auto value = ReadSumPoint<double>(f.Reader, "test.add_set");
    ASSERT_TRUE(value.has_value());
    EXPECT_DOUBLE_EQ(*value, 4.0);
}
