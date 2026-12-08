#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metric_buffer.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/write_session.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_buffer.h>
#include <ydb/public/sdk/cpp/src/client/topic/impl/writer_metrics.h>

#include <opentelemetry/metrics/noop.h>

#include <opentelemetry/sdk/common/global_log_handler.h>
#include <opentelemetry/sdk/metrics/aggregation/aggregation_config.h>
#include <opentelemetry/sdk/metrics/data/metric_data.h>
#include <opentelemetry/sdk/metrics/data/point_data.h>
#include <opentelemetry/sdk/metrics/export/metric_producer.h>
#include <opentelemetry/sdk/metrics/instruments.h>
#include <opentelemetry/sdk/metrics/meter.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <opentelemetry/sdk/metrics/metric_reader.h>
#include <opentelemetry/sdk/metrics/state/temporal_metric_storage.h>
#include <opentelemetry/sdk/metrics/view/view_registry.h>
#include <opentelemetry/sdk/resource/resource.h>

#include <library/cpp/testing/gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <functional>
#include <future>
#include <initializer_list>
#include <thread>
#include <utility>

namespace nostd       = opentelemetry::nostd;
namespace sdklog      = opentelemetry::sdk::common::internal_log;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace sdkresource = opentelemetry::sdk::resource;
namespace otmetrics   = opentelemetry::metrics;

using namespace NYdb;
using namespace NYdb::NMetrics;

namespace {
template <typename TMeter>
concept CHasLocalHistogramBoundaries = requires(TMeter& meter, const std::vector<double>& buckets) {
    meter.CreateDoubleHistogramWithBoundaries("name", "description", "s", buckets);
};

template <typename TStorage>
concept CHasRoundLocalObservations = requires(const TStorage& storage) { storage.IsObservableLastValue(); };

constexpr bool HasLocalHistogramBoundaries = CHasLocalHistogramBoundaries<sdkmetrics::Meter>;
constexpr bool HasRoundLocalObservations = CHasRoundLocalObservations<sdkmetrics::TemporalMetricStorage>;

template <typename TMeter>
concept CHasAddressableHistogramFactory = requires { &TMeter::CreateDoubleHistogram; };

static_assert(!HasLocalHistogramBoundaries || CHasAddressableHistogramFactory<sdkmetrics::Meter>);

std::vector<double> ExpectedWriterDurationBuckets() {
    if constexpr (HasLocalHistogramBoundaries) {
        return NYdb::NObservability::GetTopicWriterDurationBuckets();
    }
    return sdkmetrics::HistogramAggregationConfig::DefaultBoundaries();
}

std::vector<uint64_t> CountHistogramBuckets(const std::vector<double>& boundaries, std::initializer_list<double> values) {
    std::vector<uint64_t> counts(boundaries.size() + 1);
    for (double value : values) {
        const auto boundary = std::lower_bound(boundaries.begin(), boundaries.end(), value);
        ++counts[boundary - boundaries.begin()];
    }
    return counts;
}

void ExpectRetiredGauge(const std::map<std::string, double>& points, const std::string& label, double lastValue) {
    const auto it = points.find(label);
    if constexpr (HasRoundLocalObservations) {
        EXPECT_EQ(it, points.end());
    } else if (it != points.end()) {
        // A stock reader can retain its last reported observation after callback removal.
        EXPECT_DOUBLE_EQ(it->second, lastValue);
    }
}

class TInMemoryMetricReader : public sdkmetrics::MetricReader {
public:
    explicit TInMemoryMetricReader(sdkmetrics::AggregationTemporality temporality = sdkmetrics::AggregationTemporality::kCumulative)
        : Temporality_(temporality)
    {}

    sdkmetrics::AggregationTemporality GetAggregationTemporality(
        sdkmetrics::InstrumentType /*instrument_type*/) const noexcept override
    {
        return Temporality_;
    }

private:
    const sdkmetrics::AggregationTemporality Temporality_;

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
    return f;
}

struct TGaugeCollectionInterval {
    std::chrono::nanoseconds Start;
    std::chrono::nanoseconds End;
};

std::map<std::string, double> ReadWriterGaugePoints(TInMemoryMetricReader* reader, const std::string& name,
                                                  TGaugeCollectionInterval* interval = nullptr) {
    std::map<std::string, double> values;
    reader->Collect([&](sdkmetrics::ResourceMetrics& metrics) {
        for (const auto& scope : metrics.scope_metric_data_) {
            for (const auto& data : scope.metric_data_) {
                if (data.instrument_descriptor.name_ != name) {
                    continue;
                }
                EXPECT_EQ(data.instrument_descriptor.type_, sdkmetrics::InstrumentType::kObservableGauge);
                if (interval) {
                    *interval = {data.start_ts.time_since_epoch(), data.end_ts.time_since_epoch()};
                }
                for (const auto& point : data.point_data_attr_) {
                    const auto* gauge = nostd::get_if<sdkmetrics::LastValuePointData>(&point.point_data);
                    if (gauge && gauge->is_lastvalue_valid_) {
                        auto writer = nostd::get<std::string>(point.attributes.at("writer.name"));
                        values.emplace(std::move(writer), nostd::get<double>(gauge->value_));
                    }
                }
            }
        }
        return true;
    });
    return values;
}

std::map<std::string, sdkmetrics::HistogramPointData> ReadHistograms(TInMemoryMetricReader* reader) {
    std::map<std::string, sdkmetrics::HistogramPointData> histograms;
    reader->Collect([&](sdkmetrics::ResourceMetrics& metrics) {
        for (const auto& scope : metrics.scope_metric_data_) {
            for (const auto& data : scope.metric_data_) {
                for (const auto& point : data.point_data_attr_) {
                    if (const auto* histogram = nostd::get_if<sdkmetrics::HistogramPointData>(&point.point_data)) {
                        EXPECT_EQ(data.instrument_descriptor.unit_, "s");
                        EXPECT_TRUE(histograms.emplace(data.instrument_descriptor.name_, *histogram).second);
                    }
                }
            }
        }
        return true;
    });
    return histograms;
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

    writerMetrics->RecordAccepted(0, {});
    ASSERT_TRUE(NTopic::TWriterMetrics::Flush(executor, TDuration::Seconds(5)));
    EXPECT_EQ(ReadSumPoint<std::int64_t>(f.Reader, name), 0);

    writerMetrics->RecordAccepted(7, {});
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
    const auto cached = f.Registry->Histogram(name, {}, {}, "test duration", "s");
    ASSERT_NE(cached, nullptr);
    EXPECT_EQ(f.Registry->Histogram(name, boundaries, {}, "test duration", "s").get(), cached.get());

    auto replacement = RecreateMeterRegistry(f);
    replacement->Histogram(name, {}, {}, "test duration", "s")->Record(1.0);
    EXPECT_EQ(ReadHistograms(f.Reader).at(name).boundaries_, boundaries);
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
    const std::string name = "test.registration.recreated.histogram";
    const std::vector<double> boundaries{0.5, 2.0, 7.0};
    AssertRegistrationOnRecreatedMeter(f, [&] {
        auto replacement = RecreateMeterRegistry(f);
        replacement->Histogram(name, boundaries, {}, "test duration", "s")->Record(1.0);
    });
    EXPECT_EQ(ReadHistograms(f.Reader).at(name).boundaries_, boundaries);
}

TEST(OtelRegistryCaching, RecreatedMeterRegistersWriterHistogramDuringValidCounterCallback) {
    auto f = MakeFixture();
    const std::string name = "test.registration.recreated.histogram";
    const std::vector<double> boundaries{0.5, 2.0, 7.0};
    const auto configureView = [&] {
        auto config = std::make_shared<sdkmetrics::HistogramAggregationConfig>();
        config->boundaries_ = boundaries;
        f.RawProvider->AddView(
            std::make_unique<sdkmetrics::InstrumentSelector>(sdkmetrics::InstrumentType::kHistogram, name, "s"),
            std::make_unique<sdkmetrics::MeterSelector>(std::string(NObservability::Meter::kSdkName), GetSdkSemver(), ""),
            std::make_unique<sdkmetrics::View>("", "", sdkmetrics::AggregationType::kHistogram, config));
    };
    if constexpr (!CSupportsConcurrentAddView<sdkmetrics::ViewRegistry>) {
        configureView();
    }
    AssertRegistrationOnRecreatedMeter(f, [&] {
        auto replacement = RecreateMeterRegistry(f);
        if constexpr (CSupportsConcurrentAddView<sdkmetrics::ViewRegistry>) {
            configureView();
        }
        NObservability::RegisterHistogramWithoutMetricBuffer(*replacement, name, {1.0, 5.0}, {},
            "test duration", "s")->Record(1.0);
    });

    const auto observed = ReadHistograms(f.Reader);
    ASSERT_TRUE(observed.contains(name));
    EXPECT_EQ(observed.at(name).boundaries_, boundaries);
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

TEST(OtelRegistryHistogram, WriterDurationUsesSecondsBuckets) {
    using namespace NYdb::NObservability;
    auto f = MakeFixture();
    const std::string metric(MetricName::kTopicWriterBufferWaitDuration);
    auto histogram = RegisterHistogramWithoutMetricBuffer(*f.Registry, metric, GetTopicWriterDurationBuckets(),
        {{"topic", "sample"}, {"writer.name", "writer"}}, "Writer buffer wait", "s");
    // Collect twice to exercise the stored aggregation configuration.
    histogram->RecordMany({0.001, 0.1});
    EXPECT_EQ(ReadHistograms(f.Reader).at(metric).count_, 2u);
    histogram->Record(4.0);

    const auto recorded = ReadHistograms(f.Reader);
    ASSERT_EQ(recorded.size(), 1u);
    const auto& point = recorded.at(metric);
    const auto boundaries = ExpectedWriterDurationBuckets();
    if constexpr (HasLocalHistogramBoundaries) {
        ASSERT_EQ(boundaries.size(), 18u);
    }
    ASSERT_EQ(point.boundaries_, boundaries);
    EXPECT_EQ(point.count_, 3u);
    EXPECT_DOUBLE_EQ(nostd::get<double>(point.sum_), 4.101);
    EXPECT_EQ(point.counts_, CountHistogramBuckets(boundaries, {0.001, 0.1, 4.0}));
}

TEST(OtelRegistryHistogram, ApplicationViewOverridesWriterDurationBuckets) {
    using namespace NYdb::NObservability;
    const std::string metric(MetricName::kTopicWriterBufferWaitDuration);
    const std::string renamed = "app.writer.duration";
    for (const bool drop : {false, true}) {
        auto f = MakeFixture();
        auto config = std::make_shared<sdkmetrics::HistogramAggregationConfig>();
        config->boundaries_ = {0.05, 2.0};
        f.RawProvider->AddView(
            std::make_unique<sdkmetrics::InstrumentSelector>(sdkmetrics::InstrumentType::kHistogram, metric, "s"),
            std::make_unique<sdkmetrics::MeterSelector>(std::string(Meter::kSdkName), GetSdkSemver(), ""),
            drop ? std::make_unique<sdkmetrics::View>("", "", sdkmetrics::AggregationType::kDrop)
                 : std::make_unique<sdkmetrics::View>(renamed, "", sdkmetrics::AggregationType::kHistogram, config));
        auto histogram = RegisterHistogramWithoutMetricBuffer(*f.Registry, metric, GetTopicWriterDurationBuckets(), {}, "Writer buffer wait", "s");
        auto* batch = dynamic_cast<IWriterHistogram*>(histogram.get());
        ASSERT_TRUE(batch);
        constexpr double samples[] = {0.03125, 0.125, 3.25};
        batch->RecordBatch(samples);
        const auto recorded = ReadHistograms(f.Reader);
        if (drop) {
            EXPECT_TRUE(recorded.empty());
        } else {
            ASSERT_EQ(recorded.size(), 1u);
            ASSERT_TRUE(recorded.contains(renamed));
            const auto& point = recorded.at(renamed);
            EXPECT_EQ(point.boundaries_, config->boundaries_);
            EXPECT_EQ(point.counts_, (std::vector<uint64_t>{1, 1, 1}));
            EXPECT_EQ(point.count_, 3u);
            EXPECT_DOUBLE_EQ(nostd::get<double>(point.sum_), 3.40625);
        }
    }
}

TEST(OtelRegistryHistogram, OrdinaryHistogramsHonorConfiguredViewsWithoutExplicitBuckets) {
    using NYdb::NObservability::Meter::kSdkName;
    auto f = MakeFixture();
    const std::string customized = "test.histogram.customized";
    const std::string dropped = "test.histogram.dropped";
    const std::string ordinary = "test.histogram.ordinary";
    auto config = std::make_shared<sdkmetrics::HistogramAggregationConfig>();
    config->boundaries_ = {0.05, 2.0};
    f.RawProvider->AddView(
        std::make_unique<sdkmetrics::InstrumentSelector>(sdkmetrics::InstrumentType::kHistogram, customized, "s"),
        std::make_unique<sdkmetrics::MeterSelector>(std::string(kSdkName), GetSdkSemver(), ""),
        std::make_unique<sdkmetrics::View>(customized, "", sdkmetrics::AggregationType::kHistogram, config));
    f.RawProvider->AddView(
        std::make_unique<sdkmetrics::InstrumentSelector>(sdkmetrics::InstrumentType::kHistogram, dropped, "s"),
        std::make_unique<sdkmetrics::MeterSelector>(std::string(kSdkName), GetSdkSemver(), ""),
        std::make_unique<sdkmetrics::View>("", "", sdkmetrics::AggregationType::kDrop));
    const std::vector<double> ordinaryBuckets{0.01, 1.0};
    for (const auto& metric : {customized, dropped, ordinary}) {
        const auto buckets = metric == ordinary ? ordinaryBuckets : std::vector<double>{};
        f.Registry->Histogram(metric, buckets, {}, "test duration", "s")->RecordMany({0.001, 0.1, 4.0});
    }
    const auto recorded = ReadHistograms(f.Reader);
    ASSERT_EQ(recorded.size(), 2u);
    EXPECT_EQ(recorded.at(customized).boundaries_, config->boundaries_);
    EXPECT_EQ(recorded.at(ordinary).boundaries_, ordinaryBuckets);
    EXPECT_EQ(recorded.at(ordinary).counts_, (std::vector<uint64_t>{1, 1, 1}));
}

TEST(OtelRegistryHistogram, PublicHistogramInWriterNamespaceKeepsExplicitBuckets) {
    auto f = MakeFixture();
    const std::string name = "ydb.topic.writer.enqueue.duration";
    const std::vector<double> buckets{0.01, 0.1, 1.0};
    f.Registry->Histogram(name, buckets, {}, "application enqueue duration", "s")->Record(0.1);
    EXPECT_EQ(ReadHistograms(f.Reader).at(name).boundaries_, buckets);
}

TEST(OtelRegistryHistogram, PublicAndWriterHistogramsWithTheSameNameKeepDistinctBoundaries) {
    using namespace NYdb::NObservability;
    auto f = MakeFixture();
    const std::string name(MetricName::kTopicWriterBufferWaitDuration);
    const TLabels labels{{"topic", "sample"}, {"writer.name", "writer"}};
    const std::vector<double> publicBuckets{0.01, 1.0};
    auto writer = RegisterHistogramWithoutMetricBuffer(*f.Registry, name, GetTopicWriterDurationBuckets(),
        labels, "Writer buffer wait", "s");
    auto ordinary = f.Registry->Histogram(name, publicBuckets, labels, "application buffer wait", "s");
    ASSERT_TRUE(writer && ordinary);
    EXPECT_NE(writer.get(), ordinary.get());
    EXPECT_EQ(f.Registry->Histogram(name, publicBuckets, labels, "application buffer wait", "s"), ordinary);
    writer->Record(0.001);
    ordinary->Record(0.1);

    std::map<std::string, sdkmetrics::HistogramPointData> histograms;
    f.Reader->Collect([&](sdkmetrics::ResourceMetrics& metrics) {
        for (const auto& scope : metrics.scope_metric_data_) {
            for (const auto& metric : scope.metric_data_) {
                if (metric.instrument_descriptor.name_ == name) {
                    EXPECT_EQ(metric.point_data_attr_.size(), 1u);
                    for (const auto& point : metric.point_data_attr_) {
                        if (const auto* histogram = nostd::get_if<sdkmetrics::HistogramPointData>(&point.point_data)) {
                            histograms.emplace(metric.instrument_descriptor.description_, *histogram);
                        }
                    }
                }
            }
        }
        return true;
    });
    ASSERT_EQ(histograms.size(), 2u);
    EXPECT_EQ(histograms.at("Writer buffer wait").boundaries_, ExpectedWriterDurationBuckets());
    EXPECT_EQ(histograms.at("application buffer wait").boundaries_, publicBuckets);
    EXPECT_EQ(histograms.at("Writer buffer wait").count_, 1u);
    EXPECT_EQ(histograms.at("application buffer wait").count_, 1u);
}

TEST(OtelRegistryHistogram, WriterHistogramWrapperIsReleasedWithoutRemovingCollectedSeries) {
    using namespace NYdb::NObservability;
    auto f = MakeFixture();
    const std::string name(MetricName::kTopicWriterBufferWaitDuration);
    const TLabels first{{"topic", "sample"}, {"writer.name", "first"}};
    const TLabels second{{"topic", "other"}, {"writer.name", "second"}};
    const auto registerHistogram = [&](const TLabels& labels) {
        return RegisterHistogramWithoutMetricBuffer(*f.Registry, name, GetTopicWriterDurationBuckets(),
            labels, "Writer buffer wait", "s");
    };
    auto writer = registerHistogram(first);
    ASSERT_TRUE(writer);
    std::weak_ptr<IHistogram> firstWrapper = writer;
    writer->Record(0.001);
    writer.reset();
    EXPECT_TRUE(firstWrapper.expired());
    EXPECT_EQ(ReadHistograms(f.Reader).at(name).count_, 1u);

    auto reopened = registerHistogram(first);
    auto other = registerHistogram(second);
    ASSERT_TRUE(reopened && other);
    reopened->Record(0.1);
    other->Record(4.0);

    std::map<TLabels, uint64_t> counts;
    f.Reader->Collect([&](sdkmetrics::ResourceMetrics& metrics) {
        for (const auto& scope : metrics.scope_metric_data_) {
            for (const auto& metric : scope.metric_data_) {
                if (metric.instrument_descriptor.name_ != name) {
                    continue;
                }
                for (const auto& point : metric.point_data_attr_) {
                    const auto* histogram = nostd::get_if<sdkmetrics::HistogramPointData>(&point.point_data);
                    if (histogram) {
                        const TLabels labels{{"topic", nostd::get<std::string>(point.attributes.at("topic"))},
                            {"writer.name", nostd::get<std::string>(point.attributes.at("writer.name"))}};
                        EXPECT_TRUE(counts.emplace(labels, histogram->count_).second);
                    }
                }
            }
        }
        return true;
    });
    EXPECT_EQ(counts, (std::map<TLabels, uint64_t>{{first, 2}, {second, 1}}));
}

TEST(OtelRegistryHistogram, OrdinaryHistogramsCanRegisterWithGaugesOnTheSameProvider) {
    auto f = MakeFixture();
    auto otherRegistry = CreateOtelMetricRegistry(nostd::shared_ptr<otmetrics::MeterProvider>(
        std::shared_ptr<otmetrics::MeterProvider>(f.RawProvider)));
    constexpr size_t instruments = 32;
    std::promise<void> start;
    auto ready = start.get_future();
    auto creatingGauges = std::async(std::launch::async, [&] {
        ready.wait();
        for (size_t i = 0; i < instruments; ++i) {
            auto gauge = RegisterObservableGauge(*otherRegistry, "test.concurrent.gauge." + std::to_string(i),
                [] { return 1.0; }, {}, "test gauge", "1");
            EXPECT_NE(gauge, nullptr);
        }
    });
    const std::vector<double> buckets{0.01, 1.0};
    start.set_value();
    for (size_t i = 0; i < instruments; ++i) {
        f.Registry->Histogram("test.concurrent.histogram." + std::to_string(i), buckets, {}, "test duration", "s")->Record(0.1);
    }
    creatingGauges.get();
    const auto recorded = ReadHistograms(f.Reader);
    ASSERT_EQ(recorded.size(), instruments);
    for (const auto& [_, histogram] : recorded) {
        EXPECT_EQ(histogram.boundaries_, buckets);
        EXPECT_EQ(histogram.counts_, (std::vector<uint64_t>{0, 1, 0}));
    }
}

TEST(OtelObservableGauge, AdvertisedOnlyWhenUnderlyingMeterSupportsObservations) {
    auto legacy = CreateOtelMetricRegistry(nostd::shared_ptr<otmetrics::MeterProvider>(new otmetrics::NoopMeterProvider));
    EXPECT_EQ(dynamic_cast<IObservableGaugeRegistry*>(legacy.get()), nullptr);
    auto buffered = NYdb::NObservability::CreateBufferedMetricRegistry(legacy);
    EXPECT_EQ(dynamic_cast<IObservableGaugeRegistry*>(buffered.get()), nullptr);

    auto f = MakeFixture();
    auto bufferedSdk = NYdb::NObservability::CreateBufferedMetricRegistry(f.Registry);
    EXPECT_NE(dynamic_cast<IObservableGaugeRegistry*>(bufferedSdk.get()), nullptr);
}

TEST(OtelObservableGauge, BufferedRegistryStopsObservationsAndAllowsWriterNameReuse) {
    auto f = MakeFixture();
    auto registry = NYdb::NObservability::CreateBufferedMetricRegistry(f.Registry);
    const std::string metric = "ydb.topic.writer.buffer.used.bytes";
    int oldObservations = 0;
    int otherObservations = 0;
    auto old = RegisterObservableGauge(*registry, metric, [&] { return 7.0 + ++oldObservations; },
        {{"topic", "sample"}, {"writer.name", "old"}}, "Writer buffer budget in use", "By");
    auto other = RegisterObservableGauge(*registry, metric, [&] { return 4.0 + ++otherObservations; },
        {{"topic", "sample"}, {"writer.name", "other"}}, "Writer buffer budget in use", "By");
    ASSERT_TRUE(old && other);
    EXPECT_EQ(oldObservations, 0);
    auto points = ReadWriterGaugePoints(f.Reader, metric);
    ASSERT_EQ(points.size(), 2u);
    EXPECT_DOUBLE_EQ(points.at("old"), 8);
    EXPECT_DOUBLE_EQ(points.at("other"), 5);
    old.reset();

    points = ReadWriterGaugePoints(f.Reader, metric);
    EXPECT_EQ(oldObservations, 1);
    EXPECT_EQ(otherObservations, 2);
    EXPECT_DOUBLE_EQ(points.at("other"), 6);
    ExpectRetiredGauge(points, "old", 8);

    auto replacement = RegisterObservableGauge(*registry, metric, [] { return 19.0; },
        {{"topic", "sample"}, {"writer.name", "old"}}, "Writer buffer budget in use", "By");
    ASSERT_TRUE(replacement);
    points = ReadWriterGaugePoints(f.Reader, metric);
    EXPECT_DOUBLE_EQ(points.at("old"), 19);
    EXPECT_EQ(oldObservations, 1);
}

TEST(OtelObservableGauge, RemovalSynchronizesWithInFlightCollection) {
    auto f = MakeFixture();
    const std::string metric = "ydb.topic.writer.buffer.limit.bytes";
    std::promise<void> invoked;
    std::promise<void> finishObservation;
    auto notification = invoked.get_future();
    auto release = finishObservation.get_future();
    std::atomic<int> observations = 0;
    auto gauge = RegisterObservableGauge(*f.Registry, metric, [&] {
        if (++observations == 1) {
            invoked.set_value();
            release.wait();
        }
        return 12.0;
    }, {{"writer.name", "writer"}}, "Writer buffer budget limit", "By");
    ASSERT_TRUE(gauge);

    auto collecting = std::async(std::launch::async, [&] { return ReadWriterGaugePoints(f.Reader, metric); });
    const bool entered = notification.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
    if (!entered) {
        finishObservation.set_value();
        FAIL() << "Observable callback did not run";
    }
    auto retiring = std::async(std::launch::async, [gauge = std::move(gauge)]() mutable { gauge.reset(); });
    EXPECT_EQ(retiring.wait_for(std::chrono::milliseconds(20)), std::future_status::timeout);
    finishObservation.set_value();
    EXPECT_DOUBLE_EQ(collecting.get().at("writer"), 12);
    retiring.get();
    ExpectRetiredGauge(ReadWriterGaugePoints(f.Reader, metric), "writer", 12);
    EXPECT_EQ(observations.load(), 1);
}

TEST(OtelObservableGauge, CumulativeAndDeltaReadersEachCollectOnlyTheirOwnRound) {
    auto f = MakeFixture();
    auto deltaReader = std::make_unique<TInMemoryMetricReader>(sdkmetrics::AggregationTemporality::kDelta);
    auto* delta = deltaReader.get();
    f.RawProvider->AddMetricReader(std::move(deltaReader));
    const std::string metric = "ydb.topic.writer.buffer.limit.bytes";
    const TLabels firstLabels{{"topic", "sample"}, {"writer.name", "first"}};
    const TLabels secondLabels{{"topic", "sample"}, {"writer.name", "second"}};
    auto first = RegisterObservableGauge(*f.Registry, metric, [] { return 4.0; }, firstLabels, "Writer buffer limit", "By");
    auto second = RegisterObservableGauge(*f.Registry, metric, [] { return 9.0; }, secondLabels, "Writer buffer limit", "By");
    ASSERT_TRUE(first && second);
    const std::map<std::string, double> both{{"first", 4}, {"second", 9}};
    EXPECT_EQ(ReadWriterGaugePoints(f.Reader, metric), both);
    EXPECT_EQ(ReadWriterGaugePoints(f.Reader, metric), both);
    EXPECT_EQ(ReadWriterGaugePoints(delta, metric), both);

    first.reset();
    for (auto* reader : {delta, delta, f.Reader}) {
        const auto points = ReadWriterGaugePoints(reader, metric);
        ASSERT_TRUE(points.contains("second"));
        EXPECT_DOUBLE_EQ(points.at("second"), 9);
        ExpectRetiredGauge(points, "first", 4);
    }

    auto replacement = RegisterObservableGauge(*f.Registry, metric, [] { return 12.0; }, firstLabels, "Writer buffer limit", "By");
    ASSERT_TRUE(replacement);
    const std::map<std::string, double> reopened{{"first", 12}, {"second", 9}};
    EXPECT_EQ(ReadWriterGaugePoints(f.Reader, metric), reopened);
    EXPECT_EQ(ReadWriterGaugePoints(delta, metric), reopened);

    replacement.reset();
    second.reset();
    for (auto* reader : {f.Reader, delta}) {
        const auto points = ReadWriterGaugePoints(reader, metric);
        ExpectRetiredGauge(points, "first", 12);
        ExpectRetiredGauge(points, "second", 9);
    }
}

TEST(OtelObservableGauge, DeltaIntervalsBelongToEachReaderEvenAcrossEmptyRounds) {
    using TClock = std::chrono::system_clock;
    constexpr auto delta = sdkmetrics::AggregationTemporality::kDelta;
    for (bool multiReader : {false, true}) {
        SCOPED_TRACE(multiReader);
        auto f = MakeFixture(delta);
        TInMemoryMetricReader* other = nullptr;
        if (multiReader) {
            auto another = std::make_unique<TInMemoryMetricReader>(delta);
            other = another.get();
            f.RawProvider->AddMetricReader(std::move(another));
        }
        const std::string metric = "ydb.topic.writer.buffer.used.bytes";
        const auto beforeCreation = TClock::now().time_since_epoch();
        bool observing = true;
        auto gauge = RegisterObservableGauge(*f.Registry, metric, [&]() -> std::optional<double> {
            return observing ? std::optional(8.0) : std::nullopt;
        }, {{"writer.name", "writer"}}, "Writer buffer budget in use", "By");
        ASSERT_TRUE(gauge);
        const auto afterCreation = TClock::now().time_since_epoch();
        TGaugeCollectionInterval first;
        ASSERT_EQ(ReadWriterGaugePoints(f.Reader, metric, &first).size(), 1u);
        EXPECT_GE(first.Start, beforeCreation);
        EXPECT_LE(first.Start, afterCreation);
        TGaugeCollectionInterval next;
        ASSERT_EQ(ReadWriterGaugePoints(f.Reader, metric, &next).size(), 1u);
        EXPECT_EQ(next.Start, first.End);

        TGaugeCollectionInterval otherFirst;
        if (other) {
            ASSERT_EQ(ReadWriterGaugePoints(other, metric, &otherFirst).size(), 1u);
            EXPECT_EQ(otherFirst.Start, first.Start);
        }
        observing = false;
        const auto beforeEmpty = TClock::now().time_since_epoch();
        const auto paused = ReadWriterGaugePoints(f.Reader, metric);
        if (HasRoundLocalObservations || !multiReader) {
            EXPECT_TRUE(paused.empty());
        } else {
            ExpectRetiredGauge(paused, "writer", 8);
        }
        const auto afterEmpty = TClock::now().time_since_epoch();
        observing = true;
        if (other) {
            TGaugeCollectionInterval otherNext;
            ASSERT_EQ(ReadWriterGaugePoints(other, metric, &otherNext).size(), 1u);
            EXPECT_EQ(otherNext.Start, otherFirst.End);
        }
        TGaugeCollectionInterval reopened;
        ASSERT_EQ(ReadWriterGaugePoints(f.Reader, metric, &reopened).size(), 1u);
        EXPECT_GE(reopened.Start, HasRoundLocalObservations || !multiReader ? beforeEmpty : next.End);
        EXPECT_LE(reopened.Start, afterEmpty);
    }
}
