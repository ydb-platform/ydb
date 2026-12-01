#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <ydb/public/sdk/cpp/src/client/topic/impl/reader_metrics.h>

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
#include <future>
#include <map>
#include <thread>
#include <utility>

namespace nostd       = opentelemetry::nostd;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace sdkresource = opentelemetry::sdk::resource;
namespace otmetrics   = opentelemetry::metrics;

using namespace NYdb;
using namespace NYdb::NMetrics;

namespace NYdb::inline Dev::NMetrics::NTesting {
void SetOtelObservableGaugePreparedCallbackForTests(std::function<void()> callback);
void ClearOtelObservableGaugePreparedCallbackForTests() noexcept;
void SetOtelObservableGaugeBeforeRemoveCallbackForTests(std::function<void()> callback);
void ClearOtelObservableGaugeBeforeRemoveCallbackForTests() noexcept;
}

namespace {
class TScopedObservableGaugePreparedCallback final {
public:
    explicit TScopedObservableGaugePreparedCallback(std::function<void()> callback) {
        NYdb::Dev::NMetrics::NTesting::SetOtelObservableGaugePreparedCallbackForTests(std::move(callback));
    }

    ~TScopedObservableGaugePreparedCallback() {
        NYdb::Dev::NMetrics::NTesting::ClearOtelObservableGaugePreparedCallbackForTests();
    }
};

class TScopedObservableGaugeBeforeRemoveCallback final {
public:
    explicit TScopedObservableGaugeBeforeRemoveCallback(std::function<void()> callback) {
        NYdb::Dev::NMetrics::NTesting::SetOtelObservableGaugeBeforeRemoveCallbackForTests(std::move(callback));
    }

    ~TScopedObservableGaugeBeforeRemoveCallback() {
        NYdb::Dev::NMetrics::NTesting::ClearOtelObservableGaugeBeforeRemoveCallbackForTests();
    }
};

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

std::map<std::string, double> ReadGaugePointsByTopic(TInMemoryMetricReader* reader, const std::string& name) {
    std::map<std::string, double> result;
    reader->Collect([&](sdkmetrics::ResourceMetrics& rm) -> bool {
        for (const auto& sm : rm.scope_metric_data_) {
            for (const auto& md : sm.metric_data_) {
                if (md.instrument_descriptor.name_ != name) {
                    continue;
                }
                for (const auto& point : md.point_data_attr_) {
                    const auto label = point.attributes.find("topic");
                    const auto* topic = label == point.attributes.end()
                                            ? nullptr
                                            : nostd::get_if<std::string>(&label->second);
                    const auto* gauge = nostd::get_if<sdkmetrics::LastValuePointData>(&point.point_data);
                    const auto* value = gauge ? nostd::get_if<double>(&gauge->value_) : nullptr;
                    if (topic && value) {
                        result[*topic] = *value;
                    }
                }
            }
        }
        return true;
    });
    return result;
}

constexpr auto PartitionSessionCountName = "ydb.topic.reader.partition_session.count";
constexpr auto CommitOffsetLagMaxName = "ydb.topic.reader.commit_offset.lag.max";

void ExpectAssignmentGauges(const TFixture& fixture, const std::map<std::string, double>& counts,
                            const std::map<std::string, double>& lags) {
    EXPECT_EQ(ReadGaugePointsByTopic(fixture.Reader, PartitionSessionCountName), counts);
    EXPECT_EQ(ReadGaugePointsByTopic(fixture.Reader, CommitOffsetLagMaxName), lags);
}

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

TEST(OtelTopicReaderMetricsIntegration, AssignmentGaugesAppearOnFirstAssignmentAndRetainZero) {
    auto f = MakeFixture();
    const auto settings = NTopic::TReadSessionSettings()
                              .ConsumerName("consumer")
                              .ReaderName("reader")
                              .AppendTopics(NTopic::TTopicReadSettings("orders"))
                              .AppendTopics(NTopic::TTopicReadSettings("returns"));

    auto neverAssigned = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
    ASSERT_NE(neverAssigned, nullptr);
    ExpectAssignmentGauges(f, {}, {});
    neverAssigned->GetTopic("orders");
    neverAssigned->Flush();
    neverAssigned->MarkPartitionAssignmentsTerminal();
    neverAssigned.reset();
    ExpectAssignmentGauges(f, {}, {});

    auto reader = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
    ASSERT_NE(reader, nullptr);
    auto orders = reader->GetTopic("orders");
    auto returns = reader->GetTopic("returns");
    ASSERT_NE(orders, nullptr);
    ASSERT_NE(returns, nullptr);

    orders->StartPartitionAssignment(1, 10);
    reader->Flush();
    ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 0}});
    orders->StartPartitionAssignment(2, 20);
    reader->Flush();
    returns->StartPartitionAssignment(3, 30);
    reader->Flush();
    orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 17);
    orders->UpdateCommitOffsetLagMaxRequestedEnd(2, 24);
    returns->UpdateCommitOffsetLagMaxRequestedEnd(3, 32);
    ExpectAssignmentGauges(f, {{"orders", 2}, {"returns", 1}}, {{"orders", 7}, {"returns", 2}});

    orders->RemovePartitionAssignment(1);
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}});
    orders->RemovePartitionAssignment(2);
    for (int i = 0; i < 3; ++i) {
        ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
    }

    orders->StartPartitionAssignment(4, 100);
    reader->Flush();
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
    orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 106);
    orders->UpdateCommitOffsetLagMaxAcknowledged(4, 103);
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 3}, {"returns", 2}});

    // Reconnect removes the old generation's assignments before admitting
    // replacements, using the same operations as the control stream.
    orders->RemovePartitionAssignment(4);
    returns->RemovePartitionAssignment(3);
    ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 0}}, {{"orders", 0}, {"returns", 0}});
    orders->StartPartitionAssignment(5, 103);
    reader->Flush();
    orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 999);
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 0}}, {{"orders", 0}, {"returns", 0}});

    reader->MarkPartitionAssignmentsTerminal();
    orders.reset();
    returns.reset();
    reader.reset();
    ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 0}}, {{"orders", 0}, {"returns", 0}});
}

TEST(OtelTopicReaderMetricsIntegration, AssignmentGaugesAggregateEqualLabelsAndReleaseOnlyOneReader) {
    auto f = MakeFixture();
    const auto settings = NTopic::TReadSessionSettings()
                              .ConsumerName("consumer")
                              .ReaderName("reader")
                              .AppendTopics(NTopic::TTopicReadSettings("orders"));
    auto first = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
    const auto sameProviderRegistry = CreateOtelMetricRegistry(
        nostd::shared_ptr<otmetrics::MeterProvider>(std::shared_ptr<otmetrics::MeterProvider>(f.RawProvider)));
    auto second = NTopic::TReaderMetrics::Create(sameProviderRegistry, "endpoint:2135", "/Root", settings);
    ASSERT_NE(first, nullptr);
    ASSERT_NE(second, nullptr);
    ExpectAssignmentGauges(f, {}, {});
    auto firstTopic = first->GetTopic("orders");
    auto secondTopic = second->GetTopic("orders");
    ASSERT_NE(firstTopic, nullptr);
    ASSERT_NE(secondTopic, nullptr);
    firstTopic->StartPartitionAssignment(11, 100);
    first->Flush();
    secondTopic->StartPartitionAssignment(22, 50);
    second->Flush();
    firstTopic->UpdateCommitOffsetLagMaxRequestedEnd(11, 107);
    secondTopic->UpdateCommitOffsetLagMaxRequestedEnd(22, 53);
    ExpectAssignmentGauges(f, {{"orders", 2}}, {{"orders", 7}});

    first->MarkPartitionAssignmentsTerminal();
    firstTopic.reset();
    first.reset();
    for (int i = 0; i < 3; ++i) {
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 3}});
    }
    second->MarkPartitionAssignmentsTerminal();
    secondTopic.reset();
    second.reset();
    for (int i = 0; i < 3; ++i) {
        ExpectAssignmentGauges(f, {{"orders", 0}}, {{"orders", 0}});
    }

    auto replacement = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
    ASSERT_NE(replacement, nullptr);
    ExpectAssignmentGauges(f, {{"orders", 0}}, {{"orders", 0}});
    const auto topic = replacement->GetTopic("orders");
    ASSERT_NE(topic, nullptr);
    topic->StartPartitionAssignment(23, 50);
    replacement->Flush();
    topic->UpdateCommitOffsetLagMaxRequestedEnd(23, 56);
    ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 6}});
}

TEST(OtelTopicReaderMetricsIntegration, AssignmentGaugeReregistrationSurvivesConcurrentRetirement) {
    auto f = MakeFixture();
    const auto settings = NTopic::TReadSessionSettings()
                              .ConsumerName("consumer")
                              .ReaderName("reader")
                              .AppendTopics(NTopic::TTopicReadSettings("orders"));
    auto old = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
    ASSERT_NE(old, nullptr);
    auto oldTopic = old->GetTopic("orders");
    ASSERT_NE(oldTopic, nullptr);
    oldTopic->StartPartitionAssignment(1, 10);
    old->Flush();
    oldTopic->UpdateCommitOffsetLagMaxRequestedEnd(1, 17);
    ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 7}});
    oldTopic.reset();

    auto replacement = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
    ASSERT_NE(replacement, nullptr);
    const auto newTopic = replacement->GetTopic("orders");
    ASSERT_NE(newTopic, nullptr);
    std::promise<void> retirementEntered;
    std::promise<void> releaseRetirement;
    auto entered = retirementEntered.get_future();
    auto release = releaseRetirement.get_future();
    std::thread retire([owner = std::move(old), &retirementEntered, &release]() mutable {
        bool first = true;
        TScopedObservableGaugeBeforeRemoveCallback hook([&] {
            if (std::exchange(first, false)) {
                retirementEntered.set_value();
                release.wait();
            }
        });
        owner.reset();
    });
    EXPECT_EQ(entered.wait_for(std::chrono::seconds(5)), std::future_status::ready);

    std::promise<void> registrationEntered;
    auto registering = registrationEntered.get_future();
    std::thread assign([&] {
        bool first = true;
        TScopedObservableGaugePreparedCallback hook([&] {
            if (std::exchange(first, false)) {
                registrationEntered.set_value();
            }
        });
        newTopic->StartPartitionAssignment(2, 20);
        replacement->Flush();
        newTopic->UpdateCommitOffsetLagMaxRequestedEnd(2, 23);
    });
    EXPECT_EQ(registering.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    releaseRetirement.set_value();
    retire.join();
    assign.join();
    for (int i = 0; i < 3; ++i) {
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 3}});
    }
}
