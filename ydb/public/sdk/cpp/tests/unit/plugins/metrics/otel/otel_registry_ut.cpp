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

#include <library/cpp/testing/unittest/registar.h>

#include <chrono>
#include <map>
#include <optional>
#include <stdexcept>
#include <utility>

namespace nostd       = opentelemetry::nostd;
namespace sdkmetrics  = opentelemetry::sdk::metrics;
namespace sdkresource = opentelemetry::sdk::resource;
namespace otmetrics   = opentelemetry::metrics;

using namespace NYdb;
using namespace NYdb::NMetrics;

namespace {

class TInMemoryMetricReader : public sdkmetrics::MetricReader {
public:
    sdkmetrics::AggregationTemporality GetAggregationTemporality(
        sdkmetrics::InstrumentType instrumentType) const noexcept override
    {
        return instrumentType == sdkmetrics::InstrumentType::kObservableGauge
            ? sdkmetrics::AggregationTemporality::kDelta
            : sdkmetrics::AggregationTemporality::kCumulative;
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

std::map<std::string, double> ReadGaugePointsByTopic(TInMemoryMetricReader* reader, const std::string& name,
                                                   bool withConsumer, bool includeReaderName) {
    std::map<std::string, double> result;
    bool valid = true;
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
                    const bool hasConsumer = point.attributes.find("consumer") != point.attributes.end();
                    if (!topic || !value || hasConsumer != withConsumer) {
                        valid = false;
                        continue;
                    }
                    std::string key = *topic;
                    if (includeReaderName) {
                        const auto label = point.attributes.find("reader.name");
                        const auto* name = label == point.attributes.end()
                            ? nullptr : nostd::get_if<std::string>(&label->second);
                        if (!name) {
                            valid = false;
                            continue;
                        }
                        key = *name + "/" + key;
                    }
                    if (!result.emplace(std::move(key), *value).second) {
                        valid = false;
                    }
                }
            }
        }
        return true;
    });
    UNIT_ASSERT_C(valid, name);
    return result;
}

constexpr auto PartitionSessionCountName = "ydb.topic.reader.partition_session.count";
constexpr auto CommitOffsetLagMaxName = "ydb.topic.reader.commit_offset.lag.max";

void ExpectAssignmentGauges(const TFixture& fixture, const std::map<std::string, double>& counts,
                            const std::map<std::string, double>& lags, bool withConsumer = true,
                            bool includeReaderName = false) {
    UNIT_ASSERT(ReadGaugePointsByTopic(fixture.Reader, PartitionSessionCountName, withConsumer, includeReaderName) == counts);
    UNIT_ASSERT(ReadGaugePointsByTopic(fixture.Reader, CommitOffsetLagMaxName, withConsumer, includeReaderName) == lags);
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
        auto f = MakeFixture();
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
        ExpectAssignmentGauges(f, {}, {}, false);
    }
}

Y_UNIT_TEST_SUITE(OtelTopicReaderMetricsIntegration) {
    Y_UNIT_TEST(AssignmentGaugesOmitInactiveTopics) {
        auto f = MakeFixture();
        const auto settings = NTopic::TReadSessionSettings()
                                  .ConsumerName("consumer")
                                  .ReaderName("reader")
                                  .AppendTopics(NTopic::TTopicReadSettings("orders"))
                                  .AppendTopics(NTopic::TTopicReadSettings("returns"));

        auto neverAssigned = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
        UNIT_ASSERT(neverAssigned != nullptr);
        ExpectAssignmentGauges(f, {}, {});
        neverAssigned->GetTopic("orders");
        neverAssigned->Flush(true);
        neverAssigned->MarkPartitionAssignmentsTerminal();
        neverAssigned.reset();
        ExpectAssignmentGauges(f, {}, {});

        auto reader = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
        UNIT_ASSERT(reader != nullptr);
        auto orders = reader->GetTopic("orders");
        auto returns = reader->GetTopic("returns");
        UNIT_ASSERT(orders != nullptr);
        UNIT_ASSERT(returns != nullptr);

        orders->StartPartitionAssignment(1, 10);
        reader->Flush(true);
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 0}});
        orders->StartPartitionAssignment(2, 20);
        reader->Flush(true);
        returns->StartPartitionAssignment(3, 30);
        reader->Flush(true);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 17);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(2, 24);
        returns->UpdateCommitOffsetLagMaxRequestedEnd(3, 32);
        reader->Flush();
        ExpectAssignmentGauges(f, {{"orders", 2}, {"returns", 1}}, {{"orders", 7}, {"returns", 2}});

        orders->RemovePartitionAssignment(1);
        reader->Flush();
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}});
        orders->RemovePartitionAssignment(2);
        ExpectAssignmentGauges(f, {{"returns", 1}}, {{"returns", 2}});
        reader->Flush(true);
        ExpectAssignmentGauges(f, {{"returns", 1}}, {{"returns", 2}});

        orders->StartPartitionAssignment(4, 100);
        reader->Flush(true);
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
        orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 106);
        orders->UpdateCommitOffsetLagMaxAcknowledged(4, 103);
        reader->Flush();
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 3}, {"returns", 2}});

        reader->ResetPartitionAssignments();
        ExpectAssignmentGauges(f, {}, {});
        orders->StartPartitionAssignment(5, 103);
        reader->Flush(true);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 999);
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 0}});

        reader->MarkPartitionAssignmentsTerminal();
        ExpectAssignmentGauges(f, {}, {});
        orders.reset();
        returns.reset();
        reader.reset();
        ExpectAssignmentGauges(f, {}, {});
    }

    Y_UNIT_TEST(AssignmentGaugesForNamedReadersOnTheSameTopicAreIndependent) {
        auto f = MakeFixture();
        auto settings = NTopic::TReadSessionSettings()
                                  .ConsumerName("consumer")
                                  .ReaderName("first")
                                  .AppendTopics(NTopic::TTopicReadSettings("orders"));
        auto first = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings);
        auto second = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings.ReaderName("second"));
        UNIT_ASSERT(first != nullptr);
        UNIT_ASSERT(second != nullptr);
        ExpectAssignmentGauges(f, {}, {});
        auto firstTopic = first->GetTopic("orders");
        auto secondTopic = second->GetTopic("orders");
        UNIT_ASSERT(firstTopic != nullptr);
        UNIT_ASSERT(secondTopic != nullptr);
        firstTopic->StartPartitionAssignment(11, 100);
        first->Flush(true);
        secondTopic->StartPartitionAssignment(22, 50);
        second->Flush(true);
        firstTopic->UpdateCommitOffsetLagMaxRequestedEnd(11, 107);
        secondTopic->UpdateCommitOffsetLagMaxRequestedEnd(22, 53);
        first->Flush();
        second->Flush();
        ExpectAssignmentGauges(f, {{"first/orders", 1}, {"second/orders", 1}},
            {{"first/orders", 7}, {"second/orders", 3}}, true, true);

        first->MarkPartitionAssignmentsTerminal();
        ExpectAssignmentGauges(f, {{"second/orders", 1}}, {{"second/orders", 3}}, true, true);
        first->Flush(true);
        firstTopic.reset();
        first.reset();
        second->MarkPartitionAssignmentsTerminal();
        secondTopic.reset();
        second.reset();
        ExpectAssignmentGauges(f, {}, {});

        auto replacement = NTopic::TReaderMetrics::Create(f.Registry, "endpoint:2135", "/Root", settings.ReaderName("first"));
        UNIT_ASSERT(replacement != nullptr);
        ExpectAssignmentGauges(f, {}, {});
        const auto topic = replacement->GetTopic("orders");
        UNIT_ASSERT(topic != nullptr);
        topic->StartPartitionAssignment(23, 50);
        replacement->Flush(true);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(23, 56);
        replacement->Flush();
        ExpectAssignmentGauges(f, {{"first/orders", 1}}, {{"first/orders", 6}}, true, true);
    }

    Y_UNIT_TEST(AssignmentGaugesDoNotRequireAConsumer) {
        auto f = MakeFixture();
        const auto settings = NTopic::TReadSessionSettings().ReaderName("reader").WithoutConsumer();
        UNIT_ASSERT(!NTopic::TReaderMetrics::Create({}, "endpoint", "/Root", settings));
        UNIT_ASSERT(!NTopic::TReaderMetrics::Create(f.Registry, "endpoint", "/Root", NTopic::TReadSessionSettings()));
        ExpectAssignmentGauges(f, {}, {}, false);

        auto reader = NTopic::TReaderMetrics::Create(f.Registry, "endpoint", "/Root", settings);
        UNIT_ASSERT(reader);
        auto topic = reader->GetTopic("orders");
        topic->StartPartitionAssignment(1, 10);
        reader->Flush(true);
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 0}}, false);
        reader->MarkPartitionAssignmentsTerminal();
        ExpectAssignmentGauges(f, {}, {}, false);
    }
}
