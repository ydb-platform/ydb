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

std::shared_ptr<NTopic::TReaderMetrics> MakeReaderMetrics(const TFixture& fixture, const std::string& readerName) {
    return std::make_shared<NTopic::TReaderMetrics>(fixture.Registry, TLabels{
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
    auto reader = MakeReaderMetrics(f, "reader");
    auto orders = reader->GetTopic("orders");
    auto returns = reader->GetTopic("returns");
    orders->StartPartitionAssignment(1, 10);
    orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 15);
    returns->StartPartitionAssignment(2, 20);
    returns->UpdateCommitOffsetLagMaxRequestedEnd(2, 22);
    reader->Export();
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 5}, {"returns", 2}});

    // The reader callback omits the topic once its last partition is gone.
    orders->RemovePartitionAssignment(1);
    ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
    ExpectAssignmentGauges(f,
        cumulative ? TPoints{{"orders", 0}, {"returns", 1}} : TPoints{{"returns", 1}},
        cumulative ? TPoints{{"orders", 0}, {"returns", 2}} : TPoints{{"returns", 2}});

    // The export pass releases the handles before any collection has seen the revocation.
    orders->StartPartitionAssignment(3, 30);
    orders->UpdateCommitOffsetLagMaxRequestedEnd(3, 34);
    reader->Export();
    ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}});
    orders->RemovePartitionAssignment(3);
    reader->Export();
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

    Y_UNIT_TEST(SupersededCallbackReleasesTheGaugeItOwns) {
        auto f = MakeFixture(sdkmetrics::AggregationTemporality::kDelta);
        auto* registry = dynamic_cast<IObservableGaugeRegistry*>(f.Registry.get());
        UNIT_ASSERT(registry);
        auto owned = registry->ObservableGauge(PartitionSessionCountName, [] { return 1.0; }, {{"topic", "owned"}});
        UNIT_ASSERT(owned);
        auto owner = registry->ObservableGauge(PartitionSessionCountName,
            [handle = std::move(owned)] { return handle ? 2.0 : 0.0; }, {{"topic", "owner"}});
        UNIT_ASSERT(owner);
        ExpectAssignmentGauges(f, {{"owned", 1}, {"owner", 2}}, {}, false);

        // Superseding the retiring owner destroys its callback, which releases the owned gauge.
        owner.reset();
        auto replacement = registry->ObservableGauge(PartitionSessionCountName, [] { return 3.0; }, {{"topic", "owner"}});
        UNIT_ASSERT(replacement);
        ExpectAssignmentGauges(f, {{"owned", 0}, {"owner", 3}}, {}, false);
        ExpectAssignmentGauges(f, {{"owner", 3}}, {}, false);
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

        auto neverAssigned = MakeReaderMetrics(f, "reader");
        neverAssigned->GetTopic("orders");
        neverAssigned->Export();
        ExpectAssignmentGauges(f, {}, {});
        neverAssigned.reset();

        auto reader = MakeReaderMetrics(f, "reader");
        auto orders = reader->GetTopic("orders");
        auto returns = reader->GetTopic("returns");

        orders->StartPartitionAssignment(1, 10);
        reader->Export();
        ExpectAssignmentGauges(f, {{"orders", 1}}, {{"orders", 0}});
        orders->StartPartitionAssignment(2, 20);
        returns->StartPartitionAssignment(3, 30);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(1, 17);
        orders->UpdateCommitOffsetLagMaxRequestedEnd(2, 24);
        returns->UpdateCommitOffsetLagMaxRequestedEnd(3, 32);
        reader->Export();
        ExpectAssignmentGauges(f, {{"orders", 2}, {"returns", 1}}, {{"orders", 7}, {"returns", 2}});

        orders->RemovePartitionAssignment(1);
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 4}, {"returns", 2}});
        orders->RemovePartitionAssignment(2);
        ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
        reader->Export();
        ExpectAssignmentGauges(f, {{"returns", 1}}, {{"returns", 2}});

        orders->StartPartitionAssignment(4, 100);
        reader->Export();
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 0}, {"returns", 2}});
        orders->UpdateCommitOffsetLagMaxRequestedEnd(4, 106);
        orders->UpdateCommitOffsetLagMaxAcknowledged(4, 103);
        ExpectAssignmentGauges(f, {{"orders", 1}, {"returns", 1}}, {{"orders", 3}, {"returns", 2}});

        reader->ResetPartitionAssignments();
        ExpectAssignmentGauges(f, {{"orders", 0}, {"returns", 0}}, {{"orders", 0}, {"returns", 0}});
        ExpectAssignmentGauges(f, {}, {});
        orders->StartPartitionAssignment(5, 103);
        reader->Export();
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
        auto first = MakeReaderMetrics(f, "first");
        auto second = MakeReaderMetrics(f, "second");
        auto firstTopic = first->GetTopic("orders");
        auto secondTopic = second->GetTopic("orders");
        firstTopic->StartPartitionAssignment(11, 100);
        secondTopic->StartPartitionAssignment(22, 50);
        firstTopic->UpdateCommitOffsetLagMaxRequestedEnd(11, 107);
        secondTopic->UpdateCommitOffsetLagMaxRequestedEnd(22, 53);
        first->Export();
        second->Export();
        ExpectAssignmentGauges(f, {{"first/orders", 1}, {"second/orders", 1}},
            {{"first/orders", 7}, {"second/orders", 3}}, true, true);

        first->ResetPartitionAssignments();
        ExpectAssignmentGauges(f, {{"first/orders", 0}, {"second/orders", 1}},
            {{"first/orders", 0}, {"second/orders", 3}}, true, true);
        first->Export();
        firstTopic.reset();
        first.reset();
        ExpectAssignmentGauges(f, {{"second/orders", 1}}, {{"second/orders", 3}}, true, true);

        auto replacement = MakeReaderMetrics(f, "first");
        const auto topic = replacement->GetTopic("orders");
        topic->StartPartitionAssignment(23, 50);
        topic->UpdateCommitOffsetLagMaxRequestedEnd(23, 56);
        replacement->Export();
        ExpectAssignmentGauges(f, {{"first/orders", 1}, {"second/orders", 1}},
            {{"first/orders", 6}, {"second/orders", 3}}, true, true);
    }
}
