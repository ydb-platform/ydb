#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>

#include <opentelemetry/sdk/metrics/data/metric_data.h>
#include <opentelemetry/sdk/metrics/data/point_data.h>
#include <opentelemetry/sdk/metrics/export/metric_producer.h>
#include <opentelemetry/sdk/metrics/instruments.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <opentelemetry/sdk/metrics/metric_reader.h>
#include <opentelemetry/sdk/metrics/view/view_registry.h>
#include <opentelemetry/sdk/resource/resource.h>

#include <chrono>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>

namespace NYdb::NTests {

class TInMemoryMetricReader : public opentelemetry::sdk::metrics::MetricReader {
public:
    explicit TInMemoryMetricReader(opentelemetry::sdk::metrics::AggregationTemporality temporality)
        : Temporality(temporality)
    {}

    opentelemetry::sdk::metrics::AggregationTemporality GetAggregationTemporality(
        opentelemetry::sdk::metrics::InstrumentType /*instrumentType*/) const noexcept override
    {
        return Temporality;
    }

private:
    bool OnForceFlush(std::chrono::microseconds /*timeout*/) noexcept override { return true; }
    bool OnShutDown(std::chrono::microseconds /*timeout*/) noexcept override { return true; }

    const opentelemetry::sdk::metrics::AggregationTemporality Temporality;
};

struct TFixture {
    std::shared_ptr<opentelemetry::sdk::metrics::MeterProvider> RawProvider;
    TInMemoryMetricReader* Reader = nullptr;
    std::shared_ptr<NMetrics::IMetricRegistry> Registry;
};

inline TFixture MakeFixture(opentelemetry::sdk::metrics::AggregationTemporality temporality
    = opentelemetry::sdk::metrics::AggregationTemporality::kCumulative)
{
    namespace sdkmetrics = opentelemetry::sdk::metrics;
    TFixture f;

    auto reader = std::make_unique<TInMemoryMetricReader>(temporality);
    f.Reader = reader.get();

    f.RawProvider = std::make_shared<sdkmetrics::MeterProvider>(
        std::unique_ptr<sdkmetrics::ViewRegistry>(new sdkmetrics::ViewRegistry()),
        opentelemetry::sdk::resource::Resource::Create({}));
    f.RawProvider->AddMetricReader(std::move(reader));

    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> apiProvider(
        std::shared_ptr<opentelemetry::metrics::MeterProvider>(f.RawProvider));
    f.Registry = NMetrics::CreateOtelMetricRegistry(apiProvider);
    return f;
}

inline constexpr const char* PartitionSessionCountName = "ydb.topic.reader.partition_session.count";
inline constexpr const char* CommitOffsetLagMaxName = "ydb.topic.reader.commit_offset.lag.max";

using TPoints = std::map<std::string, double>;

// One collection; the points of both assignment gauges by gauge name, keyed by topic ("<reader.name>/<topic>"
// with `includeReaderName`). Empty when a point is malformed, repeats a key, or its consumer label does not
// match `withConsumer`.
inline std::optional<std::map<std::string, TPoints>> CollectAssignmentGauges(TInMemoryMetricReader* reader,
    bool withConsumer, bool includeReaderName)
{
    namespace sdkmetrics = opentelemetry::sdk::metrics;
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
                                            : opentelemetry::nostd::get_if<std::string>(&label->second);
                    const auto* gauge = opentelemetry::nostd::get_if<sdkmetrics::LastValuePointData>(&point.point_data);
                    const auto* value = gauge ? opentelemetry::nostd::get_if<double>(&gauge->value_) : nullptr;
                    const bool hasConsumer = point.attributes.find("consumer") != point.attributes.end();
                    if (!topic || !value || hasConsumer != withConsumer) {
                        valid = false;
                        continue;
                    }
                    std::string key = *topic;
                    if (includeReaderName) {
                        const auto label = point.attributes.find("reader.name");
                        const auto* readerName = label == point.attributes.end()
                            ? nullptr : opentelemetry::nostd::get_if<std::string>(&label->second);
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
    if (!valid) {
        return std::nullopt;
    }
    return result;
}

// One collection; true when it reports exactly `counts` and `lags`.
inline bool AssignmentGaugesAre(const TFixture& fixture, const TPoints& counts, const TPoints& lags,
    bool withConsumer = true, bool includeReaderName = false)
{
    auto points = CollectAssignmentGauges(fixture.Reader, withConsumer, includeReaderName);
    return points && (*points)[PartitionSessionCountName] == counts && (*points)[CommitOffsetLagMaxName] == lags;
}

} // namespace NYdb::NTests
