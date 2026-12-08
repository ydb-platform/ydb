#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <span>

namespace NYdb::inline Dev::NObservability {

// Writer-only capability to publish a first zero without changing public Add(0).
class IWriterCounter {
public:
    virtual ~IWriterCounter() = default;
    virtual void ObserveInitialZero() = 0;
};

inline void ObserveInitialWriterCounterZero(NMetrics::ICounter& counter) {
    if (auto* writerCounter = dynamic_cast<IWriterCounter*>(&counter)) {
        writerCounter->ObserveInitialZero();
    } else {
        counter.Add(0);
    }
}

// Opt-in registration without retaining the Writer's label-bound wrapper in the registry.
class IWriterCounterRegistry {
public:
    virtual ~IWriterCounterRegistry() = default;
    virtual std::shared_ptr<NMetrics::ICounter> WriterCounter(
        const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) = 0;
};

// All samples in the batch can be submitted without a partial failure. An
// IHistogram with a potentially throwing RecordMany cannot offer this contract.
class IWriterHistogram {
public:
    virtual ~IWriterHistogram() = default;
    virtual void RecordBatch(std::span<const double> samples) noexcept = 0;
};

// Optional internal capability. Writer buckets are defaults for the instrument,
// so a matching View configured by the application still takes precedence.
class IWriterHistogramRegistry {
public:
    virtual ~IWriterHistogramRegistry() = default;

    virtual std::shared_ptr<NMetrics::IHistogram> WriterHistogram(
        const std::string& name, const std::vector<double>& buckets, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) = 0;
};

// For callers that already buffer updates and export on an isolated lane.
// Bypass the SDK's buffering decorators and preserve the underlying registry's
// registration result.
std::shared_ptr<NMetrics::ICounter> RegisterCounterWithoutMetricBuffer(
    NMetrics::IMetricRegistry& registry, const std::string& name, const NMetrics::TLabels& labels,
    const std::string& description, const std::string& unit);

// Writer histogram export uses the registry's fallback capability when available.
std::shared_ptr<NMetrics::IHistogram> RegisterHistogramWithoutMetricBuffer(
    NMetrics::IMetricRegistry& registry, const std::string& name, const std::vector<double>& buckets,
    const NMetrics::TLabels& labels, const std::string& description, const std::string& unit);

} // namespace NYdb::NObservability
