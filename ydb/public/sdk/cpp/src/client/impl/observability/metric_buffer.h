#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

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

// For callers that already export on an isolated lane. Remove SDK buffering
// decorators so they cannot coalesce bounded counter additions on a shared worker.
std::shared_ptr<NMetrics::ICounter> RegisterCounterWithoutMetricBuffer(
    NMetrics::IMetricRegistry& registry, const std::string& name, const NMetrics::TLabels& labels,
    const std::string& description, const std::string& unit);

} // namespace NYdb::NObservability
