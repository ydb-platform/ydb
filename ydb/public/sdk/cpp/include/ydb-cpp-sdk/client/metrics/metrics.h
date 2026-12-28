#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace NYdb::inline Dev::NMetrics {

using TLabels = std::map<std::string, std::string>;

class ICounter {
public:
    virtual ~ICounter() = default;
    virtual void Inc() = 0;

    virtual void Add(std::uint64_t delta) {
        for (std::uint64_t i = 0; i < delta; ++i) {
            Inc();
        }
    }
};

// A counter whose Add() costs the same for any delta: it never falls back to delta calls of Inc().
// The SDK publishes byte counts only through this interface.
class IDeltaCounter : public ICounter {
public:
    void Add(std::uint64_t delta) override = 0;
};

class IGauge {
public:
    virtual ~IGauge() = default;
    virtual void Add(double delta) = 0;
    virtual void Set(double value) = 0;
};

class IHistogram {
public:
    virtual ~IHistogram() = default;
    virtual void Record(double value) = 0;

    virtual void RecordMany(const std::vector<double>& values) {
        for (double v : values) {
            Record(v);
        }
    }
};

// Keeps an asynchronous gauge callback registered for the lifetime of the handle.
class IObservableGauge {
public:
    virtual ~IObservableGauge() = default;
};

class IMetricRegistry {
public:
    virtual ~IMetricRegistry() = default;

    virtual std::shared_ptr<ICounter> Counter(
        const std::string& name,
        const TLabels& labels = {},
        const std::string& description = {},
        const std::string& unit = {}
    ) = 0;
    virtual std::shared_ptr<IGauge> Gauge(
        const std::string& name,
        const TLabels& labels = {},
        const std::string& description = {},
        const std::string& unit = {}
    ) = 0;
    virtual std::shared_ptr<IHistogram> Histogram(
        const std::string& name,
        const std::vector<double>& buckets,
        const TLabels& labels = {},
        const std::string& description = {},
        const std::string& unit = {}
    ) = 0;
};

class IObservableGaugeRegistry {
public:
    using TObservableGaugeCallback = std::function<std::optional<double>()>;

    virtual ~IObservableGaugeRegistry() = default;

    // An empty result omits the point. The callback is not called after the handle is destroyed, and it
    // is destroyed by the thread that destroys the handle. Destroying a handle waits for its callback if it
    // is running; do not destroy it while holding a lock the callback takes, or from the callback.
    // Callbacks must not add or remove registrations on the same provider during collection.
    // Returns null when the registry cannot observe gauges; the SDK does not ask it again. Throws on a
    // transient failure; the SDK retries it.
    virtual std::shared_ptr<IObservableGauge> ObservableGauge(
        const std::string& name,
        TObservableGaugeCallback callback,
        const TLabels& labels = {},
        const std::string& description = {},
        const std::string& unit = {}) = 0;
};

} // namespace NYdb::NMetrics
