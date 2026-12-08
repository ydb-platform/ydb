#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <utility>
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

// Optional capability for counters that can apply an arbitrary delta in O(1).
// Writer metrics submit the whole delta in one Add call. If Add throws, the
// effect of the call is unknown and the SDK does not replay it. For ICounter
// implementations without this capability, Writer metrics use individual Inc
// calls for positive updates and retain increments that have yet to be called.
class IBulkCounter : public ICounter {
public:
    void Inc() override { Add(1); }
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

// Keeps one scrape-time observation registered while the handle is alive.
// A provider may invoke callbacks while holding its callback-registry lock.
// Callbacks must not synchronously register or remove observations on that
// provider and must not own their registration handles.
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

// Optional capability advertised alongside IMetricRegistry. Existing registry
// implementations keep their ABI and can be used without this extension.
class IObservableGaugeRegistry {
public:
    using TObservableGaugeCallback = std::function<std::optional<double>()>;

    virtual ~IObservableGaugeRegistry() = default;

    // A callback that returns nullopt skips observation for this collection.
    // A replacement may register while its predecessor skips observations and
    // awaits removal. Aggregate simultaneous live observations of the same
    // name and labels before registering them.
    virtual std::shared_ptr<IObservableGauge> ObservableGauge(
        const std::string& name,
        TObservableGaugeCallback callback,
        const TLabels& labels = {},
        const std::string& description = {},
        const std::string& unit = {}) = 0;
};

std::shared_ptr<IObservableGauge> RegisterObservableGauge(
    IMetricRegistry& registry,
    const std::string& name,
    IObservableGaugeRegistry::TObservableGaugeCallback callback,
    const TLabels& labels = {},
    const std::string& description = {},
    const std::string& unit = {});

} // namespace NYdb::NMetrics
