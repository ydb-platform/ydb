#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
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

// Keeps one asynchronous gauge callback registered for as long as this object
// is alive. A registry implementation defines the provider-specific terminal
// value and callback-lifetime semantics. The underlying provider may hold its
// callback-registry lock while invoking a callback, so callbacks must not
// synchronously add/remove any async registration on that provider (including
// their own handle). The interface does not aggregate duplicate observations:
// callers that share a name and labels must aggregate before registering.
class IObservableGauge {
public:
    virtual ~IObservableGauge() = default;
};

class IMetricRegistry {
public:
    using TObservableGaugeCallback = std::function<double()>;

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

    // Additive source-compatible extension for registries that are rebuilt
    // against this header; an already compiled implementation must be rebuilt.
    // The callback is evaluated only by a collection/scrape. Implementations
    // may serialize invocation of one callback internally; callbacks must not
    // synchronously destroy or add/remove any async registration on the same
    // provider. The bundled OTel implementation writes a final zero after
    // the last registration with the same name and labels in that registry;
    // it does not retain a terminal callback after the handle is destroyed.
    virtual std::shared_ptr<IObservableGauge> ObservableGauge(
        const std::string& /*name*/,
        TObservableGaugeCallback /*callback*/,
        const TLabels& /*labels*/ = {},
        const std::string& /*description*/ = {},
        const std::string& /*unit*/ = {})
    {
        return {};
    }
};

} // namespace NYdb::NMetrics
