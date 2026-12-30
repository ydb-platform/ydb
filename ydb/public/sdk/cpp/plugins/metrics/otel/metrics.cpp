#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <opentelemetry/common/key_value_iterable_view.h>
#include <opentelemetry/context/runtime_context.h>
#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/meter_provider.h>
#include <opentelemetry/metrics/async_instruments.h>
#include <opentelemetry/metrics/sync_instruments.h>
#include <opentelemetry/sdk/metrics/meter_context.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <opentelemetry/sdk/metrics/async_instruments.h>

#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NMetrics {

namespace {

using namespace opentelemetry;

common::KeyValueIterableView<TLabels> MakeAttributes(const TLabels& labels) {
    return common::KeyValueIterableView<TLabels>(labels);
}

std::string MakeKey(const std::string& name, const TLabels& labels) {
    std::string key;
    key.reserve(name.size() + labels.size() * 24);
    key.append(name);
    key.push_back('\x1f');
    for (const auto& [k, v] : labels) {
        key.append(k);
        key.push_back('\x1e');
        key.append(v);
        key.push_back('\x1f');
    }
    return key;
}

class TOtelCounter : public IDeltaCounter {
public:
    TOtelCounter(nostd::shared_ptr<metrics::Counter<uint64_t>> counter, const TLabels& labels)
        : Counter_(std::move(counter))
        , Labels_(labels)
    {}

    void Inc() override {
        Counter_->Add(1, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
    }

    void Add(std::uint64_t delta) override {
        if (delta == 0) {
            return;
        }
        Counter_->Add(delta, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
    }

private:
    nostd::shared_ptr<metrics::Counter<uint64_t>> Counter_;
    TLabels Labels_;
};

class TOtelUpDownCounterGauge : public IGauge {
public:
    TOtelUpDownCounterGauge(nostd::shared_ptr<metrics::UpDownCounter<double>> counter, TLabels labels)
        : Counter_(std::move(counter))
        , Labels_(std::move(labels))
    {}

    // The value moves only after the delta reached OTel: when building the attributes throws, a repeated Set
    // sends the whole change.
    void Add(double delta) override {
        std::lock_guard lock(Mutex_);
        Counter_->Add(delta, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
        Value_ += delta;
    }

    void Set(double value) override {
        std::lock_guard lock(Mutex_);
        Counter_->Add(value - Value_, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
        Value_ = value;
    }

private:
    nostd::shared_ptr<metrics::UpDownCounter<double>> Counter_;
    TLabels Labels_;
    std::mutex Mutex_;
    double Value_ = 0;
};

class TOtelHistogram : public IHistogram {
public:
    TOtelHistogram(nostd::shared_ptr<metrics::Histogram<double>> histogram, const TLabels& labels)
        : Histogram_(std::move(histogram))
        , Labels_(labels)
    {}

    void Record(double value) override {
        Histogram_->Record(value, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
    }

    void RecordMany(const std::vector<double>& values) override {
        if (values.empty()) {
            return;
        }
        auto attrs = MakeAttributes(Labels_);
        auto ctx = context::RuntimeContext::GetCurrent();
        for (double v : values) {
            Histogram_->Record(v, attrs, ctx);
        }
    }

private:
    nostd::shared_ptr<metrics::Histogram<double>> Histogram_;
    TLabels Labels_;
};

// One registration of an observable gauge: the generation of its series that one handle owns.
struct TGaugeRegistration {
    TGaugeRegistration(std::string key, IObservableGaugeRegistry::TObservableGaugeCallback callback)
        : Key(std::move(key))
        , Callback(std::move(callback))
    {}

    const std::string Key;
    std::mutex CallLock; // held while a collection calls Callback and while a release takes it away
    IObservableGaugeRegistry::TObservableGaugeCallback Callback; // empty once the handle is released
    // Its node among the generations of Key; set under TObservableSeries::Lock once published.
    std::optional<std::list<std::shared_ptr<TGaugeRegistration>>::iterator> Position;
};

// The series of one gauge descriptor. Its single OTel callback observes all of them.
class TObservableSeries {
public:
    explicit TObservableSeries(nostd::shared_ptr<metrics::ObservableInstrument> instrument)
        : Instrument(std::move(instrument))
    {}

    // Throws only when out of memory, and then leaves the table unchanged.
    void Add(const std::shared_ptr<TGaugeRegistration>& registration, const TLabels& labels) {
        std::lock_guard guard(Lock);
        auto [it, inserted] = Series.try_emplace(registration->Key);
        try {
            if (inserted) {
                it->second.Labels = std::make_shared<const TLabels>(labels);
            }
            registration->Position = it->second.Live.insert(it->second.Live.end(), registration);
        } catch (...) {
            if (inserted) {
                Series.erase(it);
            }
            throw;
        }
    }

    void Remove(const TGaugeRegistration& registration) noexcept {
        std::lock_guard guard(Lock);
        if (!registration.Position) {
            return; // Add threw: never published
        }
        // A published generation keeps the entry of its key.
        const auto it = Series.find(registration.Key);
        it->second.Live.erase(*registration.Position);
        if (it->second.Live.empty() && !it->second.LastNonZero) {
            Series.erase(it);
        }
    }

    void Observe(metrics::ObserverResultT<double>& observer) noexcept;

    const nostd::shared_ptr<metrics::ObservableInstrument> Instrument;

private:
    struct TSeries {
        std::shared_ptr<const TLabels> Labels;
        // Generations in registration order. Only the newest is observed; an older one that is still
        // live (a reader name reused before the old state released its gauge) does not report. Each
        // generation holds its own node, so a release unlinks it without visiting the others.
        std::list<std::shared_ptr<TGaugeRegistration>> Live;
        // The last point of this key, of any generation, was not 0. Cumulative OTel readers keep the
        // last value of a key that is no longer observed, so a key that stops owes one 0.
        bool LastNonZero = false;
    };

    std::mutex Lock; // never held while a user callback runs or is destroyed
    std::unordered_map<std::string, TSeries> Series; // an entry with no live generation owes a 0
};

void TObservableSeries::Observe(metrics::ObserverResultT<double>& observer) noexcept {
    struct TCall {
        std::shared_ptr<TGaugeRegistration> Registration;
        std::optional<double> Value;
        bool Failed = false;
    };
    std::vector<TCall> calls;
    std::vector<std::pair<double, std::shared_ptr<const TLabels>>> points;
    try {
        std::lock_guard guard(Lock);
        calls.reserve(Series.size());
        points.reserve(Series.size()); // at most one point per key
        for (auto it = Series.begin(); it != Series.end();) {
            if (!it->second.Live.empty()) {
                calls.push_back(TCall{it->second.Live.back(), std::nullopt, false});
                ++it;
            } else {
                points.emplace_back(0.0, std::move(it->second.Labels));
                it = Series.erase(it);
            }
        }
    } catch (...) {
        return; // out of memory before anything changed: this collection reports nothing
    }
    for (auto& call : calls) {
        std::lock_guard guard(call.Registration->CallLock);
        if (!call.Registration->Callback) {
            continue; // released after the snapshot: the commit below settles what is owed
        }
        try {
            call.Value = call.Registration->Callback();
        } catch (...) {
            call.Failed = true;
        }
    }
    {
        std::lock_guard guard(Lock);
        for (const auto& call : calls) {
            const auto it = Series.find(call.Registration->Key);
            if (it == Series.end()) {
                continue; // released after the snapshot, owing nothing
            }
            auto& series = it->second;
            if (series.Live.empty()) {
                // Released after the snapshot, and Remove kept the entry: its 0 is owed in this collection.
                // The key produced no point in the snapshot, so this stays within the reserved capacity.
                points.emplace_back(0.0, std::move(series.Labels));
                Series.erase(it);
                continue;
            }
            if (call.Failed || series.Live.back() != call.Registration) {
                continue; // failed, or superseded since the snapshot: the next collection observes the key again
            }
            if (call.Value) {
                points.emplace_back(*call.Value, series.Labels);
                series.LastNonZero = *call.Value != 0.0;
            } else if (series.LastNonZero) {
                points.emplace_back(0.0, series.Labels);
                series.LastNonZero = false;
            }
        }
    }
    for (const auto& [value, labels] : points) {
        observer.Observe(value, MakeAttributes(*labels));
    }
}

void ObserveSeries(metrics::ObserverResult result, void* opaque) noexcept {
    auto* observer = nostd::get_if<nostd::shared_ptr<metrics::ObserverResultT<double>>>(&result);
    if (observer && *observer) {
        static_cast<TObservableSeries*>(opaque)->Observe(**observer);
    }
}

// Shared by the registry and its handles so that a handle may outlive the registry.
// Lock order: Lock_, then OTel's collection mutex. A collection takes a TObservableSeries::Lock and
// a TGaugeRegistration::CallLock, never Lock_.
class TOtelObservableGauges : public std::enable_shared_from_this<TOtelObservableGauges> {
public:
    explicit TOtelObservableGauges(nostd::shared_ptr<metrics::Meter> meter)
        : Meter_(std::move(meter))
    {}

    ~TOtelObservableGauges() {
        // Waits for a running collection; afterwards no collection touches the tables.
        for (const auto& [_, series] : Descriptors_) {
            series->Instrument->RemoveCallback(&ObserveSeries, series.get());
        }
    }

    std::shared_ptr<IObservableGauge> Register(const std::string& name,
        IObservableGaugeRegistry::TObservableGaugeCallback callback, const TLabels& labels,
        const std::string& description, const std::string& unit);

private:
    const nostd::shared_ptr<metrics::Meter> Meter_;
    std::mutex Lock_;
    // One OTel instrument and one OTel callback per descriptor (name, description, unit).
    std::unordered_map<std::string, std::unique_ptr<TObservableSeries>> Descriptors_;
};

class TOtelObservableGauge final : public IObservableGauge {
public:
    TOtelObservableGauge(std::shared_ptr<TOtelObservableGauges> gauges, TObservableSeries& series,
        std::shared_ptr<TGaugeRegistration> registration)
        : Gauges_(std::move(gauges))
        , Series_(series)
        , Registration_(std::move(registration))
    {}

    // The user callback is not called after this returns, and it is destroyed here, outside every lock.
    ~TOtelObservableGauge() override {
        IObservableGaugeRegistry::TObservableGaugeCallback callback;
        {
            std::lock_guard guard(Registration_->CallLock); // waits only for a call of this series in progress
            callback = std::move(Registration_->Callback);
            Registration_->Callback = nullptr;
        }
        Series_.Remove(*Registration_);
    }

private:
    const std::shared_ptr<TOtelObservableGauges> Gauges_; // keeps Series_ and its OTel callback alive
    TObservableSeries& Series_;
    const std::shared_ptr<TGaugeRegistration> Registration_;
};

std::shared_ptr<IObservableGauge> TOtelObservableGauges::Register(const std::string& name,
    IObservableGaugeRegistry::TObservableGaugeCallback callback, const TLabels& labels,
    const std::string& description, const std::string& unit)
{
    TObservableSeries* series = nullptr;
    {
        const auto descriptor = name + '\x1f' + description + '\x1f' + unit;
        std::lock_guard lock(Lock_);
        auto it = Descriptors_.find(descriptor);
        if (it == Descriptors_.end()) {
            auto instrument = Meter_->CreateDoubleObservableGauge(name, description, unit);
            // Only the SDK instrument's RemoveCallback waits for a running collection.
            if (!dynamic_cast<sdk::metrics::ObservableInstrument*>(instrument.get())) {
                return {};
            }
            it = Descriptors_.emplace(descriptor, std::make_unique<TObservableSeries>(std::move(instrument))).first;
            it->second->Instrument->AddCallback(&ObserveSeries, it->second.get());
        }
        series = it->second.get();
    }
    auto registration = std::make_shared<TGaugeRegistration>(MakeKey(name, labels), std::move(callback));
    // Created first: if Add throws, its destructor releases a registration that was never published.
    auto gauge = std::make_shared<TOtelObservableGauge>(shared_from_this(), *series, registration);
    series->Add(registration, labels);
    return gauge;
}

class TOtelMetricRegistry : public IMetricRegistry,
                            public IObservableGaugeRegistry {
public:
    TOtelMetricRegistry(nostd::shared_ptr<metrics::MeterProvider> meterProvider)
        : MeterProvider_(std::move(meterProvider))
        , Meter_(MeterProvider_->GetMeter(std::string(NObservability::Meter::kSdkName), GetSdkSemver()))
    {}

    std::shared_ptr<ICounter> Counter(const std::string& name
        , const TLabels& labels
        , const std::string& description
        , const std::string& unit
    ) override {
        auto key = MakeKey(name, labels);
        std::lock_guard lock(WrappersLock_);
        auto& cached = Counters_[key];
        if (!cached) {
            auto counter = Meter_->CreateUInt64Counter(name, description, unit);
            cached = std::make_shared<TOtelCounter>(std::move(counter), labels);
        }
        return cached;
    }

    std::shared_ptr<IGauge> Gauge(const std::string& name
        , const TLabels& labels
        , const std::string& description
        , const std::string& unit
    ) override {
        auto key = MakeKey(name, labels);
        std::lock_guard lock(WrappersLock_);
        auto& cached = Gauges_[key];
        if (!cached) {
            auto counter = Meter_->CreateDoubleUpDownCounter(name, description, unit);
            cached = std::make_shared<TOtelUpDownCounterGauge>(std::move(counter), labels);
        }
        return cached;
    }

    std::shared_ptr<IHistogram> Histogram(const std::string& name
        , const std::vector<double>& buckets
        , const TLabels& labels
        , const std::string& description
        , const std::string& unit
    ) override {
        ConfigureHistogramBuckets(name, unit, buckets);
        auto key = MakeKey(name, labels);
        std::lock_guard lock(WrappersLock_);
        auto& cached = Histograms_[key];
        if (!cached) {
            auto histogram = Meter_->CreateDoubleHistogram(name, description, unit);
            cached = std::make_shared<TOtelHistogram>(std::move(histogram), labels);
        }
        return cached;
    }

    std::shared_ptr<IObservableGauge> ObservableGauge(
        const std::string& name,
        TObservableGaugeCallback callback,
        const TLabels& labels,
        const std::string& description,
        const std::string& unit) override
    {
        if (!callback) {
            return {};
        }
        return ObservableGauges_->Register(name, std::move(callback), labels, description, unit);
    }

private:
    void ConfigureHistogramBuckets(const std::string& name, const std::string& unit, const std::vector<double>& buckets) {
        if (buckets.empty()) {
            return;
        }

        auto* sdkProvider = dynamic_cast<sdk::metrics::MeterProvider*>(MeterProvider_.get());
        if (!sdkProvider) {
            return;
        }

        {
            std::lock_guard lock(HistogramViewsLock_);
            if (!HistogramViews_.insert(name).second) {
                return;
            }
        }

        auto selector = std::make_unique<sdk::metrics::InstrumentSelector>(
            sdk::metrics::InstrumentType::kHistogram,
            name,
            unit
        );
        auto meterSelector = std::make_unique<sdk::metrics::MeterSelector>(
            std::string(NObservability::Meter::kSdkName),
            GetSdkSemver(),
            std::string{}
        );

        auto histogramConfig = std::make_shared<sdk::metrics::HistogramAggregationConfig>();
        histogramConfig->boundaries_ = buckets;

        auto view = std::make_unique<sdk::metrics::View>(
            std::string{},
            std::string{},
            sdk::metrics::AggregationType::kHistogram,
            histogramConfig
        );

        sdkProvider->AddView(std::move(selector), std::move(meterSelector), std::move(view));
    }

    nostd::shared_ptr<metrics::MeterProvider> MeterProvider_;
    nostd::shared_ptr<metrics::Meter> Meter_;
    std::mutex HistogramViewsLock_;
    std::unordered_set<std::string> HistogramViews_;
    std::mutex WrappersLock_;
    std::unordered_map<std::string, std::shared_ptr<ICounter>> Counters_;
    std::unordered_map<std::string, std::shared_ptr<IGauge>> Gauges_;
    std::unordered_map<std::string, std::shared_ptr<IHistogram>> Histograms_;
    const std::shared_ptr<TOtelObservableGauges> ObservableGauges_ = std::make_shared<TOtelObservableGauges>(Meter_);
};

} // namespace

std::shared_ptr<IMetricRegistry> CreateOtelMetricRegistry(
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> meterProvider)
{
    return std::make_shared<TOtelMetricRegistry>(std::move(meterProvider));
}

} // namespace NYdb::NMetrics
