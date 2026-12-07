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

#include <algorithm>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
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

class TOtelCounter : public ICounter {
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

    void Add(double delta) override {
        {
            std::lock_guard lock(Mutex_);
            Value_ += delta;
        }
        Counter_->Add(delta, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
    }

    void Set(double value) override {
        double delta;
        {
            std::lock_guard lock(Mutex_);
            delta = value - Value_;
            Value_ = value;
        }
        Counter_->Add(delta, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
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

struct TObservableGaugeState {
    TObservableGaugeState(nostd::shared_ptr<metrics::ObservableInstrument> instrument, std::string key,
        IObservableGaugeRegistry::TObservableGaugeCallback callback, TLabels labels)
        : Instrument(std::move(instrument))
        , Key(std::move(key))
        , Callback(std::move(callback))
        , Labels(std::move(labels))
    {}

    const nostd::shared_ptr<metrics::ObservableInstrument> Instrument;
    const std::string Key;
    const IObservableGaugeRegistry::TObservableGaugeCallback Callback;
    const TLabels Labels;

    std::mutex Mutex;
    std::optional<double> LastObserved;
    bool Retired = false;
};

// A cumulative OTel reader keeps exporting the last value of a series that is no longer observed,
// so a series that stops after a non-zero value is observed as 0 once.
void ObserveGauge(metrics::ObserverResult result, void* opaque) noexcept {
    auto& state = *static_cast<TObservableGaugeState*>(opaque);
    std::lock_guard lock(state.Mutex);
    std::optional<double> value;
    if (!state.Retired) {
        try {
            value = state.Callback();
        } catch (...) {
            // A failed callback omits the point.
        }
    }
    if (!value && state.LastObserved.value_or(0.0) != 0.0) {
        value = 0.0;
    }
    auto* observer = nostd::get_if<nostd::shared_ptr<metrics::ObserverResultT<double>>>(&result);
    if (value && observer && *observer) {
        (*observer)->Observe(*value, MakeAttributes(state.Labels));
        state.LastObserved = value;
    }
}

// Observable gauge bookkeeping, shared by the registry and its handles so that a handle may outlive the registry.
// Lock order: Lock_, then OTel, then a state's Mutex.
class TOtelObservableGauges : public std::enable_shared_from_this<TOtelObservableGauges> {
public:
    explicit TOtelObservableGauges(nostd::shared_ptr<metrics::Meter> meter)
        : Meter_(std::move(meter))
    {}

    ~TOtelObservableGauges() {
        for (const auto& state : Retiring_) {
            state->Instrument->RemoveCallback(&ObserveGauge, state.get());
        }
    }

    std::shared_ptr<IObservableGauge> Register(const std::string& name,
        IObservableGaugeRegistry::TObservableGaugeCallback callback, const TLabels& labels,
        const std::string& description, const std::string& unit);

    // The user callback is not called after this returns. A series whose last observed value is not 0
    // stays registered until a collection has observed its 0.
    void Release(const std::shared_ptr<TObservableGaugeState>& state) noexcept {
        bool zeroPending = false;
        {
            std::lock_guard lock(state->Mutex);
            state->Retired = true;
            zeroPending = state->LastObserved.value_or(0.0) != 0.0;
        }
        {
            std::lock_guard lock(Lock_);
            try {
                if (zeroPending) {
                    Retiring_.push_back(state);
                }
            } catch (...) {
                zeroPending = false;
            }
            if (!zeroPending) {
                state->Instrument->RemoveCallback(&ObserveGauge, state.get());
            }
        }
        Sweep();
    }

private:
    // Removes the callbacks of retiring series whose 0 has been observed.
    void Sweep() noexcept {
        std::vector<std::shared_ptr<TObservableGaugeState>> observed;
        {
            std::lock_guard lock(Lock_);
            try {
                observed = Retiring_;
            } catch (...) {
                return; // the next sweep retries
            }
        }
        std::erase_if(observed, [](const auto& state) {
            std::lock_guard lock(state->Mutex);
            return state->LastObserved != 0.0;
        });
        // `observed` outlives the lock, so no state (and no user callback) is destroyed under it.
        std::lock_guard lock(Lock_);
        for (const auto& state : observed) {
            if (std::erase(Retiring_, state)) {
                state->Instrument->RemoveCallback(&ObserveGauge, state.get());
            }
        }
    }

    const nostd::shared_ptr<metrics::Meter> Meter_;
    std::mutex Lock_;
    // One instrument per descriptor: series differ only by the labels each callback observes.
    std::unordered_map<std::string, nostd::shared_ptr<metrics::ObservableInstrument>> Instruments_;
    std::vector<std::shared_ptr<TObservableGaugeState>> Retiring_;
};

class TOtelObservableGauge final : public IObservableGauge {
public:
    TOtelObservableGauge(std::shared_ptr<TOtelObservableGauges> gauges, std::shared_ptr<TObservableGaugeState> state)
        : Gauges_(std::move(gauges))
        , State_(std::move(state))
    {}

    ~TOtelObservableGauge() override {
        Gauges_->Release(State_);
    }

private:
    const std::shared_ptr<TOtelObservableGauges> Gauges_;
    const std::shared_ptr<TObservableGaugeState> State_;
};

std::shared_ptr<IObservableGauge> TOtelObservableGauges::Register(const std::string& name,
    IObservableGaugeRegistry::TObservableGaugeCallback callback, const TLabels& labels,
    const std::string& description, const std::string& unit)
{
    Sweep();
    nostd::shared_ptr<metrics::ObservableInstrument> instrument;
    {
        std::lock_guard lock(Lock_);
        auto& cached = Instruments_[name + '\x1f' + description + '\x1f' + unit];
        if (!cached) {
            cached = Meter_->CreateDoubleObservableGauge(name, description, unit);
        }
        instrument = cached;
    }
    // Only the SDK instrument guarantees that RemoveCallback waits for collection.
    if (!dynamic_cast<sdk::metrics::ObservableInstrument*>(instrument.get())) {
        return {};
    }
    // A user callback may own the last handle of another gauge, whose release takes Lock_,
    // so gauge states are created and destroyed outside it.
    auto state = std::make_shared<TObservableGaugeState>(instrument, MakeKey(name, labels), std::move(callback), labels);
    auto gauge = std::make_shared<TOtelObservableGauge>(shared_from_this(), state);
    std::shared_ptr<TObservableGaugeState> superseded;
    {
        std::lock_guard lock(Lock_);
        // The new callback supersedes a retiring series with the same name and labels.
        const auto retiring = std::find_if(Retiring_.begin(), Retiring_.end(),
            [&](const auto& candidate) { return candidate->Key == state->Key; });
        if (retiring != Retiring_.end()) {
            superseded = std::move(*retiring);
            Retiring_.erase(retiring);
            superseded->Instrument->RemoveCallback(&ObserveGauge, superseded.get());
            // The replacement owes the 0 that the superseded series has not reported yet.
            std::lock_guard supersededLock(superseded->Mutex);
            state->LastObserved = superseded->LastObserved;
        }
        instrument->AddCallback(&ObserveGauge, state.get());
    }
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
        const std::string& unit) noexcept override
    {
        if (!callback) {
            return {};
        }

        try {
            return ObservableGauges_->Register(name, std::move(callback), labels, description, unit);
        } catch (...) {
            return {};
        }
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
