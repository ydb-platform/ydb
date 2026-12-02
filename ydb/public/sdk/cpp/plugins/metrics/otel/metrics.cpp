#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/shared_observable_gauge_registry.h>

#include <opentelemetry/common/key_value_iterable_view.h>
#include <opentelemetry/context/runtime_context.h>
#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/meter_provider.h>
#include <opentelemetry/metrics/async_instruments.h>
#include <opentelemetry/metrics/sync_instruments.h>
#include <opentelemetry/sdk/metrics/meter_context.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <opentelemetry/sdk/metrics/async_instruments.h>

#include <memory>
#include <mutex>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace NYdb::inline Dev::NMetrics {

namespace {

using namespace opentelemetry;

common::KeyValueIterableView<TLabels> MakeAttributes(const TLabels& labels) {
    return common::KeyValueIterableView<TLabels>(labels);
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

class TOtelObservableGauge final : public IObservableGauge {
public:
    TOtelObservableGauge(
        nostd::shared_ptr<metrics::ObservableInstrument> instrument,
        IObservableGaugeRegistry::TObservableGaugeCallback callback,
        const TLabels& labels)
        : Instrument_(std::move(instrument))
        , State_(std::make_unique<TState>(TState{std::move(callback), labels}))
    {}

    ~TOtelObservableGauge() override {
        if (Registered_) {
            Instrument_->RemoveCallback(&Observe, State_.get());
        }
    }

    void Register() {
        Instrument_->AddCallback(&Observe, State_.get());
        Registered_ = true;
    }

private:
    struct TState {
        IObservableGaugeRegistry::TObservableGaugeCallback Callback;
        TLabels Labels;
    };

    static void Observe(metrics::ObserverResult result, void* opaque) noexcept {
        auto& self = *static_cast<TState*>(opaque);
        try {
            if (const auto value = self.Callback()) {
                auto* observer = nostd::get_if<nostd::shared_ptr<metrics::ObserverResultT<double>>>(&result);
                if (observer && *observer) {
                    (*observer)->Observe(*value, MakeAttributes(self.Labels));
                }
            }
        } catch (...) {
        }
    }

    nostd::shared_ptr<metrics::ObservableInstrument> Instrument_;
    const std::unique_ptr<TState> State_;
    bool Registered_ = false;
};

class TOtelMetricRegistry : public IMetricRegistry,
                            public IObservableGaugeRegistry,
                            public ISharedObservableGaugeRegistryProvider {
public:
    TOtelMetricRegistry(nostd::shared_ptr<metrics::MeterProvider> meterProvider)
        : MeterProvider_(std::move(meterProvider))
        , Meter_(MeterProvider_->GetMeter(std::string(NObservability::Meter::kSdkName), GetSdkSemver()))
    {}

    std::shared_ptr<IMetricRegistry> GetSharedObservableGaugeRegistry() noexcept override {
        try {
            static std::mutex cacheLock;
            static std::unordered_map<const metrics::MeterProvider*, std::weak_ptr<IMetricRegistry>> registries;
            const auto* provider = MeterProvider_.get();
            {
                std::lock_guard lock(cacheLock);
                if (const auto it = registries.find(provider); it != registries.end()) {
                    if (auto existing = it->second.lock()) {
                        return existing;
                    }
                }
            }

            // GetMeter may call provider code. Keep it outside the cache lock.
            auto registry = std::make_shared<TOtelMetricRegistry>(MeterProvider_);
            std::lock_guard lock(cacheLock);
            std::erase_if(registries, [](const auto& entry) { return entry.second.expired(); });
            auto& cached = registries[provider];
            if (auto existing = cached.lock()) {
                return existing;
            }
            cached = registry;
            return registry;
        } catch (...) {
            return {};
        }
    }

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
            const auto key = MakeKey(name, labels);
            nostd::shared_ptr<metrics::ObservableInstrument> instrument;
            {
                std::lock_guard lock(WrappersLock_);
                auto& cached = ObservableInstruments_[key];
                if (!cached) {
                    cached = Meter_->CreateDoubleObservableGauge(name, description, unit);
                }
                instrument = cached;
            }
            // Only the SDK instrument guarantees that RemoveCallback waits for collection.
            if (!dynamic_cast<sdk::metrics::ObservableInstrument*>(instrument.get())) {
                return {};
            }
            auto result = std::make_shared<TOtelObservableGauge>(std::move(instrument), std::move(callback), labels);
            result->Register();
            return result;
        } catch (...) {
            return {};
        }
    }

private:
    static std::string MakeKey(const std::string& name, const TLabels& labels) {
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
    std::unordered_map<std::string, nostd::shared_ptr<metrics::ObservableInstrument>> ObservableInstruments_;
};

} // namespace

std::shared_ptr<IMetricRegistry> CreateOtelMetricRegistry(
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> meterProvider)
{
    return std::make_shared<TOtelMetricRegistry>(std::move(meterProvider));
}

} // namespace NYdb::NMetrics
