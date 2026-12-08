#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/open_telemetry/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/resources/ydb_resources.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_buffer.h>

#include <opentelemetry/common/key_value_iterable_view.h>
#include <opentelemetry/context/runtime_context.h>
#include <opentelemetry/metrics/async_instruments.h>
#include <opentelemetry/metrics/meter.h>
#include <opentelemetry/metrics/meter_provider.h>
#include <opentelemetry/metrics/sync_instruments.h>
#include <opentelemetry/sdk/metrics/async_instruments.h>
#include <opentelemetry/sdk/metrics/instrument_metadata_validator.h>
#include <opentelemetry/sdk/metrics/meter.h>
#include <opentelemetry/sdk/metrics/meter_context.h>
#include <opentelemetry/sdk/metrics/meter_provider.h>
#include <opentelemetry/sdk/metrics/view/view_registry.h>

#include <condition_variable>
#include <mutex>
#include <shared_mutex>
#include <span>
#include <unordered_map>
#include <unordered_set>

namespace NYdb::inline Dev::NMetrics {

namespace {

using namespace opentelemetry;

common::KeyValueIterableView<TLabels> MakeAttributes(const TLabels& labels) noexcept {
    return common::KeyValueIterableView<TLabels>(labels);
}

class TOtelCounter : public IBulkCounter, public NObservability::IWriterCounter {
public:
    TOtelCounter(nostd::shared_ptr<metrics::Counter<uint64_t>> counter, const TLabels& labels)
        : Counter_(std::move(counter))
        , Labels_(labels)
    {}

    void Inc() override {
        Record(1);
    }

    void Add(std::uint64_t delta) override {
        if (delta != 0) {
            Record(delta);
        }
    }

    void ObserveInitialZero() override {
        Record(0);
    }

private:
    void Record(std::uint64_t delta) {
        Counter_->Add(delta, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
    }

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

class TOtelHistogram : public IHistogram, public NObservability::IWriterHistogram {
public:
    TOtelHistogram(nostd::shared_ptr<metrics::Histogram<double>> histogram, const TLabels& labels)
        : Histogram_(std::move(histogram))
        , Labels_(labels)
    {}

    void Record(double value) override {
        Histogram_->Record(value, MakeAttributes(Labels_), context::RuntimeContext::GetCurrent());
    }

    void RecordMany(const std::vector<double>& values) override {
        RecordBatch(values);
    }

    void RecordBatch(std::span<const double> values) noexcept override {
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
        , State_{std::move(callback), labels}
    {
        Instrument_->AddCallback(&Observe, &State_);
    }

    ~TOtelObservableGauge() override {
        Instrument_->RemoveCallback(&Observe, &State_);
    }

private:
    struct TState {
        IObservableGaugeRegistry::TObservableGaugeCallback Callback;
        TLabels Labels;
    };

    static void Observe(metrics::ObserverResult result, void* opaque) noexcept {
        const auto& state = *static_cast<TState*>(opaque);
        try {
            auto* observer = nostd::get_if<nostd::shared_ptr<metrics::ObserverResultT<double>>>(&result);
            if (observer && *observer) {
                if (const auto value = state.Callback()) {
                    (*observer)->Observe(*value, MakeAttributes(state.Labels));
                }
            }
        } catch (...) {
            // A callback exception must not escape collection.
            return;
        }
    }

    const nostd::shared_ptr<metrics::ObservableInstrument> Instrument_;
    TState State_;
};

template <typename TMeter>
concept CSupportsHistogramBoundaries = requires(TMeter& meter, const std::string& text, const std::vector<double>& buckets) {
    meter.CreateDoubleHistogramWithBoundaries(text, text, text, buckets);
};

template <typename T>
concept CSupportsConcurrentAddView = requires {
    requires T::kSupportsConcurrentAddView;
};

// Stock SDKs without ViewRegistry snapshots must exclude AddView while
// creating instruments. A waiting AddView must not block a nested Create
// from a callback of an admitted reader.
class TLegacyMeterRegistration {
public:
    void lock_shared() {
        std::unique_lock lock(Mutex);
        Changed.wait(lock, [&] { return !AddingView; });
        ++Readers;
    }

    void unlock_shared() {
        const std::lock_guard lock(Mutex);
        if (--Readers == 0) {
            Changed.notify_all();
        }
    }

    void lock() {
        std::unique_lock lock(Mutex);
        Changed.wait(lock, [&] { return Readers == 0 && !AddingView; });
        AddingView = true;
    }

    void unlock() {
        const std::lock_guard lock(Mutex);
        AddingView = false;
        Changed.notify_all();
    }

private:
    std::mutex Mutex;
    std::condition_variable Changed;
    std::size_t Readers = 0;
    bool AddingView = false;
};

std::shared_ptr<TLegacyMeterRegistration> GetLegacyMeterRegistration(metrics::MeterProvider* provider) {
    if constexpr (CSupportsConcurrentAddView<sdk::metrics::ViewRegistry>) {
        return {};
    }
    auto* sdkProvider = dynamic_cast<sdk::metrics::MeterProvider*>(provider);
    if (!sdkProvider) {
        return {};
    }

    struct TRegistrationLocks {
        std::mutex Mutex;
        std::unordered_map<sdk::metrics::MeterProvider*, std::weak_ptr<TLegacyMeterRegistration>> ByProvider;
    };
    // Detached export lanes can still create adapters during static teardown.
    static auto* const locks = new TRegistrationLocks;
    const std::lock_guard lock(locks->Mutex);
    if (const auto it = locks->ByProvider.find(sdkProvider); it != locks->ByProvider.end()) {
        if (auto existing = it->second.lock()) {
            return existing;
        }
    }
    std::erase_if(locks->ByProvider, [](const auto& entry) { return entry.second.expired(); });
    auto registration = std::make_shared<TLegacyMeterRegistration>();
    locks->ByProvider.emplace(sdkProvider, registration);
    return registration;
}

bool HasValidInstrumentMetadata(const std::string& name, const std::string& description, const std::string& unit) {
    const sdk::metrics::InstrumentMetaDataValidator validator;
    return validator.ValidateName(name) && validator.ValidateUnit(unit) && validator.ValidateDescription(description);
}

template <typename TMeter>
auto CreateWriterHistogram(TMeter& meter, const std::string& name, const std::string& description,
    const std::string& unit, const std::vector<double>& buckets)
{
    if constexpr (CSupportsHistogramBoundaries<TMeter>) {
        if (!buckets.empty()) {
            return meter.CreateDoubleHistogramWithBoundaries(name, description, unit, buckets);
        }
    }
    return meter.CreateDoubleHistogram(name, description, unit);
}

class TOtelMetricRegistry : public IMetricRegistry,
                            public NObservability::IWriterCounterRegistry,
                            public NObservability::IWriterHistogramRegistry {
public:
    TOtelMetricRegistry(nostd::shared_ptr<metrics::MeterProvider> meterProvider, nostd::shared_ptr<metrics::Meter> meter)
        : MeterProvider_(std::move(meterProvider))
        , LegacyRegistration_(GetLegacyMeterRegistration(MeterProvider_.get()))
        , Meter_(std::move(meter))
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
            cached = CreateCounter(name, labels, description, unit);
        }
        return cached;
    }

    std::shared_ptr<ICounter> WriterCounter(
        const std::string& name, const TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        return CreateCounter(name, labels, description, unit);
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
            const auto registration = LockLegacyMeterRegistration(name, description, unit);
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
        if (!buckets.empty() && HasValidInstrumentMetadata(name, description, unit)) {
            // Configure the first nonempty bounds even if the wrapper already
            // exists. A subsequent Meter can use this View for the instrument.
            ConfigureHistogramBuckets(name, unit, buckets);
        }
        auto key = MakeKey(name, labels);
        std::lock_guard lock(WrappersLock_);
        auto& cached = Histograms_[key];
        if (!cached) {
            const auto registration = LockLegacyMeterRegistration(name, description, unit);
            auto histogram = Meter_->CreateDoubleHistogram(name, description, unit);
            cached = std::make_shared<TOtelHistogram>(std::move(histogram), labels);
        }
        return cached;
    }

    std::shared_ptr<IHistogram> WriterHistogram(const std::string& name, const std::vector<double>& buckets,
        const TLabels& labels, const std::string& description, const std::string& unit) override
    {
        // The native Meter reuses storage by instrument descriptor. Keep the
        // label-bound wrapper only as long as a Writer owns its handle.
        const auto registration = LockLegacyMeterRegistration(name, description, unit);
        auto* sdkMeter = dynamic_cast<sdk::metrics::Meter*>(Meter_.get());
        auto histogram = sdkMeter ? CreateWriterHistogram(*sdkMeter, name, description, unit, buckets)
                                  : Meter_->CreateDoubleHistogram(name, description, unit);
        return std::make_shared<TOtelHistogram>(std::move(histogram), labels);
    }

protected:
    std::shared_lock<TLegacyMeterRegistration> LockLegacyMeterRegistration(
        const std::string& name, const std::string& description, const std::string& unit) const
    {
        // Invalid metadata is diagnosed before accessing the ViewRegistry.
        if (!LegacyRegistration_ || !HasValidInstrumentMetadata(name, description, unit)) {
            return {};
        }
        return std::shared_lock(*LegacyRegistration_);
    }

    metrics::Meter& GetMeter() const { return *Meter_; }

private:
    std::shared_ptr<ICounter> CreateCounter(
        const std::string& name, const TLabels& labels, const std::string& description, const std::string& unit)
    {
        const auto registration = LockLegacyMeterRegistration(name, description, unit);
        auto counter = Meter_->CreateUInt64Counter(name, description, unit);
        return std::make_shared<TOtelCounter>(std::move(counter), labels);
    }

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
        auto* sdkProvider = dynamic_cast<sdk::metrics::MeterProvider*>(MeterProvider_.get());
        if (!sdkProvider) {
            return;
        }

        {
            const std::lock_guard lock(HistogramViewsLock_);
            if (HistogramViews_.contains(name)) {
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

        const auto registration = LegacyRegistration_ ? std::unique_lock(*LegacyRegistration_)
                                                       : std::unique_lock<TLegacyMeterRegistration>{};
        const std::lock_guard lock(HistogramViewsLock_);
        if (HistogramViews_.insert(name).second) {
            sdkProvider->AddView(std::move(selector), std::move(meterSelector), std::move(view));
        }
    }

    nostd::shared_ptr<metrics::MeterProvider> MeterProvider_;
    const std::shared_ptr<TLegacyMeterRegistration> LegacyRegistration_;
    nostd::shared_ptr<metrics::Meter> Meter_;
    std::unordered_set<std::string> HistogramViews_;
    std::mutex HistogramViewsLock_;
    std::mutex WrappersLock_;
    std::unordered_map<std::string, std::shared_ptr<ICounter>> Counters_;
    std::unordered_map<std::string, std::shared_ptr<IGauge>> Gauges_;
    std::unordered_map<std::string, std::shared_ptr<IHistogram>> Histograms_;
};

class TOtelObservableMetricRegistry final : public TOtelMetricRegistry, public IObservableGaugeRegistry {
public:
    using TOtelMetricRegistry::TOtelMetricRegistry;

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

        try {
            auto instrument = [&] {
                const auto registration = LockLegacyMeterRegistration(name, description, unit);
                return GetMeter().CreateDoubleObservableGauge(name, description, unit);
            }();
            // The public API does not guarantee synchronous removal. The SDK
            // instrument serializes removal with callbacks using their context.
            if (!dynamic_cast<sdk::metrics::ObservableInstrument*>(instrument.get())) {
                return {};
            }
            return std::make_shared<TOtelObservableGauge>(std::move(instrument), std::move(callback), labels);
        } catch (...) {
            return {};
        }
    }
};

} // namespace

std::shared_ptr<IMetricRegistry> CreateOtelMetricRegistry(
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> meterProvider)
{
    auto meter = meterProvider->GetMeter(std::string(NObservability::Meter::kSdkName), GetSdkSemver());
    if (dynamic_cast<sdk::metrics::Meter*>(meter.get())) {
        return std::make_shared<TOtelObservableMetricRegistry>(std::move(meterProvider), std::move(meter));
    }
    return std::make_shared<TOtelMetricRegistry>(std::move(meterProvider), std::move(meter));
}

} // namespace NYdb::NMetrics
