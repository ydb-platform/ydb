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
#include <opentelemetry/sdk/metrics/state/attributes_hashmap.h>
#include <opentelemetry/sdk/metrics/state/metric_storage.h>

#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace NYdb::inline Dev::NMetrics {

namespace NTesting {

namespace {
thread_local unsigned ObservableGaugeAllocationFailureStage = 0;
thread_local std::function<void()> ObservableGaugePreparedCallback;
thread_local std::function<void()> ObservableGaugeBeforeRemoveCallback;
thread_local std::function<void()> ObservableGaugeRetirementCallback;
thread_local std::function<void()> ObservableGaugeTerminalCallback;
}

void SetOtelObservableGaugeAllocationFailureForTests(unsigned stage) noexcept {
    ObservableGaugeAllocationFailureStage = stage;
}

void ClearOtelObservableGaugeAllocationFailureForTests() noexcept {
    ObservableGaugeAllocationFailureStage = 0;
}

void MaybeFailOtelObservableGaugeAllocationForTests(unsigned stage) {
    if (ObservableGaugeAllocationFailureStage == stage) {
        ObservableGaugeAllocationFailureStage = 0;
        throw std::bad_alloc();
    }
}

void SetOtelObservableGaugePreparedCallbackForTests(std::function<void()> callback) {
    ObservableGaugePreparedCallback = std::move(callback);
}

void ClearOtelObservableGaugePreparedCallbackForTests() noexcept {
    ObservableGaugePreparedCallback = {};
}

void RunOtelObservableGaugePreparedCallbackForTests() {
    if (ObservableGaugePreparedCallback) {
        ObservableGaugePreparedCallback();
    }
}

void SetOtelObservableGaugeBeforeRemoveCallbackForTests(std::function<void()> callback) {
    ObservableGaugeBeforeRemoveCallback = std::move(callback);
}

void ClearOtelObservableGaugeBeforeRemoveCallbackForTests() noexcept {
    ObservableGaugeBeforeRemoveCallback = {};
}

void RunOtelObservableGaugeBeforeRemoveCallbackForTests() {
    if (ObservableGaugeBeforeRemoveCallback) {
        ObservableGaugeBeforeRemoveCallback();
    }
}

void SetOtelObservableGaugeRetirementCallbackForTests(std::function<void()> callback) {
    ObservableGaugeRetirementCallback = std::move(callback);
}

void ClearOtelObservableGaugeRetirementCallbackForTests() noexcept {
    ObservableGaugeRetirementCallback = {};
}

void RunOtelObservableGaugeRetirementCallbackForTests() {
    if (ObservableGaugeRetirementCallback) {
        ObservableGaugeRetirementCallback();
    }
}

void SetOtelObservableGaugeTerminalCallbackForTests(std::function<void()> callback) {
    ObservableGaugeTerminalCallback = std::move(callback);
}

void ClearOtelObservableGaugeTerminalCallbackForTests() noexcept {
    ObservableGaugeTerminalCallback = {};
}

void RunOtelObservableGaugeTerminalCallbackForTests() {
    if (ObservableGaugeTerminalCallback) {
        ObservableGaugeTerminalCallback();
    }
}

} // namespace NTesting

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

// This state intentionally does not own a registration handle. The OTel SDK
// invokes callbacks under its ObservableRegistry mutex, so a callback must not
// be able to drop the last registration and re-enter RemoveCallback.
class TOtelObservableGaugeState final {
public:
    using TTerminalMeasurements = std::unordered_map<
        sdk::metrics::MetricAttributes,
        double,
        sdk::metrics::AttributeHashGenerator>;

    TOtelObservableGaugeState(IMetricRegistry::TObservableGaugeCallback callback, TLabels labels)
        : Callback_(std::move(callback))
        , Labels_(std::move(labels))
        , TerminalMeasurements_(MakeTerminalMeasurements(Labels_))
    {}

    const TLabels& GetLabels() const noexcept {
        return Labels_;
    }

    const TTerminalMeasurements& GetTerminalMeasurements() const noexcept {
        return TerminalMeasurements_;
    }

    double Invoke() {
        return Callback_ ? Callback_() : 0.0;
    }

    // The bundled SDK serializes Observe and RemoveCallback on one registry
    // mutex. Retire invokes this only after RemoveCallback, then destroys the
    // returned captures after its own accounting flags are released.
    IMetricRegistry::TObservableGaugeCallback Deactivate() noexcept {
        return std::move(Callback_);
    }

private:
    static TTerminalMeasurements MakeTerminalMeasurements(const TLabels& labels) {
        NTesting::MaybeFailOtelObservableGaugeAllocationForTests(3);
        TTerminalMeasurements measurements;
        measurements.emplace(sdk::metrics::MetricAttributes{MakeAttributes(labels)}, 0.0);
        return measurements;
    }

    IMetricRegistry::TObservableGaugeCallback Callback_;
    const TLabels Labels_;
    const TTerminalMeasurements TerminalMeasurements_;
};

void ObserveOtelObservableGauge(metrics::ObserverResult result, void* opaque) noexcept {
    auto* state = static_cast<TOtelObservableGaugeState*>(opaque);
    if (!state) {
        return;
    }

    try {
        // Keep one owned std::function for the registration. Copying it per
        // scrape loses mutable capture state; the bundled OTel registry
        // serializes this invocation with RemoveCallback.
        const double value = state->Invoke();
        if (auto* observer = nostd::get_if<nostd::shared_ptr<metrics::ObserverResultT<double>>>(&result)) {
            if (*observer) {
                (*observer)->Observe(value, MakeAttributes(state->GetLabels()));
            }
        }
    } catch (...) {
        // OTel callbacks cross a noexcept boundary. A metrics failure is
        // fail-open and cannot be allowed to affect application threads.
        return;
    }
}

// AsyncMetricStorage retains a cumulative LastValue point when no later
// callback writes the attributes. The concrete SDK instrument exposes its
// storage, so the final owner writes zero synchronously and can remove its raw
// callback state immediately. This deliberately avoids a terminal callback:
// the observable registry owns raw pointers and has no provider-destruction
// hook on which a wrapper could safely bound such a callback's lifetime.
sdk::metrics::AsyncWritableMetricStorage* GetOtelObservableGaugeStorage(
    const nostd::shared_ptr<metrics::ObservableInstrument>& instrument) noexcept
{
    auto* sdkInstrument = dynamic_cast<sdk::metrics::ObservableInstrument*>(instrument.get());
    if (!sdkInstrument) {
        return nullptr;
    }

    return sdkInstrument->GetMetricStorage();
}

void RecordOtelObservableGaugeTerminalZero(
    const nostd::shared_ptr<metrics::ObservableInstrument>& instrument,
    const TOtelObservableGaugeState::TTerminalMeasurements& measurements) noexcept
{
    auto* storage = GetOtelObservableGaugeStorage(instrument);
    if (!storage) {
        return;
    }

    // The bridge's attributes and zero value were allocated before Prepare().
    // The vendored RecordDouble API is itself noexcept.
    storage->RecordDouble(measurements, {});
}

// A reservation represents only an in-progress registration. Active counts
// contain callbacks that were actually installed in OTel. That distinction is
// required when an old last owner retires while a new construction later
// fails: the old owner remains responsible for recording the final zero.
class TOtelObservableGaugeRetirement final
    : public std::enable_shared_from_this<TOtelObservableGaugeRetirement>
{
public:
    struct TEntry {
        // Committed registrations whose retirement accounting has not yet
        // completed. This includes a callback detached from OTel while it
        // waits for a concurrent creation or terminal writer to finish.
        size_t Active = 0;
        bool Creating = false;
        // The exclusive owner of a committed 1 -> 0 transition holds this
        // through the terminal zero write. Prepare waits for it, so a newer
        // epoch cannot observe before the final zero is complete.
        bool Finishing = false;
    };

    class TReservation final {
    public:
        TReservation(
            std::shared_ptr<TOtelObservableGaugeRetirement> retirement,
            std::shared_ptr<TEntry> entry) noexcept
            : Retirement_(std::move(retirement))
            , Entry_(std::move(entry))
        {}

        TReservation(const TReservation&) = delete;
        TReservation& operator=(const TReservation&) = delete;

        TReservation(TReservation&& other) noexcept
            : Retirement_(std::move(other.Retirement_))
            , Entry_(std::move(other.Entry_))
            , Finished_(other.Finished_)
        {
            other.Finished_ = true;
        }

        ~TReservation() {
            if (Retirement_ && Entry_ && !Finished_) {
                Retirement_->Cancel(Entry_);
            }
        }

        const std::shared_ptr<TEntry>& GetEntry() const noexcept {
            return Entry_;
        }

        void Commit(
            const nostd::shared_ptr<metrics::ObservableInstrument>& instrument,
            TOtelObservableGaugeState* state) noexcept
        {
            Retirement_->Commit(Entry_, instrument, state);
            Finished_ = true;
        }

    private:
        std::shared_ptr<TOtelObservableGaugeRetirement> Retirement_;
        std::shared_ptr<TEntry> Entry_;
        bool Finished_ = false;
    };

    TReservation Prepare(const std::string& key) {
        std::shared_ptr<TEntry> entry;
        {
            std::unique_lock lock(Lock_);
            auto& cached = Entries_[key];
            if (!cached) {
                cached = std::make_shared<TEntry>();
            }
            entry = cached;
            Condition_.wait(lock, [&entry] { return !entry->Creating && !entry->Finishing; });
            entry->Creating = true;
        }
        return TReservation(shared_from_this(), std::move(entry));
    }

    void Cancel(const std::shared_ptr<TEntry>& entry) noexcept {
        if (!entry) {
            return;
        }
        std::lock_guard lock(Lock_);
        entry->Creating = false;
        Condition_.notify_all();
    }

    void Commit(
        const std::shared_ptr<TEntry>& entry,
        const nostd::shared_ptr<metrics::ObservableInstrument>& instrument,
        TOtelObservableGaugeState* state) noexcept
    {
        instrument->AddCallback(&ObserveOtelObservableGauge, state);
        {
            std::lock_guard lock(Lock_);
            ++entry->Active;
            entry->Creating = false;
        }
        Condition_.notify_all();
    }

    void Retire(
        const std::shared_ptr<TEntry>& entry,
        nostd::shared_ptr<metrics::ObservableInstrument> instrument,
        std::unique_ptr<TOtelObservableGaugeState> state) noexcept
    {
        if (!entry || !instrument || !state) {
            if (instrument && state) {
                instrument->RemoveCallback(&ObserveOtelObservableGauge, state.get());
            }
            return;
        }

        NTesting::RunOtelObservableGaugeBeforeRemoveCallbackForTests();
        instrument->RemoveCallback(&ObserveOtelObservableGauge, state.get());
        auto callback = state->Deactivate();
        NTesting::RunOtelObservableGaugeRetirementCallbackForTests();

        bool terminal = false;
        {
            std::unique_lock lock(Lock_);
            Condition_.wait(lock, [&entry] { return !entry->Creating && !entry->Finishing; });
            if (entry->Active) {
                --entry->Active;
                if (!entry->Active) {
                    entry->Finishing = true;
                    terminal = true;
                }
            }
        }
        if (terminal) {
            NTesting::RunOtelObservableGaugeTerminalCallbackForTests();
            RecordOtelObservableGaugeTerminalZero(instrument, state->GetTerminalMeasurements());
            {
                std::lock_guard lock(Lock_);
                entry->Finishing = false;
            }
            Condition_.notify_all();
        }
        callback = {};
    }

    std::mutex Lock_;
    std::condition_variable Condition_;
    std::unordered_map<std::string, std::shared_ptr<TEntry>> Entries_;
};

class TOtelObservableGauge final : public IObservableGauge {
public:
    TOtelObservableGauge(
        nostd::shared_ptr<metrics::ObservableInstrument> instrument,
        std::unique_ptr<TOtelObservableGaugeState> state,
        std::shared_ptr<TOtelObservableGaugeRetirement> retirement,
        const std::shared_ptr<TOtelObservableGaugeRetirement::TEntry>& entry)
        : Instrument_(std::move(instrument))
        , State_(std::move(state))
        , Retirement_(std::move(retirement))
        , Entry_(entry)
    {}

    ~TOtelObservableGauge() override {
        if (Instrument_ && State_) {
            if (Retirement_ && Entry_) {
                Retirement_->Retire(Entry_, Instrument_, std::move(State_));
            } else {
                Instrument_->RemoveCallback(&ObserveOtelObservableGauge, State_.get());
            }
        }
    }

    TOtelObservableGaugeState* GetState() const noexcept {
        return State_.get();
    }

private:
    nostd::shared_ptr<metrics::ObservableInstrument> Instrument_;
    std::unique_ptr<TOtelObservableGaugeState> State_;
    std::shared_ptr<TOtelObservableGaugeRetirement> Retirement_;
    std::shared_ptr<TOtelObservableGaugeRetirement::TEntry> Entry_;
};

class TOtelMetricRegistry : public IMetricRegistry, public ISharedObservableGaugeRegistryProvider {
public:
    TOtelMetricRegistry(nostd::shared_ptr<metrics::MeterProvider> meterProvider)
        : MeterProvider_(std::move(meterProvider))
        , Meter_(MeterProvider_->GetMeter(std::string(NObservability::Meter::kSdkName), GetSdkSemver()))
        , ObservableGaugeRetirement_(std::make_shared<TOtelObservableGaugeRetirement>())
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
        const std::string& unit) override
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
            if (!instrument) {
                return {};
            }
            // The public OTel API does not promise that RemoveCallback waits
            // for an in-flight callback. The bundled SDK implementation does,
            // and also exposes the AsyncMetricStorage needed for terminal
            // zero. Reject unsupported provider instruments rather than make
            // an unprovable lifetime or stale-value promise.
            if (!GetOtelObservableGaugeStorage(instrument)) {
                return {};
            }
            // Build all user-capture-owning state before Prepare(). If an
            // allocation fails here, a capture destructor cannot re-enter a
            // same-key reservation that is still marked as being created.
            auto state = std::make_unique<TOtelObservableGaugeState>(std::move(callback), labels);
            auto reservation = ObservableGaugeRetirement_->Prepare(key);
            NTesting::RunOtelObservableGaugePreparedCallbackForTests();
            // Stage 1 is the one throwing boundary after Prepare(): the
            // registration handle allocation below. State (including terminal
            // attributes and user captures) was already built before Prepare.
            NTesting::MaybeFailOtelObservableGaugeAllocationForTests(1);
            auto result = std::make_shared<TOtelObservableGauge>(
                instrument, std::move(state),
                ObservableGaugeRetirement_, reservation.GetEntry());
            reservation.Commit(instrument, result->GetState());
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
    std::shared_ptr<TOtelObservableGaugeRetirement> ObservableGaugeRetirement_;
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
