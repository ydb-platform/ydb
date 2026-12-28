#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

namespace NYdb::NTests {

struct TFakeMetricUpdates {
    void Notify() {
        std::lock_guard lock(Mutex);
        Changed.notify_all();
    }

    std::mutex Mutex;
    std::condition_variable Changed;
};

class TFakeCounter : public NMetrics::IDeltaCounter {
public:
    TFakeCounter() = default;

    explicit TFakeCounter(std::shared_ptr<TFakeMetricUpdates> updates)
        : Updates_(std::move(updates))
    {}

    void Inc() override {
        Count_.fetch_add(1, std::memory_order_relaxed);
        IncCalls_.fetch_add(1, std::memory_order_relaxed);
        NotifyChanged();
    }

    void Add(std::uint64_t delta) override {
        if (delta == 0) {
            return;
        }
        Count_.fetch_add(static_cast<int64_t>(delta), std::memory_order_relaxed);
        AddCalls_.fetch_add(1, std::memory_order_relaxed);
        NotifyChanged();
    }

    int64_t Get() const {
        return Count_.load(std::memory_order_relaxed);
    }

    std::uint64_t IncCalls() const {
        return IncCalls_.load(std::memory_order_relaxed);
    }

    std::uint64_t AddCalls() const {
        return AddCalls_.load(std::memory_order_relaxed);
    }

private:
    void NotifyChanged() {
        if (Updates_) {
            Updates_->Notify();
        }
    }

    const std::shared_ptr<TFakeMetricUpdates> Updates_;
    std::atomic<int64_t> Count_{0};
    std::atomic<std::uint64_t> IncCalls_{0};
    std::atomic<std::uint64_t> AddCalls_{0};
};

class TFakeHistogram : public NMetrics::IHistogram {
public:
    explicit TFakeHistogram(std::shared_ptr<TFakeMetricUpdates> updates)
        : Updates_(std::move(updates))
    {}

    void Record(double value) override {
        {
            std::lock_guard lock(Mutex_);
            Values_.push_back(value);
            ++RecordCalls_;
        }
        Updates_->Notify();
    }

    void RecordMany(const std::vector<double>& values) override {
        if (values.empty()) {
            return;
        }
        {
            std::lock_guard lock(Mutex_);
            Values_.insert(Values_.end(), values.begin(), values.end());
            ++RecordManyCalls_;
        }
        Updates_->Notify();
    }

    std::vector<double> GetValues() const {
        std::lock_guard lock(Mutex_);
        return Values_;
    }

    size_t Count() const {
        std::lock_guard lock(Mutex_);
        return Values_.size();
    }

    std::uint64_t RecordCalls() const {
        std::lock_guard lock(Mutex_);
        return RecordCalls_;
    }

    std::uint64_t RecordManyCalls() const {
        std::lock_guard lock(Mutex_);
        return RecordManyCalls_;
    }

private:
    const std::shared_ptr<TFakeMetricUpdates> Updates_;
    mutable std::mutex Mutex_;
    std::vector<double> Values_;
    std::uint64_t RecordCalls_ = 0;
    std::uint64_t RecordManyCalls_ = 0;
};

class TFakeGauge : public NMetrics::IGauge {
public:
    explicit TFakeGauge(std::shared_ptr<TFakeMetricUpdates> updates)
        : Updates_(std::move(updates))
    {}

    void Add(double delta) override {
        {
            std::lock_guard lock(Mutex_);
            Value_ += delta;
        }
        Updates_->Notify();
    }

    void Set(double value) override {
        {
            std::lock_guard lock(Mutex_);
            Value_ = value;
        }
        Updates_->Notify();
    }

    double Get() const {
        std::lock_guard lock(Mutex_);
        return Value_;
    }

private:
    const std::shared_ptr<TFakeMetricUpdates> Updates_;
    mutable std::mutex Mutex_;
    double Value_ = 0.0;
};

struct TMetricKey {
    std::string Name;
    NMetrics::TLabels Labels;

    bool operator==(const TMetricKey& other) const = default;
    bool operator<(const TMetricKey& other) const {
        if (Name != other.Name) return Name < other.Name;
        return Labels < other.Labels;
    }
};

class TFakeMetricRegistry : public NMetrics::IMetricRegistry {
public:
    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name
        , const NMetrics::TLabels& labels
        , const std::string& /*description*/
        , const std::string& /*unit*/
    ) override {
        std::lock_guard lock(Mutex_);
        auto key = TMetricKey{name, labels};
        auto it = Counters_.find(key);
        if (it != Counters_.end()) {
            return it->second;
        }
        auto counter = std::make_shared<TFakeCounter>(Updates_);
        Counters_[key] = counter;
        return counter;
    }

    std::shared_ptr<NMetrics::IGauge> Gauge(const std::string& name
        , const NMetrics::TLabels& labels
        , const std::string& /*description*/
        , const std::string& /*unit*/
    ) override {
        std::lock_guard lock(Mutex_);
        auto key = TMetricKey{name, labels};
        auto it = Gauges_.find(key);
        if (it != Gauges_.end()) {
            return it->second;
        }
        auto gauge = std::make_shared<TFakeGauge>(Updates_);
        Gauges_[key] = gauge;
        return gauge;
    }

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name
        , const std::vector<double>& /*buckets*/
        , const NMetrics::TLabels& labels
        , const std::string& /*description*/
        , const std::string& /*unit*/
    ) override {
        std::lock_guard lock(Mutex_);
        auto key = TMetricKey{name, labels};
        auto it = Histograms_.find(key);
        if (it != Histograms_.end()) {
            return it->second;
        }
        auto histogram = std::make_shared<TFakeHistogram>(Updates_);
        Histograms_[key] = histogram;
        return histogram;
    }

    std::shared_ptr<TFakeCounter> GetCounter(const std::string& name, const NMetrics::TLabels& labels = {}) const {
        std::lock_guard lock(Mutex_);
        auto it = Counters_.find(TMetricKey{name, labels});
        return it != Counters_.end() ? it->second : nullptr;
    }

    // Waits until `predicate` holds, re-checking it whenever a metric changes; false on timeout.
    bool WaitUntil(const std::function<bool()>& predicate,
        std::chrono::seconds timeout = std::chrono::seconds(30)) const
    {
        std::unique_lock lock(Updates_->Mutex);
        return Updates_->Changed.wait_for(lock, timeout, predicate);
    }

    // Waits until the counter is registered and holds at least `value`; false on timeout.
    bool WaitCounter(const std::string& name, const NMetrics::TLabels& labels, int64_t value,
        std::chrono::seconds timeout = std::chrono::seconds(30)) const
    {
        return WaitUntil([&] {
            const auto counter = GetCounter(name, labels);
            return counter && counter->Get() >= value;
        }, timeout);
    }

    std::shared_ptr<TFakeHistogram> GetHistogram(const std::string& name, const NMetrics::TLabels& labels = {}) const {
        std::lock_guard lock(Mutex_);
        auto it = Histograms_.find(TMetricKey{name, labels});
        return it != Histograms_.end() ? it->second : nullptr;
    }

    std::shared_ptr<TFakeGauge> GetGauge(const std::string& name, const NMetrics::TLabels& labels = {}) const {
        std::lock_guard lock(Mutex_);
        auto it = Gauges_.find(TMetricKey{name, labels});
        return it != Gauges_.end() ? it->second : nullptr;
    }

protected:
    const std::shared_ptr<TFakeMetricUpdates> Updates_ = std::make_shared<TFakeMetricUpdates>();

private:
    mutable std::mutex Mutex_;
    std::map<TMetricKey, std::shared_ptr<TFakeCounter>> Counters_;
    std::map<TMetricKey, std::shared_ptr<TFakeGauge>> Gauges_;
    std::map<TMetricKey, std::shared_ptr<TFakeHistogram>> Histograms_;
};

class TFakeObservableGaugeRegistry : public TFakeMetricRegistry, public NMetrics::IObservableGaugeRegistry {
    using TKey = std::pair<std::string, NMetrics::TLabels>;
    using TGauges = std::multimap<TKey, TObservableGaugeCallback>;

    struct TState {
        std::mutex Lock;
        TGauges Gauges;
        std::function<void()> OnRemoved;
    };

    struct TRegistration : NMetrics::IObservableGauge {
        TRegistration(std::shared_ptr<TState> state, std::shared_ptr<TFakeMetricUpdates> updates)
            : State(std::move(state))
            , Updates(std::move(updates))
        {}

        ~TRegistration() override {
            if (Entry) {
                std::lock_guard guard(State->Lock);
                State->Gauges.erase(*Entry);
            }
            Updates->Notify();
            if (State->OnRemoved) {
                State->OnRemoved();
            }
        }

        std::shared_ptr<TState> State;
        std::shared_ptr<TFakeMetricUpdates> Updates;
        std::optional<TGauges::iterator> Entry;
    };

public:
    std::shared_ptr<NMetrics::IObservableGauge> ObservableGauge(
        const std::string& name, TObservableGaugeCallback callback, const NMetrics::TLabels& labels,
        const std::string&, const std::string&) override
    {
        if (OnGauge) {
            OnGauge(name);
        }
        if (RefuseGauges) {
            return nullptr;
        }
        auto registration = std::make_shared<TRegistration>(State, Updates_);
        {
            std::lock_guard guard(State->Lock);
            registration->Entry = State->Gauges.emplace(TKey{name, labels}, std::move(callback));
        }
        Updates_->Notify();
        return registration;
    }

    bool HasGauge(const std::string& name, const NMetrics::TLabels& labels) {
        std::lock_guard guard(State->Lock);
        return State->Gauges.contains(TKey{name, labels});
    }

    std::optional<double> Observe(const std::string& name, const NMetrics::TLabels& labels) {
        std::lock_guard guard(State->Lock);
        auto [begin, end] = State->Gauges.equal_range(TKey{name, labels});
        for (; begin != end; ++begin) {
            if (auto value = begin->second()) {
                return value;
            }
        }
        return std::nullopt;
    }

    // Set before the registry is shared with a driver.
    void OnGaugeRemoved(std::function<void()> callback) {
        State->OnRemoved = std::move(callback);
    }

    std::function<void(const std::string&)> OnGauge; // runs first: a throw registers nothing
    bool RefuseGauges = false; // ObservableGauge() returns null, as from a registry that cannot observe gauges

private:
    const std::shared_ptr<TState> State = std::make_shared<TState>();
};

} // namespace NYdb::NTests
