#pragma once

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests::NReaderBufferMetricsTests {

inline constexpr auto CountName = "ydb.topic.reader.local_buffer.messages";
inline constexpr auto AgeName = "ydb.topic.reader.local_buffer.message_age.max";
inline constexpr auto CreditName = "ydb.topic.reader.credit_balance_bytes";
inline constexpr auto Wait = TDuration::Seconds(10);
using TClock = std::chrono::steady_clock;

// Logs every Set of an up-down gauge with the registration it went through, fails the next Sets of a value to a
// series on request, and fails the test on Add: the buffer publishes absolute values only.
class TSetLogRegistry final : public NYdb::NTests::TFakeObservableGaugeRegistry {
public:
    struct TSet {
        std::string Name;
        NMetrics::TLabels Labels;
        size_t Registration; // one per Gauge() call
        double Value;
        bool Failed;
    };

private:
    struct TLog {
        std::mutex Lock;
        std::vector<TSet> Sets;
        std::map<std::pair<std::string, double>, int> FailNext;
        std::map<std::string, int> Requests;
        std::set<std::string> Refused;
        size_t Registrations = 0;
    };

    class TLoggedGauge final : public NMetrics::IGauge {
    public:
        TLoggedGauge(TSet key, std::shared_ptr<TLog> log, std::shared_ptr<NYdb::NTests::TFakeMetricUpdates> updates,
            std::function<void(const std::string&, double)> onSet)
            : Key(std::move(key))
            , Log(std::move(log))
            , Updates(std::move(updates))
            , OnSet(std::move(onSet))
        {}

        void Set(double value) override {
            auto set = Key;
            set.Value = value;
            {
                std::lock_guard guard(Log->Lock);
                auto& failNext = Log->FailNext[{Key.Name, value}];
                set.Failed = failNext > 0;
                if (set.Failed) {
                    --failNext;
                }
                Log->Sets.push_back(set);
            }
            Updates->Notify();
            if (OnSet) {
                OnSet(Key.Name, value);
            }
            if (set.Failed) {
                throw std::runtime_error("Set failed");
            }
        }

        void Add(double) override {
            UNIT_FAIL("Expected an absolute Set");
        }

    private:
        const TSet Key;
        const std::shared_ptr<TLog> Log;
        const std::shared_ptr<NYdb::NTests::TFakeMetricUpdates> Updates;
        const std::function<void(const std::string&, double)> OnSet;
    };

    // Not an IDeltaCounter: the exporter charges its Add one unit of the turn per message.
    class TPerMessageCounter final : public NMetrics::ICounter {
    public:
        void Inc() override {}
    };

public:
    // Counters are not logged; a test spends a turn of the exporter with one.
    std::shared_ptr<NMetrics::ICounter> Counter(
        const std::string&, const NMetrics::TLabels&, const std::string&, const std::string&) override
    {
        return std::make_shared<TPerMessageCounter>();
    }

    std::shared_ptr<NMetrics::IGauge> Gauge(
        const std::string& name, const NMetrics::TLabels& labels, const std::string&, const std::string&) override
    {
        if (OnGaugeRequest) {
            OnGaugeRequest(name);
        }
        std::lock_guard guard(Log_->Lock);
        ++Log_->Requests[name];
        if (Log_->Refused.contains(name)) {
            return nullptr;
        }
        return std::make_shared<TLoggedGauge>(TSet{name, labels, ++Log_->Registrations, 0, false}, Log_, Updates_, OnSet);
    }

    std::vector<TSet> Sets(const std::string& name) const {
        std::lock_guard guard(Log_->Lock);
        std::vector<TSet> sets;
        std::copy_if(Log_->Sets.begin(), Log_->Sets.end(), std::back_inserter(sets),
            [&](const TSet& set) { return set.Name == name; });
        return sets;
    }

    int Requests(const std::string& name) const {
        std::lock_guard guard(Log_->Lock);
        const auto it = Log_->Requests.find(name);
        return it == Log_->Requests.end() ? 0 : it->second;
    }

    void FailNextSets(const std::string& name, double value, int count) {
        std::lock_guard guard(Log_->Lock);
        Log_->FailNext[{name, value}] = count;
    }

    // Set before the registry is shared.
    void Refuse(const std::string& name) {
        Log_->Refused.insert(name);
    }

    // Runs after each Set is logged. Set before the registry is shared.
    std::function<void(const std::string&, double)> OnSet;
    // Runs first in each Gauge() call: a throw registers nothing. Set before the registry is shared.
    std::function<void(const std::string&)> OnGaugeRequest;

private:
    const std::shared_ptr<TLog> Log_ = std::make_shared<TLog>();
};

// The value the registry got last for a series; nullopt while it got none.
inline std::optional<double> Published(const TSetLogRegistry& registry, const std::string& name, const NMetrics::TLabels& labels) {
    std::optional<double> value;
    for (const auto& set : registry.Sets(name)) {
        if (set.Labels == labels && !set.Failed) {
            value = set.Value;
        }
    }
    return value;
}

inline void CheckAge(const std::shared_ptr<TSetLogRegistry>& registry, const NMetrics::TLabels& labels,
    TClock::time_point earliest, TClock::time_point latest)
{
    const auto before = TClock::now();
    const auto age = registry->Observe(AgeName, labels);
    const auto after = TClock::now();
    UNIT_ASSERT(age);
    UNIT_ASSERT(*age >= std::chrono::duration<double>(before - latest).count());
    UNIT_ASSERT(*age <= std::chrono::duration<double>(after - earliest).count());
}

} // namespace NYdb::NTopic::NTests::NReaderBufferMetricsTests
