#pragma once

#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/datetime/base.h>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests::NWriterMetricsTests {

using NYdb::NTests::TFakeMetricRegistry;

inline constexpr auto Timeout = TDuration::Seconds(30);

inline const std::string SendingMessages = "ydb.topic.writer.sending.messages";
inline const std::string SendingBytes = "ydb.topic.writer.sending.bytes";
inline const std::string WrittenMessages = "ydb.topic.writer.written.messages";
inline const std::string SessionErrors = "ydb.topic.writer.session.errors";

inline NMetrics::TLabels WriterLabels(const std::string& topic, const std::string& name) {
    return {{"topic", topic}, {"writer.name", name}};
}

inline NMetrics::TLabels ErrorLabels(const std::string& topic, const std::string& name, const std::string& decision,
    const std::string& status, const std::string& errorType)
{
    auto labels = WriterLabels(topic, name);
    labels.emplace("retry_decision", decision);
    labels.emplace("status_code", status);
    labels.emplace("error.type", errorType);
    return labels;
}

struct TRegistration {
    std::string Name;
    NMetrics::TLabels Labels;
    std::string Unit;
    std::thread::id Thread;
};

class TWriterRegistry final : public TFakeMetricRegistry {
public:
    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        auto counter = TFakeMetricRegistry::Counter(name, labels, description, unit);
        if (Register(name, labels, unit) && OnCounter) {
            return OnCounter(name, std::move(counter));
        }
        return counter;
    }

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        auto histogram = TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
        if (Register(name, labels, unit) && OnHistogram) {
            return OnHistogram(name, std::move(histogram));
        }
        return histogram;
    }

    std::vector<TRegistration> GetRegistrations() {
        std::lock_guard guard(Lock);
        return Registrations;
    }

    size_t CountRegistrations(const std::string& name) {
        size_t count = 0;
        for (const auto& registration : GetRegistrations()) {
            count += registration.Name == name;
        }
        return count;
    }

    std::function<std::shared_ptr<NMetrics::ICounter>(const std::string&, std::shared_ptr<NMetrics::ICounter>)> OnCounter;
    std::function<std::shared_ptr<NMetrics::IHistogram>(const std::string&, std::shared_ptr<NMetrics::IHistogram>)> OnHistogram;

private:
    // Records the registration of a writer instrument; false for any other instrument.
    bool Register(const std::string& name, const NMetrics::TLabels& labels, const std::string& unit) {
        if (!name.starts_with("ydb.topic.writer.")) {
            return false;
        }
        std::lock_guard guard(Lock);
        Registrations.push_back({name, labels, unit, std::this_thread::get_id()});
        return true;
    }

    std::mutex Lock;
    std::vector<TRegistration> Registrations;
};

// The published total; -1 when the instrument was never registered.
inline std::int64_t Value(const TFakeMetricRegistry& registry, const std::string& name, const NMetrics::TLabels& labels) {
    const auto counter = registry.GetCounter(name, labels);
    return counter ? counter->Get() : -1;
}

} // namespace NYdb::NTopic::NTests::NWriterMetricsTests
