#pragma once

#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>
#include <ydb/public/sdk/cpp/tests/common/fake_metric_registry.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic::NTests {

using NYdb::NTests::TFakeMetricRegistry;
using NYdb::NTests::TFakeObservableGaugeRegistry;

inline constexpr std::string_view ReaderName = "test-reader";

inline const std::string ReceivedMessagesMetric = "ydb.topic.reader.received.messages";
inline const std::string DeliveredMessagesMetric = "ydb.topic.reader.delivered.messages";
inline const std::string CommitQueuedMetric = "ydb.topic.reader.commit.queued";
inline const std::string CommitAcknowledgedMetric = "ydb.topic.reader.commit.acknowledged";
inline const std::string CompressionDurationMetric = "ydb.topic.reader.compression.duration";
inline const std::string ProcessingDurationMetric = "ydb.topic.reader.message.processing.duration";
inline const std::vector<std::string> TopicCounterMetrics{
    ReceivedMessagesMetric,
    DeliveredMessagesMetric,
    CommitQueuedMetric,
    CommitAcknowledgedMetric,
};
inline const std::string ReceivedBytesMetric = "ydb.topic.reader.received.bytes";
inline const std::string SessionErrorsMetric = "ydb.topic.reader.session.errors";

inline const std::string UnitTopic = "/Root/topic";
inline const NMetrics::TLabels UnitTopicLabels{{"topic", UnitTopic}};

class TRecordingMetricRegistry : public TFakeObservableGaugeRegistry {
public:
    std::shared_ptr<NMetrics::ICounter> Counter(const std::string& name, const NMetrics::TLabels& labels,
        const std::string& description, const std::string& unit) override
    {
        auto counter = TFakeMetricRegistry::Counter(name, labels, description, unit);
        if (name.starts_with("ydb.topic.reader.") && OnCounter) {
            return OnCounter(name, counter);
        }
        return counter;
    }

    std::function<std::shared_ptr<NMetrics::ICounter>(const std::string&, std::shared_ptr<NMetrics::ICounter>)> OnCounter;

    std::shared_ptr<NMetrics::IHistogram> Histogram(const std::string& name, const std::vector<double>& buckets,
        const NMetrics::TLabels& labels, const std::string& description, const std::string& unit) override
    {
        ++HistogramRegistrations;
        if (BeforeHistogram) {
            BeforeHistogram();
        }
        auto histogram = TFakeMetricRegistry::Histogram(name, buckets, labels, description, unit);
        if (OnHistogram) {
            return OnHistogram(name, labels, histogram);
        }
        return histogram;
    }

    std::atomic<size_t> HistogramRegistrations = 0;
    std::function<void()> BeforeHistogram;
    std::function<std::shared_ptr<NMetrics::IHistogram>(const std::string&, const NMetrics::TLabels&,
        std::shared_ptr<NMetrics::IHistogram>)> OnHistogram;
};

// Forwards every Add to the registry's counter, then runs a test action. Runs `onDestroy` when the
// holder of the instrument lets it go.
class TCallbackCounter : public NMetrics::ICounter {
public:
    TCallbackCounter(std::shared_ptr<NMetrics::ICounter> counter, std::function<void()> onAdd,
        std::function<void()> onDestroy = [] {})
        : Counter(std::move(counter))
        , OnAdd(std::move(onAdd))
        , OnDestroy(std::move(onDestroy))
    {}

    ~TCallbackCounter() override {
        OnDestroy();
    }

    void Inc() override {
        Add(1);
    }

    void Add(std::uint64_t delta) override {
        Counter->Add(delta);
        OnAdd();
    }

private:
    std::shared_ptr<NMetrics::ICounter> Counter;
    std::function<void()> OnAdd;
    std::function<void()> OnDestroy;
};

// Runs a test action with the number of values of every record, then forwards them to the registry's histogram.
class TCallbackHistogram : public NMetrics::IHistogram {
public:
    TCallbackHistogram(std::shared_ptr<NMetrics::IHistogram> histogram, std::function<void(size_t)> onRecord)
        : Histogram(std::move(histogram))
        , OnRecord(std::move(onRecord))
    {}

    void Record(double value) override {
        OnRecord(1);
        Histogram->Record(value);
    }

    void RecordMany(const std::vector<double>& values) override {
        OnRecord(values.size());
        Histogram->RecordMany(values);
    }

private:
    std::shared_ptr<NMetrics::IHistogram> Histogram;
    std::function<void(size_t)> OnRecord;
};

class TThreadLog {
public:
    void Record() {
        std::lock_guard guard(Lock);
        Threads.insert(std::this_thread::get_id());
        if (NYdbGrpc::IsGRpcCompletionThread()) {
            ++CompletionThreadCalls;
        }
    }

    std::set<std::thread::id> GetThreads() {
        std::lock_guard guard(Lock);
        return Threads;
    }

    std::size_t GetCompletionThreadCalls() {
        std::lock_guard guard(Lock);
        return CompletionThreadCalls;
    }

private:
    std::mutex Lock;
    std::set<std::thread::id> Threads;
    std::size_t CompletionThreadCalls = 0;
};

inline std::int64_t ExportedValue(const TFakeMetricRegistry& registry, const std::string& name,
    const NMetrics::TLabels& labels = UnitTopicLabels)
{
    const auto counter = registry.GetCounter(name, labels);
    return counter ? counter->Get() : 0;
}

inline size_t HistogramCount(const TFakeMetricRegistry& registry, const std::string& name, const NMetrics::TLabels& labels) {
    const auto histogram = registry.GetHistogram(name, labels);
    return histogram ? histogram->Count() : 0;
}

} // namespace NYdb::NTopic::NTests
