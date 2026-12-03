#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace NYdb::inline Dev::NTopic {

// Topic reader counters of the SDK metrics contract.
//
// The reader accumulates values in atomics, often under its own locks, and marks the topic
// dirty. One scheduled task per reader exports the dirty topics on the driver's client
// threads, so registry code never runs under reader locks or on gRPC network threads.
class TReaderMetrics : public std::enable_shared_from_this<TReaderMetrics> {
public:
    // Runs the task on a driver client thread or drops it when the driver is gone.
    using TScheduler = std::function<void(std::function<void()>)>;

    class TTopic;

    class TCounter {
    public:
        void Add(std::uint64_t count) {
            Pending.fetch_add(count, std::memory_order_relaxed);
        }

    private:
        friend class TTopic;

        std::atomic<std::uint64_t> Pending = 0;
        std::shared_ptr<NMetrics::ICounter> Counter;
    };

    class TTopic : public std::enable_shared_from_this<TTopic> {
    public:
        TCounter ReceivedMessages;
        TCounter DeliveredMessages;
        TCounter CommitQueued;
        TCounter CommitAcknowledged;

        void ScheduleFlush();

    private:
        friend class TReaderMetrics;

        TTopic(std::weak_ptr<TReaderMetrics> owner, NMetrics::TLabels labels);

        void Flush(NMetrics::IMetricRegistry& registry);
        bool Register(NMetrics::IMetricRegistry& registry);

        std::weak_ptr<TReaderMetrics> Owner;
        NMetrics::TLabels Labels;
        std::atomic<bool> Dirty = false;
        std::atomic<bool> Registering = false;
        std::atomic<bool> Registered = false;
    };

    // Returns nullptr unless the driver has a metric registry and the reader has a name.
    static std::shared_ptr<TReaderMetrics> Create(
        std::shared_ptr<NMetrics::IMetricRegistry> registry,
        const std::string& endpoint,
        const std::string& database,
        const TReadSessionSettings& settings,
        TScheduler scheduler);

    TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, TScheduler scheduler);

    std::shared_ptr<TTopic> GetTopic(const std::string& path);

private:
    void ScheduleFlush(std::shared_ptr<TTopic> topic);
    void Flush();

    std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::TLabels Labels;
    TScheduler Scheduler;

    std::mutex Lock;
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
    std::vector<std::shared_ptr<TTopic>> DirtyTopics;
    bool FlushScheduled = false;
};

} // namespace NYdb::NTopic
