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

namespace NYdb::inline Dev::NTopic {

// Topic reader counters of the SDK metrics contract.
//
// The reader accumulates values in atomics, often under its own locks. Values reach the
// external registry only from Flush, which read callbacks call after the reader has released
// its locks and the callback context, or from a flush scheduled on a driver thread. Registry
// code therefore never runs inside the reader.
class TReaderMetrics {
public:
    // Runs the callback on a driver thread; `false` means the driver is stopping.
    using TScheduler = std::function<void(std::function<void(bool)>)>;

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

        TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, TScheduler scheduler);

        void Flush();
        bool Register();

        std::shared_ptr<NMetrics::IMetricRegistry> Registry;
        NMetrics::TLabels Labels;
        TScheduler Scheduler;
        std::atomic<bool> Registering = false;
        std::atomic<bool> Registered = false;
        std::atomic<bool> FlushScheduled = false;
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

    void Flush();

private:
    std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::TLabels Labels;
    TScheduler Scheduler;

    std::mutex Lock;
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
};

} // namespace NYdb::NTopic
