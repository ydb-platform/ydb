#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace NYdb::inline Dev::NTopic {

enum class ESessionErrorRetryDecision { Retry, Stop };

// Topic reader counters of the SDK metrics contract.
//
// The reader accumulates values in atomics, often under its own locks. Flush exports
// them to the external registry and must be called only after the reader has released
// its locks and the callback context, so registry code never runs inside the reader.
class TReaderMetrics {
public:
    class TTopic;

    class TCounter {
    public:
        void Add(std::uint64_t count) {
            Pending.fetch_add(count, std::memory_order_relaxed);
        }

    private:
        friend class TTopic;
        friend class TReaderMetrics;

        void Drain() noexcept;

        std::atomic<std::uint64_t> Pending = 0;
        std::shared_ptr<NMetrics::ICounter> Counter;
    };

    class TTopic {
    public:
        TCounter ReceivedMessages;
        TCounter DeliveredMessages;
        TCounter CommitQueued;
        TCounter CommitAcknowledged;

        void Flush();

    private:
        friend class TReaderMetrics;

        TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);
        void RegisterCounters();

        std::shared_ptr<NMetrics::IMetricRegistry> Registry;
        NMetrics::TLabels Labels;
        enum class ERegistration : std::uint8_t { New, Registering, Ready };
        std::atomic<ERegistration> Registration{ERegistration::New};
    };

    // Returns nullptr unless the driver has a metric registry and the reader has a name.
    static std::shared_ptr<TReaderMetrics> Create(
        std::shared_ptr<NMetrics::IMetricRegistry> registry,
        const std::string& endpoint,
        const std::string& database,
        const TReadSessionSettings& settings);

    TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);

    std::shared_ptr<TTopic> GetTopic(const std::string& path);

    void AddReceivedBytes(std::int64_t bytes) noexcept;

    void MarkSessionErrorsTerminal() noexcept;
    void RecordSessionError(ESessionErrorRetryDecision decision, EStatus status) noexcept;

    void Flush();

private:
    class TReaderCounter : public TCounter {
    public:
        template <class TRegister>
        void Flush(TRegister registerCounter) {
            if (Pending.load(std::memory_order_relaxed) == 0) {
                return;
            }
            auto expected = ERegistration::New;
            if (Registration.compare_exchange_strong(expected, ERegistration::Registering)) {
                try {
                    Counter = registerCounter();
                } catch (...) {
                    // Registry failure must not affect the reader.
                }
                Registration.store(ERegistration::Ready, std::memory_order_release);
            } else if (expected == ERegistration::Registering) {
                // The registering thread drains the values accumulated so far.
                return;
            }
            Drain();
        }

    private:
        enum class ERegistration : std::uint8_t { New, Registering, Ready };
        std::atomic<ERegistration> Registration{ERegistration::New};
    };

    std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::TLabels Labels;

    TReaderCounter ReceivedBytes;
    std::atomic<bool> SessionErrorsTerminal{false};
    std::map<std::pair<ESessionErrorRetryDecision, EStatus>, TReaderCounter> SessionErrors;
    std::mutex SessionErrorsLock;

    std::mutex Lock;
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
};

} // namespace NYdb::NTopic
