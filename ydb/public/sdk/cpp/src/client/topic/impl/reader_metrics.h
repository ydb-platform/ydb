#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <util/datetime/base.h>

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

enum class ESessionErrorRetryDecision { Retry, Stop };

// Topic reader metrics of the SDK metrics contract.
//
// Reader threads only record into metrics-owned state. A per-reader timer exports the
// accumulated deltas to the external registry on the client response pool, so registry code
// never runs under a reader lock, inside a LockShared borrow or in the user's call path.
class TReaderMetrics : public std::enable_shared_from_this<TReaderMetrics> {
public:
    static constexpr TDuration ExportPeriod = TDuration::Seconds(1);

    class TCounter {
    public:
        // Any thread, any lock.
        void Add(std::uint64_t count) noexcept {
            Pending.fetch_add(count, std::memory_order_relaxed);
        }

    private:
        friend class TReaderMetrics;

        std::atomic<std::uint64_t> Pending = 0;
        std::shared_ptr<NMetrics::ICounter> Instrument; // export pass only
    };

    class TTopic {
    public:
        TCounter ReceivedMessages;
        TCounter DeliveredMessages;
        TCounter CommitQueued;
        TCounter CommitAcknowledged;

    private:
        friend class TReaderMetrics;

        explicit TTopic(NMetrics::TLabels labels);

        const NMetrics::TLabels Labels;
    };

    // Returns nullptr unless the driver has a metric registry and the reader has a name.
    // Starts the export timer.
    static std::shared_ptr<TReaderMetrics> Create(
        std::shared_ptr<TGRpcConnectionsImpl> connections,
        const std::string& endpoint,
        const std::string& database,
        const TReadSessionSettings& settings);

    TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);

    // Reader threads, under the session lock.
    std::shared_ptr<TTopic> GetTopic(const std::string& path);

    // Reader threads, any lock.
    void AddReceivedBytes(std::int64_t bytes) noexcept;
    void MarkSessionErrorsTerminal() noexcept;
    void RecordSessionError(ESessionErrorRetryDecision decision, EStatus status) noexcept;

    // Requests the final export. Called when the read session is destroyed; any thread.
    void Stop();

    // One export pass. The timer runs it on the response pool; passes never overlap.
    // Tests without a driver call it directly.
    void Export();

private:
    using TSessionErrors = std::map<std::pair<ESessionErrorRetryDecision, EStatus>, TCounter>;

    bool Arm();
    void Tick();
    void Release();
    std::vector<std::shared_ptr<TTopic>> CopyTopics();
    std::vector<TSessionErrors::value_type*> CopySessionErrors(bool pendingOnly);
    NMetrics::TLabels SessionErrorLabels(ESessionErrorRetryDecision decision, EStatus status) const;
    void ExportCounter(TCounter& counter, const NMetrics::TLabels& labels,
        std::string_view name, std::string_view description, std::string_view unit);

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    const NMetrics::TLabels Labels;
    std::shared_ptr<TGRpcConnectionsImpl> Connections; // empty when constructed without Create()

    TCounter ReceivedBytes;
    std::atomic<bool> SessionErrorsTerminal = false;
    std::mutex SessionErrorsLock; // never held across a registry call
    TSessionErrors SessionErrors; // map nodes are stable, so the export pass keeps pointers outside the lock

    std::mutex Lock; // never held across a registry call
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
    NYdbGrpc::IQueueClientContextPtr TimerContext; // current timer; cleared by Stop() or a failed Arm()
    bool Stopped = false;
};

} // namespace NTopic
} // namespace NYdb
