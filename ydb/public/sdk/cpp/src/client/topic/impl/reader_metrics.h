#pragma once

#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <util/datetime/base.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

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

        // Reader threads, when data leaves a partition queue. `response` is the data's TDataDecompressionInfo.
        void OnMessagesTaken(const void* response,
            const std::vector<TReadSessionEvent::TDataReceivedEvent::TCompressedMessage>& compressedMessages,
            std::uint64_t messagesTaken) noexcept;

        // Reader threads, under the session lock. No-ops when the registry has no observable gauges.
        // A partition session renewed by the server keeps its id; `renewed` is the topic of the session it replaces.
        void StartPartitionAssignment(std::uint64_t incarnationId, std::int64_t committedOffset,
            TTopic* renewed = nullptr) noexcept;
        void RemovePartitionAssignment(std::uint64_t incarnationId) noexcept;
        void UpdateCommitOffsetLagMaxRequestedEnd(std::uint64_t incarnationId, std::uint64_t requestedEnd) noexcept;
        void UpdateCommitOffsetLagMaxAcknowledged(std::uint64_t incarnationId, std::int64_t committedOffset) noexcept;

    private:
        friend class TReaderMetrics;

        struct TPartitionOffsets {
            std::uint64_t RequestedEnd = 0;
            std::optional<std::uint64_t> Acknowledged;

            std::uint64_t Lag() const noexcept;
        };

        // Written under AssignmentLock by the hooks, read by the gauge callbacks during collection.
        struct TAssignmentSnapshot {
            std::atomic<std::uint64_t> Count = 0;
            std::atomic<std::uint64_t> Lag = 0;
        };

        TTopic(NMetrics::TLabels labels, bool trackAssignments, std::shared_ptr<TReaderBufferMetrics> buffer);
        void ClearPartitionAssignments() noexcept;
        void PublishLocked() noexcept;
        void RemovePartitionAssignmentLocked(std::uint64_t incarnationId) noexcept;
        void UpdatePartitionOffsets(std::uint64_t incarnationId, std::optional<std::uint64_t> requested,
            std::optional<std::uint64_t> acknowledged) noexcept;

        const NMetrics::TLabels Labels;
        const bool TrackAssignments;
        const std::shared_ptr<TReaderBufferMetrics> Buffer;

        std::mutex AssignmentLock; // never held across a registry call
        std::unordered_map<std::uint64_t, TPartitionOffsets> PartitionOffsets;
        std::multiset<std::uint64_t> PartitionLags;
        const std::shared_ptr<TAssignmentSnapshot> Snapshot = std::make_shared<TAssignmentSnapshot>();

        std::shared_ptr<NMetrics::IObservableGauge> CountGauge; // export pass only
        std::shared_ptr<NMetrics::IObservableGauge> LagGauge; // export pass only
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
    void ResetPartitionAssignments() noexcept;

    TReaderBufferMetrics& GetBufferMetrics() noexcept {
        return *Buffer;
    }

    // Requests the final export. Called when the read session is destroyed; any thread.
    void Stop();

    // One export pass. The timer runs it on the response pool; passes never overlap.
    // Tests without a driver call it directly.
    void Export();

private:
    bool Arm();
    void Tick();
    void Release();
    std::vector<std::shared_ptr<TTopic>> CopyTopics();
    void ExportCounter(TCounter& counter, const NMetrics::TLabels& labels,
        std::string_view name, std::string_view description, std::string_view unit);
    void ExportGauges(TTopic& topic);
    void RegisterGauge(const TTopic& topic, std::shared_ptr<NMetrics::IObservableGauge>& gauge, bool lag,
        std::string_view name, std::string_view description, std::string_view unit);

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::IObservableGaugeRegistry* const GaugeRegistry; // owned by Registry; null without observable gauges
    const NMetrics::TLabels Labels;
    const std::shared_ptr<TReaderBufferMetrics> Buffer;
    std::shared_ptr<TGRpcConnectionsImpl> Connections; // empty when constructed without Create()

    std::mutex Lock; // never held across a registry call
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
    NYdbGrpc::IQueueClientContextPtr TimerContext; // current timer; cleared by Stop() or a failed Arm()
    bool Stopped = false;
};

} // namespace NTopic
} // namespace NYdb
