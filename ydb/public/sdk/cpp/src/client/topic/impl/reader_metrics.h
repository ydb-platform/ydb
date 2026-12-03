#pragma once

#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>

namespace NYdb::inline Dev::NTopic {

// Topic reader metrics of the SDK metrics contract.
//
// Gauge registration is enabled only at the Flush after releasing LockShared.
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

        std::atomic<std::uint64_t> Pending = 0;
        std::shared_ptr<NMetrics::ICounter> Counter;
    };

    class TTopic {
    public:
        TCounter ReceivedMessages;
        TCounter DeliveredMessages;
        TCounter CommitQueued;
        TCounter CommitAcknowledged;

        ~TTopic();
        void Flush(bool allowGaugeRegistryCalls = false, bool flushReaderBuffer = false);
        void OnMessagesReceived(std::uint64_t incarnationId, std::uint64_t firstOffset, std::uint64_t endOffset,
            std::uint64_t count, std::uint64_t skipped) noexcept;
        void OnMessagesDelivered(const TReadSessionEvent::TDataReceivedEvent& event);
        void StartPartitionAssignment(std::uint64_t incarnationId, std::int64_t committedOffset,
            std::optional<std::uint64_t> replaced = std::nullopt) noexcept;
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

        struct TAssignmentSnapshot {
            std::atomic<std::uint64_t> Epoch = 0;
            std::atomic<std::uint64_t> Count = 0;
            std::atomic<std::uint64_t> Lag = 0;
        };

        std::mutex AssignmentLock;
        const std::shared_ptr<const std::atomic<std::uint64_t>> AssignmentsEpoch;
        const std::shared_ptr<TAssignmentSnapshot> AssignmentSnapshot = std::make_shared<TAssignmentSnapshot>();
        std::uint64_t AssignmentEpoch = 0;
        std::unordered_map<std::uint64_t, TPartitionOffsets> PartitionOffsets;
        std::multiset<std::uint64_t> PartitionLags;

        enum class EGaugeFlush { Idle, Flushing, Pending };
        std::atomic<EGaugeFlush> GaugeFlush{EGaugeFlush::Idle};
        bool GaugeRegistrationAttempted = false;

        TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels,
            std::shared_ptr<const std::atomic<std::uint64_t>> assignmentsEpoch,
            std::weak_ptr<TReaderBufferMetrics> buffer);
        void RegisterCounters();
        void FlushPartitionAssignments(bool allowGaugeRegistryCalls) noexcept;
        bool PublishPartitionAssignments() noexcept;
        void UpdateAssignmentGaugeRegistration(bool active) noexcept;
        void RemovePartitionAssignmentLocked(std::uint64_t incarnationId) noexcept;
        void UpdatePartitionOffsets(std::uint64_t incarnationId, std::optional<std::uint64_t> requested,
            std::optional<std::uint64_t> acknowledged) noexcept;

        std::shared_ptr<NMetrics::IMetricRegistry> Registry;
        NMetrics::TLabels Labels;
        std::weak_ptr<TReaderBufferMetrics> Buffer;
        std::shared_ptr<NMetrics::IObservableGauge> CountRegistration;
        std::shared_ptr<NMetrics::IObservableGauge> LagRegistration;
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

    void Flush(bool allowGaugeRegistryCalls = false);
    void ResetPartitionAssignments() noexcept;
    void MarkPartitionAssignmentsTerminal() noexcept;

    TReaderBufferMetrics& GetBufferMetrics() noexcept {
        return *Buffer;
    }

private:
    std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::TLabels Labels;
    std::shared_ptr<TReaderBufferMetrics> Buffer;

    const std::shared_ptr<std::atomic<std::uint64_t>> AssignmentsEpoch =
        std::make_shared<std::atomic<std::uint64_t>>(0);
    std::mutex Lock;
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
};

} // namespace NYdb::NTopic
