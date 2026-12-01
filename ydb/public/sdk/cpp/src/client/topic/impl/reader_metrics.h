#pragma once

#include "reader_buffer_metrics.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>

namespace NYdb::inline Dev::NTopic {

class TPartitionAssignmentSeriesSnapshot;
class TPartitionAssignmentSeries;

// Topic reader metrics of the SDK metrics contract.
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
        void Flush();
        void StartPartitionAssignment(std::uint64_t incarnationId, std::int64_t committedOffset) noexcept;
        void RemovePartitionAssignment(std::uint64_t incarnationId) noexcept;
        void UpdateCommitOffsetLagMaxRequestedEnd(std::uint64_t incarnationId, std::uint64_t requestedEnd) noexcept;
        void UpdateCommitOffsetLagMaxAcknowledged(std::uint64_t incarnationId, std::int64_t committedOffset) noexcept;
        void MarkPartitionAssignmentsTerminal() noexcept;

    private:
        friend class TReaderMetrics;
        friend class TPartitionAssignmentSeriesSnapshot;

        struct TPartitionOffsets {
            std::uint64_t RequestedEnd;
            std::uint64_t Acknowledged;
        };

        std::mutex AssignmentLock;
        std::unordered_map<std::uint64_t, TPartitionOffsets> PartitionOffsets;
        std::uint64_t AssignmentCount = 0;
        bool HadAssignment = false;
        bool AssignmentRegistrationStarted = false;
        bool AssignmentTerminal = false;
        bool LagAvailable = true;
        // Linked only while this owner holds its series alive.
        std::shared_ptr<TPartitionAssignmentSeries> AssignmentSeries;
        TTopic* PreviousAssignmentContributor = nullptr;
        TTopic* NextAssignmentContributor = nullptr;

        TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);
        void RegisterCounters();
        void RegisterPartitionAssignment() noexcept;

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

    void Flush();
    void MarkPartitionAssignmentsTerminal() noexcept;

    TReaderBufferMetrics& GetBufferMetrics() noexcept {
        return Buffer;
    }

private:
    std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::TLabels Labels;
    TReaderBufferMetrics Buffer;

    std::mutex Lock;
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
};

} // namespace NYdb::NTopic
