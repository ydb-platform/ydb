#pragma once

#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

// Topic reader metrics of the SDK metrics contract.
//
// The state is shared by everything that can still record: the session and, through TTopic,
// every partition stream, event and handler action.
class TReaderMetrics final
    : public TTopicMetricsSource
    , public std::enable_shared_from_this<TReaderMetrics>
{
public:
    class TTopic final : public TNode {
    public:
        TCounter ReceivedMessages{*this};
        TCounter DeliveredMessages{*this};
        TCounter CommitQueued{*this};
        TCounter CommitAcknowledged{*this};

        // Reader threads, under the session lock. No-ops when the registry has no observable gauges.
        // `replacedId` names the stream this one replaces when the server starts a partition session it
        // has not stopped; that removal and this start are one step for the gauges.
        void StartPartitionAssignment(std::uint64_t incarnationId, std::int64_t committedOffset,
            std::optional<std::uint64_t> replacedId = std::nullopt) noexcept;
        void RemovePartitionAssignment(std::uint64_t incarnationId) noexcept;
        void UpdateCommitOffsetLagMaxRequestedEnd(std::uint64_t incarnationId, std::uint64_t requestedEnd) noexcept;
        void UpdateCommitOffsetLagMaxAcknowledged(std::uint64_t incarnationId, std::int64_t committedOffset) noexcept;

    private:
        friend TReaderMetrics;

        struct TPartitionOffsets {
            std::uint64_t RequestedEnd = 0;
            std::optional<std::uint64_t> Acknowledged;

            std::uint64_t Lag() const noexcept;
        };

        // The only state the gauge callbacks capture. Written under AssignmentLock, read during collection.
        struct TAssignmentSnapshot {
            std::atomic<std::uint64_t> Count = 0;
            std::atomic<std::uint64_t> Lag = 0;
        };

        TTopic(TReaderMetrics& owner, NMetrics::TLabels labels);
        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;
        void ClearPartitionAssignments() noexcept;
        // True when the topic became active or inactive: the next pass registers or releases the gauges.
        bool PublishLocked() noexcept;
        void RemovePartitionAssignmentLocked(std::uint64_t incarnationId) noexcept;
        void UpdatePartitionOffsets(std::uint64_t incarnationId, std::optional<std::uint64_t> requested,
            std::optional<std::uint64_t> acknowledged) noexcept;

        const NMetrics::TLabels Labels;

        std::mutex AssignmentLock; // hooks only: never taken by a pass or a collection
        std::unordered_map<std::uint64_t, TPartitionOffsets> PartitionOffsets;
        std::multiset<std::uint64_t> PartitionLags;
        const std::shared_ptr<TAssignmentSnapshot> Snapshot = std::make_shared<TAssignmentSnapshot>();

        std::shared_ptr<NMetrics::IObservableGauge> CountGauge; // export thread only
        std::shared_ptr<NMetrics::IObservableGauge> LagGauge; // export thread only
    };

    // Returns nullptr unless the driver has a metric registry and the reader has a name, when the
    // driver is stopping, and when out of memory.
    static std::shared_ptr<TReaderMetrics> Create(
        const std::shared_ptr<TGRpcConnectionsImpl>& connections,
        const std::string& endpoint,
        const std::string& database,
        const TReadSessionSettings& settings);

    // Returns nullptr when the exporter is stopping. The last reference retires the state.
    static std::shared_ptr<TReaderMetrics> Create(
        std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry,
        NMetrics::TLabels labels);

    // Reader threads, under the session lock. The result keeps the whole state alive.
    // Returns nullptr when out of memory.
    std::shared_ptr<TTopic> GetTopic(const std::string& path) noexcept;

    // Reader threads, under the session lock: a partition stream of `path` starts. Returns its topic, as GetTopic.
    std::shared_ptr<TTopic> StartPartitionAssignment(const std::string& path, std::uint64_t incarnationId,
        std::int64_t committedOffset, std::optional<std::uint64_t> replacedId) noexcept;

    // Reader threads, under the session lock.
    void ResetPartitionAssignments() noexcept;

    // Reader threads, any lock.
    void AddReceivedBytes(std::int64_t bytes) noexcept;

private:
    class TReceivedBytes final : public TNode {
    public:
        explicit TReceivedBytes(TReaderMetrics& owner) noexcept
            : TNode(owner)
        {
            Enlist();
        }

        TCounter Bytes{*this};

    private:
        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;
    };

    TReaderMetrics(std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);

    std::mutex TopicsLock; // GetTopic and ResetPartitionAssignments only
    std::unordered_map<std::string, std::unique_ptr<TTopic>> Topics;

    TReceivedBytes ReceivedBytes{*this}; // enlists itself: the base is constructed first
};

} // namespace NTopic
} // namespace NYdb
