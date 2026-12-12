#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_exporter.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

class TReaderBufferMetrics;

enum class ESessionErrorRetryDecision { Retry, Stop };

// Topic reader metrics of the SDK metrics contract.
//
// Reader and user threads only record into this state and mark what changed. The export thread
// of the driver publishes it, so registry code never runs under a reader lock, inside a
// LockShared borrow, on a gRPC or executor thread, or in the user's call path.
//
// The state is shared by everything that can still record: the session and, through TTopic,
// every partition stream, event and handler action. While the driver runs, the export thread
// deletes it after the last of them is gone. When the driver stops, the export thread publishes
// it one last time and takes its registry objects away; what is left is plain memory that the
// last holder frees.
class TReaderMetrics final
    : public NObservability::TMetricExporter::TSource
    , public std::enable_shared_from_this<TReaderMetrics>
{
public:
    class TCounter;

    // Instruments that are published together. A pass visits only the nodes marked since the last
    // one. A node lives at least as long as its owner.
    class TNode {
    public:
        virtual ~TNode() = default;

        // Any thread, any lock. One atomic load when the node is already marked.
        void MarkDirty() noexcept {
            if (!Dirty.load()) {
                Owner.Schedule(*this);
            }
        }

    protected:
        explicit TNode(TReaderMetrics& owner) noexcept
            : Owner(owner)
        {}

        // Makes the node known to the owner's last pass. The last statement of the constructor of
        // the most derived class: the export thread may call the node's virtuals from then on.
        void Enlist() noexcept {
            Owner.AddNode(*this);
        }

        // Export thread. False while the counter holds a delta that is not published.
        // `deltaOnly`: a counter that is not an IDeltaCounter is refused.
        bool ExportCounter(TCounter& counter, const NMetrics::TLabels& labels, std::string_view name,
            std::string_view description, std::string_view unit, size_t& budget, bool final,
            bool deltaOnly = false);

        // Export thread. Drops the counter's instrument handle.
        void ReleaseCounter(TCounter& counter) noexcept;

        TReaderMetrics& Owner;

    private:
        friend TReaderMetrics;

        // Export thread. Publishes what was recorded before the pass reached the node. Returns false
        // while a part of that is unpublished; a node that leaves later values behind marks itself, and so
        // does a node whose registry call failed.
        // `final`: the node will not be published again once this succeeds. A value that was never
        // published is dropped; a published one is brought back to zero, and the node returns false
        // until that succeeded. When the driver stops under a live reader, hooks can still run
        // during and after the final visit; what they record then is not published.
        virtual bool Export(size_t& budget, bool final) = 0;

        // Export thread, once, when the driver stops, after the node's last visit: drop every handle
        // obtained from the registry. Afterwards the node's destructor is plain memory.
        virtual void Release() noexcept = 0;

        std::atomic<bool> Dirty = false;
        TNode* NextDirty = nullptr; // link in Owner's stack of marked nodes
        TNode* NextNode = nullptr; // link in Owner's list of all nodes; fixed once the node is listed
    };

    class TCounter {
    public:
        explicit TCounter(TNode& node) noexcept
            : Node(node)
        {}

        // Any thread, any lock.
        void Add(std::uint64_t count) noexcept {
            if (count) {
                Pending.fetch_add(count);
                Node.MarkDirty();
            }
        }

    private:
        friend class TNode;

        TNode& Node;
        std::atomic<std::uint64_t> Pending = 0;
        std::shared_ptr<NMetrics::ICounter> Instrument; // export thread only
        bool Refused = false; // export thread only: Counter() returned null, so it is never asked again
        bool Delta = false; // export thread only: Instrument is an IDeltaCounter
    };

    class TTopic final : public TNode {
    public:
        TCounter ReceivedMessages{*this};
        TCounter DeliveredMessages{*this};
        TCounter CommitQueued{*this};
        TCounter CommitAcknowledged{*this};

        // Delivery points reach the reader's buffer through a partition stream's topic.
        TReaderBufferMetrics& GetBufferMetrics() const noexcept {
            return Owner.GetBufferMetrics();
        }

        // Reader threads, under the session lock: the data of `info`, a TDataDecompressionInfo<false>, is received.
        template <class TInfo>
        void Receive(const TInfo& info, std::chrono::steady_clock::time_point receivedAt) noexcept;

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
        // Export thread. Registers the gauge of an active topic, releases the gauge of an inactive one.
        bool ExportGauge(std::shared_ptr<NMetrics::IObservableGauge>& gauge, bool active, bool lag,
            std::string_view name, std::string_view description, std::string_view unit, size_t& budget);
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

    // Session lock. Direct Read: the control session hands over the time the subsession stamped.
    void SetDirectReceivedAt(std::chrono::steady_clock::time_point receivedAt) noexcept {
        DirectReceivedAt = receivedAt;
    }

    // Session lock; first statement of OnReadDoneImpl(ReadResponse&&). The handed-over time of a
    // Direct Read response, taken once; the current time for a plain read.
    std::chrono::steady_clock::time_point ResponseReceivedAt() noexcept {
        const auto direct = std::exchange(DirectReceivedAt, {});
        return direct == std::chrono::steady_clock::time_point{} ? std::chrono::steady_clock::now() : direct;
    }

    // Reader threads, under the session lock.
    void ResetPartitionAssignments() noexcept;
    // Reader threads, under the session lock, when the session aborts: nothing stays assigned or buffered.
    void ResetOnAbort() noexcept;

    TReaderBufferMetrics& GetBufferMetrics() noexcept {
        return *Buffer;
    }

    // Reader threads, any lock.
    void AddReceivedBytes(std::int64_t bytes) noexcept;
    void MarkSessionErrorsTerminal() noexcept;
    void RecordSessionError(ESessionErrorRetryDecision decision, EStatus status) noexcept;

private:
    friend class TReaderBufferMetrics; // Registry, Labels, GaugeRegistry, GaugesRefused, GetExporter()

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

    // One series of session.errors. Created on its first error and never removed while the state lives.
    class TSessionError final : public TNode {
    public:
        TSessionError(TReaderMetrics& owner, ESessionErrorRetryDecision decision, EStatus status)
            : TNode(owner)
            , Decision(decision)
            , Status(status)
        {
            Enlist();
        }

        TCounter Errors{*this};

    private:
        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;

        const ESessionErrorRetryDecision Decision;
        const EStatus Status;
        NMetrics::TLabels Labels; // export thread; built at the first visit
    };

    using EPass = NObservability::TMetricExporter::EPass;

    TReaderMetrics(std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);
    ~TReaderMetrics() override; // out of line: Buffer's type is completed after this class

    void AddNode(TNode& node) noexcept;
    void Schedule(TNode& node) noexcept;
    void PushDirty(TNode& node) noexcept;
    EPass Export(size_t budget) override;
    void Detach() noexcept override;
    NMetrics::TLabels SessionErrorLabels(ESessionErrorRetryDecision decision, EStatus status) const;

    std::shared_ptr<NMetrics::IMetricRegistry> Registry; // export thread only; Detach() resets it
    NMetrics::IObservableGaugeRegistry* const GaugeRegistry; // owned by Registry; null without observable gauges
    // Set by the export thread when ObservableGauge() returned null: it is never asked again, and hooks stop tracking.
    std::atomic<bool> GaugesRefused = false;
    const NMetrics::TLabels Labels;

    std::atomic<TNode*> Nodes = nullptr; // every listed node; nodes are only added
    std::atomic<TNode*> Dirty = nullptr; // lock-free stack of the nodes marked since a pass took it
    TNode* Taken = nullptr; // export thread: the nodes the current cycle still has to visit

    std::mutex TopicsLock; // GetTopic and ResetPartitionAssignments only
    std::unordered_map<std::string, std::unique_ptr<TTopic>> Topics;

    std::chrono::steady_clock::time_point DirectReceivedAt; // session lock

    TReceivedBytes ReceivedBytes{*this}; // enlists itself: declared after Nodes
    std::atomic<bool> SessionErrorsTerminal = false;
    std::mutex SessionErrorsLock; // RecordSessionError only; the export thread never takes it
    std::map<std::pair<ESessionErrorRetryDecision, EStatus>, std::unique_ptr<TSessionError>> SessionErrors;
    const std::unique_ptr<TReaderBufferMetrics> Buffer; // last: its constructor enlists it in Nodes
};

} // namespace NTopic
} // namespace NYdb

// Completes TReaderBufferMetrics for the session's hooks; it needs the complete TReaderMetrics::TNode.
#include "reader_buffer_metrics.h"
