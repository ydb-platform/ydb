#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_exporter.h>

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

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
        // while a part of that is unpublished; a node that leaves later values behind marks itself.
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

        // Export thread. The registry does not provide this counter.
        bool IsRefused() const noexcept {
            return Refused;
        }

    private:
        friend class TNode;

        TNode& Node;
        std::atomic<std::uint64_t> Pending = 0;
        std::shared_ptr<NMetrics::ICounter> Instrument; // export thread only
        bool Refused = false; // export thread only: Counter() returned null, so it is never asked again
    };

    class TTopic final : public TNode {
    public:
        TCounter ReceivedMessages{*this};
        TCounter DeliveredMessages{*this};
        TCounter CommitQueued{*this};
        TCounter CommitAcknowledged{*this};

    private:
        friend TReaderMetrics;

        TTopic(TReaderMetrics& owner, NMetrics::TLabels labels);
        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;

        const NMetrics::TLabels Labels;
    };

    // Returns nullptr unless the driver has a metric registry and the reader has a name, and when
    // the driver is stopping.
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

    // Reader threads, any lock.
    void AddReceivedBytes(std::int64_t bytes) noexcept;
    void MarkSessionErrorsTerminal() noexcept;
    void RecordSessionError(ESessionErrorRetryDecision decision, EStatus status) noexcept;

private:
    class TReceivedBytes final : public TNode {
    public:
        explicit TReceivedBytes(TReaderMetrics& owner) noexcept
            : TNode(owner)
        {
            Enlist();
        }

        TCounter Bytes{*this};
        std::atomic<bool> Disabled = false; // set by the export thread when Bytes is refused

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
    ~TReaderMetrics() override = default;

    void AddNode(TNode& node) noexcept;
    void Schedule(TNode& node) noexcept;
    void PushDirty(TNode& node) noexcept;
    EPass Export(size_t budget) override;
    void Detach() noexcept override;
    NMetrics::TLabels SessionErrorLabels(ESessionErrorRetryDecision decision, EStatus status) const;

    std::shared_ptr<NMetrics::IMetricRegistry> Registry; // export thread only; Detach() resets it
    const NMetrics::TLabels Labels;

    std::atomic<TNode*> Nodes = nullptr; // every listed node; nodes are only added
    std::atomic<TNode*> Dirty = nullptr; // lock-free stack of the nodes marked since a pass took it
    TNode* Taken = nullptr; // export thread: the nodes the current cycle still has to visit

    std::mutex TopicsLock; // GetTopic only
    std::unordered_map<std::string, std::unique_ptr<TTopic>> Topics;

    TReceivedBytes ReceivedBytes{*this}; // enlists itself: declared after Nodes
    std::atomic<bool> SessionErrorsTerminal = false;
    std::mutex SessionErrorsLock; // RecordSessionError only; the export thread never takes it
    std::map<std::pair<ESessionErrorRetryDecision, EStatus>, std::unique_ptr<TSessionError>> SessionErrors;
};

} // namespace NTopic
} // namespace NYdb
