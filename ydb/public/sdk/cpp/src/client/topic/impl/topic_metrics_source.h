#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/status_codes.h>

#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_exporter.h>

#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic {

enum class ESessionErrorRetryDecision { Retry, Stop };

// Export core of the Topic reader and writer metrics.
//
// SDK and user threads only record into this state and mark what changed. The export thread
// of the driver publishes it, so registry code never runs under an SDK lock, on a gRPC or
// executor thread, or in the user's call path.
//
// While the driver runs, the export thread deletes the state after its last holder is gone.
// When the driver stops, the export thread publishes it one last time and takes its registry
// objects away; what is left is plain memory that the last holder frees.
class TTopicMetricsSource : public NObservability::TMetricExporter::TSource {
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
        explicit TNode(TTopicMetricsSource& owner) noexcept
            : Owner(owner)
        {}

        // Makes the node known to the owner's last pass. The last statement of the constructor of
        // the most derived class: the export thread may call the node's virtuals from then on.
        void Enlist() noexcept {
            Owner.AddNode(*this);
        }

        const NMetrics::TLabels& BaseLabels() const noexcept {
            return Owner.Labels;
        }

        // Export thread, in Export(): the registry is reset only after every node's last visit.
        NMetrics::IMetricRegistry& Registry() const noexcept {
            return *Owner.Registry;
        }

        // Export thread. False while the counter holds a delta that is not published.
        // `deltaOnly`: a counter that is not an IDeltaCounter is refused.
        bool ExportCounter(TCounter& counter, const NMetrics::TLabels& labels, std::string_view name,
            std::string_view description, std::string_view unit, size_t& budget, bool final,
            bool deltaOnly = false);

        // Export thread. Drops the counter's instrument handle.
        void ReleaseCounter(TCounter& counter) noexcept;

        // Export thread. Registers the gauge with `callback` while `active` and releases it when not. False while
        // that is not done; a registration that threw marks the node for the next cycle.
        template <class TCallback>
        bool ExportGauge(std::shared_ptr<NMetrics::IObservableGauge>& gauge, bool active, const NMetrics::TLabels& labels,
            std::string_view name, std::string_view description, std::string_view unit, size_t& budget,
            TCallback callback);

        TTopicMetricsSource& Owner;

    private:
        friend TTopicMetricsSource;

        // Export thread. Publishes what was recorded before the pass reached the node. Returns false
        // while a part of that is unpublished; a node that leaves later values behind marks itself, and so
        // does a node whose registry call failed.
        // `final`: the node will not be published again once this succeeds. A value that was never
        // published is dropped; a published one is brought back to zero, and the node returns false
        // until that succeeded. When the driver stops under a live source, hooks can still run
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

    // One histogram series in seconds, published under its own labels. Any thread records completed
    // intervals; the export thread publishes them through IHistogram::RecordMany.
    class TDurationHistogram final : public TNode {
    public:
        // `name` and `description` have static lifetime.
        TDurationHistogram(TTopicMetricsSource& owner, NMetrics::TLabels labels, std::string_view name,
            std::string_view description) noexcept
            : TNode(owner)
            , Labels(std::move(labels))
            , Name(name)
            , Description(description)
        {
            Enlist();
        }

        // Any thread, any lock. A sample beyond MaxPendingSamples unpublished ones is dropped.
        void Record(double seconds) noexcept;
        // Any thread, any lock. One lock and one mark for all samples; those beyond the cap are dropped.
        void Record(const std::vector<double>& seconds) noexcept;

    private:
        static constexpr size_t MaxPendingSamples = 16'384;

        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;

        const NMetrics::TLabels Labels;
        const std::string_view Name;
        const std::string_view Description;
        std::mutex Lock; // Record() and the hand-over in Export() only; never held across a registry call
        std::vector<double> Pending; // under Lock

        // Export thread only.
        std::vector<double> Batch; // taken from Pending, not offered to the registry yet
        std::shared_ptr<NMetrics::IHistogram> Instrument;
        bool Refused = false; // Histogram() returned null, so it is never asked again
    };

    // Any thread, any lock. False when the registry cannot observe gauges: no gauge state needs to be kept.
    bool ObservesGauges() const noexcept {
        return GaugeRegistry && !GaugesRefused.load(std::memory_order_relaxed);
    }

    // Any thread, any lock.
    void MarkSessionErrorsTerminal() noexcept;
    void RecordSessionError(ESessionErrorRetryDecision decision, EStatus status) noexcept;

protected:
    // `errorName` and `errorDescription` name the session.errors instrument; they have static lifetime.
    TTopicMetricsSource(std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels,
        std::string_view errorName, std::string_view errorDescription);

    // Attaches a newly constructed state. Returns nullptr when the exporter is stopping. The last
    // reference retires the state.
    template <class T>
    static std::shared_ptr<T> Adopt(T* state) {
        if (!state->Attach()) {
            delete state; // the driver is stopping: no metrics
            return nullptr;
        }
        // If the control block cannot be allocated, shared_ptr calls the deleter, which retires the state.
        return std::shared_ptr<T>(state, [](T* self) {
            if (!self->Retire()) {
                delete self; // detached when the driver stopped: plain memory
            }
        });
    }

    const NMetrics::TLabels Labels;

private:
    // One series of session.errors. Created on its first error and never removed while the state lives.
    class TSessionError final : public TNode {
    public:
        TSessionError(TTopicMetricsSource& owner, ESessionErrorRetryDecision decision, EStatus status)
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
    const std::string_view ErrorName;
    const std::string_view ErrorDescription;

    std::atomic<TNode*> Nodes = nullptr; // every listed node; nodes are only added
    std::atomic<TNode*> Dirty = nullptr; // lock-free stack of the nodes marked since a pass took it
    TNode* Taken = nullptr; // export thread: the nodes the current cycle still has to visit

    std::atomic<bool> SessionErrorsTerminal = false;
    std::mutex SessionErrorsLock; // RecordSessionError only; the export thread never takes it
    std::map<std::pair<ESessionErrorRetryDecision, EStatus>, std::unique_ptr<TSessionError>> SessionErrors;
};

template <class TCallback>
bool TTopicMetricsSource::TNode::ExportGauge(std::shared_ptr<NMetrics::IObservableGauge>& gauge, bool active,
    const NMetrics::TLabels& labels, std::string_view name, std::string_view description, std::string_view unit,
    size_t& budget, TCallback callback)
{
    if (active == static_cast<bool>(gauge) || (active && !Owner.ObservesGauges())) {
        return true;
    }
    if (!budget) {
        return false;
    }
    --budget;
    if (!active) {
        gauge.reset();
        return true;
    }
    try {
        gauge = Owner.GaugeRegistry->ObservableGauge(std::string(name), std::move(callback), labels,
            std::string(description), std::string(unit));
    } catch (...) {
        MarkDirty(); // transient: the node is visited next cycle
        return false;
    }
    Owner.GaugesRefused.store(!gauge, std::memory_order_relaxed); // null: the registry cannot observe gauges
    return true;
}

} // namespace NYdb::NTopic
