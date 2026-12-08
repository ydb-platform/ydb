#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <ydb/public/sdk/cpp/src/client/impl/observability/metric_exporter.h>

#include <util/generic/scope.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

class TReaderDecompressionMetrics final {
public:
    enum class ECodecKind : std::uint8_t {
        Gzip, Lzop, Zstd, KafkaBatch, Custom, Unknown, Count,
    };
    enum class EOutcome : std::uint8_t {
        Ok, LookupError, DecompressionError, Count,
    };

    explicit TReaderDecompressionMetrics(NMetrics::TLabels topicLabels);
    using TClock = std::chrono::steady_clock;

private:
    static constexpr size_t OutcomeCount = static_cast<size_t>(EOutcome::Count);
    static constexpr size_t SeriesPerHistogram = static_cast<size_t>(ECodecKind::Count) * OutcomeCount;

public:
    // Local to a decompression task frame. The samples are handed over under one lock acquisition
    // when the task becomes ready; a task that cleanup abandoned hands over its codec samples at the end.
    class TTask {
    public:
        TTask(TReaderDecompressionMetrics& durations, TClock::time_point receivedAt)
            : Durations(durations), ReceivedAt(receivedAt) {}
        TTask(const TTask&) = delete;
        TTask& operator=(const TTask&) = delete;
        ~TTask();

        // Creates the task state at the first message that needs a codec. A template because
        // TReaderMetrics::TTopic is incomplete here.
        template <class TTopicPtr>
        static void Start(std::optional<TTask>& task, const TTopicPtr& topic,
            const std::optional<TClock::time_point>& receivedAt)
        {
            if (!task && topic && receivedAt) {
                task.emplace(topic->Durations, *receivedAt);
            }
        }

        static auto TimeCodec(std::optional<TTask>& task, int codec) {
            const auto exceptions = task ? std::uncaught_exceptions() : 0;
            const auto start = task ? TClock::now() : TClock::time_point{};
            return TDeferredOnceFunction([&task, codec, exceptions, start]() noexcept {
                if (task) {
                    task->Outcome = std::uncaught_exceptions() == exceptions ? EOutcome::Ok : EOutcome::DecompressionError;
                    task->AddCompression(codec, std::chrono::duration<double>(TClock::now() - start).count());
                }
            });
        }

        void Prepared(int codec, size_t count) noexcept;
        void Ready() noexcept;

    private:
        void AddCompression(int codec, double elapsed) noexcept;
        void HandOver(std::optional<TClock::time_point> readyAt) noexcept;

        TReaderDecompressionMetrics& Durations;
        TClock::time_point ReceivedAt;
        // If lookup throws, TimeCodec never runs for this input.
        EOutcome Outcome = EOutcome::LookupError;
        std::array<size_t, SeriesPerHistogram> Counts{}; // prepared records per codec and outcome
        std::vector<std::pair<size_t, double>> Compression; // (series, elapsed) per codec call
    };
    static std::optional<ECodecKind> ClassifyCodec(int codec) noexcept;

private:
    friend class TReaderMetrics;

    // Export thread only. Registers lazily and keeps the samples when the registry fails.
    void Export(NMetrics::IMetricRegistry& registry) noexcept;
    void Release() noexcept;

    static constexpr size_t SeriesCount = 2 * SeriesPerHistogram; // compression series, then processing series
    static constexpr size_t MaxPendingSamples = 16'384;
    static constexpr size_t MaxRecordManyValues = 1'024;

    struct TSample {
        double Elapsed;
        size_t Count;
    };
    struct TSeries {
        std::vector<TSample> Pending; // under Lock
        size_t PendingCount = 0; // under Lock; sum of Pending counts, at most MaxPendingSamples
        std::shared_ptr<NMetrics::IHistogram> Instrument; // export pass only
    };

    static constexpr size_t SeriesIndex(ECodecKind codec, EOutcome outcome) {
        return static_cast<size_t>(codec) * OutcomeCount + static_cast<size_t>(outcome);
    }
    void Append(TSeries& series, TSample sample);
    std::shared_ptr<NMetrics::IHistogram> MakeHistogram(NMetrics::IMetricRegistry& registry, size_t series) const;
    void ExportSeries(NMetrics::IMetricRegistry& registry, size_t series,
        std::vector<TSample>& samples, std::vector<double>& values) noexcept;

    const NMetrics::TLabels TopicLabels;
    std::mutex Lock; // never held across a registry call
    std::array<TSeries, SeriesCount> Series;
};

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
        bool ExportCounter(TCounter& counter, const NMetrics::TLabels& labels, std::string_view name,
            std::string_view description, std::string_view unit, size_t& budget, bool final);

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
        TReaderDecompressionMetrics Durations;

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

private:
    using EPass = NObservability::TMetricExporter::EPass;

    TReaderMetrics(std::shared_ptr<NObservability::TMetricExporter> exporter,
        std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);
    ~TReaderMetrics() override = default;

    void AddNode(TNode& node) noexcept;
    void Schedule(TNode& node) noexcept;
    void PushDirty(TNode& node) noexcept;
    EPass Export(size_t budget) override;
    void Detach() noexcept override;

    std::shared_ptr<NMetrics::IMetricRegistry> Registry; // export thread only; Detach() resets it
    const NMetrics::TLabels Labels;

    std::atomic<TNode*> Nodes = nullptr; // every listed node; nodes are only added
    std::atomic<TNode*> Dirty = nullptr; // lock-free stack of the nodes marked since a pass took it
    TNode* Taken = nullptr; // export thread: the nodes the current cycle still has to visit

    std::mutex TopicsLock; // GetTopic only
    std::unordered_map<std::string, std::unique_ptr<TTopic>> Topics;

    std::chrono::steady_clock::time_point DirectReceivedAt; // session lock
};

} // namespace NTopic
} // namespace NYdb
