#pragma once

#include "topic_metrics_source.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <util/generic/scope.h>

#include <array>
#include <atomic>
#include <bitset>
#include <chrono>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace NYdb::inline Dev {

class TGRpcConnectionsImpl;

namespace NTopic {

class TReaderBufferMetrics;

// Topic reader metrics of the SDK metrics contract.
//
// The state is shared by everything that can still record: the session and, through TTopic,
// every partition stream, event and handler action.
class TReaderMetrics final
    : public TTopicMetricsSource
    , public std::enable_shared_from_this<TReaderMetrics>
{
public:
    // Duration histograms of one topic. A node of its own: only a task hand-over marks it, so a
    // topic without decompression is never visited.
    class TDurations final : public TNode {
    public:
        enum class ECodecKind : std::uint8_t {
            Gzip, Lzop, Zstd, KafkaBatch, Custom, Unknown, Count,
        };
        enum class EOutcome : std::uint8_t {
            Ok, LookupError, DecompressionError, Count,
        };
        using TClock = std::chrono::steady_clock;

    private:
        static constexpr size_t OutcomeCount = static_cast<size_t>(EOutcome::Count);
        static constexpr size_t SeriesPerHistogram = static_cast<size_t>(ECodecKind::Count) * OutcomeCount;
        static constexpr size_t SeriesCount = 2 * SeriesPerHistogram; // compression series, then processing series

    public:
        // Local to a decompression task frame. The samples are handed over under one lock acquisition
        // when the task becomes ready; a task that cleanup abandoned hands over its codec samples at the end.
        class TTask {
        public:
            TTask(TDurations& durations, TClock::time_point receivedAt)
                : Durations(durations), ReceivedAt(receivedAt) {}
            TTask(const TTask&) = delete;
            TTask& operator=(const TTask&) = delete;
            ~TTask();

            // Creates the task state at the first message that needs a codec. A template because
            // TTopic is incomplete here.
            template <class TTopicPtr>
            static void Start(std::optional<TTask>& task, const TTopicPtr& topic, TClock::time_point receivedAt) {
                if (!task && topic) {
                    task.emplace(topic->Durations, receivedAt);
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

            TDurations& Durations;
            TClock::time_point ReceivedAt;
            // If lookup throws, TimeCodec never runs for this input.
            EOutcome Outcome = EOutcome::LookupError;
            std::array<std::uint64_t, SeriesPerHistogram> Counts{}; // prepared records per codec and outcome
            std::vector<std::pair<size_t, double>> Compression; // (series, elapsed) per codec call
        };
        static std::optional<ECodecKind> ClassifyCodec(int codec) noexcept;

        TDurations(TTopicMetricsSource& owner, const NMetrics::TLabels& topicLabels) noexcept
            : TNode(owner)
            , TopicLabels(topicLabels)
        {
            Enlist();
        }

    private:
        static constexpr size_t MaxPendingSamples = 16'384; // pairs per receive buffer (Pending, Spare, Backlog), whatever their weight
        static constexpr size_t MaxRecordManyValues = 1'024;

        struct TSample {
            double Elapsed;
            std::uint64_t Count;
            std::uint8_t Series;
        };

        static constexpr size_t SeriesIndex(ECodecKind codec, EOutcome outcome) {
            return static_cast<size_t>(codec) * OutcomeCount + static_cast<size_t>(outcome);
        }
        bool Export(size_t& budget, bool final) override;
        void Release() noexcept override;
        bool TakePending();
        bool Drain(size_t& budget, bool final);
        NMetrics::IHistogram* Instrument(std::uint8_t series, size_t& budget);
        std::shared_ptr<NMetrics::IHistogram> MakeHistogram(size_t series) const;

        const NMetrics::TLabels& TopicLabels;
        std::mutex Lock; // hand-over and TakePending() only; never held across a registry call or MarkDirty()
        std::vector<TSample> Pending; // under Lock, at most MaxPendingSamples
        bool Busy = false; // under Lock: the export thread holds a backlog and takes Pending itself

        // Export thread only.
        std::vector<TSample> Backlog;
        std::vector<TSample> Spare; // TakePending() swaps it with Pending; non-empty only after its merge threw
        size_t Next = 0; // first pair of Backlog not visited yet; a chunk also takes later pairs of its series
        std::vector<double> Values; // RecordMany argument, at most MaxRecordManyValues
        std::unique_ptr<std::array<std::shared_ptr<NMetrics::IHistogram>, SeriesCount>> Instruments;
        std::bitset<SeriesCount> Refused; // null from Histogram(), or a throw in a final pass: never asked again
        std::bitset<SeriesCount> Failed; // Histogram() threw in this pass over Backlog: its pairs stay for the next one
    };

    class TTopic final : public TNode {
    public:
        TCounter ReceivedMessages{*this};
        TCounter DeliveredMessages{*this};
        TCounter CommitQueued{*this};
        TCounter CommitAcknowledged{*this};

        // Delivery points reach the reader's buffer through a partition stream's topic.
        TReaderBufferMetrics& GetBufferMetrics() const noexcept {
            return static_cast<TReaderMetrics&>(Owner).GetBufferMetrics();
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

    public:
        TDurations Durations{Owner, Labels}; // after Labels, which it refers to
    };

    ~TReaderMetrics() override; // out of line: Buffer's type is completed after this class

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

    std::chrono::steady_clock::time_point DirectReceivedAt; // session lock

    TReceivedBytes ReceivedBytes{*this}; // enlists itself: the base is constructed first
    const std::unique_ptr<TReaderBufferMetrics> Buffer; // last: its constructor enlists it
};

using TReaderDecompressionMetrics = TReaderMetrics::TDurations;

} // namespace NTopic
} // namespace NYdb

// Completes TReaderBufferMetrics for the session's hooks; it needs the complete TReaderMetrics::TNode.
#include "reader_buffer_metrics.h"
