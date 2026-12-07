#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <util/datetime/base.h>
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
        TReaderDecompressionMetrics Durations;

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

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    const NMetrics::TLabels Labels;
    std::shared_ptr<TGRpcConnectionsImpl> Connections; // empty when constructed without Create()

    std::mutex Lock; // never held across a registry call
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
    NYdbGrpc::IQueueClientContextPtr TimerContext; // current timer; cleared by Stop() or a failed Arm()
    bool Stopped = false;
};

} // namespace NTopic
} // namespace NYdb
