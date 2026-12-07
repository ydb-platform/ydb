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
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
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

    // Local to a decompression task. Only the task that transitions to Ready
    // publishes these counts; cancellation drops them with the stack frame.
    class TTask {
    public:
        TTask(TReaderDecompressionMetrics& durations, TClock::time_point receivedAt)
            : Durations(durations), ReceivedAt(receivedAt) {}

        static auto TimeCodec(std::optional<TTask>& task, int codec) {
            const auto exceptions = task ? std::uncaught_exceptions() : 0;
            const auto start = task ? TClock::now() : TClock::time_point{};
            return TDeferredOnceFunction([&task, codec, exceptions, start]() noexcept {
                if (task) {
                    const auto elapsed = std::chrono::duration<double>(TClock::now() - start).count();
                    task->Outcome = std::uncaught_exceptions() == exceptions ? EOutcome::Ok : EOutcome::DecompressionError;
                    task->Durations.QueueCompression(*ClassifyCodec(codec), task->Outcome, elapsed);
                }
            });
        }

        void Prepared(int codec, size_t count) noexcept;
        void Ready() const noexcept;

    private:
        TReaderDecompressionMetrics& Durations;
        TClock::time_point ReceivedAt;
        // If lookup throws, TimeCodec never runs for this input.
        EOutcome Outcome = EOutcome::LookupError;
        std::array<std::array<size_t, static_cast<size_t>(EOutcome::Count)>, static_cast<size_t>(ECodecKind::Count)> Counts{};
    };
    static std::optional<ECodecKind> ClassifyCodec(int codec) noexcept;

    // Queue observations on reader threads; the export pass publishes them.
    void QueueCompression(ECodecKind codec, EOutcome outcome, double elapsed) noexcept;
    void QueueProcessing(ECodecKind codec, EOutcome outcome, double elapsed, size_t count) noexcept;

private:
    friend class TReaderMetrics;
    void Export(NMetrics::IMetricRegistry& registry) noexcept;
    void Release() noexcept;

    enum class EHistogram : std::uint8_t { Compression, Processing };
    struct TSample {
        double Elapsed;
        size_t Count;
    };
    struct TSeries {
        std::shared_ptr<NMetrics::IHistogram> Instrument;
        std::vector<TSample> Pending;
        bool Registering = true;
    };
    struct TObservation {
        EHistogram Histogram;
        ECodecKind Codec;
        EOutcome Outcome;
        TSample Sample;
    };
    void Queue(TObservation observation) noexcept;
    std::vector<TObservation> Observations_;

    using TKey = std::tuple<EHistogram, ECodecKind, EOutcome>;

    std::shared_ptr<NMetrics::IHistogram> MakeHistogram(
        NMetrics::IMetricRegistry& registry, EHistogram type, ECodecKind codec, EOutcome outcome) noexcept;
    void Record(NMetrics::IMetricRegistry& registry,
        EHistogram type, ECodecKind codec, EOutcome outcome, double elapsed, size_t count) noexcept;
    static void RecordSample(NMetrics::IHistogram& instrument, TSample sample) noexcept;

    const NMetrics::TLabels TopicLabels_;
    std::mutex Lock_;
    std::map<TKey, TSeries> Series_;
};

// Topic reader metrics of the SDK metrics contract.
//
// Reader threads only add to atomics. A per-reader timer exports the accumulated deltas
// to the external registry on the client response pool, so registry code never runs under
// a reader lock, inside a LockShared borrow or in the user's call path.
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
