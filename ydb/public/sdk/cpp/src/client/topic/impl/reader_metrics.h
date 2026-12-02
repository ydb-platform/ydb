#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/read_session.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>

namespace NYdb::inline Dev::NTopic {

class TReaderDecompressionMetrics final {
public:
    enum class ECodecKind : std::uint8_t {
        Gzip, Lzop, Zstd, KafkaBatch, Custom, Unknown, Count,
    };
    enum class EOutcome : std::uint8_t {
        Ok, LookupError, DecompressionError, Count,
    };

    TReaderDecompressionMetrics(NMetrics::IMetricRegistry& registry, const NMetrics::TLabels& topicLabels);
    using TClock = std::chrono::steady_clock;

    class TNoPublishScope {
    public:
        TNoPublishScope() noexcept { ++ActiveScopes; }
        ~TNoPublishScope() { --ActiveScopes; }
        TNoPublishScope(const TNoPublishScope&) = delete;
        TNoPublishScope& operator=(const TNoPublishScope&) = delete;

    private:
        friend class TReaderDecompressionMetrics;
        inline static thread_local unsigned ActiveScopes = 0;
    };
    static std::optional<ECodecKind> ClassifyCodec(int codec) noexcept;

    // Queue observations under Reader locks and publish them after leaving the Reader.
    void QueueCompression(ECodecKind codec, EOutcome outcome, double elapsed) noexcept;
    void QueueProcessing(ECodecKind codec, EOutcome outcome, double elapsed, size_t count) noexcept;

private:
    friend class TReaderMetrics;
    void Flush() noexcept;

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

    std::shared_ptr<NMetrics::IHistogram> MakeHistogram(EHistogram type, ECodecKind codec, EOutcome outcome) noexcept;
    void Record(EHistogram type, ECodecKind codec, EOutcome outcome, double elapsed, size_t count) noexcept;
    static void RecordSample(NMetrics::IHistogram& instrument, TSample sample) noexcept;

    NMetrics::IMetricRegistry& Registry_;
    const NMetrics::TLabels& TopicLabels_;
    std::mutex Lock_;
    std::map<TKey, TSeries> Series_;
};

// Topic reader counters of the SDK metrics contract.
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
        const std::shared_ptr<NMetrics::IMetricRegistry> Registry;
        const NMetrics::TLabels Labels;

    public:
        TCounter ReceivedMessages;
        TCounter DeliveredMessages;
        TCounter CommitQueued;
        TCounter CommitAcknowledged;
        TReaderDecompressionMetrics Durations;

        void Flush();

    private:
        friend class TReaderMetrics;

        TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels);
        void RegisterCounters();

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

private:
    std::shared_ptr<NMetrics::IMetricRegistry> Registry;
    NMetrics::TLabels Labels;

    std::mutex Lock;
    std::unordered_map<std::string, std::shared_ptr<TTopic>> Topics;
};

} // namespace NYdb::NTopic
