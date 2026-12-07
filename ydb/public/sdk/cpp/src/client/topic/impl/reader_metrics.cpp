#include "reader_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <algorithm>
#include <array>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderDecompressionMetrics::TReaderDecompressionMetrics(NMetrics::TLabels topicLabels)
    : TopicLabels_(std::move(topicLabels))
{
}

std::optional<TReaderDecompressionMetrics::ECodecKind> TReaderDecompressionMetrics::ClassifyCodec(int codec) noexcept {
    switch (codec) {
        case Ydb::Topic::CODEC_RAW:
        case Ydb::Topic::CODEC_UNSPECIFIED:
            return std::nullopt;
        case Ydb::Topic::CODEC_GZIP:
            return ECodecKind::Gzip;
        case Ydb::Topic::CODEC_LZOP:
            return ECodecKind::Lzop;
        case Ydb::Topic::CODEC_ZSTD:
            return ECodecKind::Zstd;
        case Ydb::Topic::CODEC_KAFKA_BATCH:
            return ECodecKind::KafkaBatch;
        default:
            return codec >= Ydb::Topic::CODEC_CUSTOM && codec <= 19999 ? ECodecKind::Custom : ECodecKind::Unknown;
    }
}

void TReaderDecompressionMetrics::TTask::Prepared(int codec, size_t count) noexcept {
    if (const auto kind = ClassifyCodec(codec)) {
        Counts[static_cast<size_t>(*kind)][static_cast<size_t>(Outcome)] += count;
    }
    Outcome = EOutcome::LookupError;
}

void TReaderDecompressionMetrics::TTask::Ready() const noexcept {
    const auto elapsed = std::chrono::duration<double>(TClock::now() - ReceivedAt).count();
    for (size_t codec = 0; codec < Counts.size(); ++codec) {
        for (size_t outcome = 0; outcome < Counts[codec].size(); ++outcome) {
            if (const auto count = Counts[codec][outcome]) {
                Durations.QueueProcessing(static_cast<ECodecKind>(codec), static_cast<EOutcome>(outcome), elapsed, count);
            }
        }
    }
}

std::shared_ptr<NMetrics::IHistogram> TReaderDecompressionMetrics::MakeHistogram(
    NMetrics::IMetricRegistry& registry, EHistogram type, ECodecKind codec, EOutcome outcome) noexcept
{
    constexpr std::array<std::string_view, static_cast<size_t>(ECodecKind::Count)> codecNames = {
        "gzip", "lzop", "zstd", "kafka_batch", "custom", "unknown",
    };
    constexpr std::array<std::string_view, static_cast<size_t>(EOutcome::Count)> errorTypes = {
        "", "codec_lookup_error", "decompression_error",
    };
    try {
        auto labels = TopicLabels_;
        labels.emplace(std::string(NObservability::MetricLabel::kCodec), codecNames[static_cast<size_t>(codec)]);
        labels.emplace(std::string(NObservability::MetricLabel::kOutcome), outcome == EOutcome::Ok ? "ok" : "error");
        if (outcome != EOutcome::Ok) {
            labels.emplace(std::string(NObservability::MetricLabel::kErrorType), errorTypes[static_cast<size_t>(outcome)]);
        }
        const bool compression = type == EHistogram::Compression;
        // Use the provider's configured buckets. Registration may happen after
        // the meter provider has been shared with other threads.
        return registry.Histogram(
            std::string(compression ? NObservability::MetricName::kTopicReaderCompressionDuration
                                    : NObservability::MetricName::kTopicReaderMessageProcessingDuration),
            {},
            labels,
            std::string(compression ? NObservability::MetricDescription::kTopicReaderCompressionDuration
                                    : NObservability::MetricDescription::kTopicReaderMessageProcessingDuration),
            std::string(NObservability::MetricUnit::kSeconds));
    } catch (...) {
        return {};
    }
}

void TReaderDecompressionMetrics::RecordSample(NMetrics::IHistogram& instrument, TSample sample) noexcept {
    try {
        for (size_t i = 0; i < sample.Count; ++i) {
            instrument.Record(sample.Elapsed);
        }
    } catch (...) {
        // A backend exception skips the remaining copies of this sample.
        return;
    }
}

void TReaderDecompressionMetrics::Record(NMetrics::IMetricRegistry& registry,
    EHistogram type, ECodecKind codec, EOutcome outcome, double elapsed, size_t count) noexcept
{
    if (!count) {
        return;
    }
    try {
        const TKey key{type, codec, outcome};
        const TSample sample{std::max(0.0, elapsed), count};
        std::shared_ptr<NMetrics::IHistogram> histogram;
        bool registerSeries;
        {
            std::lock_guard guard(Lock_);
            auto [entry, inserted] = Series_.try_emplace(key);
            registerSeries = inserted;
            if (!inserted) {
                if (entry->second.Registering) {
                    entry->second.Pending.push_back(sample);
                    return;
                }
                histogram = entry->second.Instrument;
            }
        }
        std::vector<TSample> pending;
        if (registerSeries) {
            histogram = MakeHistogram(registry, type, codec, outcome);
            std::lock_guard guard(Lock_);
            if (!histogram) {
                Series_.erase(key);
                return;
            }
            auto& series = Series_.at(key);
            series.Instrument = histogram;
            series.Registering = false;
            pending.swap(series.Pending);
        }
        if (!histogram) {
            return;
        }
        RecordSample(*histogram, sample);
        for (const auto& queued : pending) {
            RecordSample(*histogram, queued);
        }
    } catch (...) {
        return;
    }
}

void TReaderDecompressionMetrics::QueueCompression(ECodecKind codec, EOutcome outcome, double elapsed) noexcept {
    Queue({EHistogram::Compression, codec, outcome, {elapsed, 1}});
}

void TReaderDecompressionMetrics::QueueProcessing(
    ECodecKind codec, EOutcome outcome, double elapsed, size_t count) noexcept
{
    if (count) {
        Queue({EHistogram::Processing, codec, outcome, {elapsed, count}});
    }
}

void TReaderDecompressionMetrics::Queue(TObservation observation) noexcept {
    try {
        std::lock_guard guard(Lock_);
        Observations_.push_back(observation);
    } catch (...) {
        // A telemetry allocation failure must not interrupt delivery.
    }
}

void TReaderDecompressionMetrics::Export(NMetrics::IMetricRegistry& registry) noexcept {
    std::vector<TObservation> observations;
    {
        std::lock_guard guard(Lock_);
        observations.swap(Observations_);
    }
    for (const auto& observation : observations) {
        Record(registry, observation.Histogram, observation.Codec, observation.Outcome,
               observation.Sample.Elapsed, observation.Sample.Count);
    }
}

void TReaderDecompressionMetrics::Release() noexcept {
    std::map<TKey, TSeries> series;
    std::lock_guard guard(Lock_);
    series.swap(Series_);
}

namespace {

struct TTopicCounter {
    TReaderMetrics::TCounter TReaderMetrics::TTopic::* Counter;
    std::string_view Name;
    std::string_view Description;
};

constexpr TTopicCounter TopicCounters[] = {
    {&TReaderMetrics::TTopic::ReceivedMessages,
        NObs::MetricName::kTopicReaderReceivedMessages, NObs::MetricDescription::kTopicReaderReceivedMessages},
    {&TReaderMetrics::TTopic::DeliveredMessages,
        NObs::MetricName::kTopicReaderDeliveredMessages, NObs::MetricDescription::kTopicReaderDeliveredMessages},
    {&TReaderMetrics::TTopic::CommitQueued,
        NObs::MetricName::kTopicReaderCommitQueued, NObs::MetricDescription::kTopicReaderCommitQueued},
    {&TReaderMetrics::TTopic::CommitAcknowledged,
        NObs::MetricName::kTopicReaderCommitAcknowledged, NObs::MetricDescription::kTopicReaderCommitAcknowledged},
};

} // namespace

TReaderMetrics::TTopic::TTopic(NMetrics::TLabels labels)
    : Durations(labels)
    , Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<TGRpcConnectionsImpl> connections,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings)
{
    auto registry = connections->GetExternalMetricRegistry();
    if (!registry || settings.ReaderName_.empty()) {
        return nullptr;
    }

    NMetrics::TLabels labels{
        {std::string(NObs::MetricLabel::kEndpoint), endpoint},
        {std::string(NObs::MetricLabel::kDatabase), database},
        {std::string(NObs::MetricLabel::kReaderName), settings.ReaderName_},
    };
    if (!settings.WithoutConsumer_) {
        labels.emplace(std::string(NObs::MetricLabel::kConsumer), settings.ConsumerName_);
    }
    auto metrics = std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels));
    metrics->Connections = std::move(connections);
    metrics->Arm();
    return metrics;
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(std::move(labels)));
    }
    return topic;
}

void TReaderMetrics::Stop() {
    NYdbGrpc::IQueueClientContextPtr context;
    {
        std::lock_guard guard(Lock);
        Stopped = true;
        context = std::move(TimerContext);
    }
    if (context) {
        context->Cancel();
    }
}

void TReaderMetrics::Export() {
    for (const auto& topic : CopyTopics()) {
        for (const auto& counter : TopicCounters) {
            ExportCounter(topic.get()->*counter.Counter, topic->Labels,
                counter.Name, counter.Description, NObs::MetricUnit::kMessage);
        }
        topic->Durations.Export(*Registry);
    }
}

bool TReaderMetrics::Arm() {
    auto context = Connections->CreateContext(); // empty once the driver is stopping
    NYdbGrpc::IQueueClientContextPtr fired; // the previous timer context is released outside Lock
    {
        std::lock_guard guard(Lock);
        fired = std::exchange(TimerContext, Stopped ? nullptr : context);
        if (!TimerContext) {
            return false;
        }
    }
    Connections->ScheduleCallback(ExportPeriod, [self = shared_from_this()](bool) {
        // gRPC completion thread: only hand the pass over to the response pool.
        self->Connections->PostToResponseQueue([self] { self->Tick(); });
    }, std::move(context));
    return true;
}

void TReaderMetrics::Tick() {
    Export();
    if (!Arm()) {
        Export(); // values recorded while the pass above was running
        Release();
    }
}

void TReaderMetrics::Release() {
    // Instruments are dropped on the export thread, so no registry destructor runs elsewhere.
    for (const auto& topic : CopyTopics()) {
        for (const auto& counter : TopicCounters) {
            (topic.get()->*counter.Counter).Instrument.reset();
        }
        topic->Durations.Release();
    }
}

std::vector<std::shared_ptr<TReaderMetrics::TTopic>> TReaderMetrics::CopyTopics() {
    std::vector<std::shared_ptr<TTopic>> topics;
    std::lock_guard guard(Lock);
    topics.reserve(Topics.size());
    for (const auto& [_, topic] : Topics) {
        topics.push_back(topic);
    }
    return topics;
}

void TReaderMetrics::ExportCounter(TCounter& counter, const NMetrics::TLabels& labels,
    std::string_view name, std::string_view description, std::string_view unit)
{
    if (!counter.Pending.load(std::memory_order_relaxed)) {
        return;
    }
    std::uint64_t delta = 0;
    try {
        if (!counter.Instrument) {
            counter.Instrument = Registry->Counter(
                std::string(name), labels, std::string(description), std::string(unit));
        }
        if (counter.Instrument) {
            delta = counter.Pending.exchange(0, std::memory_order_relaxed);
            counter.Instrument->Add(delta);
            delta = 0;
        }
    } catch (...) {
        // The registry failed: the delta stays pending for the next pass.
    }
    if (delta) {
        counter.Pending.fetch_add(delta, std::memory_order_relaxed);
    }
}

} // namespace NYdb::NTopic
