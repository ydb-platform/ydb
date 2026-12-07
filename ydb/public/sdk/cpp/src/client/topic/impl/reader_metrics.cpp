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
    : TopicLabels(std::move(topicLabels))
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

TReaderDecompressionMetrics::TTask::~TTask() {
    HandOver(std::nullopt);
}

void TReaderDecompressionMetrics::TTask::Prepared(int codec, size_t count) noexcept {
    if (const auto kind = ClassifyCodec(codec)) {
        Counts[SeriesIndex(*kind, Outcome)] += count;
    }
    Outcome = EOutcome::LookupError;
}

void TReaderDecompressionMetrics::TTask::Ready() noexcept {
    HandOver(TClock::now());
}

void TReaderDecompressionMetrics::TTask::AddCompression(int codec, double elapsed) noexcept {
    try {
        Compression.emplace_back(SeriesIndex(*ClassifyCodec(codec), Outcome), elapsed);
    } catch (...) {
        // A telemetry allocation failure must not interrupt delivery.
    }
}

void TReaderDecompressionMetrics::TTask::HandOver(std::optional<TClock::time_point> readyAt) noexcept {
    if (Compression.empty() && !readyAt) {
        return;
    }
    try {
        std::lock_guard guard(Durations.Lock);
        for (const auto& [series, elapsed] : Compression) {
            Durations.Append(Durations.Series[series], {elapsed, 1});
        }
        if (readyAt) {
            const auto sinceReceipt = std::chrono::duration<double>(*readyAt - ReceivedAt).count();
            for (size_t series = 0; series < Counts.size(); ++series) {
                if (Counts[series]) {
                    Durations.Append(Durations.Series[SeriesPerHistogram + series], {sinceReceipt, Counts[series]});
                }
            }
        }
    } catch (...) {
        // A telemetry allocation failure drops the samples of this task.
    }
    Compression.clear();
}

void TReaderDecompressionMetrics::Append(TSeries& series, TSample sample) {
    sample.Count = std::min(sample.Count, MaxPendingSamples - series.PendingCount);
    if (sample.Count) {
        series.Pending.push_back(sample);
        series.PendingCount += sample.Count;
    }
}

void TReaderDecompressionMetrics::Export(NMetrics::IMetricRegistry& registry) noexcept {
    std::array<std::vector<TSample>, SeriesCount> pending;
    {
        std::lock_guard guard(Lock);
        for (size_t series = 0; series < SeriesCount; ++series) {
            pending[series].swap(Series[series].Pending);
            Series[series].PendingCount = 0;
        }
    }
    std::vector<double> values;
    for (size_t series = 0; series < SeriesCount; ++series) {
        if (!pending[series].empty()) {
            ExportSeries(registry, series, pending[series], values);
        }
    }
}

void TReaderDecompressionMetrics::ExportSeries(NMetrics::IMetricRegistry& registry, size_t series,
    std::vector<TSample>& samples, std::vector<double>& values) noexcept
{
    auto& instrument = Series[series].Instrument;
    size_t sent = 0; // samples before samples[sent] are recorded
    size_t sentCount = 0; // values of samples[sent] that are recorded
    try {
        if (!instrument) {
            instrument = MakeHistogram(registry, series);
        }
        if (instrument) {
            const auto record = [&](size_t sample, size_t count) {
                instrument->RecordMany(values);
                values.clear();
                sent = sample;
                sentCount = count;
            };
            values.reserve(MaxRecordManyValues);
            for (size_t i = 0; i < samples.size(); ++i) {
                for (size_t taken = 0; taken < samples[i].Count;) {
                    const auto chunk = std::min(samples[i].Count - taken, MaxRecordManyValues - values.size());
                    values.insert(values.end(), chunk, samples[i].Elapsed);
                    taken += chunk;
                    if (values.size() == MaxRecordManyValues) {
                        record(i, taken);
                    }
                }
            }
            if (!values.empty()) {
                record(samples.size(), 0);
            }
            return;
        }
    } catch (...) {
        // The failed chunk and the samples after it stay pending. A registry that partly
        // accepted the chunk sees those values again on retry (at-least-once).
    }
    values.clear();
    samples[sent].Count -= sentCount;
    try {
        std::lock_guard guard(Lock);
        for (size_t i = sent; i < samples.size(); ++i) {
            Append(Series[series], samples[i]);
        }
    } catch (...) {
        // A telemetry allocation failure drops the samples.
    }
}

std::shared_ptr<NMetrics::IHistogram> TReaderDecompressionMetrics::MakeHistogram(
    NMetrics::IMetricRegistry& registry, size_t series) const
{
    constexpr std::array<std::string_view, static_cast<size_t>(ECodecKind::Count)> codecNames = {
        "gzip", "lzop", "zstd", "kafka_batch", "custom", "unknown",
    };
    constexpr std::array<std::string_view, OutcomeCount> errorTypes = {
        "", "codec_lookup_error", "decompression_error",
    };
    const auto outcome = series % OutcomeCount;
    auto labels = TopicLabels;
    labels.emplace(std::string(NObservability::MetricLabel::kCodec), codecNames[series % SeriesPerHistogram / OutcomeCount]);
    labels.emplace(std::string(NObservability::MetricLabel::kOutcome),
        outcome == static_cast<size_t>(EOutcome::Ok) ? "ok" : "error");
    if (outcome != static_cast<size_t>(EOutcome::Ok)) {
        labels.emplace(std::string(NObservability::MetricLabel::kErrorType), errorTypes[outcome]);
    }
    const bool compression = series < SeriesPerHistogram;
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
}

void TReaderDecompressionMetrics::Release() noexcept {
    for (auto& series : Series) {
        series.Instrument.reset();
    }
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

// The response pool does not catch exceptions, so none may leave Tick().
void TReaderMetrics::Tick() {
    try {
        Export();
    } catch (...) {
        // Preparing the pass failed: the deltas stay pending for the next pass.
    }
    bool armed = false;
    try {
        armed = Arm();
    } catch (...) {
        // No timer is scheduled: release its context, which would block TDriver::Stop(true).
        NYdbGrpc::IQueueClientContextPtr context;
        std::lock_guard guard(Lock);
        context = std::move(TimerContext);
    }
    if (armed) {
        return;
    }
    try {
        Export(); // values recorded while the pass above was running
    } catch (...) {
        // The final pass failed: the deltas still pending are dropped with the reader.
    }
    try {
        Release();
    } catch (...) {
        // The instruments are dropped with the topics instead.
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
