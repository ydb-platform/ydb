#include "reader_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <ydb/public/api/protos/ydb_topic.pb.h>

#include <algorithm>
#include <array>
#include <vector>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderDecompressionMetrics::TReaderDecompressionMetrics(
    NMetrics::IMetricRegistry& registry, const NMetrics::TLabels& topicLabels)
    : Registry_(registry)
    , TopicLabels_(topicLabels)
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
    EHistogram type, ECodecKind codec, EOutcome outcome) noexcept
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
        return Registry_.Histogram(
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

void TReaderDecompressionMetrics::Record(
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
            histogram = MakeHistogram(type, codec, outcome);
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

void TReaderDecompressionMetrics::Flush() noexcept {
    std::vector<TObservation> observations;
    {
        std::lock_guard guard(Lock_);
        observations.swap(Observations_);
    }
    for (const auto& observation : observations) {
        Record(observation.Histogram, observation.Codec, observation.Outcome,
               observation.Sample.Elapsed, observation.Sample.Count);
    }
}

TReaderMetrics::TTopic::TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels,
                              std::function<bool()> readerIsBorrowed)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
    , ReaderIsBorrowed(std::move(readerIsBorrowed))
    , Durations(*Registry, Labels)
{
}

void TReaderMetrics::TTopic::Flush() {
    // An inline executor can reach a flush with an outer callback borrow and
    // partition lock still held. Leave samples for the next unlocked caller.
    if (ReaderIsBorrowed && ReaderIsBorrowed()) {
        return;
    }
    if (Registration.load(std::memory_order_acquire) != ERegistration::Ready) {
        auto expected = ERegistration::New;
        if (!Registration.compare_exchange_strong(expected, ERegistration::Registering)) {
            // The thread registering the counters will also drain values accumulated during registration.
            if (expected == ERegistration::Registering) {
                return;
            }
        } else {
            RegisterCounters();
            Registration.store(ERegistration::Ready, std::memory_order_release);
        }
    }

    for (auto* counter : {&ReceivedMessages, &DeliveredMessages, &CommitQueued, &CommitAcknowledged}) {
        const auto count = counter->Pending.exchange(0, std::memory_order_relaxed);
        if (count && counter->Counter) {
            try {
                counter->Counter->Add(count);
            } catch (...) {
                // A failed measurement must not interrupt delivery or commit.
            }
        }
    }
    Durations.Flush();
}

void TReaderMetrics::TTopic::RegisterCounters() {
    const auto makeCounter = [this](std::string_view name, std::string_view description) {
        try {
            return Registry->Counter(
                std::string(name), Labels, std::string(description), std::string(NObs::MetricUnit::kMessage));
        } catch (...) {
            return std::shared_ptr<NMetrics::ICounter>{};
        }
    };
    ReceivedMessages.Counter = makeCounter(
        NObs::MetricName::kTopicReaderReceivedMessages, NObs::MetricDescription::kTopicReaderReceivedMessages);
    DeliveredMessages.Counter = makeCounter(
        NObs::MetricName::kTopicReaderDeliveredMessages, NObs::MetricDescription::kTopicReaderDeliveredMessages);
    CommitQueued.Counter = makeCounter(
        NObs::MetricName::kTopicReaderCommitQueued, NObs::MetricDescription::kTopicReaderCommitQueued);
    CommitAcknowledged.Counter = makeCounter(
        NObs::MetricName::kTopicReaderCommitAcknowledged, NObs::MetricDescription::kTopicReaderCommitAcknowledged);
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<NMetrics::IMetricRegistry> registry,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings)
{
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
    return std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels));
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path, std::function<bool()> readerIsBorrowed) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(Registry, std::move(labels), std::move(readerIsBorrowed)));
    }
    return topic;
}

void TReaderMetrics::Flush() {
    std::vector<std::shared_ptr<TTopic>> topics;
    {
        std::lock_guard guard(Lock);
        topics.reserve(Topics.size());
        for (const auto& [_, topic] : Topics) {
            topics.push_back(topic);
        }
    }
    for (const auto& topic : topics) {
        topic->Flush();
    }
}

} // namespace NYdb::NTopic
