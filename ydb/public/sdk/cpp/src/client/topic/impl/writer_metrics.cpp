#include "writer_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <initializer_list>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

namespace {

struct TActiveWriterNames {
    std::mutex Lock;
    std::unordered_map<const NMetrics::IMetricRegistry*, std::unordered_set<std::string_view>> Names;
};

TActiveWriterNames& ActiveWriterNames() {
    // Sessions owned by static objects can release leases during process shutdown.
    static auto* const names = new TActiveWriterNames;
    return *names;
}

// The codec values of the reader's duration series.
std::string_view CodecName(ECodec codec) {
    switch (codec) {
        case ECodec::GZIP:
            return "gzip";
        case ECodec::LZOP:
            return "lzop";
        case ECodec::ZSTD:
            return "zstd";
        case ECodec::KAFKA_BATCH:
            return "kafka_batch";
        default:
            return codec >= ECodec::CUSTOM && static_cast<std::uint32_t>(codec) <= 19'999 ? "custom" : "unknown";
    }
}

NMetrics::TLabels DurationLabels(NMetrics::TLabels labels, ECodec codec, bool failed) {
    labels.emplace(std::string(NObs::MetricLabel::kCodec), CodecName(codec));
    labels.emplace(std::string(NObs::MetricLabel::kOutcome), failed ? "error" : "ok");
    if (failed) {
        labels.emplace(std::string(NObs::SpanAttr::kErrorType), "compression_error");
    }
    return labels;
}

} // namespace

bool TWriterNameLease::TryAcquire(const NMetrics::IMetricRegistry* registry, std::string_view name) {
    auto& active = ActiveWriterNames();
    std::lock_guard guard(active.Lock);
    auto [it, inserted] = active.Names.try_emplace(registry, std::initializer_list<std::string_view>{name});
    if (!inserted && !it->second.insert(name).second) {
        return false;
    }

    Registry = registry;
    Name = name;
    return true;
}

void TWriterNameLease::Release() noexcept {
    auto& active = ActiveWriterNames();
    std::lock_guard guard(active.Lock);
    if (Registry) {
        auto it = active.Names.find(Registry);
        it->second.erase(Name);
        if (it->second.empty()) {
            active.Names.erase(it);
        }
        Registry = nullptr;
    }
}

TWriterNameLease::~TWriterNameLease() {
    Release();
}

std::shared_ptr<TWriterMetrics> TWriterMetrics::Create(
    const std::shared_ptr<TGRpcConnectionsImpl>& connections,
    const TWriteSessionSettings& settings)
{
    if (settings.WriterName_.empty()) {
        return {};
    }
    auto registry = connections->GetExternalMetricRegistry();
    if (!registry) {
        return {};
    }
    NMetrics::TLabels labels{
        {std::string(NObs::MetricLabel::kTopic), settings.Path_},
        {std::string(NObs::MetricLabel::kWriterName), settings.WriterName_},
    };
    return Adopt(new TWriterMetrics(connections->GetMetricExporter(), std::move(registry), std::move(labels),
        settings.Codec_));
}

TWriterMetrics::TWriterMetrics(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, ECodec codec)
    : TTopicMetricsSource(std::move(exporter), std::move(registry), std::move(labels),
        NObs::MetricName::kTopicWriterSessionErrors, NObs::MetricDescription::kTopicWriterSessionErrors)
    , ProcessingOk(*this, DurationLabels(Labels, codec, false), NObs::MetricName::kTopicWriterMessageProcessingDuration,
        NObs::MetricDescription::kTopicWriterMessageProcessingDuration)
    , ProcessingError(*this, DurationLabels(Labels, codec, true), NObs::MetricName::kTopicWriterMessageProcessingDuration,
        NObs::MetricDescription::kTopicWriterMessageProcessingDuration)
    , CompressionOk(*this, DurationLabels(Labels, codec, false), NObs::MetricName::kTopicWriterCompressionDuration,
        NObs::MetricDescription::kTopicWriterCompressionDuration)
    , CompressionError(*this, DurationLabels(Labels, codec, true), NObs::MetricName::kTopicWriterCompressionDuration,
        NObs::MetricDescription::kTopicWriterCompressionDuration)
{
}

std::shared_ptr<TWriterMetrics::TCompressionTiming> TWriterMetrics::TimeCompression(
    const std::shared_ptr<TWriterMetrics>& metrics, size_t messageCount)
{
    if (!metrics) {
        return {};
    }
    std::lock_guard guard(metrics->ProcessingLock);
    const auto begin = metrics->Accepted.begin();
    const auto end = begin + static_cast<std::ptrdiff_t>(messageCount);
    auto timing = std::make_shared<TCompressionTiming>(metrics, std::vector<TClock::time_point>(begin, end));
    metrics->Accepted.erase(begin, end);
    return timing;
}

TWriterMetrics::TCompressionTiming::TCompressionTiming(std::shared_ptr<TWriterMetrics> metrics,
    std::vector<TClock::time_point> acceptedAt) noexcept
    : Metrics(std::move(metrics))
    , AcceptedAt(std::move(acceptedAt))
{
}

TWriterMetrics::TCompressionTiming::~TCompressionTiming() {
    if (StartedAt) {
        const auto failedAt = TClock::now();
        Metrics->CompressionError.Record(std::chrono::duration<double>(failedAt - *StartedAt).count());
        Metrics->ProcessingError.Record(SinceAccepted(failedAt));
    }
}

void TWriterMetrics::TCompressionTiming::OnStarted() noexcept {
    StartedAt = TClock::now();
}

void TWriterMetrics::TCompressionTiming::OnFinished() noexcept {
    if (const auto startedAt = std::exchange(StartedAt, std::nullopt)) {
        Metrics->CompressionOk.Record(std::chrono::duration<double>(TClock::now() - *startedAt).count());
    }
}

void TWriterMetrics::TCompressionTiming::OnReady() {
    Metrics->ProcessingOk.Record(SinceAccepted(TClock::now()));
}

std::vector<double> TWriterMetrics::TCompressionTiming::SinceAccepted(TClock::time_point at) const {
    std::vector<double> seconds;
    seconds.reserve(AcceptedAt.size());
    for (const auto acceptedAt : AcceptedAt) {
        seconds.push_back(std::chrono::duration<double>(at - acceptedAt).count());
    }
    return seconds;
}

bool TWriterMetrics::TCounts::Export(size_t& budget, bool final) {
    bool done = ExportCounter(Messages, BaseLabels(), NObs::MetricName::kTopicWriterSendingMessages,
        NObs::MetricDescription::kTopicWriterSendingMessages, NObs::MetricUnit::kMessage, budget, final);
    done = ExportCounter(Bytes, BaseLabels(), NObs::MetricName::kTopicWriterSendingBytes,
        NObs::MetricDescription::kTopicWriterSendingBytes, NObs::MetricUnit::kBytes, budget, final,
        /* deltaOnly */ true) && done;
    done = ExportCounter(Written, BaseLabels(), NObs::MetricName::kTopicWriterWrittenMessages,
        NObs::MetricDescription::kTopicWriterWrittenMessages, NObs::MetricUnit::kMessage, budget, final) && done;
    return done;
}

void TWriterMetrics::TCounts::Release() noexcept {
    ReleaseCounter(Messages);
    ReleaseCounter(Bytes);
    ReleaseCounter(Written);
}

} // namespace NYdb::NTopic
