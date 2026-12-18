#include "writer_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <algorithm>
#include <initializer_list>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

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
    const TWriteSessionSettings& settings,
    std::uint64_t bufferLimit)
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
    auto metrics = Adopt(new TWriterMetrics(connections->GetMetricExporter(), std::move(registry), std::move(labels),
        bufferLimit, settings.Codec_));
    if (metrics) {
        // After Attach: an idle writer publishes its limit and an age of 0 too.
        metrics->Buffer.MarkDirty();
        metrics->Delivery.MarkDirty();
    }
    return metrics;
}

TWriterMetrics::TWriterMetrics(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, std::uint64_t bufferLimit,
    ECodec codec)
    : TTopicMetricsSource(std::move(exporter), std::move(registry), std::move(labels),
        NObs::MetricName::kTopicWriterSessionErrors, NObs::MetricDescription::kTopicWriterSessionErrors)
    , Buffer(*this, bufferLimit)
    , BufferWait(*this, Labels, NObs::MetricName::kTopicWriterBufferWaitDuration,
        NObs::MetricDescription::kTopicWriterBufferWaitDuration)
    , AckDuration(*this, Labels, NObs::MetricName::kTopicWriterMessageAckDuration,
        NObs::MetricDescription::kTopicWriterMessageAckDuration)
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

bool TWriterMetrics::TBuffer::Export(size_t& budget, bool final) {
    // A closed writer, and every writer at the final visit, takes its contribution back from both series.
    const bool open = !final && !Closed.load();
    const bool done = ExportUsed(open ? static_cast<double>(Used.load()) : 0, open, budget, final);
    return ExportGauge(LimitGauge, open, BaseLabels(), NObs::MetricName::kTopicWriterBufferLimitBytes,
        NObs::MetricDescription::kTopicWriterBufferLimitBytes, NObs::MetricUnit::kBytes, budget,
        [limit = Limit] { return std::optional<double>(limit); }) && done;
}

bool TWriterMetrics::TBuffer::ExportUsed(double value, bool open, size_t& budget, bool final) {
    // An open writer registers the series even at 0, so that an idle writer publishes a point.
    if (UsedRefused || (value == UsedPublished && (UsedGauge || !open))) {
        return true;
    }
    if (!UsedGauge) {
        if (!budget) {
            return false;
        }
        --budget;
        try {
            UsedGauge = Registry().Gauge(std::string(NObs::MetricName::kTopicWriterBufferUsedBytes), BaseLabels(),
                std::string(NObs::MetricDescription::kTopicWriterBufferUsedBytes), std::string(NObs::MetricUnit::kBytes));
        } catch (...) {
            if (!final) {
                MarkDirty(); // transient: the next cycle registers again
            }
            return final; // nothing was published, so the final visit has nothing to take back
        }
        UsedRefused = !UsedGauge;
        if (UsedRefused) {
            return true;
        }
    }
    if (!budget) {
        return false;
    }
    --budget;
    // Published first: a registry that throws may have applied the delta, so it is not sent again.
    UsedGauge->Add(value - std::exchange(UsedPublished, value));
    return true;
}

void TWriterMetrics::TBuffer::Release() noexcept {
    UsedGauge.reset();
    LimitGauge.reset();
}

void TWriterMetrics::TDelivery::PublishLocked() noexcept {
    Age->Oldest.store(Unfinished.empty() ? TClock::time_point::max() : Unfinished.front().AcceptedAt);
}

void TWriterMetrics::TDelivery::Accept() noexcept {
    const auto now = TClock::now();
    std::lock_guard guard(Lock);
    if (!Age->Closed.load()) {
        Unfinished.push_back({.AcceptedAt = now, .FirstSentAt = {}});
        PublishLocked();
    }
}

void TWriterMetrics::TDelivery::Sent(size_t inFlight) noexcept {
    const auto now = TClock::now();
    std::lock_guard guard(Lock);
    for (const auto end = std::min(inFlight, Unfinished.size()); Stamped < end; ++Stamped) {
        Unfinished[Stamped].FirstSentAt = now; // a resend after a retry is below Stamped: not reset
    }
}

void TWriterMetrics::TDelivery::Complete(std::uint64_t count) noexcept {
    const auto now = TClock::now();
    std::vector<double> samples;
    std::lock_guard guard(Lock);
    const auto completed = static_cast<size_t>(std::min<std::uint64_t>(count, Unfinished.size()));
    for (size_t i = 0; i < completed; ++i) {
        if (const auto sent = Unfinished.front().FirstSentAt; sent != TClock::time_point{}) {
            samples.push_back(std::chrono::duration<double>(now - sent).count());
        }
        Unfinished.pop_front();
    }
    Stamped -= std::min(Stamped, completed);
    PublishLocked();
    AckDuration.Record(samples); // one histogram lock for the whole acknowledgement
}

void TWriterMetrics::TDelivery::Complete(TClock::time_point firstHandOffAt) noexcept {
    const auto now = TClock::now();
    std::lock_guard guard(Lock);
    if (Age->Closed.load()) {
        return;
    }
    if (firstHandOffAt != TClock::time_point{}) {
        AckDuration.Record(std::chrono::duration<double>(now - firstHandOffAt).count());
    }
    Unfinished.pop_front(); // the record was admitted before it entered the producer's queues
    PublishLocked();
}

void TWriterMetrics::TDelivery::Close() noexcept {
    {
        std::lock_guard guard(Lock);
        if (Age->Closed.exchange(true)) { // collections stop reporting before the gauge is released
            return;
        }
        Unfinished.clear(); // abandoned: no acknowledgement sample
    }
    MarkDirty(); // the next pass releases the age gauge
}

bool TWriterMetrics::TDelivery::Export(size_t& budget, bool final) {
    // A closed writer, and every writer at the final visit, releases the gauge.
    return ExportGauge(AgeGauge, !final && !Age->Closed.load(), BaseLabels(),
        NObs::MetricName::kTopicWriterSendingOldestAge, NObs::MetricDescription::kTopicWriterSendingOldestAge,
        NObs::MetricUnit::kSeconds, budget, [age = Age]() -> std::optional<double> {
            if (age->Closed.load()) {
                return std::nullopt;
            }
            const auto oldest = age->Oldest.load();
            return oldest == TClock::time_point::max()
                ? 0.0
                : std::chrono::duration<double>(TClock::now() - oldest).count();
        });
}

void TWriterMetrics::TDelivery::Release() noexcept {
    AgeGauge.reset();
}

} // namespace NYdb::NTopic
