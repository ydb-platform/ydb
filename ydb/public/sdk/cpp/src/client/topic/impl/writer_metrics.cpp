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

TWriterNameLease::~TWriterNameLease() {
    if (Registry) {
        auto& active = ActiveWriterNames();
        std::lock_guard guard(active.Lock);
        auto it = active.Names.find(Registry);
        it->second.erase(Name);
        if (it->second.empty()) {
            active.Names.erase(it);
        }
    }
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
    return Adopt(new TWriterMetrics(connections->GetMetricExporter(), std::move(registry), std::move(labels)));
}

TWriterMetrics::TWriterMetrics(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : TTopicMetricsSource(std::move(exporter), std::move(registry), std::move(labels),
        NObs::MetricName::kTopicWriterSessionErrors, NObs::MetricDescription::kTopicWriterSessionErrors)
    , ProcessingDuration(*this, Labels, NObs::MetricName::kTopicWriterMessageProcessingDuration,
        NObs::MetricDescription::kTopicWriterMessageProcessingDuration)
    , CompressionDuration(*this, Labels, NObs::MetricName::kTopicWriterCompressionDuration,
        NObs::MetricDescription::kTopicWriterCompressionDuration)
{
}

void TWriterMetrics::OnCompressionQueued(const void* block, size_t messageCount) {
    std::lock_guard guard(ProcessingLock);
    const auto end = Accepted.begin() + static_cast<std::ptrdiff_t>(messageCount);
    Compressions[block].AcceptedAt.assign(Accepted.begin(), end);
    Accepted.erase(Accepted.begin(), end);
}

void TWriterMetrics::OnCompressionStarted(const void* block) {
    const auto startedAt = TClock::now();
    std::lock_guard guard(ProcessingLock);
    Compressions[block].StartedAt = startedAt;
}

void TWriterMetrics::OnCompressionFinished(const void* block) {
    const auto finishedAt = TClock::now();
    TCompression compression;
    {
        std::lock_guard guard(ProcessingLock);
        compression = std::move(Compressions.extract(block).mapped());
    }
    const auto seconds = [finishedAt](TClock::time_point from) {
        return std::chrono::duration<double>(finishedAt - from).count();
    };
    // After ProcessingLock: marking may take the exporter mutex.
    CompressionDuration.Record(seconds(compression.StartedAt));
    for (const auto acceptedAt : compression.AcceptedAt) {
        ProcessingDuration.Record(seconds(acceptedAt));
    }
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
