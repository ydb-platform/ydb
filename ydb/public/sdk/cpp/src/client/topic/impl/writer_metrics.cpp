#include "writer_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <initializer_list>
#include <mutex>
#include <optional>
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
        bufferLimit));
    if (metrics) {
        metrics->Buffer.MarkDirty(); // after Attach: an idle writer publishes its limit too
    }
    return metrics;
}

TWriterMetrics::TWriterMetrics(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, std::uint64_t bufferLimit)
    : TTopicMetricsSource(std::move(exporter), std::move(registry), std::move(labels),
        NObs::MetricName::kTopicWriterSessionErrors, NObs::MetricDescription::kTopicWriterSessionErrors)
    , Buffer(*this, bufferLimit)
    , BufferWait(*this, Labels, NObs::MetricName::kTopicWriterBufferWaitDuration,
        NObs::MetricDescription::kTopicWriterBufferWaitDuration)
{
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

} // namespace NYdb::NTopic
