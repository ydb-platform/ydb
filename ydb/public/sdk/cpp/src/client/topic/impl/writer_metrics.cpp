#include "writer_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <string>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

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

} // namespace NYdb::NTopic
