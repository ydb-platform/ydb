#include "reader_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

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

TReaderMetrics::TTopic::TTopic(TReaderMetrics& owner, NMetrics::TLabels labels)
    : TNode(owner)
    , Labels(std::move(labels))
{
    Enlist();
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    const std::shared_ptr<TGRpcConnectionsImpl>& connections,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings)
{
    auto registry = connections->GetExternalMetricRegistry();
    if (!registry || settings.ReaderName_.empty()) {
        return nullptr;
    }

    try {
        NMetrics::TLabels labels{
            {std::string(NObs::MetricLabel::kEndpoint), endpoint},
            {std::string(NObs::MetricLabel::kDatabase), database},
            {std::string(NObs::MetricLabel::kReaderName), settings.ReaderName_},
        };
        if (!settings.WithoutConsumer_) {
            labels.emplace(std::string(NObs::MetricLabel::kConsumer), settings.ConsumerName_);
        }
        return Create(connections->GetMetricExporter(), std::move(registry), std::move(labels));
    } catch (...) {
        return nullptr; // out of memory: the reader works without metrics
    }
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry,
    NMetrics::TLabels labels)
{
    return Adopt(new TReaderMetrics(std::move(exporter), std::move(registry), std::move(labels)));
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NObs::TMetricExporter> exporter,
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : TTopicMetricsSource(std::move(exporter), std::move(registry), std::move(labels),
        NObs::MetricName::kTopicReaderSessionErrors, NObs::MetricDescription::kTopicReaderSessionErrors)
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) noexcept {
    try {
        std::lock_guard guard(TopicsLock);
        auto& topic = Topics[path];
        if (!topic) {
            // Built after the insertion: a topic lists itself for good, so it must not die if inserting it throws.
            try {
                auto labels = Labels;
                labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
                topic.reset(new TTopic(*this, std::move(labels)));
            } catch (...) {
                Topics.erase(path); // the map never holds a null topic
                throw;
            }
        }
        return std::shared_ptr<TTopic>(shared_from_this(), topic.get());
    } catch (...) {
        return nullptr; // out of memory: this partition session is not counted
    }
}

void TReaderMetrics::AddReceivedBytes(std::int64_t bytes) noexcept {
    if (bytes > 0) {
        ReceivedBytes.Bytes.Add(static_cast<std::uint64_t>(bytes));
    }
}

bool TReaderMetrics::TTopic::Export(size_t& budget, bool final) {
    bool done = true;
    for (const auto& counter : TopicCounters) {
        done = ExportCounter(this->*counter.Counter, Labels, counter.Name, counter.Description,
            NObs::MetricUnit::kMessage, budget, final) && done;
    }
    return done;
}

void TReaderMetrics::TTopic::Release() noexcept {
    for (const auto& counter : TopicCounters) {
        ReleaseCounter(this->*counter.Counter);
    }
}

bool TReaderMetrics::TReceivedBytes::Export(size_t& budget, bool final) {
    return ExportCounter(Bytes, BaseLabels(), NObs::MetricName::kTopicReaderReceivedBytes,
        NObs::MetricDescription::kTopicReaderReceivedBytes, NObs::MetricUnit::kBytes, budget, final,
        /* deltaOnly */ true);
}

void TReaderMetrics::TReceivedBytes::Release() noexcept {
    ReleaseCounter(Bytes);
}

} // namespace NYdb::NTopic
