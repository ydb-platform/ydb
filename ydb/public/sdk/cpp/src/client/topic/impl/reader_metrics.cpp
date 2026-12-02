#include "reader_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <vector>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderMetrics::TTopic::TTopic(
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, TScheduler scheduler)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
    , Scheduler(std::move(scheduler))
{
}

void TReaderMetrics::TTopic::ScheduleFlush() {
    if (FlushScheduled.exchange(true, std::memory_order_acq_rel)) {
        return;
    }
    Scheduler([topic = weak_from_this()](bool ok) {
        auto self = topic.lock();
        if (ok && self) {
            self->FlushScheduled.store(false, std::memory_order_release);
            self->Flush();
        }
    });
}

void TReaderMetrics::TTopic::Flush() {
    if (!Registered.load(std::memory_order_acquire) && !Register()) {
        return;
    }

    for (auto* counter : {&ReceivedMessages, &DeliveredMessages, &CommitQueued, &CommitAcknowledged}) {
        if (const auto count = counter->Pending.exchange(0, std::memory_order_relaxed)) {
            try {
                counter->Counter->Add(count);
            } catch (...) {
                // A failing metric backend must not break reading; the rejected value is dropped.
            }
        }
    }
}

bool TReaderMetrics::TTopic::Register() {
    // Registry code may call back into the reader and flush again: such a flush,
    // like a concurrent one, keeps its values pending instead of waiting.
    if (Registering.exchange(true, std::memory_order_acq_rel)) {
        return false;
    }

    const auto makeCounter = [this](std::string_view name, std::string_view description) {
        return Registry->Counter(
            std::string(name), Labels, std::string(description), std::string(NObs::MetricUnit::kMessage));
    };
    try {
        ReceivedMessages.Counter = makeCounter(
            NObs::MetricName::kTopicReaderReceivedMessages, NObs::MetricDescription::kTopicReaderReceivedMessages);
        DeliveredMessages.Counter = makeCounter(
            NObs::MetricName::kTopicReaderDeliveredMessages, NObs::MetricDescription::kTopicReaderDeliveredMessages);
        CommitQueued.Counter = makeCounter(
            NObs::MetricName::kTopicReaderCommitQueued, NObs::MetricDescription::kTopicReaderCommitQueued);
        CommitAcknowledged.Counter = makeCounter(
            NObs::MetricName::kTopicReaderCommitAcknowledged, NObs::MetricDescription::kTopicReaderCommitAcknowledged);
    } catch (...) {
        // Values stay pending and the next flush retries the registration.
        Registering.store(false, std::memory_order_release);
        return false;
    }
    Registered.store(true, std::memory_order_release);
    return true;
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<NMetrics::IMetricRegistry> registry,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings,
    TScheduler scheduler)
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
    return std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels), std::move(scheduler));
}

TReaderMetrics::TReaderMetrics(
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, TScheduler scheduler)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
    , Scheduler(std::move(scheduler))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(Registry, std::move(labels), Scheduler));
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
