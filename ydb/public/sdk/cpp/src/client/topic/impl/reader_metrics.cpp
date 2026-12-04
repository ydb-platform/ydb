#include "reader_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

TReaderMetrics::TTopic::TTopic(std::weak_ptr<TReaderMetrics> owner, NMetrics::TLabels labels)
    : Owner(std::move(owner))
    , Labels(std::move(labels))
{
}

bool TReaderMetrics::TTopic::MarkDirty() {
    if (Dirty.exchange(true, std::memory_order_acq_rel)) {
        return false;
    }
    auto owner = Owner.lock();
    return owner && owner->AddDirtyTopic(shared_from_this());
}

void TReaderMetrics::TTopic::ScheduleFlush() {
    if (auto owner = Owner.lock()) {
        owner->ScheduleFlush();
    }
}

void TReaderMetrics::TTopic::Flush(NMetrics::IMetricRegistry& registry) {
    Dirty.store(false, std::memory_order_release);
    if (!Registered.load(std::memory_order_acquire) && !Register(registry)) {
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

bool TReaderMetrics::TTopic::Register(NMetrics::IMetricRegistry& registry) {
    // A concurrent flush that is registering the counters will also export these values.
    if (Registering.exchange(true, std::memory_order_acq_rel)) {
        return false;
    }

    const auto makeCounter = [&](std::string_view name, std::string_view description) {
        return registry.Counter(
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
        // Values stay pending and the next flush of this topic retries the registration.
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
    const std::function<IExecutor::TPtr()>& getExecutor)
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
    return std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels), getExecutor());
}

TReaderMetrics::TReaderMetrics(
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels, std::weak_ptr<IExecutor> executor)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
    , Executor(std::move(executor))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(weak_from_this(), std::move(labels)));
    }
    return topic;
}

bool TReaderMetrics::AddDirtyTopic(std::shared_ptr<TTopic> topic) {
    std::lock_guard guard(Lock);
    DirtyTopics.push_back(std::move(topic));
    return !std::exchange(FlushScheduled, true);
}

void TReaderMetrics::ScheduleFlush() {
    if (auto executor = Executor.lock()) {
        executor->Post([self = shared_from_this()] {
            self->Flush();
        });
    }
}

void TReaderMetrics::Flush() {
    std::vector<std::shared_ptr<TTopic>> topics;
    {
        std::lock_guard guard(Lock);
        topics.swap(DirtyTopics);
        FlushScheduled = false;
    }
    for (const auto& topic : topics) {
        topic->Flush(*Registry);
    }
}

} // namespace NYdb::NTopic
