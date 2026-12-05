#include "reader_metrics.h"

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/executor/executor.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

namespace {

// Shared by all readers and intentionally never destroyed: a flush never stops its own thread,
// and readers owned by static objects can still schedule flushes during static destruction.
IExecutor& GetMetricsExecutor() {
    static IExecutor* const executor = [] {
        auto* executor = new IExecutor::TPtr(CreateThreadPoolExecutor(1));
        (*executor)->Start();
        return executor->get();
    }();
    return *executor;
}

} // namespace

TReaderMetrics::TTopic::TTopic(std::shared_ptr<TReaderMetrics> owner, NMetrics::TLabels labels)
    : Owner(std::move(owner))
    , Labels(std::move(labels))
{
}

bool TReaderMetrics::TTopic::MarkDirty() {
    if (Dirty.exchange(true, std::memory_order_acq_rel)) {
        return false;
    }
    return Owner->AddDirtyTopic(shared_from_this());
}

void TReaderMetrics::TTopic::ScheduleFlush() {
    Owner->ScheduleFlush();
}

void TReaderMetrics::TTopic::Flush(NMetrics::IMetricRegistry& registry) {
    Dirty.store(false, std::memory_order_release);
    if (!Registered.load(std::memory_order_acquire) && !Register(registry)) {
        return;
    }

    for (auto* counter : {&ReceivedMessages, &DeliveredMessages, &CommitQueued, &CommitAcknowledged}) {
        const auto count = counter->Pending.exchange(0, std::memory_order_relaxed);
        if (count && counter->Counter) {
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
    // Start the thread here, so that a failure is reported to the caller and not from a callback.
    GetMetricsExecutor();
    return std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels));
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& weakTopic = Topics[path];
    auto topic = weakTopic.lock();
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(shared_from_this(), std::move(labels)));
        weakTopic = topic;
    }
    return topic;
}

bool TReaderMetrics::AddDirtyTopic(std::shared_ptr<TTopic> topic) {
    std::lock_guard guard(Lock);
    DirtyTopics.push_back(std::move(topic));
    return !std::exchange(FlushScheduled, true);
}

void TReaderMetrics::ScheduleFlush() {
    GetMetricsExecutor().Post([self = shared_from_this()] {
        self->Flush();
    });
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
