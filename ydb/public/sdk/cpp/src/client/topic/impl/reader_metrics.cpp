#include "reader_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>
#include <ydb/public/sdk/cpp/src/client/impl/observability/shared_observable_gauge_registry.h>

#include <algorithm>
#include <limits>
#include <map>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

// Aggregate the live contributions of all readers with the same gauge labels.
class TPartitionAssignmentSeriesSnapshot final {
    using TTopic = TReaderMetrics::TTopic;

public:
    void Link(TTopic& topic) noexcept {
        std::lock_guard guard(Lock_);
        topic.NextAssignmentContributor = Head_;
        if (Head_) {
            Head_->PreviousAssignmentContributor = &topic;
        }
        Head_ = &topic;
    }

    void Unlink(TTopic& topic) noexcept {
        std::lock_guard guard(Lock_);
        if (auto* previous = topic.PreviousAssignmentContributor) {
            previous->NextAssignmentContributor = topic.NextAssignmentContributor;
        } else {
            Head_ = topic.NextAssignmentContributor;
        }
        if (auto* next = topic.NextAssignmentContributor) {
            next->PreviousAssignmentContributor = topic.PreviousAssignmentContributor;
        }
    }

    double Observe(bool lag) const noexcept {
        std::lock_guard guard(Lock_);
        std::uint64_t total = 0;
        for (auto* topic = Head_; topic; topic = topic->NextAssignmentContributor) {
            std::lock_guard topicGuard(topic->AssignmentLock);
            if (topic->AssignmentTerminal) {
                continue;
            }
            if (lag && !topic->LagAvailable) {
                return std::numeric_limits<double>::quiet_NaN();
            }
            if (lag) {
                for (const auto& [_, partition] : topic->PartitionOffsets) {
                    if (partition.RequestedEnd > partition.Acknowledged) {
                        total = std::max(total, partition.RequestedEnd - partition.Acknowledged);
                    }
                }
            } else {
                total += std::min(topic->AssignmentCount, std::numeric_limits<std::uint64_t>::max() - total);
            }
        }
        return static_cast<double>(total);
    }

private:
    // Each topic owner keeps its series alive and unlinks itself before
    // destruction. Attaching an owner cannot fail because the links live in it.
    mutable std::mutex Lock_;
    TTopic* Head_ = nullptr;
};

class TPartitionAssignmentSeries final {
public:
    static std::shared_ptr<TPartitionAssignmentSeries> GetOrCreate(
        const std::shared_ptr<NMetrics::IMetricRegistry>& registry, const NMetrics::TLabels& labels) noexcept
    {
        struct TKey {
            const NMetrics::IMetricRegistry* Registry;
            NMetrics::TLabels Labels;

            bool operator<(const TKey& other) const noexcept {
                if (Registry != other.Registry) {
                    return std::less<const NMetrics::IMetricRegistry*>{}(Registry, other.Registry);
                }
                return Labels < other.Labels;
            }
        };

        try {
            static std::mutex cacheLock;
            static std::map<TKey, std::weak_ptr<TPartitionAssignmentSeries>> cache;
            std::lock_guard guard(cacheLock);
            std::erase_if(cache, [](const auto& entry) { return entry.second.expired(); });
            auto& series = cache[TKey{registry.get(), labels}];
            if (auto existing = series.lock()) {
                return existing;
            }
            auto result = std::make_shared<TPartitionAssignmentSeries>(registry);
            series = result;
            return result;
        } catch (...) {
            return {};
        }
    }

    explicit TPartitionAssignmentSeries(std::shared_ptr<NMetrics::IMetricRegistry> registry)
        : Registry_(std::move(registry))
        , Snapshot_(std::make_shared<TPartitionAssignmentSeriesSnapshot>())
    {
    }

    void Add(TReaderMetrics::TTopic& topic, const NMetrics::TLabels& labels) noexcept {
        Snapshot_->Link(topic);
        if (RegistrationStarted_.test_and_set(std::memory_order_relaxed)) {
            return;
        }

        CountRegistration_ = Register(labels, false,
            NObservability::MetricName::kTopicReaderPartitionSessionCount,
            NObservability::MetricDescription::kTopicReaderPartitionSessionCount,
            NObservability::MetricUnit::kSession);
        LagRegistration_ = Register(labels, true,
            NObservability::MetricName::kTopicReaderCommitOffsetLagMax,
            NObservability::MetricDescription::kTopicReaderCommitOffsetLagMax,
            NObservability::MetricUnit::kOffset);
    }

    void Remove(TReaderMetrics::TTopic& topic) noexcept {
        Snapshot_->Unlink(topic);
    }

private:
    std::shared_ptr<NMetrics::IObservableGauge> Register(
        const NMetrics::TLabels& labels, bool lag, std::string_view name, std::string_view description,
        std::string_view unit) const noexcept
    {
        try {
            const std::weak_ptr<TPartitionAssignmentSeriesSnapshot> weak = Snapshot_;
            return Registry_->ObservableGauge(
                std::string(name),
                [weak, lag] {
                    if (auto snapshot = weak.lock()) {
                        return snapshot->Observe(lag);
                    }
                    return 0.0;
                },
                labels, std::string(description), std::string(unit));
        } catch (...) {
            return {};
        }
    }

    const std::shared_ptr<NMetrics::IMetricRegistry> Registry_;
    const std::shared_ptr<TPartitionAssignmentSeriesSnapshot> Snapshot_;
    std::atomic_flag RegistrationStarted_ = ATOMIC_FLAG_INIT;
    std::shared_ptr<NMetrics::IObservableGauge> CountRegistration_;
    std::shared_ptr<NMetrics::IObservableGauge> LagRegistration_;
};

TReaderMetrics::TTopic::~TTopic() {
    if (AssignmentSeries) {
        AssignmentSeries->Remove(*this);
    }
}

TReaderMetrics::TTopic::TTopic(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

void TReaderMetrics::TTopic::Flush() {
    RegisterPartitionAssignment();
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
}

void TReaderMetrics::TTopic::StartPartitionAssignment(
    std::uint64_t incarnationId, std::int64_t committedOffset) noexcept
{
    std::lock_guard guard(AssignmentLock);
    if (AssignmentTerminal) {
        return;
    }
    HadAssignment = true;
    ++AssignmentCount;
    if (LagAvailable) {
        try {
            if (committedOffset < 0) {
                LagAvailable = false;
            } else {
                const auto baseline = static_cast<std::uint64_t>(committedOffset);
                PartitionOffsets.try_emplace(incarnationId, TPartitionOffsets{baseline, baseline});
            }
        } catch (...) {
            LagAvailable = false;
        }
    }
}

void TReaderMetrics::TTopic::RegisterPartitionAssignment() noexcept {
    {
        // Registry code runs outside the Reader and assignment locks.
        std::lock_guard guard(AssignmentLock);
        if (!HadAssignment || AssignmentRegistrationStarted) {
            return;
        }
        AssignmentRegistrationStarted = true;
    }

    const auto registry = NMetrics::ResolveSharedObservableGaugeRegistry(Registry);
    if (registry) {
        AssignmentSeries = TPartitionAssignmentSeries::GetOrCreate(registry, Labels);
        if (AssignmentSeries) {
            AssignmentSeries->Add(*this, Labels);
        }
    }
}

void TReaderMetrics::TTopic::UpdateCommitOffsetLagMaxRequestedEnd(
    std::uint64_t incarnationId, std::uint64_t requestedEnd) noexcept
{
    std::lock_guard guard(AssignmentLock);
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        it->second.RequestedEnd = std::max(it->second.RequestedEnd, requestedEnd);
    }
}

void TReaderMetrics::TTopic::UpdateCommitOffsetLagMaxAcknowledged(
    std::uint64_t incarnationId, std::int64_t committedOffset) noexcept
{
    if (committedOffset >= 0) {
        std::lock_guard guard(AssignmentLock);
        if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
            it->second.Acknowledged = std::max(it->second.Acknowledged, static_cast<std::uint64_t>(committedOffset));
        }
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignment(std::uint64_t incarnationId) noexcept {
    std::lock_guard guard(AssignmentLock);
    if (AssignmentCount == 0) {
        return;
    }
    --AssignmentCount;
    PartitionOffsets.erase(incarnationId);
    if (AssignmentCount == 0) {
        LagAvailable = true;
    }
}

void TReaderMetrics::TTopic::MarkPartitionAssignmentsTerminal() noexcept {
    std::lock_guard guard(AssignmentLock);
    AssignmentTerminal = true;
    AssignmentCount = 0;
    PartitionOffsets.clear();
}

void TReaderMetrics::MarkPartitionAssignmentsTerminal() noexcept {
    std::lock_guard guard(Lock);
    for (const auto& [_, topic] : Topics) {
        topic->MarkPartitionAssignmentsTerminal();
    }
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
    , Buffer(Registry, Labels)
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(Registry, std::move(labels)));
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
