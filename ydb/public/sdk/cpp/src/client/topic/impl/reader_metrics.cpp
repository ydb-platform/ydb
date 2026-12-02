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

namespace {
constexpr auto TerminalEpoch = std::numeric_limits<std::uint64_t>::max();
}

// Aggregate the live contributions of all readers with the same gauge labels.
class TPartitionAssignmentSeriesSnapshot final {
    using TTopic = TReaderMetrics::TTopic;

public:
    void Link(TTopic& topic) noexcept {
        std::lock_guard guard(Lock_);
        topic.PreviousAssignmentContributor = nullptr;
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

    std::optional<double> Observe(bool lag) const noexcept {
        std::lock_guard guard(Lock_);
        std::uint64_t total = 0;
        bool observed = false;
        for (auto* topic = Head_; topic; topic = topic->NextAssignmentContributor) {
            std::lock_guard topicGuard(topic->AssignmentLock);
            const auto epoch = topic->AssignmentsEpoch->load(std::memory_order_acquire);
            if (epoch == TerminalEpoch || epoch != topic->AssignmentEpoch ||
                topic->PartitionOffsets.empty() || !topic->PublishedCount)
            {
                continue;
            }
            observed = true;
            if (lag) {
                total = std::max(total, topic->PublishedLag);
            } else {
                total += std::min(topic->PublishedCount, TerminalEpoch - total);
            }
        }
        if (observed) {
            return static_cast<double>(total);
        }
        return std::nullopt;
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
            auto* registry = dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry_.get());
            return registry->ObservableGauge(
                std::string(name),
                [weak, lag]() -> std::optional<double> {
                    if (auto snapshot = weak.lock()) {
                        return snapshot->Observe(lag);
                    }
                    return std::nullopt;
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

TReaderMetrics::TTopic::TTopic(
    std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels,
    std::shared_ptr<const std::atomic<std::uint64_t>> assignmentsEpoch,
    std::weak_ptr<TReaderBufferMetrics> buffer)
    : AssignmentsEpoch(std::move(assignmentsEpoch))
    , Registry(std::move(registry))
    , Labels(std::move(labels))
    , Buffer(std::move(buffer))
{
}

void TReaderMetrics::TTopic::Flush(bool allowGaugeRegistryCalls, bool flushReaderBuffer) {
    if (flushReaderBuffer) {
        if (auto buffer = Buffer.lock()) {
            buffer->Flush(false);
        }
    }
    FlushPartitionAssignments(allowGaugeRegistryCalls);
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

std::uint64_t TReaderMetrics::TTopic::TPartitionOffsets::Lag() const noexcept {
    return Acknowledged && RequestedEnd > *Acknowledged ? RequestedEnd - *Acknowledged : 0;
}

void TReaderMetrics::TTopic::StartPartitionAssignment(
    std::uint64_t incarnationId, std::int64_t committedOffset, std::optional<std::uint64_t> replaced) noexcept
{
    std::lock_guard guard(AssignmentLock);
    const auto epoch = AssignmentsEpoch->load(std::memory_order_acquire);
    if (epoch == TerminalEpoch) {
        return;
    }
    if (epoch != AssignmentEpoch) {
        PartitionOffsets.clear();
        PartitionLags.clear();
        AssignmentEpoch = epoch;
        PublishedCount = 0;
    }
    if (replaced) {
        RemovePartitionAssignmentLocked(*replaced);
    }
    try {
        TPartitionOffsets offsets;
        if (committedOffset >= 0) {
            offsets.RequestedEnd = static_cast<std::uint64_t>(committedOffset);
            offsets.Acknowledged = offsets.RequestedEnd;
        }
        const auto lag = PartitionLags.insert(0);
        try {
            if (PartitionOffsets.try_emplace(incarnationId, offsets).second) {
                return;
            }
        } catch (...) {
        }
        PartitionLags.erase(lag);
    } catch (...) {
    }
}

void TReaderMetrics::TTopic::FlushPartitionAssignments(bool allowGaugeRegistryCalls) noexcept {
    const bool manageRegistration = allowGaugeRegistryCalls &&
        !AssignmentFlushing.test_and_set(std::memory_order_acquire);
    struct TFlushGuard {
        std::atomic_flag* Flag;
        ~TFlushGuard() {
            if (Flag) {
                Flag->clear(std::memory_order_release);
            }
        }
    } guard{manageRegistration ? &AssignmentFlushing : nullptr};

    bool active;
    {
        std::lock_guard lock(AssignmentLock);
        const auto epoch = AssignmentsEpoch->load(std::memory_order_acquire);
        active = epoch != TerminalEpoch && epoch == AssignmentEpoch && !PartitionOffsets.empty();
        PublishedCount = active ? PartitionOffsets.size() : 0;
        PublishedLag = active ? *PartitionLags.rbegin() : 0;
    }
    if (!manageRegistration) {
        return;
    }
    if (!active) {
        if (AssignmentSeries) {
            AssignmentSeries->Remove(*this);
            AssignmentSeries.reset();
        }
        return;
    }
    if (!AssignmentSeries) {
        const auto registry = NMetrics::ResolveSharedObservableGaugeRegistry(Registry);
        if (dynamic_cast<NMetrics::IObservableGaugeRegistry*>(registry.get())) {
            AssignmentSeries = TPartitionAssignmentSeries::GetOrCreate(registry, Labels);
            if (AssignmentSeries) {
                AssignmentSeries->Add(*this, Labels);
            }
        }
    }
}

void TReaderMetrics::TTopic::UpdateCommitOffsetLagMaxRequestedEnd(
    std::uint64_t incarnationId, std::uint64_t requestedEnd) noexcept
{
    UpdatePartitionOffsets(incarnationId, requestedEnd, std::nullopt);
}

void TReaderMetrics::TTopic::UpdateCommitOffsetLagMaxAcknowledged(
    std::uint64_t incarnationId, std::int64_t committedOffset) noexcept
{
    if (committedOffset >= 0) {
        UpdatePartitionOffsets(incarnationId, std::nullopt, static_cast<std::uint64_t>(committedOffset));
    }
}

void TReaderMetrics::TTopic::UpdatePartitionOffsets(std::uint64_t incarnationId,
    std::optional<std::uint64_t> requested, std::optional<std::uint64_t> acknowledged) noexcept
{
    std::lock_guard guard(AssignmentLock);
    if (AssignmentEpoch != AssignmentsEpoch->load(std::memory_order_acquire)) {
        return;
    }
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        auto& offsets = it->second;
        const auto previousLag = offsets.Lag();
        if (requested) {
            offsets.RequestedEnd = std::max(offsets.RequestedEnd, *requested);
        }
        if (acknowledged) {
            offsets.Acknowledged = std::max(offsets.Acknowledged.value_or(0), *acknowledged);
        }
        if (const auto lag = offsets.Lag(); lag != previousLag) {
            auto node = PartitionLags.extract(PartitionLags.find(previousLag));
            node.value() = lag;
            PartitionLags.insert(std::move(node));
        }
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignment(std::uint64_t incarnationId) noexcept {
    std::lock_guard guard(AssignmentLock);
    RemovePartitionAssignmentLocked(incarnationId);
    if (PartitionOffsets.empty()) {
        PublishedCount = 0;
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignmentLocked(std::uint64_t incarnationId) noexcept {
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        PartitionLags.erase(PartitionLags.find(it->second.Lag()));
        PartitionOffsets.erase(it);
    }
}

void TReaderMetrics::ResetPartitionAssignments() noexcept {
    if (AssignmentsEpoch->load(std::memory_order_relaxed) != TerminalEpoch) {
        AssignmentsEpoch->fetch_add(1, std::memory_order_release);
    }
}

void TReaderMetrics::MarkPartitionAssignmentsTerminal() noexcept {
    AssignmentsEpoch->store(TerminalEpoch, std::memory_order_release);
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
    , Buffer(std::make_shared<TReaderBufferMetrics>(Registry, Labels))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(Registry, std::move(labels), AssignmentsEpoch, Buffer));
    }
    return topic;
}

void TReaderMetrics::Flush(bool allowGaugeRegistryCalls) {
    Buffer->Flush(allowGaugeRegistryCalls);
    std::vector<std::shared_ptr<TTopic>> topics;
    {
        std::lock_guard guard(Lock);
        topics.reserve(Topics.size());
        for (const auto& [_, topic] : Topics) {
            topics.push_back(topic);
        }
    }
    for (const auto& topic : topics) {
        topic->Flush(allowGaugeRegistryCalls);
    }
}

} // namespace NYdb::NTopic
