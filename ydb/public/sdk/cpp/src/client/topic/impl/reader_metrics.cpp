#include "reader_metrics.h"

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <algorithm>
#include <limits>
#include <utility>
#include <vector>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

namespace {
constexpr auto TerminalEpoch = std::numeric_limits<std::uint64_t>::max();
}

TReaderMetrics::TTopic::~TTopic() = default;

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

void TReaderMetrics::TTopic::OnMessagesReceived(std::uint64_t incarnationId, std::uint64_t firstOffset,
    std::uint64_t endOffset, std::uint64_t count, std::uint64_t skipped) noexcept
{
    ReceivedMessages.Add(count);
    if (auto buffer = Buffer.lock()) {
        buffer->Receive(incarnationId, firstOffset, endOffset, count - skipped);
    }
}

void TReaderMetrics::TTopic::OnMessagesDelivered(const TReadSessionEvent::TDataReceivedEvent& event) {
    const auto buffer = Buffer.lock();
    const auto partition = event.GetPartitionSession()->GetPartitionSessionId();
    const auto deliver = [&](const auto& messages) {
        std::uint64_t count = 0;
        for (const auto& message : messages) {
            const auto logicalCount = message.GetLogicalMessageCount();
            count += logicalCount;
            if (buffer) {
                buffer->Deliver(partition, message.GetOffset(), logicalCount);
            }
        }
        DeliveredMessages.Add(count);
    };
    if (event.HasCompressedMessages()) {
        deliver(event.GetCompressedMessages());
    } else {
        deliver(event.GetMessages());
    }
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
        AssignmentSnapshot->Count.store(0, std::memory_order_release);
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
    if (!allowGaugeRegistryCalls) {
        PublishPartitionAssignments();
        return;
    }

    // A registry can reenter Flush. Do not wait, but let the current flusher
    // reconcile any assignment changes that happened during a registry call.
    if (GaugeFlush.exchange(EGaugeFlush::Pending) != EGaugeFlush::Idle) {
        return;
    }
    for (;;) {
        GaugeFlush.exchange(EGaugeFlush::Flushing);
        UpdateAssignmentGaugeRegistration(PublishPartitionAssignments());
        auto expected = EGaugeFlush::Flushing;
        if (GaugeFlush.compare_exchange_strong(expected, EGaugeFlush::Idle)) {
            return;
        }
    }
}

bool TReaderMetrics::TTopic::PublishPartitionAssignments() noexcept {
    std::lock_guard lock(AssignmentLock);
    const auto epoch = AssignmentsEpoch->load(std::memory_order_acquire);
    const bool active = epoch != TerminalEpoch && epoch == AssignmentEpoch && !PartitionOffsets.empty();
    if (active) {
        AssignmentSnapshot->Lag.store(*PartitionLags.rbegin(), std::memory_order_relaxed);
        AssignmentSnapshot->Epoch.store(epoch, std::memory_order_release);
    }
    AssignmentSnapshot->Count.store(active ? PartitionOffsets.size() : 0, std::memory_order_release);
    return active;
}

void TReaderMetrics::TTopic::UpdateAssignmentGaugeRegistration(bool active) noexcept {
    if (!active) {
        CountRegistration.reset();
        LagRegistration.reset();
        GaugeRegistrationAttempted = false;
        return;
    }
    if (GaugeRegistrationAttempted) {
        return;
    }
    GaugeRegistrationAttempted = true;
    auto* registry = dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry.get());
    if (!registry) {
        return;
    }

    const auto registerGauge = [&](bool lag, std::string_view name, std::string_view description,
                                   std::string_view unit) -> std::shared_ptr<NMetrics::IObservableGauge> {
        try {
            return registry->ObservableGauge(std::string(name),
                [snapshot = std::weak_ptr(AssignmentSnapshot), epoch = AssignmentsEpoch, lag]() -> std::optional<double> {
                    const auto published = snapshot.lock();
                    if (!published) {
                        return std::nullopt;
                    }
                    const auto generation = published->Epoch.load(std::memory_order_acquire);
                    const auto count = published->Count.load(std::memory_order_acquire);
                    const auto value = lag ? published->Lag.load(std::memory_order_relaxed) : count;
                    if (!count || generation != published->Epoch.load(std::memory_order_acquire) ||
                        generation != epoch->load(std::memory_order_acquire))
                    {
                        return std::nullopt;
                    }
                    return static_cast<double>(value);
                }, Labels, std::string(description), std::string(unit));
        } catch (...) {
            return {};
        }
    };
    CountRegistration = registerGauge(false, NObs::MetricName::kTopicReaderPartitionSessionCount,
        NObs::MetricDescription::kTopicReaderPartitionSessionCount, NObs::MetricUnit::kSession);
    LagRegistration = registerGauge(true, NObs::MetricName::kTopicReaderCommitOffsetLagMax,
        NObs::MetricDescription::kTopicReaderCommitOffsetLagMax, NObs::MetricUnit::kOffset);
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
        AssignmentSnapshot->Count.store(0, std::memory_order_release);
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignmentLocked(std::uint64_t incarnationId) noexcept {
    if (auto buffer = Buffer.lock()) {
        buffer->RemovePartition(incarnationId);
    }
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        PartitionLags.erase(PartitionLags.find(it->second.Lag()));
        PartitionOffsets.erase(it);
    }
}

void TReaderMetrics::ResetPartitionAssignments() noexcept {
    Buffer->ClearPartitions();
    auto epoch = AssignmentsEpoch->load(std::memory_order_relaxed);
    while (epoch != TerminalEpoch &&
        !AssignmentsEpoch->compare_exchange_weak(epoch, epoch + 1, std::memory_order_release, std::memory_order_relaxed))
    {
    }
}

void TReaderMetrics::MarkPartitionAssignmentsTerminal() noexcept {
    Buffer->ClearPartitions();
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
