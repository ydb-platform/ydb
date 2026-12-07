#include "reader_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <algorithm>
#include <limits>
#include <utility>

namespace NYdb::inline Dev::NTopic {

namespace NObs = NObservability;

namespace {

constexpr auto TerminalEpoch = std::numeric_limits<std::uint64_t>::max();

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

TReaderMetrics::TTopic::TTopic(NMetrics::TLabels labels, std::shared_ptr<const std::atomic<std::uint64_t>> assignmentsEpoch)
    : Labels(std::move(labels))
    , AssignmentsEpoch(std::move(assignmentsEpoch))
{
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
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        PartitionLags.erase(PartitionLags.find(it->second.Lag()));
        PartitionOffsets.erase(it);
    }
}

std::shared_ptr<TReaderMetrics> TReaderMetrics::Create(
    std::shared_ptr<TGRpcConnectionsImpl> connections,
    const std::string& endpoint,
    const std::string& database,
    const TReadSessionSettings& settings)
{
    auto registry = connections->GetExternalMetricRegistry();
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
    auto metrics = std::make_shared<TReaderMetrics>(std::move(registry), std::move(labels));
    metrics->Connections = std::move(connections);
    metrics->Arm();
    return metrics;
}

TReaderMetrics::TReaderMetrics(std::shared_ptr<NMetrics::IMetricRegistry> registry, NMetrics::TLabels labels)
    : Registry(std::move(registry))
    , Labels(std::move(labels))
{
}

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::GetTopic(const std::string& path) {
    std::lock_guard guard(Lock);
    auto& topic = Topics[path];
    if (!topic) {
        auto labels = Labels;
        labels.emplace(std::string(NObs::MetricLabel::kTopic), path);
        topic.reset(new TTopic(std::move(labels), AssignmentsEpoch));
    }
    return topic;
}

void TReaderMetrics::ResetPartitionAssignments() noexcept {
    auto epoch = AssignmentsEpoch->load(std::memory_order_relaxed);
    while (epoch != TerminalEpoch &&
        !AssignmentsEpoch->compare_exchange_weak(epoch, epoch + 1, std::memory_order_release, std::memory_order_relaxed))
    {
    }
}

void TReaderMetrics::MarkPartitionAssignmentsTerminal() noexcept {
    AssignmentsEpoch->store(TerminalEpoch, std::memory_order_release);
}

void TReaderMetrics::Stop() {
    NYdbGrpc::IQueueClientContextPtr context;
    {
        std::lock_guard guard(Lock);
        Stopped = true;
        context = std::move(TimerContext);
    }
    if (context) {
        context->Cancel();
    }
}

void TReaderMetrics::Export() {
    for (const auto& topic : CopyTopics()) {
        for (const auto& counter : TopicCounters) {
            ExportCounter(topic.get()->*counter.Counter, topic->Labels,
                counter.Name, counter.Description, NObs::MetricUnit::kMessage);
        }
        ExportGauges(*topic);
    }
}

bool TReaderMetrics::Arm() {
    auto context = Connections->CreateContext(); // empty once the driver is stopping
    NYdbGrpc::IQueueClientContextPtr fired; // the previous timer context is released outside Lock
    {
        std::lock_guard guard(Lock);
        fired = std::exchange(TimerContext, Stopped ? nullptr : context);
        if (!TimerContext) {
            return false;
        }
    }
    Connections->ScheduleCallback(ExportPeriod, [self = shared_from_this()](bool) {
        // gRPC completion thread: only hand the pass over to the response pool.
        self->Connections->PostToResponseQueue([self] { self->Tick(); });
    }, std::move(context));
    return true;
}

void TReaderMetrics::Tick() {
    Export();
    if (!Arm()) {
        Export(); // values recorded while the pass above was running
        Release();
    }
}

void TReaderMetrics::Release() {
    // Instruments are dropped on the export thread, so no registry destructor runs elsewhere.
    for (const auto& topic : CopyTopics()) {
        for (const auto& counter : TopicCounters) {
            (topic.get()->*counter.Counter).Instrument.reset();
        }
        topic->CountRegistration.reset();
        topic->LagRegistration.reset();
    }
}

std::vector<std::shared_ptr<TReaderMetrics::TTopic>> TReaderMetrics::CopyTopics() {
    std::vector<std::shared_ptr<TTopic>> topics;
    std::lock_guard guard(Lock);
    topics.reserve(Topics.size());
    for (const auto& [_, topic] : Topics) {
        topics.push_back(topic);
    }
    return topics;
}

void TReaderMetrics::ExportCounter(TCounter& counter, const NMetrics::TLabels& labels,
    std::string_view name, std::string_view description, std::string_view unit)
{
    if (!counter.Pending.load(std::memory_order_relaxed)) {
        return;
    }
    std::uint64_t delta = 0;
    try {
        if (!counter.Instrument) {
            counter.Instrument = Registry->Counter(
                std::string(name), labels, std::string(description), std::string(unit));
        }
        if (counter.Instrument) {
            delta = counter.Pending.exchange(0, std::memory_order_relaxed);
            counter.Instrument->Add(delta);
            delta = 0;
        }
    } catch (...) {
        // The registry failed: the delta stays pending for the next pass.
    }
    if (delta) {
        counter.Pending.fetch_add(delta, std::memory_order_relaxed);
    }
}

void TReaderMetrics::ExportGauges(TTopic& topic) {
    if (!topic.PublishPartitionAssignments()) {
        topic.CountRegistration.reset();
        topic.LagRegistration.reset();
        topic.GaugeRegistrationAttempted = false;
        return;
    }
    if (topic.GaugeRegistrationAttempted) {
        return;
    }
    topic.GaugeRegistrationAttempted = true;
    auto* registry = dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry.get());
    if (!registry) {
        return;
    }

    const auto registerGauge = [&](bool lag, std::string_view name, std::string_view description,
                                   std::string_view unit) -> std::shared_ptr<NMetrics::IObservableGauge> {
        try {
            return registry->ObservableGauge(std::string(name),
                [snapshot = std::weak_ptr(topic.AssignmentSnapshot), epoch = AssignmentsEpoch, lag]() -> std::optional<double> {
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
                }, topic.Labels, std::string(description), std::string(unit));
        } catch (...) {
            return {};
        }
    };
    topic.CountRegistration = registerGauge(false, NObs::MetricName::kTopicReaderPartitionSessionCount,
        NObs::MetricDescription::kTopicReaderPartitionSessionCount, NObs::MetricUnit::kSession);
    topic.LagRegistration = registerGauge(true, NObs::MetricName::kTopicReaderCommitOffsetLagMax,
        NObs::MetricDescription::kTopicReaderCommitOffsetLagMax, NObs::MetricUnit::kOffset);
}

} // namespace NYdb::NTopic
