#include "reader_metrics.h"

#define INCLUDE_YDB_INTERNAL_H
#include <ydb/public/sdk/cpp/src/client/impl/internal/grpc_connections/grpc_connections.h>
#undef INCLUDE_YDB_INTERNAL_H

#include <ydb/public/sdk/cpp/src/client/impl/observability/constants.h>

#include <algorithm>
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

TReaderMetrics::TTopic::TTopic(NMetrics::TLabels labels, bool trackAssignments, std::shared_ptr<TReaderBufferMetrics> buffer)
    : Labels(std::move(labels))
    , TrackAssignments(trackAssignments)
    , Buffer(std::move(buffer))
{
}

void TReaderMetrics::TTopic::OnMessagesTaken(const void* response,
    const std::vector<TReadSessionEvent::TDataReceivedEvent::TCompressedMessage>& compressedMessages,
    std::uint64_t messagesTaken) noexcept
{
    // A compressed message carries its logical count. In decompress mode MessagesTaken also counts
    // the replayed Kafka records skipped as already committed.
    if (!compressedMessages.empty()) {
        messagesTaken = 0;
        for (const auto& message : compressedMessages) {
            messagesTaken += message.GetLogicalMessageCount();
        }
    }
    Buffer->Take(response, messagesTaken);
}

std::uint64_t TReaderMetrics::TTopic::TPartitionOffsets::Lag() const noexcept {
    return Acknowledged && RequestedEnd > *Acknowledged ? RequestedEnd - *Acknowledged : 0;
}

void TReaderMetrics::TTopic::StartPartitionAssignment(
    std::uint64_t incarnationId, std::int64_t committedOffset, TTopic* renewed) noexcept
{
    if (renewed && renewed != this) {
        renewed->RemovePartitionAssignment(incarnationId);
    }
    if (!TrackAssignments) {
        return;
    }
    std::lock_guard guard(AssignmentLock);
    if (renewed == this) {
        RemovePartitionAssignmentLocked(incarnationId);
    }
    try {
        TPartitionOffsets offsets;
        if (committedOffset >= 0) {
            offsets.RequestedEnd = static_cast<std::uint64_t>(committedOffset);
            offsets.Acknowledged = offsets.RequestedEnd;
        }
        const auto lag = PartitionLags.insert(0);
        bool inserted = false;
        try {
            inserted = PartitionOffsets.try_emplace(incarnationId, offsets).second;
        } catch (...) {
        }
        if (!inserted) {
            PartitionLags.erase(lag);
        }
    } catch (...) {
    }
    PublishLocked();
}

void TReaderMetrics::TTopic::ClearPartitionAssignments() noexcept {
    if (!TrackAssignments) {
        return;
    }
    std::lock_guard guard(AssignmentLock);
    PartitionOffsets.clear();
    PartitionLags.clear();
    PublishLocked();
}

void TReaderMetrics::TTopic::PublishLocked() noexcept {
    Snapshot->Lag.store(PartitionLags.empty() ? 0 : *PartitionLags.rbegin(), std::memory_order_relaxed);
    Snapshot->Count.store(PartitionOffsets.size(), std::memory_order_release);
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
    if (!TrackAssignments) {
        return;
    }
    std::lock_guard guard(AssignmentLock);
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
    PublishLocked();
}

void TReaderMetrics::TTopic::RemovePartitionAssignment(std::uint64_t incarnationId) noexcept {
    if (!TrackAssignments) {
        return;
    }
    std::lock_guard guard(AssignmentLock);
    RemovePartitionAssignmentLocked(incarnationId);
    PublishLocked();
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
    , GaugeRegistry(dynamic_cast<NMetrics::IObservableGaugeRegistry*>(Registry.get()))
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
        topic.reset(new TTopic(std::move(labels), GaugeRegistry != nullptr, Buffer));
    }
    return topic;
}

void TReaderMetrics::ResetPartitionAssignments() noexcept {
    if (!GaugeRegistry) {
        return;
    }
    std::lock_guard guard(Lock);
    for (const auto& [_, topic] : Topics) {
        topic->ClearPartitionAssignments();
    }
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
        if (GaugeRegistry) {
            ExportGauges(*topic);
        }
    }
    Buffer->Export();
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

// The response pool does not catch exceptions, so none may leave Tick().
void TReaderMetrics::Tick() {
    try {
        Export();
    } catch (...) {
        // Preparing the pass failed: the deltas stay pending for the next pass.
    }
    bool armed = false;
    try {
        armed = Arm();
    } catch (...) {
        // No timer is scheduled: release its context, which would block TDriver::Stop(true).
        NYdbGrpc::IQueueClientContextPtr context;
        std::lock_guard guard(Lock);
        context = std::move(TimerContext);
    }
    if (armed) {
        return;
    }
    try {
        Export(); // values recorded while the pass above was running
    } catch (...) {
        // The final pass failed: the deltas still pending are dropped with the reader.
    }
    try {
        Release();
    } catch (...) {
        // The instruments are dropped with the topics instead.
    }
}

void TReaderMetrics::Release() {
    // Instruments are dropped on the export thread, so no registry destructor runs elsewhere.
    for (const auto& topic : CopyTopics()) {
        for (const auto& counter : TopicCounters) {
            (topic.get()->*counter.Counter).Instrument.reset();
        }
        topic->CountGauge.reset();
        topic->LagGauge.reset();
    }
    Buffer->Unregister();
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
    if (!topic.Snapshot->Count.load(std::memory_order_acquire)) {
        topic.CountGauge.reset();
        topic.LagGauge.reset();
        return;
    }
    RegisterGauge(topic, topic.CountGauge, false, NObs::MetricName::kTopicReaderPartitionSessionCount,
        NObs::MetricDescription::kTopicReaderPartitionSessionCount, NObs::MetricUnit::kSession);
    RegisterGauge(topic, topic.LagGauge, true, NObs::MetricName::kTopicReaderCommitOffsetLagMax,
        NObs::MetricDescription::kTopicReaderCommitOffsetLagMax, NObs::MetricUnit::kOffset);
}

void TReaderMetrics::RegisterGauge(const TTopic& topic, std::shared_ptr<NMetrics::IObservableGauge>& gauge, bool lag,
    std::string_view name, std::string_view description, std::string_view unit)
{
    if (gauge) {
        return;
    }
    try {
        gauge = GaugeRegistry->ObservableGauge(std::string(name),
            [snapshot = topic.Snapshot, lag]() -> std::optional<double> {
                const auto count = snapshot->Count.load(std::memory_order_acquire);
                if (!count) {
                    return std::nullopt;
                }
                return static_cast<double>(lag ? snapshot->Lag.load(std::memory_order_relaxed) : count);
            }, topic.Labels, std::string(description), std::string(unit));
    } catch (...) {
        // The next pass retries this gauge.
    }
}

} // namespace NYdb::NTopic
