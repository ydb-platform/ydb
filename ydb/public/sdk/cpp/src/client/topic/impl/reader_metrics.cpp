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

TReaderMetrics::TTopic::TTopic(TReaderMetrics& owner, NMetrics::TLabels labels)
    : TNode(owner)
    , Labels(std::move(labels))
{
    Enlist();
}

std::uint64_t TReaderMetrics::TTopic::TPartitionOffsets::Lag() const noexcept {
    return Acknowledged && RequestedEnd > *Acknowledged ? RequestedEnd - *Acknowledged : 0;
}

void TReaderMetrics::TTopic::StartPartitionAssignment(std::uint64_t incarnationId, std::int64_t committedOffset,
    std::optional<std::uint64_t> replacedId) noexcept
{
    if (!Owner.ObservesGauges()) {
        return;
    }
    TPartitionOffsets offsets;
    if (committedOffset >= 0) {
        offsets.RequestedEnd = static_cast<std::uint64_t>(committedOffset);
        offsets.Acknowledged = offsets.RequestedEnd;
    }
    bool activityChanged = false;
    {
        std::lock_guard guard(AssignmentLock);
        if (replacedId) {
            RemovePartitionAssignmentLocked(*replacedId);
        }
        try {
            if (PartitionOffsets.try_emplace(incarnationId, offsets).second) {
                PartitionLags.insert(0); // a new assignment has no lag
            }
        } catch (...) {
            PartitionOffsets.erase(incarnationId); // out of memory: this partition session is not counted
        }
        activityChanged = PublishLocked();
    }
    if (activityChanged) {
        MarkDirty();
    }
}

void TReaderMetrics::TTopic::ClearPartitionAssignments() noexcept {
    bool activityChanged = false;
    {
        std::lock_guard guard(AssignmentLock);
        PartitionOffsets.clear();
        PartitionLags.clear();
        activityChanged = PublishLocked();
    }
    if (activityChanged) {
        MarkDirty();
    }
}

bool TReaderMetrics::TTopic::PublishLocked() noexcept {
    const bool wasActive = Snapshot->Count.load(std::memory_order_relaxed) != 0;
    Snapshot->Lag.store(PartitionLags.empty() ? 0 : *PartitionLags.rbegin(), std::memory_order_relaxed);
    // seq_cst, as Dirty: the hook stores Count and then reads Dirty, the pass clears Dirty and then reads Count.
    Snapshot->Count.store(PartitionOffsets.size());
    return wasActive == PartitionOffsets.empty();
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
    if (!Owner.ObservesGauges()) {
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
            PublishLocked(); // the lag alone never changes whether the topic is active
        }
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignment(std::uint64_t incarnationId) noexcept {
    if (!Owner.ObservesGauges()) {
        return;
    }
    bool activityChanged = false;
    {
        std::lock_guard guard(AssignmentLock);
        RemovePartitionAssignmentLocked(incarnationId);
        activityChanged = PublishLocked();
    }
    if (activityChanged) {
        MarkDirty();
    }
}

void TReaderMetrics::TTopic::RemovePartitionAssignmentLocked(std::uint64_t incarnationId) noexcept {
    if (auto it = PartitionOffsets.find(incarnationId); it != PartitionOffsets.end()) {
        PartitionLags.erase(PartitionLags.find(it->second.Lag()));
        PartitionOffsets.erase(it);
    }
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

std::shared_ptr<TReaderMetrics::TTopic> TReaderMetrics::StartPartitionAssignment(const std::string& path,
    std::uint64_t incarnationId, std::int64_t committedOffset, std::optional<std::uint64_t> replacedId) noexcept
{
    auto topic = GetTopic(path);
    if (topic) {
        topic->StartPartitionAssignment(incarnationId, committedOffset, replacedId);
    }
    return topic;
}

void TReaderMetrics::ResetPartitionAssignments() noexcept {
    if (!ObservesGauges()) {
        return;
    }
    std::lock_guard guard(TopicsLock);
    for (const auto& [_, topic] : Topics) {
        topic->ClearPartitionAssignments();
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
    const auto observe = [this](bool lag) {
        return [snapshot = Snapshot, lag]() -> std::optional<double> {
            const auto count = snapshot->Count.load(std::memory_order_acquire);
            if (!count) {
                return std::nullopt;
            }
            return static_cast<double>(lag ? snapshot->Lag.load(std::memory_order_relaxed) : count);
        };
    };
    // A final visit drops both handles, whether the topic is active or not.
    const bool active = !final && Snapshot->Count.load() != 0;
    done = ExportGauge(CountGauge, active, Labels, NObs::MetricName::kTopicReaderPartitionSessionCount,
        NObs::MetricDescription::kTopicReaderPartitionSessionCount, NObs::MetricUnit::kSession, budget,
        observe(false)) && done;
    done = ExportGauge(LagGauge, active, Labels, NObs::MetricName::kTopicReaderCommitOffsetLagMax,
        NObs::MetricDescription::kTopicReaderCommitOffsetLagMax, NObs::MetricUnit::kOffset, budget,
        observe(true)) && done;
    return done;
}

void TReaderMetrics::TTopic::Release() noexcept {
    for (const auto& counter : TopicCounters) {
        ReleaseCounter(this->*counter.Counter);
    }
    CountGauge.reset();
    LagGauge.reset();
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
