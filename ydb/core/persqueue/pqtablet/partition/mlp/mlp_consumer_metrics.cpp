#include "mlp_consumer.h"
#include "mlp_storage.h"

#include <ydb/core/persqueue/common/percentiles.h>
#include <ydb/core/persqueue/public/metrics/metrics.h>
#include <ydb/core/protos/counters_pq.pb.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>

#include <util/generic/array_ref.h>


namespace NKikimr::NPQ::NMLP {

namespace {

ui64 TakeGrowth(size_t& exported, size_t current) {
    const ui64 growth = current > exported ? current - exported : 0;
    exported = current;
    return growth;
}

// The histogram keeps every sample. Monitoring receives the buckets added since the previous report, and the next report starts from the current buckets.
TVector<ui64> TakeHistogramGrowth(TVector<ui64>& exported, const TTabletPercentileCounter& current) {
    if (exported.size() != current.GetRangeCount()) {
        exported.assign(current.GetRangeCount(), 0);
    }
    TVector<ui64> growth(Reserve(current.GetRangeCount()));
    for (ui32 i = 0; i < current.GetRangeCount(); ++i) {
        const ui64 value = current.GetRangeValue(i);
        growth.push_back(value > exported[i] ? value - exported[i] : 0);
        exported[i] = value;
    }
    return growth;
}

void RememberHistogram(TVector<ui64>& exported, const TTabletPercentileCounter& current) {
    exported.resize(current.GetRangeCount());
    for (ui32 i = 0; i < current.GetRangeCount(); ++i) {
        exported[i] = current.GetRangeValue(i);
    }
}

void AddHistogramGrowth(const NMonitoring::THistogramPtr& histogram, TConstArrayRef<ui64> growth, const NMonitoring::TBucketBounds& bounds) {
    for (size_t i = 0; i < bounds.size() && i < growth.size(); ++i) {
        if (growth[i] > 0) {
            histogram->Collect(bounds[i], growth[i]);
        }
    }
    if (growth.size() == bounds.size() + 1 && growth.back() > 0) {
        histogram->Collect(Max<double>(), growth.back());
    }
}

}

void TConsumerActor::RememberExportedCumulativeMetrics() {
    const auto& metrics = Storage->GetMetrics();
    ExportedCumulative.Committed = metrics.TotalCommittedMessageCount;
    ExportedCumulative.MovedToDLQ = metrics.TotalMovedToDLQMessageCount;
    ExportedCumulative.Purged = metrics.TotalPurgedMessageCount;
    ExportedCumulative.DeletedByDeadline = metrics.TotalDeletedByDeadlinePolicyMessageCount;
    ExportedCumulative.DeletedByRetention = metrics.TotalDeletedByRetentionMessageCount;
    RememberHistogram(ExportedCumulative.MessageLocks, metrics.MessageLocks);
    RememberHistogram(ExportedCumulative.MessageLockingDuration, metrics.MessageLockingDuration);
    RememberHistogram(ExportedCumulative.WaitingLockingDuration, metrics.WaitingLockingDuration);
}

void TConsumerActor::UpdateMetrics() {
    auto& metrics = Storage->GetMetrics();

    NKikimrPQ::TAggregatedCounters::TMLPConsumerCounters counters;
    counters.SetConsumer(Config.GetName());

    auto* values = counters.MutableCountersValues();
    values->Resize(NAux::GetLabeledCounterOpts<EMLPConsumerLabeledCounters_descriptor>()->Size, 0);
    values->Set(EMLPConsumerLabeledCounters::METRIC_INFLIGHT_COMMITTED_COUNT, metrics.CommittedMessageCount);
    values->Set(EMLPConsumerLabeledCounters::METRIC_INFLIGHT_LOCKED_COUNT, metrics.LockedMessageCount);
    values->Set(EMLPConsumerLabeledCounters::METRIC_INFLIGHT_MESSAGE_GROUP_COUNT, metrics.InflightMessageGroupCount);
    values->Set(EMLPConsumerLabeledCounters::METRIC_INFLIGHT_DELAYED_COUNT, metrics.DelayedMessageCount);
    values->Set(EMLPConsumerLabeledCounters::METRIC_INFLIGHT_UNLOCKED_COUNT, metrics.UnprocessedMessageCount);
    values->Set(EMLPConsumerLabeledCounters::METRIC_INFLIGHT_SCHEDULED_TO_DLQ_COUNT, metrics.DLQMessageCount);
    TDetailedMetrics::TCumulativeGrowth growth;
    growth.Committed = TakeGrowth(ExportedCumulative.Committed, metrics.TotalCommittedMessageCount);
    growth.Purged = TakeGrowth(ExportedCumulative.Purged, metrics.TotalPurgedMessageCount);
    growth.DeletedByRetention = TakeGrowth(ExportedCumulative.DeletedByRetention, metrics.TotalDeletedByRetentionMessageCount);
    growth.DeletedByDeadline = TakeGrowth(ExportedCumulative.DeletedByDeadline, metrics.TotalDeletedByDeadlinePolicyMessageCount);
    growth.MovedToDLQ = TakeGrowth(ExportedCumulative.MovedToDLQ, metrics.TotalMovedToDLQMessageCount);
    growth.MessageLocks = TakeHistogramGrowth(ExportedCumulative.MessageLocks, metrics.MessageLocks);
    growth.MessageLockingDuration = TakeHistogramGrowth(ExportedCumulative.MessageLockingDuration, metrics.MessageLockingDuration);
    growth.WaitingLockingDuration = TakeHistogramGrowth(ExportedCumulative.WaitingLockingDuration, metrics.WaitingLockingDuration);

    values->Set(EMLPConsumerLabeledCounters::METRIC_COMMITTED_COUNT, growth.Committed);
    values->Set(EMLPConsumerLabeledCounters::METRIC_PURGED_COUNT, growth.Purged);

    for (ui64 value : growth.MessageLocks) {
        counters.AddMessageLocksValues(value);
    }
    for (ui64 value : growth.MessageLockingDuration) {
        counters.AddMessageLockingDurationValues(value);
    }
    for (ui64 value : growth.WaitingLockingDuration) {
        counters.AddWaitingLockingDurationValues(value);
    }

    counters.SetDeletedByRetentionPolicy(growth.DeletedByRetention);
    counters.SetDeletedByDeadlinePolicy(growth.DeletedByDeadline);
    counters.SetDeletedByMovedToDLQ(growth.MovedToDLQ);

    counters.SetCPUUsage(CPUUsageMetric);
    CPUUsageMetric = 0;

    Send(PartitionActorId, new TEvPQ::TEvMLPConsumerState(UseForReading(), std::move(counters)));

    if (DetailedMetrics) {
        DetailedMetrics->UpdateMetrics(metrics, growth);
    }
}

TDetailedMetrics::TDetailedMetrics(const NKikimrPQ::TPQTabletConfig::TConsumer& consumerConfig, ::NMonitoring::TDynamicCounterPtr& root) {
    auto consumerGroup = root->GetSubgroup(
        "consumer",
        MetricsConsumerName(consumerConfig));

    InflightCommittedCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.inflight.committed_messages", false);
    InflightLockedCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.inflight.locked_messages", false);
    InflightMessageGroupCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.inflight.message_groups", false);
    InflightDelayedCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.inflight.delayed_messages", false);
    InflightUnlockedCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.inflight.unlocked_messages", false);
    InflightScheduledToDLQCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.inflight.scheduled_to_dlq_messages", false);
    CommittedCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.committed_messages", true);
    PurgedCount = consumerGroup->GetExpiringNamedCounter("name", "topic.partition.purged_messages", true);

    MessageLocks = consumerGroup->GetExpiringNamedHistogram("name", "topic.partition.message_lock_attempts", NMonitoring::ExplicitHistogram(MLP_LOCKS_BOUNDS), true);
    MessageLockingDuration = consumerGroup->GetExpiringNamedHistogram("name", "topic.partition.message_locking_duration_milliseconds", NMonitoring::ExplicitHistogram(SLOW_LATENCY_BOUNDS), true);
    WaitingLockingDuration = consumerGroup->GetExpiringNamedHistogram("name", "topic.partition.waiting_locking_duration_milliseconds", NMonitoring::ExplicitHistogram(SLOW_LATENCY_BOUNDS), true);

    auto deletedMessagesGroup = consumerGroup->GetSubgroup("name", "topic.partition.deleted_messages");
    DeletedByRetentionPolicy = deletedMessagesGroup->GetExpiringNamedCounter("reason", "retention", true);
    DeletedByDeadlinePolicy = deletedMessagesGroup->GetExpiringNamedCounter("reason", "delete_policy", true);
    DeletedByMovedToDLQ = deletedMessagesGroup->GetExpiringNamedCounter("reason", "move_policy", true);
}

TDetailedMetrics::~TDetailedMetrics() = default;

void TDetailedMetrics::UpdateMetrics(const TMetrics& metrics, const TCumulativeGrowth& growth) {
    InflightCommittedCount->Set(metrics.CommittedMessageCount);
    InflightLockedCount->Set(metrics.LockedMessageCount);
    InflightMessageGroupCount->Set(metrics.InflightMessageGroupCount);
    InflightDelayedCount->Set(metrics.DelayedMessageCount);
    InflightUnlockedCount->Set(metrics.UnprocessedMessageCount);
    InflightScheduledToDLQCount->Set(metrics.DLQMessageCount);
    if (growth.Committed > 0) {
        CommittedCount->Add(growth.Committed);
    }
    if (growth.Purged > 0) {
        PurgedCount->Add(growth.Purged);
    }

    AddHistogramGrowth(MessageLocks, growth.MessageLocks, MLP_LOCKS_BOUNDS);
    AddHistogramGrowth(MessageLockingDuration, growth.MessageLockingDuration, SLOW_LATENCY_BOUNDS);
    AddHistogramGrowth(WaitingLockingDuration, growth.WaitingLockingDuration, SLOW_LATENCY_BOUNDS);

    if (growth.DeletedByRetention > 0) {
        DeletedByRetentionPolicy->Add(growth.DeletedByRetention);
    }
    if (growth.DeletedByDeadline > 0) {
        DeletedByDeadlinePolicy->Add(growth.DeletedByDeadline);
    }
    if (growth.MovedToDLQ > 0) {
        DeletedByMovedToDLQ->Add(growth.MovedToDLQ);
    }
}

}
