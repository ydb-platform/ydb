#pragma once

#include <ydb/core/persqueue/events/internal/protos/events.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tablet/tablet_counters.h>
#include <ydb/library/actors/core/actorsystem_fwd.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/array_ref.h>
#include <util/generic/vector.h>

#include <library/cpp/containers/absl/flat_hash_map.h>

namespace NKikimr::NPQ {

enum class ETopicSqsCountersBackend {
    Sqs,
    Ymq,
};

struct TTopicSqsActionCounters {
    ::NMonitoring::TDynamicCounters::TCounterPtr Success;
    ::NMonitoring::TDynamicCounters::TCounterPtr Errors;
    ::NMonitoring::THistogramPtr Duration;
    ::NMonitoring::THistogramPtr WorkingDuration;
};

struct TTopicYmqActionCounters {
    ::NMonitoring::TDynamicCounterPtr SubGroup;
    ::NMonitoring::TDynamicCounters::TCounterPtr Success;
    ::NMonitoring::TDynamicCounters::TCounterPtr Errors;
    ::NMonitoring::THistogramPtr Duration;
};

// The YMQ queue leader writes the same queue sensors while the queue migrates to the topic, so each writer changes the sensor only by its own contribution.
class TShadowCounter {
public:
    TShadowCounter() = default;
    explicit TShadowCounter(::NMonitoring::TDynamicCounters::TCounterPtr counter);

    void Set(i64 value);
    explicit operator bool() const {
        return Counter_ != nullptr;
    }

private:
    ::NMonitoring::TDynamicCounters::TCounterPtr Counter_;
    i64 Written_ = 0;
};

// Cumulative values of the SQS consumer of one partition, as of its last statistics.
struct TTopicSqsPartitionMetrics {
    TVector<ui64> MessageLocks;
    TVector<ui64> MessageLockingDuration;
    TVector<ui64> WaitingLockingDuration;
    ui64 MovedToDLQ = 0;
    ui64 Purged = 0;
};

struct TTopicQueueLeaderCounters {
    ::NMonitoring::TDynamicCounters::TCounterPtr MessagesPurged;
    ::NMonitoring::THistogramPtr MessageReceiveAttempts;
    ::NMonitoring::THistogramPtr ClientMessageProcessing_Duration;
    ::NMonitoring::THistogramPtr MessageReside_Duration;

    ::NMonitoring::TDynamicCounters::TCounterPtr DeleteMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_EmptyCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_BytesRead;

    ::NMonitoring::TDynamicCounters::TCounterPtr MessagesMovedToDLQ;

    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_DeduplicationCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_BytesWritten;

    TShadowCounter MessagesCount;
    TShadowCounter InflyMessagesCount;
    TShadowCounter OldestMessageAgeSeconds;
    TShadowCounter QueuesInFolder; // cloud only, a topic adds itself to the counter of its folder

    ::NMonitoring::THistogramPtr ReceiveMessageImmediate_Duration;

    absl::flat_hash_map<TString, TTopicSqsActionCounters> SqsActionCounters;
    absl::flat_hash_map<TString, TTopicYmqActionCounters> YmqActionCounters;
};

class TTopicSqsMetricsHandler {
public:
    static bool IsApplicable(const NKikimrPQ::TPQTabletConfig& tabletConfig);

    TTopicSqsMetricsHandler(const NKikimrPQ::TPQTabletConfig& tabletConfig, const NActors::TActorContext& ctx);
    ~TTopicSqsMetricsHandler();
    bool NeedsRecreation(const NKikimrPQ::TPQTabletConfig& tabletConfig) const;
    void UpdatePartition(ui32 partitionId, const NKikimrPQ::TAggregatedCounters::TMLPConsumerCounters& consumerCounters);
    void AddUnreportedPartition(ui32 partitionId); // the SQS consumer of the partition has not reported yet
    void Update(const TTabletLabeledCountersBase& clientLabeledCounters, const TTabletLabeledCountersBase& mlpConsumerLabeledCounters);
    void AddProxyActionMetrics(const NKikimrPQ::TEvTopicSqsActionMetrics& metrics);
    void AddMessageMetrics(const NKikimrPQ::TEvTopicSqsActionMetrics& metrics);

private:
    void ApplyActionCounterMetrics(const TString& actionName, ui32 errorsCount, ui64 durationMs, ui64 workingDurationMs);
    void FlushPendingActionMetrics();

    TString Account_;
    TString QueueName_;
    TString FolderId_;
    ETopicSqsCountersBackend Backend_;
    TTopicQueueLeaderCounters Counters_;
    // The YMQ queue leader writes the same cumulative sensors, and a statistics round may lack some partitions, so only the growth of each partition is added.
    absl::flat_hash_map<ui32, TTopicSqsPartitionMetrics> PartitionMetrics_;

    ui64 PendingSendMessageCount_ = 0;
    ui64 PendingBytesWritten_ = 0;
    ui64 PendingDeduplicationCount_ = 0;
    ui64 PendingDeleteMessageCount_ = 0;
    ui64 PendingReceiveMessageCount_ = 0;
    ui64 PendingReceiveMessageBytesRead_ = 0;
    ui64 PendingReceiveMessageEmptyCount_ = 0;
};

}
