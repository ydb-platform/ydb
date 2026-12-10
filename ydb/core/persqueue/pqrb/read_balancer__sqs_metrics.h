#pragma once

#include <ydb/core/persqueue/events/internal/protos/events.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tablet/tablet_counters.h>
#include <ydb/library/actors/core/actorsystem_fwd.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/array_ref.h>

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

struct TTopicQueueLeaderCounters {
    ::NMonitoring::TDynamicCounters::TCounterPtr MessagesPurged;
    ::NMonitoring::THistogramPtr MessageReceiveAttempts;
    ::NMonitoring::THistogramPtr ClientMessageProcessing_Duration;
    ::NMonitoring::THistogramPtr MessageReside_Duration;

    ::NMonitoring::TDynamicCounters::TCounterPtr DeleteMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_EmptyCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_BytesRead;

    TShadowCounter MessagesMovedToDLQ;

    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_DeduplicationCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_BytesWritten;

    TShadowCounter MessagesCount;
    TShadowCounter InflyMessagesCount;
    TShadowCounter OldestMessageAgeSeconds;

    ::NMonitoring::THistogramPtr ReceiveMessageImmediate_Duration;

    absl::flat_hash_map<TString, TTopicSqsActionCounters> SqsActionCounters;
    absl::flat_hash_map<TString, TTopicYmqActionCounters> YmqActionCounters;
};

class TTopicSqsMetricsHandler {
public:
    static bool IsApplicable(const NKikimrPQ::TPQTabletConfig& tabletConfig);

    TTopicSqsMetricsHandler(const NKikimrPQ::TPQTabletConfig& tabletConfig, const NActors::TActorContext& ctx);
    ~TTopicSqsMetricsHandler();
    void Update(
        const TTabletLabeledCountersBase& clientLabeledCounters,
        const TTabletLabeledCountersBase& mlpConsumerLabeledCounters,
        TConstArrayRef<ui64> messageLockAttemptsValues,
        TConstArrayRef<ui64> messageLockingDurationValues,
        TConstArrayRef<ui64> waitingLockingDurationValues,
        ui64 deletedByMovedToDlq
    );
    void AddProxyActionMetrics(const NKikimrPQ::TEvTopicSqsActionMetrics& metrics);
    void AddMessageMetrics(const NKikimrPQ::TEvTopicSqsActionMetrics& metrics);

private:
    void ApplyActionCounterMetrics(const TString& actionName, ui32 errorsCount, ui64 durationMs, ui64 workingDurationMs);
    void FlushPendingActionMetrics();

    ETopicSqsCountersBackend Backend_;
    TTopicQueueLeaderCounters Counters_;

    ui64 PendingSendMessageCount_ = 0;
    ui64 PendingBytesWritten_ = 0;
    ui64 PendingDeduplicationCount_ = 0;
    ui64 PendingDeleteMessageCount_ = 0;
    ui64 PendingReceiveMessageCount_ = 0;
    ui64 PendingReceiveMessageBytesRead_ = 0;
    ui64 PendingReceiveMessageEmptyCount_ = 0;
    ui64 PreviousPurgedMessageCount_ = 0;
};

}
