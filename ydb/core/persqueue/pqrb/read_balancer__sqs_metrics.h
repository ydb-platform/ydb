#pragma once

#include <ydb/core/persqueue/events/internal/protos/events.pb.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/tablet/tablet_counters.h>
#include <ydb/library/actors/core/actorsystem_fwd.h>

#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/array_ref.h>
<<<<<<< HEAD
#include <util/generic/hash.h>
=======
#include <util/generic/maybe.h>

#include <library/cpp/containers/absl/flat_hash_map.h>
>>>>>>> 0d1e5a6a0ab (Use inc/dec operation to avoid counters overwrite from YMQ and MLP  (#62538))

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

// The YMQ queue leader collects into the same histograms while it serves messages from tables, so each update collects only the growth of the topic values.
class TShadowHistogram {
public:
    TShadowHistogram() = default;
    explicit TShadowHistogram(::NMonitoring::THistogramPtr histogram);

    void Set(TConstArrayRef<ui64> values, const ::NMonitoring::TBucketBounds& bounds);
    explicit operator bool() const {
        return Histogram_ != nullptr;
    }

private:
    ::NMonitoring::THistogramPtr Histogram_;
    TVector<ui64> Written_; // empty until the first update, which only sets the baseline
};

// The YMQ queue leader adds to the same derivative sensors while it serves messages from tables, so each update adds only the growth of the topic value.
class TShadowDerivative {
public:
    TShadowDerivative() = default;
    explicit TShadowDerivative(::NMonitoring::TDynamicCounters::TCounterPtr counter);

    void Set(ui64 value);
    explicit operator bool() const {
        return Counter_ != nullptr;
    }

private:
    ::NMonitoring::TDynamicCounters::TCounterPtr Counter_;
    TMaybe<ui64> Written_; // empty until the first update, which only sets the baseline
};

struct TTopicQueueLeaderCounters {
    TShadowDerivative MessagesPurged;
    TShadowHistogram MessageReceiveAttempts;
    TShadowHistogram ClientMessageProcessing_Duration;
    TShadowHistogram MessageReside_Duration;

    ::NMonitoring::TDynamicCounters::TCounterPtr DeleteMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_EmptyCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr ReceiveMessage_BytesRead;

    TShadowDerivative MessagesMovedToDLQ;

    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_DeduplicationCount;
    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_Count;
    ::NMonitoring::TDynamicCounters::TCounterPtr SendMessage_BytesWritten;

    TShadowCounter MessagesCount;
    TShadowCounter InflyMessagesCount;
    TShadowCounter OldestMessageAgeSeconds;

    ::NMonitoring::THistogramPtr ReceiveMessageImmediate_Duration;

    THashMap<TString, TTopicSqsActionCounters> SqsActionCounters;
    THashMap<TString, TTopicYmqActionCounters> YmqActionCounters;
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
};

}
