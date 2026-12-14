#pragma once

#include "mlp.h"
#include "mlp_common.h"
#include "mlp_consumer_order.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/keyvalue/keyvalue_events.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/common/actor.h>
#include <ydb/core/protos/pqconfig.pb.h>
#include <ydb/core/util/backoff.h>

#include <util/generic/vector.h>

namespace NKikimr::NPQ::NMLP {

class TBatch;
class TStorage;
class TDetailedMetrics;

using namespace NActors;

class TConsumerActor : public TBaseTabletActor<TConsumerActor>
                     , public TConstantLogPrefix {
    static constexpr TDuration WakeupInterval = TDuration::Seconds(1);
    static constexpr TDuration NoMessagesTimeout = TDuration::Seconds(1);

public:
    TConsumerActor(const TString& database, ui64 tabletId, const TActorId& tabletActorId, ui32 partitionId,
        const TActorId& partitionActorId,
        ui64 partitionGeneration,
        const NKikimrPQ::TPQTabletConfig& topicConfig, const NKikimrPQ::TPQTabletConfig::TConsumer& config,
        std::optional<TDuration> retentionPeriod, ui64 partitionEndOffset, NMonitoring::TDynamicCounterPtr& detailedMetricsRoot);

    void Bootstrap();
    void PassAway() override;

protected:
    TStructuredMessage BuildLogPrefix() const override;

private:
    void Queue(TEvPQ::TEvMLPReadRequest::TPtr&);
    void Queue(TEvPQ::TEvMLPCommitRequest::TPtr&);
    void Queue(TEvPQ::TEvMLPUnlockRequest::TPtr&);
    void Queue(TEvPQ::TEvMLPChangeMessageDeadlineRequest::TPtr&);
    void Queue(TEvPQ::TEvMLPPurgeRequest::TPtr&);
    void Queue(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId::TPtr&);

    void Handle(TEvPQ::TEvMLPReadRequest::TPtr&);
    void Handle(TEvPQ::TEvMLPCommitRequest::TPtr&);
    void Handle(TEvPQ::TEvMLPUnlockRequest::TPtr&);
    void Handle(TEvPQ::TEvMLPChangeMessageDeadlineRequest::TPtr&);
    void Handle(TEvPQ::TEvMLPPurgeRequest::TPtr&);
    void Handle(TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId::TPtr&);

    void Handle(TEvPQ::TEvMLPConsumerUpdateConfig::TPtr&);
    void HandleInit(TEvPQ::TEvEndOffsetChanged::TPtr&);
    void Handle(TEvPQ::TEvEndOffsetChanged::TPtr&);
    void Handle(TEvPQ::TEvGetMLPConsumerStateRequest::TPtr&);

    void HandleOnInit(TEvKeyValue::TEvResponse::TPtr&);
    void Handle(TEvKeyValue::TEvResponse::TPtr&);

    void Handle(TEvPQ::TEvProxyResponse::TPtr&);
    void Handle(TEvPQ::TEvError::TPtr&);

    void HandleOnInit(TEvPersQueue::TEvResponse::TPtr&);
    void Handle(TEvPersQueue::TEvResponse::TPtr&);

    void Handle(TEvPipeCache::TEvDeliveryProblem::TPtr&);
    void Handle(TEvPQ::TEvMLPErrorResponse::TPtr&);
    void RetryChildPartitionSync(ui32 partitionId);

    void Handle(TEvents::TEvWakeup::TPtr&);
    bool InStateWork() const;

    void Handle(TEvPQ::TEvMLPDLQMoverResponse::TPtr&);

    void Handle(TEvPQ::TEvMLPConsumerMonRequest::TPtr&);

    STFUNC(StateInit);
    STFUNC(StateWork);
    STFUNC(StateWrite);

    void Restart(TString&& error);

    void ScheduleProcessing();
    void ProcessEventQueue();
    bool FetchMessagesIfNeeded();
    void ReadSnapshot();
    void Persist();
    void MoveToDLQIfPossible();

    void CommitIfNeeded();
    void UpdateStorageConfig();
    void InitializeDetailedMetrics();

    size_t RequiredToFetchMessageCount() const;
    size_t FifoUnlockedGroupDeficit() const;
    void SendToPQTablet(std::unique_ptr<IEventBase> ev);

    void UpdateMetrics();
    void RememberExportedCumulativeMetrics();

    bool UseForReading() const;
    void NotifyPQRB(bool force = false);

    const NKikimrPQ::TPQTabletConfig::TPartition& GetPartitionConfig() const;
    const NKikimrPQ::TPQTabletConfig::TPartition& GetPartitionConfig(ui32 partitionId) const;
    bool EnumerateChildrenPartitionsWithKeepOrder();
    void UpdateLockedGroupsIdInChildPartitions(bool force);
    void UpdateChildPartitionsOnCommit();

private:
    const TString Database;
    const ui32 PartitionId;
    const TActorId PartitionActorId;
    const ui64 PartitionGeneration;
    NKikimrPQ::TPQTabletConfig TopicConfig;
    NKikimrPQ::TPQTabletConfig::TConsumer Config;
    std::optional<TDuration> RetentionPeriod;
    ui64 PartitionEndOffset;

    bool FetchInProgress = false;
    ui64 FetchCookie = 0;
    ui64 LastCommittedOffset = 0;

    TActorId DLQMoverActorId;

    std::unique_ptr<TStorage> Storage;

    struct TReadRequest {
        TEvPQ::TEvMLPReadRequest::TPtr Ev;
        TInstant WaitForMessagesStartedAt = TInstant::Max(); // Time of the first empty Storage->Read for this request
    };

    std::deque<TReadRequest> ReadRequestsQueue;
    std::deque<TEvPQ::TEvMLPCommitRequest::TPtr> CommitRequestsQueue;
    std::deque<TEvPQ::TEvMLPUnlockRequest::TPtr> UnlockRequestsQueue;
    std::deque<TEvPQ::TEvMLPChangeMessageDeadlineRequest::TPtr> ChangeMessageDeadlineRequestsQueue;
    std::deque<TEvPQ::TEvMLPPurgeRequest::TPtr> PurgeRequestsQueue;
    std::deque<TEvPQ::TEvMLPUpdateExternalLockedMessageGroupsId::TPtr> UpdateExternalLockedMessageGroupsIdRequestsQueue;

    std::deque<TReadResult> PendingReadQueue;
    std::deque<TCommitResult> PendingCommitQueue;
    std::deque<TUnlockResult> PendingUnlockQueue;
    std::deque<TChangeMessageDeadlineResult> PendingChangeMessageDeadlineQueue;
    std::deque<TResult> PendingPurgeQueue;

    bool ProcessingScheduled = false;
    TInstant NextProcessingTime;
    TInstant NextForcedProcessingTime;

    ui64 LastWALIndex = 0;
    bool HasSnapshot = false;

    bool FirstPipeCacheRequest = true;

    // Cumulative metrics already given to monitoring. The next report sends only the growth above these values.
    struct TExportedCumulative {
        size_t Committed = 0;
        size_t MovedToDLQ = 0;
        size_t Purged = 0;
        size_t DeletedByDeadline = 0;
        size_t DeletedByRetention = 0;
        TVector<ui64> MessageLocks;
        TVector<ui64> MessageLockingDuration;
        TVector<ui64> WaitingLockingDuration;
    };
    TExportedCumulative ExportedCumulative;

    ui64 CPUUsageMetric = 0;
    NMonitoring::TDynamicCounterPtr DetailedMetricsRoot;
    std::unique_ptr<TDetailedMetrics> DetailedMetrics;

    TInstant LastTimeWithMessages;
    bool LastUseForReading = false;

    TChildPartitionsOrderManager ChildPartitionsOrderManager;
    ui32 ChildrenPartitionWithKeepOrderCookie = 2;
};

class TDetailedMetrics {
public:
    TDetailedMetrics(const NKikimrPQ::TPQTabletConfig::TConsumer& consumerConfig, ::NMonitoring::TDynamicCounterPtr& root);
    ~TDetailedMetrics();

    // Cumulative metrics are the growth since the previous report. Gauges in TMetrics stay absolute.
    struct TCumulativeGrowth {
        ui64 Committed = 0;
        ui64 Purged = 0;
        ui64 DeletedByRetention = 0;
        ui64 DeletedByDeadline = 0;
        ui64 MovedToDLQ = 0;
        TVector<ui64> MessageLocks;
        TVector<ui64> MessageLockingDuration;
        TVector<ui64> WaitingLockingDuration;
    };

    void UpdateMetrics(const TMetrics& metrics, const TCumulativeGrowth& growth);

private:
    NMonitoring::TDynamicCounters::TCounterPtr InflightCommittedCount;
    NMonitoring::TDynamicCounters::TCounterPtr InflightLockedCount;
    NMonitoring::TDynamicCounters::TCounterPtr InflightMessageGroupCount;
    NMonitoring::TDynamicCounters::TCounterPtr InflightDelayedCount;
    NMonitoring::TDynamicCounters::TCounterPtr InflightUnlockedCount;
    NMonitoring::TDynamicCounters::TCounterPtr InflightScheduledToDLQCount;
    NMonitoring::TDynamicCounters::TCounterPtr CommittedCount;
    NMonitoring::TDynamicCounters::TCounterPtr PurgedCount;

    NMonitoring::THistogramPtr MessageLocks;
    NMonitoring::THistogramPtr MessageLockingDuration;
    NMonitoring::THistogramPtr WaitingLockingDuration;

    NMonitoring::TDynamicCounters::TCounterPtr DeletedByRetentionPolicy;
    NMonitoring::TDynamicCounters::TCounterPtr DeletedByDeadlinePolicy;
    NMonitoring::TDynamicCounters::TCounterPtr DeletedByMovedToDLQ;
};

}
