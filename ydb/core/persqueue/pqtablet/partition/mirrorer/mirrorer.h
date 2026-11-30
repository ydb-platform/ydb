#pragma once

#include <ydb/core/persqueue/common/actor.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/public/counters/percentile_counter.h>
#include <ydb/core/protos/counters_pq.pb.h>
#include <ydb/library/persqueue/counter_time_keeper/counter_time_keeper.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/client.h>

namespace NKikimr {
namespace NPQ {

class TMirrorer : public TBaseTabletActor<TMirrorer>, private TConstantLogPrefix {
private:
    const ui64 MAX_READ_FUTURES_STORE = 25;
    const ui64 MAX_BYTES_IN_FLIGHT = 16_MB;
    const TDuration WRITE_RETRY_TIMEOUT_MAX = TDuration::Seconds(1);
    const TDuration WRITE_RETRY_TIMEOUT_START = TDuration::MilliSeconds(1);

    const TDuration CONSUMER_INIT_TIMEOUT_MAX = TDuration::Seconds(60);
    const TDuration CONSUMER_INIT_TIMEOUT_START = TDuration::Seconds(5);

    const TDuration CONSUMER_INIT_INTERVAL_MAX = TDuration::Seconds(60);
    const TDuration CONSUMER_INIT_INTERVAL_START = TDuration::Seconds(1);

    const TDuration READ_RETRY_TIMEOUT_MAX = TDuration::Seconds(1);
    const TDuration READ_RETRY_TIMEOUT_START = TDuration::MilliSeconds(1);

    const TDuration UPDATE_COUNTERS_INTERVAL = TDuration::Seconds(5);

    const TDuration LOG_STATE_INTERVAL = TDuration::Minutes(1);
    const TDuration INIT_TIMEOUT = TDuration::Minutes(2);
    const TDuration RECEIVE_READ_EVENT_TIMEOUT = TDuration::Minutes(1);
    const TDuration WRITE_TIMEOUT = TDuration::Minutes(10);


private:
    enum EEventCookie : ui64 {
        WRITE_REQUEST_COOKIE = 1,
        UPDATE_WRITE_TIMESTAMP = 2
    };

private:

    STFUNC(StateInitConsumer)
    {
        NPersQueue::TCounterTimeKeeper keeper(Counters.Cumulative()[COUNTER_PQ_TABLET_CPU_USAGE]);

        TRACE_EVENT(NKikimrServices::PQ_MIRRORER);
        switch (ev->GetTypeRewrite()) {
            HFuncTraced(TEvPQ::TEvInitCredentials, HandleInitCredentials);
            HFuncTraced(TEvPQ::TEvCredentialsCreated, HandleCredentialsCreated);
            HFuncTraced(TEvPQ::TEvChangePartitionConfig, HandleChangeConfig);
            HFuncTraced(TEvPQ::TEvCreateConsumer, CreateConsumer);
            HFuncTraced(TEvPQ::TEvRetryWrite, HandleRetryWrite);
            HFuncTraced(TEvPersQueue::TEvResponse, Handle);
            HFuncTraced(TEvPQ::TEvUpdateCounters, Handle);
            HFuncTraced(TEvPQ::TEvRewindCommitResult, HandleRewindCommit);
            HFuncTraced(TEvPQ::TEvPersistDone, Handle);
            HFuncTraced(TEvPQ::TEvReadBalancerChanged, Handle);
            HFuncTraced(TEvents::TEvPoisonPill, Handle);
        default:
            break;
        };
    }

    STFUNC(StateWork)
    {
        NPersQueue::TCounterTimeKeeper keeper(Counters.Cumulative()[COUNTER_PQ_TABLET_CPU_USAGE]);

        TRACE_EVENT(NKikimrServices::PQ_MIRRORER);
        switch (ev->GetTypeRewrite()) {
            HFuncTraced(TEvPQ::TEvChangePartitionConfig, HandleChangeConfig);
            HFuncTraced(TEvPQ::TEvCredentialsCreated, HandleCredentialsCreated);
            CFunc(TEvents::TSystem::Wakeup, HandleWakeup);
            HFuncTraced(TEvPQ::TEvRequestPartitionStatus, RequestSourcePartitionStatus);
            HFuncTraced(TEvPQ::TEvRetryWrite, HandleRetryWrite);
            HFuncTraced(TEvPersQueue::TEvResponse, Handle);
            HFuncTraced(TEvPQ::TEvUpdateCounters, Handle);
            HFuncTraced(TEvPQ::TEvReaderEventArrived, ProcessNextReaderEvent);
            HFuncTraced(TEvPQ::TEvRewindCommitResult, HandleRewindCommit);
            HFuncTraced(TEvPQ::TEvPersistDone, Handle);
            HFuncTraced(TEvPQ::TEvReadBalancerChanged, Handle);
            HFuncTraced(TEvents::TEvPoisonPill, Handle);
        default:
            break;
        };
    }

private:
    template<class TEvent>
    void ScheduleWithIncreasingTimeout(const TActorId& recipient, TDuration& timeout, const TDuration& maxTimeout, const TActorContext &ctx, ui64 cookie = 0) {
        ctx.Schedule(timeout, std::make_unique<IEventHandle>(recipient, SelfId(), new TEvent(), 0, cookie));
        timeout = Min(timeout * 2, maxTimeout);
    }

    bool AddToWriteRequest(
        NKikimrClient::TPersQueuePartitionRequest& request,
        NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TCompressedMessage& message,
        bool& incorrectRequest,
        ui64& nextOffset
    );
    void ProcessError(const TActorContext& ctx, const TString& msg);
    void ProcessError(const TActorContext& ctx, const TString& msg, const NKikimrClient::TResponse& response);
    void AfterSuccesWrite(const TActorContext& ctx);
    void ProcessWriteResponse(
        const TActorContext& ctx,
        const NKikimrClient::TPersQueuePartitionResponse& response
    );
    void ScheduleConsumerCreation(const TActorContext& ctx);
    void StartInit(const TActorContext& ctx);
    void RetryWrite(const TActorContext& ctx);

    void ProcessNextReaderEvent(TEvPQ::TEvReaderEventArrived::TPtr& ev, const TActorContext& ctx);
    void DoProcessNextReaderEvent(const TActorContext& ctx, bool wakeup=false);

    bool TryRewindCommittedOffset(const TActorContext& ctx);
    void UpdateSplitVersion(const NKikimrPQ::TPQTabletConfig& config);

    TString BuildLogPrefix() const override;

    TString GetCurrentState() const;


public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType();
    TMirrorer(
        ui64 tabletId,
        TActorId tabletActor,
        TActorId partitionActor,
        const NPersQueue::TTopicConverterPtr& topicConverter,
        ui32 partition,
        bool isLocalDC,
        ui64 endOffset,
        const NKikimrPQ::TMirrorPartitionConfig& config,
        const TTabletCountersBase& counters
    );
    void Bootstrap(const TActorContext& ctx);
    void Handle(TEvents::TEvPoisonPill::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPersQueue::TEvResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPQ::TEvUpdateCounters::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPQ::TEvPersistDone::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvPQ::TEvReadBalancerChanged::TPtr& ev, const TActorContext& ctx);
    void HandleChangeConfig(TEvPQ::TEvChangePartitionConfig::TPtr& ev, const TActorContext& ctx);
    void TryToRead(const TActorContext& ctx);
    void TryToWrite(const TActorContext& ctx);
    void TryToSplitMerge(const TActorContext& ctx);
    void TryToSendReplicationData(const TActorContext& ctx);
    void HandleInitCredentials(TEvPQ::TEvInitCredentials::TPtr& ev, const TActorContext& ctx);
    void HandleCredentialsCreated(TEvPQ::TEvCredentialsCreated::TPtr& ev, const TActorContext& ctx);
    void HandleRetryWrite(TEvPQ::TEvRetryWrite::TPtr& ev, const TActorContext& ctx);
    void HandleWakeup(const TActorContext& ctx);
    void CreateConsumer(TEvPQ::TEvCreateConsumer::TPtr& ev, const TActorContext& ctx);
    void HandleRewindCommit(TEvPQ::TEvRewindCommitResult::TPtr& ev, const TActorContext& ctx);
    void RequestSourcePartitionStatus(TEvPQ::TEvRequestPartitionStatus::TPtr& ev, const TActorContext& ctx);
    void RequestSourcePartitionStatus();
    void TryUpdateWriteTimetsamp(const TActorContext &ctx);
    void AddMessagesToQueue(std::vector<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TCompressedMessage>&& messages);
    void StartWaitNextReaderEvent(const TActorContext& ctx);

private:
    const TActorId PartitionActor;
    NPersQueue::TTopicConverterPtr TopicConverter;
    const ui32 Partition;
    const bool IsLocalDC;
    ui64 EndOffset;
    ui64 ConfirmedEndOffset = 0;
    ui64 OffsetToRead;
    TMaybe<ui64> LastReadOffset;
    NKikimrPQ::TMirrorPartitionConfig Config;
    bool ReplicationEnabled;

    TDeque<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TCompressedMessage> Queue;
    TDeque<NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TCompressedMessage> WriteInFlight;
    ui64 BytesInFlight = 0;
    std::optional<NKikimrClient::TPersQueuePartitionRequest> WriteRequestInFlight;
    std::optional<NYdb::NTopic::TReadSessionEvent::TEndPartitionSessionEvent> EndPartitionSessionEvent;
    TDuration WriteRetryTimeout = WRITE_RETRY_TIMEOUT_START;
    TInstant WriteRequestTimestamp;
    TInstant LastRewindCommitTimestamp;
    NYdb::TCredentialsProviderFactoryPtr CredentialsProvider;
    TActorId CredentialsInitializer;
    ui64 CredentialsGeneration = 0;
    std::shared_ptr<NYdb::NTopic::IReadSession> ReadSession;
    ui64 ReaderGeneration = 0;
    NYdb::NTopic::TPartitionSession::TPtr PartitionStream;
    THolder<NYdb::NTopic::TReadSessionEvent::TPartitionSessionStatusEvent> StreamStatus;
    TInstant LastInitStageTimestamp;

    TDuration ConsumerInitTimeout = CONSUMER_INIT_TIMEOUT_START;
    TDuration ConsumerInitInterval = CONSUMER_INIT_INTERVAL_START;
    TDuration ReadRetryTimeout = READ_RETRY_TIMEOUT_START;

    TTabletCountersBase Counters;

    bool WaitNextReaderEventInFlight = false;
    bool CredentialsRequestInFlight = false;

    bool WasSuccessfulRecording = false;
    TInstant LastStateLogTimestamp;

    TMultiCounter MirrorerErrors;
    TMultiCounter InitTimeoutCounter;
    TMultiCounter WriteTimeoutCounter;
    THolder<TPercentileCounter> MirrorerTimeLags;

    TMap<ui64, std::pair<TInstant, NThreading::TFuture<void>>> ReadFeatures;
    ui64 ReadFeatureId = 0;
    ui64 ReadFuturesInFlight = 0;
    TInstant LastReadEventTime;

    y_absl::flat_hash_map<TString, ui64> OffsetsByConsumers;
    y_absl::flat_hash_map<TString, ui64> ReplicatedOffsetsByConsumers;
    TInstant LastReplicationDataTimestamp;
    TMaybe<ui64> MirroredOffsetToSend;
    TMaybe<NKikimrPQ::TPQTabletConfig> NewTabletConfig;
    TMaybe<ui64> SplitVersion;
};

bool AppendToWriteRequest(
    NKikimrClient::TPersQueuePartitionRequest& request,
    NYdb::NTopic::TReadSessionEvent::TDataReceivedEvent::TCompressedMessage& message,
    bool& incorrectRequest,
    ui64& nextOffset
);

}// NPQ
}// NKikimr
