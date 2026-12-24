#pragma once

#include "events.h"
#include "helpers.h"
#include "persqueue_utils.h"
#include "write_request_info.h"

#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/client/server/msgbus_server_pq_metacache.h>
#include <ydb/core/grpc_services/grpc_request_proxy.h>
#include <ydb/core/jaeger_tracing/request_discriminator.h>
#include <ydb/core/kqp/common/kqp.h>
#include <ydb/core/persqueue/common/actor.h>
#include <ydb/core/persqueue/public/cluster_tracker/cluster_tracker.h>
#include <ydb/core/persqueue/events/global.h>
#include <ydb/core/persqueue/events/internal.h>
#include <ydb/core/persqueue/public/pq_rl_helpers.h>
#include <ydb/core/persqueue/writer/partition_chooser.h>
#include <ydb/core/persqueue/writer/source_id_encoding.h>
#include <ydb/core/persqueue/writer/writer.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/public/sdk/cpp/src/client/persqueue_public/include/aliases.h>
#include <ydb/services/metadata/service.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

namespace NKikimr::NGRpcProxy::V1 {

inline TActorId GetPQWriteServiceActorID() {
    return TActorId(0, "PQWriteSvc");
}

template <EProtocol Protocol>
class TWriteSessionActor
    : public NPQ::TBaseActor<TWriteSessionActor<Protocol>>
    , private NPQ::TRlHelpers
{
    using TBase = NPQ::TBaseActor<TWriteSessionActor<Protocol>>;
    using TSelf = TWriteSessionActor<Protocol>;
    using TClientMessage = std::conditional_t<Protocol == EProtocol::PQv1, PersQueue::V1::StreamingWriteClientMessage,
                                              Topic::StreamWriteMessage::FromClient>;
    using TServerMessage = std::conditional_t<Protocol == EProtocol::PQv1, PersQueue::V1::StreamingWriteServerMessage,
                                              Topic::StreamWriteMessage::FromServer>;

    using TInitRequest =
        std::conditional_t<Protocol == EProtocol::PQv1, PersQueue::V1::StreamingWriteClientMessage::InitRequest,
                           Topic::StreamWriteMessage::InitRequest>;

    using TEvWriteInit =
        std::conditional_t<Protocol == EProtocol::PQv1, TEvPQProxy::TEvWriteInit, TEvPQProxy::TEvTopicWriteInit>;
    using TEvWrite = std::conditional_t<Protocol == EProtocol::PQv1, TEvPQProxy::TEvWrite, TEvPQProxy::TEvTopicWrite>;
    using TEvUpdateToken =
        std::conditional_t<Protocol == EProtocol::PQv1, TEvPQProxy::TEvUpdateToken, TEvPQProxy::TEvTopicUpdateToken>;
    using TEvStreamWriteRequest =
        std::conditional_t<Protocol == EProtocol::PQv1, NKikimr::NGRpcService::TEvStreamPQWriteRequest,
                           NKikimr::NGRpcService::TEvStreamTopicWriteRequest>;

    using IContext = NGRpcServer::IGRpcStreamingContext<TClientMessage, TServerMessage>;

    using TEvDescribeTopicsResponse = NMsgBusProxy::NPqMetaCacheV2::TEvPqNewMetaCache::TEvDescribeTopicsResponse;
    using TEvDescribeTopicsRequest = NMsgBusProxy::NPqMetaCacheV2::TEvPqNewMetaCache::TEvDescribeTopicsRequest;

    using TWriteRequestInfo = TWriteRequestInfoImpl<TEvWrite>;

    // Codec ID size in bytes
    static constexpr ui32 CODEC_ID_SIZE = 1;

    TString UserAgent = Protocol == EProtocol::PQv1 ? "pqv1 server" : "topic server";
    TString SdkBuildInfo;
    static constexpr auto ProtoName = Protocol == EProtocol::PQv1 ? "v1" : "topic";

public:
    TWriteSessionActor(TEvStreamWriteRequest* request, const ui64 cookie,
                       const NActors::TActorId& schemeCache,
                       TIntrusivePtr<::NMonitoring::TDynamicCounters> counters, const TMaybe<TString> clientDC,
                       const NPersQueue::TTopicsListController& topicsController);
    ~TWriteSessionActor() = default;

    void Bootstrap(const NActors::TActorContext& ctx);

    void Die(const NActors::TActorContext& ctx) override;
    bool OnUnhandledException(const std::exception& exc) override;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::FRONT_PQ_WRITE;
    }

    NPQ::TStructuredMessage LogPrefix() const override {
        return YDB_LOG_CREATE_MESSAGE(
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
    }

private:
    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvents::TEvWakeup, Handle);

            HFunc(IContext::TEvReadFinished, Handle);
            HFunc(IContext::TEvWriteFinished, Handle);
            HFunc(IContext::TEvNotifiedWhenDone, Handle);
            HFunc(NGRpcService::TGRpcRequestProxy::TEvRefreshTokenResponse, Handle);

            HFunc(TEvPQProxy::TEvDieCommand, HandlePoison)
            HFunc(TEvPQProxy::TEvDieIfAccountDisabled, Handle)
            HFunc(TEvWriteInit,  Handle)
            HFunc(TEvWrite, Handle)
            HFunc(TEvUpdateToken, Handle)
            HFunc(TEvPQProxy::TEvDone, Handle)

            HFunc(TEvDescribeTopicsResponse, Handle)
            HFunc(NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse, Handle)

            HFunc(NPQ::TEvPartitionWriter::TEvInitResult, Handle);
            HFunc(NPQ::TEvPartitionWriter::TEvWriteAccepted, Handle);
            HFunc(NPQ::TEvPartitionWriter::TEvWriteResponse, Handle);

            HFunc(NPQ::TEvPartitionWriter::TEvDisconnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);

            HFunc(NPQ::TEvPartitionChooser::TEvChooseResult, Handle);
            HFunc(NPQ::TEvPartitionChooser::TEvChooseError, Handle);
            HFunc(TEvWriteSessionsQuoter::TEvQuotaAcquired, Handle);
            HFunc(TEvWriteSessionsQuoter::TEvQuotaDeclined, Handle);

        default:
            break;
        };
    }


    void Handle(typename IContext::TEvReadFinished::TPtr& ev, const TActorContext& ctx);
    void Handle(typename IContext::TEvWriteFinished::TPtr& ev, const TActorContext& ctx);
    void Handle(typename IContext::TEvNotifiedWhenDone::TPtr& ev, const TActorContext& ctx);

    void Handle(NGRpcService::TGRpcRequestProxy::TEvRefreshTokenResponse::TPtr& ev, const TActorContext& ctx);

    void CheckACL(const TActorContext& ctx);
    void RecheckACL(const TActorContext& ctx);
    // Requests fresh ACL from 'SchemeCache'
    void InitCheckSchema(const TActorContext& ctx, bool needWaitSchema = false, NWilson::TTraceId traceId = {});
    void Handle(typename TEvWriteInit::TPtr& ev,  const NActors::TActorContext& ctx);
    void Handle(typename TEvWrite::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(typename TEvUpdateToken::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvPQProxy::TEvDone::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvDescribeTopicsResponse::TPtr& ev, const TActorContext& ctx);
    void LogSession(const TActorContext& ctx);
    bool InitAfterDiscovery(const TActorContext& ctx);

    void ProceedPartition(const ui32 partition, const NActors::TActorContext& ctx);

    void Handle(NPQ::TEvPartitionWriter::TEvInitResult::TPtr& ev, const TActorContext& ctx);
    void MakeAndSendInitResponse(const TMaybe<ui64>& maxSeqNo, const TActorContext& ctx);

    void Handle(NPQ::TEvPartitionWriter::TEvWriteAccepted::TPtr& ev, const TActorContext& ctx);
    void ProcessWriteResponse(const NKikimrClient::TPersQueuePartitionResponse& response, const TActorContext& ctx);
    void Handle(NPQ::TEvPartitionWriter::TEvWriteResponse::TPtr& ev, const TActorContext& ctx);
    void Handle(NPQ::TEvPartitionWriter::TEvDisconnected::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const NActors::TActorContext& ctx);

    void DiscoverPartition(const NActors::TActorContext& ctx);
    void CheckAccountWriteAccess(const NActors::TActorContext& ctx);
    void Handle(NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(NPQ::TEvPartitionChooser::TEvChooseResult::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(NPQ::TEvPartitionChooser::TEvChooseError::TPtr& ev, const NActors::TActorContext& ctx);

    void HandlePoison(TEvPQProxy::TEvDieCommand::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvPQProxy::TEvDieIfAccountDisabled::TPtr& ev, const NActors::TActorContext& ctx);
    void Handle(TEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx);

    void CloseSession(const TString& errorReason, const PersQueue::ErrorCode::ErrorCode errorCode, const NActors::TActorContext& ctx,
                      std::optional<Ydb::StatusIds::StatusCode> statusOverride = std::nullopt);

    void CheckFinish(const NActors::TActorContext& ctx);

    void PrepareRequest(THolder<TEvWrite>&& ev, const TActorContext& ctx);
    void SendWriteRequest(typename TWriteRequestInfo::TPtr&& request, const TActorContext& ctx);

    void SetupBytesWrittenByUserAgentCounter(const TString& topicPath);
    void SetupCounters();
    void SetupCounters(const TString& cloudId, const TString& dbId, const TString& dbPath, const bool isServerless, const TString& folderId);

    void CloseSpans(const TString& errorReason, const PersQueue::ErrorCode::ErrorCode errorCode);

    void Handle(TEvWriteSessionsQuoter::TEvQuotaAcquired::TPtr& ev, const TActorContext& ctx);
    void Handle(TEvWriteSessionsQuoter::TEvQuotaDeclined::TPtr& ev, const TActorContext& ctx);

private:
    void CreatePartitionChooser(const TActorContext& ctx);
    bool CreatePartitionWriterCache(const TActorContext& ctx);
    void DestroyPartitionWriterCache(const TActorContext& ctx);
    NWilson::TSpan GenerateSpan(NJaegerTracing::ERequestType subrequestType, const TStringBuf name) const;
    NWilson::TSpan GenerateInitSpan() const {
        return GenerateSpan(NJaegerTracing::ERequestType::TOPIC_STREAMWRITE_INIT, "Topic.WriteSession.Init");
    }
    NWilson::TSpan GenerateWriteSpan() const {
        return GenerateSpan(NJaegerTracing::ERequestType::TOPIC_STREAMWRITE_WRITE, "Topic.WriteSession.Write");
    }
    NWilson::TSpan GenerateUpdateTokenSpan() const {
        return GenerateSpan(NJaegerTracing::ERequestType::TOPIC_STREAMWRITE_UPDATE_TOKEN, "Topic.WriteSession.UpdateToken");
    }

    using NPQ::TRlHelpers::MaybeRequestQuota;
    void MaybeRequestQuota(EWakeupTag tag, const TActorContext& ctx);

    std::unique_ptr<TEvStreamWriteRequest> Request;

    enum EState {
        ES_CREATED = 1,
        ES_WAIT_SCHEME = 2,
        ES_WAIT_PARTITION = 3,
        ES_WAIT_WRITE_SESSION_QUOTA = 4,
        ES_WAIT_WRITER_INIT = 7,
        ES_INITED = 8,
        ES_DYING = 9
    };

    EState State;
    TActorId SchemeCache;

    TString PeerName;
    TString Authority;
    ui64 Cookie;

    NPersQueue::TTopicsListController TopicsController;
    NPersQueue::TDiscoveryConverterPtr DiscoveryConverter;
    NPersQueue::TTopicConverterPtr FullConverter;
    ui32 Partition;
    ui64 PartitionTabletId;
    ui32 PreferedPartition;
    std::optional<ui32> ExpectedGeneration;
    TDuration WriteSessionQuotaWaitTime = TDuration::Zero();
    std::optional<ui64> InitialSeqNo;

    // 'SourceId' is called 'MessageGroupId' since gRPC data plane API v1
    TString SourceId; // TODO: Replace with 'MessageGroupId' everywhere
    bool UseDeduplication = true;

    TString OwnerCookie;

    THolder<TAclWrapper> ACL;

    // Future batch request to partition actor
    std::deque<typename TWriteRequestInfo::TPtr> PendingRequests;
    // Request that is waiting for quota
    typename TWriteRequestInfo::TPtr PendingQuotaRequest;

    // Requests that is sent to partition actor, but not accepted
    std::deque<typename TWriteRequestInfo::TPtr> SentRequests;
    // Accepted requests
    std::deque<typename TWriteRequestInfo::TPtr> AcceptedRequests;

    bool WritesDone;

    TIntrusivePtr<::NMonitoring::TDynamicCounters> Counters;

    NKikimr::NPQ::TMultiCounter BytesInflight;
    NKikimr::NPQ::TMultiCounter BytesInflightTotal;

    ui64 BytesInflight_;
    ui64 BytesInflightTotal_;

    bool NextRequestInited;
    ui64 NextRequestCookie;

    ui64 PayloadBytes;

    NKikimr::NPQ::TMultiCounter SessionsCreated;
    NKikimr::NPQ::TMultiCounter SessionsActive;

    NKikimr::NPQ::TMultiCounter Errors;
    std::vector<NKikimr::NPQ::TMultiCounter> CodecCounters;

    NYdb::NPersQueue::TCounterPtr BytesWrittenByUserAgent;

    TIntrusiveConstPtr<NACLib::TUserToken> Token;
    TString Auth;
    // Got 'update_token_request', authentication or authorization in progress,
    // or 'update_token_response' is not sent yet.
    // Only single 'update_token_request' is allowed inflight.
    bool UpdateTokenInProgress;
    bool UpdateTokenAuthenticated;
    bool ACLCheckInProgress;
    bool FirstACLCheck;
    bool RequestNotChecked;
    TInstant LastACLCheckTimestamp;
    TInstant LogSessionDeadline;

    TIntrusiveConstPtr<NSchemeCache::TSchemeCacheNavigate::TPQGroupInfo> PQGroupInfo;
    bool IsServerless = false;
    // PQ tablet configuration that we get at the time of session initialization
    NKikimrPQ::TPQTabletConfig InitialPQTabletConfig;
    std::shared_ptr<NPQ::IPartitionChooser> Chooser;
    std::shared_ptr<NPQ::TPartitionGraph> PartitionGraph;

    NKikimrPQClient::TDataChunk InitMeta;
    TString LocalDC;
    TString ClientDC;

    TInstant LastSourceIdUpdate;

    THashMap<ui64, TString> DeferredPublicationExtByInt;

    TVector<NPersQueue::TPQLabelsInfo> Aggr;
    NKikimr::NPQ::TMultiCounter SLITotal;
    NKikimr::NPQ::TMultiCounter SLIErrors;
    TInstant StartTime;
    NKikimr::NPQ::TPercentileCounter InitLatency;
    NKikimr::NPQ::TMultiCounter SLIBigLatency;

    TInitRequest InitRequest;

    TActorId PartitionWriterCache;
    TActorId PartitionChooser;

    bool SessionClosed = false;
    NWilson::TSpan Span;
    NWilson::TSpan InitSpan;
    NWilson::TSpan UpdateTokenSpan;
};

}
