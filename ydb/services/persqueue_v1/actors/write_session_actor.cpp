#include "write_session_actor.h"

#include "codecs.h"
#include "helpers.h"

#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>
#include <ydb/services/metadata/manager/common.h>

#include <ydb/library/persqueue/topic_parser/counters.h>
#include <ydb/library/persqueue/constants.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/core/base/wilson_tracing_control.h>
#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/persqueue/public/codecs/pqv1.h>
#include <ydb/core/persqueue/public/pq_database.h>
#include <ydb/core/persqueue/public/write_meta/write_meta.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/persqueue/deferred_publish/constants.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/public/lib/deprecated/kicli/kicli.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>
#include <ydb/core/persqueue/public/config.h>
#include <ydb/library/persqueue/topic_parser/topic_parser.h>
#include <ydb/library/actors/core/log.h>
#include <google/protobuf/util/time_util.h>
#include <util/string/cast.h>
#include <util/string/hex.h>
#include <util/string/vector.h>
#include <util/string/escape.h>
#include <util/string/printf.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::PQ_WRITE_PROXY

using namespace NActors;
using namespace NKikimrClient;



namespace NKikimr {
using namespace NSchemeCache;
using namespace NPQ;

template <bool UseMigrationProtocol>
using ECodec = std::conditional_t<UseMigrationProtocol, Ydb::PersQueue::V1::Codec, i32>;

static constexpr ui64 MAX_METADATA_SIZE_PER_MESSAGE = 4096;

static constexpr auto PARTITION_KEY_META_KEY = "__partition_key";

template <bool UseMigrationProtocol>
ECodec<UseMigrationProtocol> CodecByName(const TString& codec) {
    THashMap<TString, ECodec<UseMigrationProtocol>> codecsByName;
    if constexpr (UseMigrationProtocol) {
        codecsByName = {
            { "raw",  Ydb::PersQueue::V1::CODEC_RAW  },
            { "gzip", Ydb::PersQueue::V1::CODEC_GZIP },
            { "lzop", Ydb::PersQueue::V1::CODEC_LZOP },
            { "zstd", Ydb::PersQueue::V1::CODEC_ZSTD },
        };
    }
    if constexpr (!UseMigrationProtocol) {
        codecsByName = {
            { "raw",  (i32)Ydb::Topic::CODEC_RAW  },
            { "gzip", (i32)Ydb::Topic::CODEC_GZIP },
            { "lzop", (i32)Ydb::Topic::CODEC_LZOP },
            { "zstd", (i32)Ydb::Topic::CODEC_ZSTD },
        };
    }

    auto codecIt = codecsByName.find(codec);
    if (codecIt == codecsByName.end()) {
        if constexpr (UseMigrationProtocol) {
            return Ydb::PersQueue::V1::CODEC_UNSPECIFIED;
        }
        if constexpr (!UseMigrationProtocol) {
            return (i32)Ydb::Topic::CODEC_UNSPECIFIED;
        }
        Y_ABORT("Unsupported codec enum");
    }
    return codecIt->second;
}

//explicit instantation
template Ydb::PersQueue::V1::Codec CodecByName<true>(const TString& codec);
template i32 CodecByName<false>(const TString& codec);

template <>
inline void FillExtraFieldsForDataChunk(
    const Ydb::PersQueue::V1::StreamingWriteClientMessage::InitRequest& init,
    NKikimrPQClient::TDataChunk& data,
    TString& server,
    TString& ident,
    TString& logType,
    TString& file
) {
    for (const auto& item : init.session_meta()) {
        if (item.first == "server") {
            server = item.second;
        } else if (item.first == "ident") {
            ident = item.second;
        } else if (item.first == "logtype") {
            logType = item.second;
        } else if (item.first == "file") {
            file = item.second;
        } else {
            auto res = data.MutableExtraFields()->AddItems();
            res->SetKey(item.first);
            res->SetValue(item.second);
        }
    }
}

template <>
inline void FillExtraFieldsForDataChunk(
    const Ydb::Topic::StreamWriteMessage::InitRequest& init,
    NKikimrPQClient::TDataChunk& data,
    TString& server,
    TString& ident,
    TString& logType,
    TString& file
) {
    for (const auto& item : init.write_session_meta()) {
        if (item.first == "server") {
            server = item.second;
        } else if (item.first == "ident") {
            ident = item.second;
        } else if (item.first == "logtype") {
            logType = item.second;
        } else if (item.first == "file") {
            file = item.second;
        } else if (item.first == NPersQueue::WRITE_SESSION_ATTRIBUTE_TRACK_PRODUCER_ID_IN_TX) {
            continue;
        } else {
            auto res = data.MutableExtraFields()->AddItems();
            res->SetKey(item.first);
            res->SetValue(item.second);
        }
    }
}

template <>
inline void FillChunkDataFromReq(
    NKikimrPQClient::TDataChunk& proto,
    const Ydb::PersQueue::V1::StreamingWriteClientMessage::WriteRequest& writeRequest,
    const i32 messageIndex
) {
    proto.SetSeqNo(writeRequest.sequence_numbers(messageIndex));
    proto.SetCreateTime(writeRequest.created_at_ms(messageIndex));
    proto.SetCodec(writeRequest.blocks_headers(messageIndex).front());
    proto.SetData(writeRequest.blocks_data(messageIndex));
}

template <>
inline void FillChunkDataFromReq(
    NKikimrPQClient::TDataChunk& proto,
    const Ydb::Topic::StreamWriteMessage::WriteRequest& writeRequest,
    const i32 messageIndex
) {
    const auto& msg = writeRequest.messages(messageIndex);
    proto.SetSeqNo(msg.seq_no());
    proto.SetCreateTime(::google::protobuf::util::TimeUtil::TimestampToMilliseconds(msg.created_at()));
    if (writeRequest.codec() > 0) {
        proto.SetCodec(static_cast<NPersQueueCommon::ECodec>(FromTopicCodec(static_cast<NYdb::NTopic::ECodec>(writeRequest.codec()))));
    }
    proto.SetData(msg.data());
    auto* msgMeta = proto.MutableMessageMeta();
    *msgMeta = msg.metadata_items();
}

namespace NGRpcProxy::V1 {

using namespace Ydb::PersQueue::V1;

static const TDuration SOURCEID_UPDATE_PERIOD = TDuration::Hours(1);

// metering
static const ui64 WRITE_BLOCK_SIZE = 4_KB;

//TODO: add here tracking of bytes in/out


template<bool UseMigrationProtocol>
TWriteSessionActor<UseMigrationProtocol>::TWriteSessionActor(
        TEvStreamWriteRequest* request, const ui64 cookie,
        const NActors::TActorId& schemeCache,
        TIntrusivePtr<::NMonitoring::TDynamicCounters> counters, const TMaybe<TString> clientDC,
        const NPersQueue::TTopicsListController& topicsController
)
    : TRlHelpers({}, request, WRITE_BLOCK_SIZE, false)
    , Request(request)
    , State(ES_CREATED)
    , SchemeCache(schemeCache)
    , PeerName("")
    , Cookie(cookie)
    , TopicsController(topicsController)
    , Partition(0)
    , PreferedPartition(Max<ui32>())
    , WritesDone(false)
    , Counters(counters)
    , BytesInflight_(0)
    , BytesInflightTotal_(0)
    , NextRequestInited(false)
    , NextRequestCookie(0)
    , Token(nullptr)
    , UpdateTokenInProgress(false)
    , UpdateTokenAuthenticated(false)
    , ACLCheckInProgress(true)
    , FirstACLCheck(true)
    , RequestNotChecked(false)
    , LastACLCheckTimestamp(TInstant::Zero())
    , LogSessionDeadline(TInstant::Zero())
    , ClientDC(clientDC ? *clientDC : "other")
    , LastSourceIdUpdate(TInstant::Zero())
{
    Y_ASSERT(Request);

    Authority = Request->GetAuthority();

    if (auto value = Request->GetPeerMetaValues(NYdb::YDB_APPLICATION_NAME)) {
        UserAgent = *value;
    }
    if (auto value = Request->GetPeerMetaValues(NYdb::YDB_SDK_BUILD_INFO_HEADER)) {
        SdkBuildInfo = *value;
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Bootstrap(const TActorContext& ctx) {
    AFL_ENSURE(Request);

    Span = NWilson::TSpan(TWilsonTopic::TopicTopLevel, Request->GetWilsonTraceId(), UseMigrationProtocol ? "Topic.WriteSession[migration]" : "Topic.WriteSession");

    Request->Attach(ctx.SelfID);
    if (!Request->Read()) {
        YDB_LOG_INFO_CTX(ctx, "Grpc read failed at start");
        Die(ctx);
        return;
    }
    TSelf::Become(&TSelf::TThis::StateFunc);
    StartTime = ctx.Now();
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(typename IContext::TEvNotifiedWhenDone::TPtr& ev, const TActorContext& ctx) {
    CloseSpans("Done", ev->Get()->Success ? PersQueue::ErrorCode::OK : PersQueue::ErrorCode::BAD_REQUEST);
    YDB_LOG_INFO_CTX(ctx, "Session v1 grpc closed",
        {"cookie", Cookie},
        {"sessionId", OwnerCookie});
    Die(ctx);
}

template<typename TClientMessage>
TString WriteRequestToLog(const TClientMessage& proto) {
    switch (proto.client_message_case()) {
        case TClientMessage::kInitRequest:
            return proto.ShortDebugString();
            break;
        case TClientMessage::kWriteRequest:
            return " write_request[data omitted]";
            break;
        case TClientMessage::kUpdateTokenRequest:
            return " update_token_request [content omitted]";
        default:
            return TString();
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(typename IContext::TEvReadFinished::TPtr& ev, const TActorContext& ctx) {
    YDB_LOG_DEBUG_CTX(ctx, "Session v1 grpc read done",
        {"cookie", Cookie},
        {"sessionId", OwnerCookie},
        {"success", ev->Get()->Success},
        {"data", WriteRequestToLog(ev->Get()->Record)});
    if (!ev->Get()->Success) {
        YDB_LOG_INFO_CTX(ctx, "Session v1 grpc read failed",
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
        ctx.Send(ctx.SelfID, new TEvPQProxy::TEvDone());
        return;
    }

    auto& req = ev->Get()->Record;

    switch(req.client_message_case()) {
        case TClientMessage::kInitRequest:
            ctx.Send(ctx.SelfID, new TEvWriteInit(std::move(req), Request->GetPeerName()));
            break;
        case TClientMessage::kWriteRequest:
            ctx.Send(ctx.SelfID, new TEvWrite(std::move(req)));
            break;
        case TClientMessage::kUpdateTokenRequest: {
            ctx.Send(ctx.SelfID, new TEvUpdateToken(std::move(req)));
            break;
        }
        case TClientMessage::CLIENT_MESSAGE_NOT_SET: {
            CloseSession("'client_message' is not set", PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(typename IContext::TEvWriteFinished::TPtr& ev, const TActorContext& ctx) {
    if (!ev->Get()->Success) {
        YDB_LOG_INFO_CTX(ctx, "Session v1 grpc write failed",
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
        Die(ctx);
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Die(const TActorContext& ctx) {
    if (State == ES_DYING) {
        YDB_LOG_INFO_CTX(ctx, "Session v1 is already DEAD",
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
        return;
    }

    if (SessionsActive) {
        SessionsActive.Dec();
        if (BytesInflight && BytesInflightTotal) {
            BytesInflight.Dec(BytesInflight_);
            BytesInflightTotal.Dec(BytesInflightTotal_);
        }
    }

    YDB_LOG_INFO_CTX(ctx, "Session v1 is DEAD",
        {"cookie", Cookie},
        {"sessionId", OwnerCookie});

    ctx.Send(GetPQWriteServiceActorID(), new TEvPQProxy::TEvSessionDead(Cookie));

    DestroyPartitionWriterCache(ctx);
    if (PartitionChooser) {
        ctx.Send(PartitionChooser,  new TEvents::TEvPoison());
    }

    if (Request) {
        // Write to audit log if it is needed and we have not written yet.
        Request->AuditLogRequestEnd(Ydb::StatusIds::SUCCESS);
    }

    State = ES_DYING;
    TRlHelpers::PassAway(TActorBootstrapped<TWriteSessionActor>::SelfId());
    TActorBootstrapped<TWriteSessionActor>::Die(ctx);
}


template <bool UseMigrationProtocol>
bool TWriteSessionActor<UseMigrationProtocol>::OnUnhandledException(const std::exception& exc) {
    auto ctx = *NActors::TlsActivationContext;
    YDB_LOG_CRIT_CTX(ctx, "Unhandled exception",
        {"typeName", TypeName(exc)},
        {"exception", exc.what()},
        {"backTrace", TBackTrace::FromCurrentException().PrintToString()});

    CloseSession("Internal error", PersQueue::ErrorCode::ErrorCode::ERROR, ctx.AsActorContext());

    return true;
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::CheckFinish(const TActorContext& ctx) {
    if (!WritesDone)
        return;
    if (State != ES_INITED) {
        CloseSession("out of order Writes done before initialization", PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }
    if (PendingRequests.empty() && !PendingQuotaRequest && SentRequests.empty() && AcceptedRequests.empty()) {
        CloseSession("", PersQueue::ErrorCode::OK, ctx);
        return;
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(TEvPQProxy::TEvDone::TPtr&, const TActorContext& ctx) {
    WritesDone = true;
    CheckFinish(ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::CheckACL(const TActorContext& ctx) {
    if (!Token) {
        CloseSession("Cannot check ACL without a user token", PersQueue::ErrorCode::ACCESS_DENIED, ctx);
        return;
    }
    //AFL_ENSURE(ACLCheckInProgress);

    NACLib::EAccessRights rights = NACLib::EAccessRights::UpdateRow;

    AFL_ENSURE(ACL);
    if (ACL->CheckAccess(rights, *Token)) {
        ACLCheckInProgress = false;
        if (FirstACLCheck) {
            FirstACLCheck = false;
            CheckAccountWriteAccess(ctx);
        }
        if (UpdateTokenInProgress && UpdateTokenAuthenticated) {
            UpdateTokenInProgress = false;
            TServerMessage serverMessage;
            serverMessage.set_status(Ydb::StatusIds::SUCCESS);
            serverMessage.mutable_update_token_response();
            if (!Request->Write(std::move(serverMessage))) {
                YDB_LOG_INFO_CTX(ctx, "Session v1 grpc write failed",
                    {"cookie", Cookie},
                    {"sessionId", OwnerCookie});
                Die(ctx);
            }
        }
    } else {
        TString errorReason = Sprintf("access to topic '%s' denied for '%s' due to 'no WriteTopic rights', Marker# PQ1125",
            DiscoveryConverter->GetPrintableString().c_str(),
            Token->GetUserSID().c_str());
        CloseSession(errorReason, PersQueue::ErrorCode::ACCESS_DENIED, ctx);
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(typename TEvWriteInit::TPtr& ev, const TActorContext& ctx) {
    InitSpan = GenerateInitSpan();
    THolder<TEvWriteInit> event(ev->Release());

    if (State != ES_CREATED) {
        //answer error
        CloseSession("got second init request",  PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }
    InitRequest = event->Request.init_request();

    TString topic_path = [this]() {
        if constexpr (UseMigrationProtocol) {
            return InitRequest.topic();
        } else {
            return InitRequest.path();
        }
    }();
    if (topic_path.empty()) {
        CloseSession("no topic in init request",  PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }
    if constexpr (!UseMigrationProtocol) {
        if (TopicsController.GetConverterFactory()->GetNoDCMode()) {
            topic_path = Request->NormalizePath(topic_path);
            InitRequest.set_path(topic_path);
        }
    }

    if constexpr (UseMigrationProtocol) {
        if (InitRequest.message_group_id().empty()) {
            CloseSession("no message_group_id in init request",  PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }
    } else {
        // Supported scenarios:
        //    1. Non-empty producer_id
        //      1.1. producer_id == message_group_id (partition is selected using hash from message_group_id)
        //      1.2. non-empty partition_id (explicit partitioning)
        //      1.3. non-empty partition_with_generation (explicit partitioning && direct write to partition host)
        //    2. Empty producer id (no deduplication, partition is selected using round-robin).
        bool isScenarioSupported =
            !InitRequest.producer_id().empty() && (
                InitRequest.has_message_group_id() && InitRequest.message_group_id() == InitRequest.producer_id() ||
                InitRequest.message_group_id().empty() ||
                InitRequest.has_partition_id() ||
                InitRequest.has_partition_with_generation())
            ||
            InitRequest.producer_id().empty() ;

        if (!isScenarioSupported) {
            CloseSession("unsupported producer_id / message_group_id / partition_id settings in init request",
                         PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }
    }

    DiscoveryConverter = TopicsController.GetWriteTopicConverter(topic_path, Request->GetDatabaseName().GetOrElse("/Root"));
    if (!DiscoveryConverter->IsValid()) {
        CloseSession(
                TStringBuilder() << "topic " << topic_path << " could not be recognized: " << DiscoveryConverter->GetReason(),
                PersQueue::ErrorCode::BAD_REQUEST, ctx
        );
        return;
    }

    PeerName = event->PeerName;

    SourceId = [this]() {
        if constexpr (UseMigrationProtocol) {
            return InitRequest.message_group_id();
        } else {
            if (InitRequest.producer_id().empty() && InitRequest.message_group_id().empty()) {
                UseDeduplication = false;
            }
            return !InitRequest.message_group_id().empty() ? InitRequest.message_group_id() : InitRequest.producer_id();
        }
    }();
    YDB_LOG_INFO_CTX(ctx, "Session request",
        {"cookie", Cookie},
        {"initRequest", InitRequest},
        {"peerName", PeerName});
    if (!UseDeduplication) {
        YDB_LOG_DEBUG_CTX(ctx, "Session request Disable deduplication for empty producer id",
            {"cookie", Cookie});
    }
    if (Request->GetSerializedToken().empty()) { // session without auth
        if (AppData(ctx)->EnforceUserTokenRequirement || AppData(ctx)->PQConfig.GetRequireCredentialsInNewProtocol()) {
            Request->ReplyUnauthenticated("Unauthenticated access is forbidden, please provide credentials");
            Die(ctx);
            return;
        }
    }

    InitCheckSchema(ctx, true, InitSpan.GetTraceId());

    PreferedPartition = Max<ui32>();
    if constexpr (UseMigrationProtocol) {
        if (InitRequest.partition_group_id() > 0) {
            PreferedPartition = InitRequest.partition_group_id() - 1;
        }
        const auto& preferredCluster = InitRequest.preferred_cluster();
        if (!preferredCluster.empty()) {
            this->Send(GetPQWriteServiceActorID(), new TEvPQProxy::TEvSessionSetPreferredCluster(Cookie, preferredCluster));
        }
    } else {
        if (InitRequest.has_partition_id()) {
            PreferedPartition = InitRequest.partition_id();
            YDB_LOG_INFO_CTX(ctx, "Session",
                {"partition", PreferedPartition});
        }
        else if (InitRequest.has_partition_with_generation()) {
            PreferedPartition = InitRequest.partition_with_generation().partition_id();
            ExpectedGeneration = InitRequest.partition_with_generation().generation();
            YDB_LOG_INFO_CTX(ctx, "Session",
                {"partition", PreferedPartition},
                {"generation", ExpectedGeneration});
        }
    }
}

template<bool UseMigrationProtocol>
bool TWriteSessionActor<UseMigrationProtocol>::InitAfterDiscovery(const TActorContext& ctx) {
    if (SourceId.empty() && UseDeduplication) {
        CloseSession("Internal server error: got empty SourceId with enabled deduplication", PersQueue::ErrorCode::VALIDATION_ERROR, ctx);
        return false;
    }

    InitMeta = GetInitialDataChunk(InitRequest, FullConverter->GetClientsideName(), PeerName); // ToDo[migration] - check?

    auto subGroup = GetServiceCounters(Counters, "pqproxy|SLI");
    Aggr = {{{{"Account", FullConverter->GetAccount()}}, {"total"}}};

    SLITotal = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsTotal"}, true, "sensor", false);
    SLIErrors = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsError"}, true, "sensor", false);
    SLITotal.Inc();
    return true;
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::SetupBytesWrittenByUserAgentCounter(const TString& topicPath) {
    static constexpr auto protocol = UseMigrationProtocol ? "pqv1" : "topic";
    BytesWrittenByUserAgent = GetServiceCounters(Counters, "pqproxy|userAgents", false)
        ->GetSubgroup("host", "")
        ->GetSubgroup("protocol", protocol)
        ->GetSubgroup("topic", topicPath)
        ->GetSubgroup("sdk_build_info", CleanupCounterValueString(SdkBuildInfo))
        ->GetSubgroup("user_agent", DropUserAgentSuffix(CleanupCounterValueString(UserAgent)))
        ->GetExpiringNamedCounter("sensor", "BytesWrittenByUserAgent", true);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::SetupCounters()
{
    if (SessionsCreated) {
        return;
    }

    //now topic is checked, can create group for real topic, not garbage
    auto subGroup = GetServiceCounters(Counters, "pqproxy|writeSession");
    auto aggr = NPersQueue::GetLabels(FullConverter);

    BytesInflight = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"BytesInflight"}, false);
    BytesInflightTotal = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"BytesInflightTotal"}, false);
    SessionsCreated = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"SessionsCreated"}, true);
    SessionsActive = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"SessionsActive"}, false);
    Errors = NKikimr::NPQ::TMultiCounter(subGroup, aggr, {}, {"Errors"}, true);

    CodecCounters.push_back(NKikimr::NPQ::TMultiCounter(subGroup, aggr, {{"codec", "user"}}, {"MessagesWrittenByCodec"}, true));

    auto allNames = GetEnumAllCppNames<Ydb::Topic::Codec>();
    allNames.erase(allNames.begin());
    allNames.pop_back();
    allNames.pop_back();
    for (auto &name : allNames)  {
        auto nm = to_lower(name).substr(18);
        CodecCounters.push_back(NKikimr::NPQ::TMultiCounter(subGroup, aggr, {{"codec", nm}}, {"MessagesWrittenByCodec"}, true));
    }
    SessionsCreated.Inc();
    SessionsActive.Inc();

    SetupBytesWrittenByUserAgentCounter(FullConverter->GetFederationPath());
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::SetupCounters(const TString& cloudId, const TString& dbId, const TString& dbPath, const bool isServerless, const TString& folderId)
{
    if (SessionsCreated) {
        return;
    }

    //now topic is checked, can create group for real topic, not garbage
    auto subGroup = NPersQueue::GetCountersForTopic(Counters, isServerless);
    auto subgroups = NPersQueue::GetSubgroupsForTopic(FullConverter, cloudId, dbId, dbPath, folderId);

    SessionsCreated = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_write.sessions_created"}, true, "name");
    SessionsActive = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_write.sessions_active_count"}, false, "name");
    Errors = NKikimr::NPQ::TMultiCounter(subGroup, {}, subgroups, {"api.grpc.topic.stream_write.errors"}, true, "name");

    SessionsCreated.Inc();
    SessionsActive.Inc();

    SetupBytesWrittenByUserAgentCounter(NPersQueue::GetFullTopicPath(dbPath, FullConverter->GetPrimaryPath()));
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::InitCheckSchema(const TActorContext& ctx, bool needWaitSchema, NWilson::TTraceId traceId) {
    YDB_LOG_INFO_CTX(ctx, "Init check schema");

    if (!needWaitSchema) {
        ACLCheckInProgress = true;
    }
    ctx.Send(SchemeCache, new TEvDescribeTopicsRequest({DiscoveryConverter}), 0, 0, std::move(traceId));
    if (needWaitSchema) {
        State = ES_WAIT_SCHEME;
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(TEvDescribeTopicsResponse::TPtr& ev, const TActorContext& ctx) {
    auto& res = ev->Get()->Result;
    AFL_ENSURE(res->ResultSet.size() == 1);

    auto& entry = res->ResultSet[0];
    TString errorReason;
    auto processResult = ProcessMetaCacheTopicResponse(entry);
    if (processResult.IsFatal) {
        CloseSession(processResult.Reason, processResult.ErrorCode, ctx);
        return;
    }
    AFL_ENSURE(entry.PQGroupInfo); // checked at ProcessMetaCacheTopicResponse()
    PQGroupInfo = entry.PQGroupInfo;
    const auto& config = PQGroupInfo->Description;
    Chooser = PQGroupInfo->PartitionChooser;
    AFL_ENSURE(Chooser);
    PartitionGraph = PQGroupInfo->PartitionGraph;
    AFL_ENSURE(PartitionGraph);

    AFL_ENSURE(config.PartitionsSize() > 0);
    AFL_ENSURE(config.HasPQTabletConfig());
    InitialPQTabletConfig = config.GetPQTabletConfig();
    if (!DiscoveryConverter->IsValid()) {
        errorReason = Sprintf("Internal server error with topic '%s', Marker# PQ503", DiscoveryConverter->GetPrintableString().c_str());
        CloseSession(errorReason, PersQueue::ErrorCode::ERROR, ctx);
        return;
    }
    if (!AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen() && !config.GetPQTabletConfig().GetLocalDC()) {
        errorReason = Sprintf("Write to mirrored topic '%s' is forbidden", DiscoveryConverter->GetPrintableString().c_str());
        CloseSession(errorReason, PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }

    FullConverter = DiscoveryConverter->UpgradeToFullConverter(InitialPQTabletConfig,
                                                               AppData(ctx)->PQConfig.GetTestDatabaseRoot());
    if (!InitAfterDiscovery(ctx)) {
        return;
    }

    if (AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()) {
        const auto& tabletConfig = config.GetPQTabletConfig();
        SetupCounters(tabletConfig.GetYcCloudId(), tabletConfig.GetYdbDatabaseId(),
                        tabletConfig.GetYdbDatabasePath(), entry.DomainInfo->IsServerless(),
                      tabletConfig.GetYcFolderId());
    } else {
        SetupCounters();
    }

    AFL_ENSURE(entry.SecurityObject);
    ACL.Reset(new TAclWrapper(entry.SecurityObject));
    YDB_LOG_INFO_CTX(ctx, "Session v1 describe result for acl check",
        {"cookie", Cookie},
        {"sessionId", OwnerCookie});

    const auto meteringMode = config.GetPQTabletConfig().GetMeteringMode();
    if (meteringMode != GetMeteringMode().GetOrElse(meteringMode)) {
        return CloseSession("Metering mode has been changed", PersQueue::ErrorCode::OVERLOAD, ctx);
    }

    SetMeteringMode(meteringMode);

    if (Request->GetSerializedToken().empty()) { // session without auth
        if (AppData(ctx)->EnforceUserTokenRequirement || AppData(ctx)->PQConfig.GetRequireCredentialsInNewProtocol()) {
            Request->ReplyUnauthenticated("Unauthenticated access is forbidden, please provide credentials");
            Die(ctx);
            return;
        }
        AFL_ENSURE(FirstACLCheck);
        FirstACLCheck = false;
        CheckAccountWriteAccess(ctx);
    } else {
        AFL_ENSURE(Request->GetYdbToken());
        Auth = *Request->GetYdbToken();
        Token = new NACLib::TUserToken(Request->GetSerializedToken());

        if (FirstACLCheck && IsQuotaRequired()) {
            AFL_ENSURE(MaybeRequestQuota(1, EWakeupTag::RlInit, ctx, InitSpan.GetTraceId()));
        } else {
            CheckACL(ctx);
        }
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::CheckAccountWriteAccess(const TActorContext& ctx) {
    if (AppData(ctx)->PQConfig.GetTopicsAreFirstClassCitizen()
            || !AppData(ctx)->FeatureFlags.GetEnablePQWriteSessionClusterTrackerCheck()) {
        DiscoverPartition(ctx);
        return;
    }
    ctx.Send(NPQ::NClusterTracker::MakeClusterTrackerID(),
        new NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersList);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(
        NPQ::NClusterTracker::TEvClusterTracker::TEvGetClustersListResponse::TPtr& ev, const TActorContext& ctx) {
    const auto& list = ev->Get()->ClustersList;
    if (!ev->Get()->Success || !list || !list->LocalCluster) {
        CloseSession("cluster information unavailable", PersQueue::ErrorCode::INITIALIZING, ctx);
        return;
    }
    TString account = FullConverter->GetAccount();
    account.to_lower();
    bool enabled = list->LocalCluster->IsEnabled;
    const auto it = list->Accounts.find(account);
    if (it != list->Accounts.end()) {
        const auto writeOverride = it->second.ClusterClientWriteOverrides.find(list->LocalCluster->Name);
        if (writeOverride != it->second.ClusterClientWriteOverrides.end()) {
            enabled = writeOverride->second;
        }
    }
    if (!enabled) {
        CloseSession("account disabled", PersQueue::ErrorCode::CLUSTER_DISABLED, ctx);
        return;
    }
    DiscoverPartition(ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::DiscoverPartition(const NActors::TActorContext& ctx) {
    if (const auto error = GetWriteModeError(InitialPQTabletConfig)) {
        CloseSession(error->Reason, ConvertOldCode(error->Code), ctx);
        return;
    }

    State = ES_WAIT_PARTITION;

    if (PartitionChooser) {
        ctx.Send(PartitionChooser,  new TEvents::TEvPoison());
    }

    std::optional<ui32> preferedPartition = PreferedPartition == Max<ui32>() ? std::nullopt : std::optional(PreferedPartition);
    AFL_ENSURE(PQGroupInfo);
    const auto& config = PQGroupInfo->Description;
    PartitionChooser = ctx.RegisterWithSameMailbox(NPQ::CreatePartitionChooserActor(ctx.SelfID,
                                                                                    config,
                                                                                    Chooser,
                                                                                    PartitionGraph,
                                                                                    FullConverter,
                                                                                    SourceId,
                                                                                    preferedPartition,
                                                                                    InitSpan.GetTraceId()));
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(NPQ::TEvPartitionChooser::TEvChooseResult::TPtr& ev, const NActors::TActorContext& ctx) {
    auto* r = ev->Get();
    PartitionTabletId = r->TabletId;
    InitialSeqNo = r->SeqNo;
    LastSourceIdUpdate = ctx.Now();

    ProceedPartition(r->PartitionId, ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(NPQ::TEvPartitionChooser::TEvChooseError::TPtr& ev, const NActors::TActorContext& ctx) {
    CloseSession(ev->Get()->ErrorMessage, ev->Get()->Code, ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::ProceedPartition(const ui32 partition, const TActorContext& ctx) {
    Partition = partition;

    YDB_LOG_DEBUG_CTX(ctx, "ProceedPartition. session",
        {"cookie", Cookie},
        {"sessionId", OwnerCookie},
        {"partition", Partition},
        {"expectedGeneration", ExpectedGeneration});

    if (!PartitionTabletId) {
        CloseSession(
                Sprintf("no partition %u in topic '%s', Marker# PQ4", Partition,
                        DiscoveryConverter->GetPrintableString().c_str()),
                PersQueue::ErrorCode::UNKNOWN_TOPIC, ctx
        );
        return;
    }

    if (!CreatePartitionWriterCache(ctx)) {
        return;
    }

    State = ES_WAIT_WRITER_INIT;

    ui32 border = AppData(ctx)->PQConfig.GetWriteInitLatencyBigMs();
    auto subGroup = GetServiceCounters(Counters, "pqproxy|SLI");

    InitLatency = NKikimr::NPQ::CreateSLIDurationCounter(subGroup, Aggr, "WriteInit", border, {100, 200, 500, 1000, 1500, 2000, 5000, 10000, 30000, 99999999});
    SLIBigLatency = NKikimr::NPQ::TMultiCounter(subGroup, Aggr, {}, {"RequestsBigLatency"}, true, "sensor", false);

    ui32 initDurationMs = (ctx.Now() - StartTime).MilliSeconds();
    InitLatency.IncFor(initDurationMs, 1);
    if (initDurationMs >= border) {
        SLIBigLatency.Inc();
    }
}

template <bool UseMigrationProtocol>
bool TWriteSessionActor<UseMigrationProtocol>::CreatePartitionWriterCache(const TActorContext& ctx)
{
    NPQ::TPartitionWriterOpts opts;

    opts.WithDeduplication(UseDeduplication);
    opts.WithSourceId(SourceId);
    opts.WithInitialSeqNo(InitialSeqNo);
    opts.WithExpectedGeneration(ExpectedGeneration);

    if constexpr (!UseMigrationProtocol) {
        for (const auto& item : InitRequest.write_session_meta()) {
            if (item.first == NPersQueue::WRITE_SESSION_ATTRIBUTE_TRACK_PRODUCER_ID_IN_TX) {
                bool trackProducerId = opts.TrackProducerId;
                if (!TryFromString<bool>(item.second, trackProducerId)) {
                    CloseSession(
                        Sprintf("invalid value for write_session_meta key '%s': expected boolean, got '%s'",
                                TString{NPersQueue::WRITE_SESSION_ATTRIBUTE_TRACK_PRODUCER_ID_IN_TX}.c_str(),
                                item.second.c_str()),
                        PersQueue::ErrorCode::BAD_REQUEST,
                        ctx);
                    return false;
                }
                opts.WithTrackProducerId(trackProducerId);
                break;
            }
        }
    }

    if constexpr (UseMigrationProtocol) {
        opts.WithTopicPath(InitRequest.topic());
    } else {
        if (Request->GetDatabaseName()) {
            opts.WithDatabase(*Request->GetDatabaseName());
        }
        opts.WithTopicPath(InitRequest.path());
        if (Request->GetSerializedToken()) {
            opts.WithToken(Request->GetSerializedToken());
        }
        if (Request->GetTraceId()) {
            opts.WithTraceId(*Request->GetTraceId());
        }
        if (Request->GetRequestType()) {
            opts.WithRequestType(*Request->GetRequestType());
        }
    }

    auto actor =
        std::make_unique<TPartitionWriterCacheActor>(ctx.SelfID,
                                                     Partition,
                                                     PartitionTabletId,
                                                     opts);

    PartitionWriterCache = ctx.RegisterWithSameMailbox(actor.release());
    return true;
}

template <bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::DestroyPartitionWriterCache(const TActorContext& ctx)
{
    if (PartitionWriterCache == TActorId()) {
        return;
    }

    ctx.Send(PartitionWriterCache, new TEvents::TEvPoisonPill());
}

static void CloseSpan(NWilson::TSpan& span, const TString& errorReason, const PersQueue::ErrorCode::ErrorCode errorCode) {
    if (span) {
        if (errorCode == PersQueue::ErrorCode::OK) {
            span.EndOk();
        } else {
            span.EndError(errorReason);
        }
        span = {};
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::CloseSpans(const TString& errorReason, const PersQueue::ErrorCode::ErrorCode errorCode) {
    CloseSpan(InitSpan, errorReason, errorCode);
    CloseSpan(UpdateTokenSpan, errorReason, errorCode);
    for (auto& writeInfoPtr : PendingRequests) {
        CloseSpan(writeInfoPtr->QuotaSpan, errorReason, errorCode);
        CloseSpan(writeInfoPtr->Span, errorReason, errorCode);
    }
    CloseSpan(Span, errorReason, errorCode);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::CloseSession(
    const TString& errorReason,
    const PersQueue::ErrorCode::ErrorCode errorCode,
    const NActors::TActorContext& ctx,
    std::optional<Ydb::StatusIds::StatusCode> statusOverride)
{
    if (SessionClosed) {
        return;
    }
    SessionClosed = true;

    const Ydb::StatusIds::StatusCode statusCode = statusOverride.value_or(
        ConvertPersQueueInternalCodeToStatus(errorCode));
    if (errorCode != PersQueue::ErrorCode::OK) {

        if (InternalErrorCode(errorCode)) {
            SLIErrors.Inc();
        }

        if (Errors) {
            Errors.Inc();
        } else {
            ++(*GetServiceCounters(Counters, "pqproxy|writeSession")->GetCounter("Errors", true));
        }

        TServerMessage result;
        result.set_status(statusCode);
        FillIssue(result.add_issues(), errorCode, errorReason);

        YDB_LOG_INFO_CTX(ctx, "Session v1 error",
            {"cookie", Cookie},
            {"reason", errorReason},
            {"sessionId", OwnerCookie});

        if (!Request->WriteAndFinish(std::move(result), statusCode)) {
            YDB_LOG_INFO_CTX(ctx, "Session v1 grpc last write failed",
                {"cookie", Cookie},
                {"sessionId", OwnerCookie});
        }
    } else {
        if (!Request->Finish(statusCode)) {
            YDB_LOG_INFO_CTX(ctx, "Session v1 double finish call",
                {"cookie", Cookie},
                {"sessionId", OwnerCookie});
        }
        YDB_LOG_INFO_CTX(ctx, "Session v1 closed",
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
    }
    CloseSpans(errorReason, errorCode);
    Die(ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::MakeAndSendInitResponse(
        const TMaybe<ui64>& maxSeqNo, const TActorContext& ctx
) {
    TServerMessage response;
    response.set_status(Ydb::StatusIds::SUCCESS);
    auto init = response.mutable_init_response();

    if (!OwnerCookie.empty()) {
        init->set_session_id(EscapeC(OwnerCookie));
    }
    if constexpr (UseMigrationProtocol) {
        if (maxSeqNo.Defined()) {
            init->set_last_sequence_number(*maxSeqNo);
        }
        init->set_partition_id(Partition);
        init->set_topic(FullConverter->GetFederationPath());
        init->set_cluster(FullConverter->GetCluster());
        init->set_block_format_version(0);
        if (InitialPQTabletConfig.HasCodecs()) {
            for (const auto& codecName : InitialPQTabletConfig.GetCodecs().GetCodecs()) {
                init->add_supported_codecs(CodecByName<UseMigrationProtocol>(codecName));
            }
        }
    } else {
        //init->set_session_id(EscapeC(OwnerCookie));
        if (maxSeqNo.Defined()) {
            init->set_last_seq_no(*maxSeqNo);
        }
        init->set_partition_id(Partition);
        if (InitialPQTabletConfig.HasCodecs()) {
            for (const auto& codecName : InitialPQTabletConfig.GetCodecs().GetCodecs()) {
                init->mutable_supported_codecs()->add_codecs(CodecByName<UseMigrationProtocol>(codecName));
            }
        }
        init->set_is_batching_supported(NPQ::IsTopicMessagesBatchingEnabled(ctx));
    }

    InitSpan.End();
    InitSpan = {};

    if (!Request->Write(std::move(response))) {
        YDB_LOG_INFO_CTX(ctx, "Session v1 grpc write failed",
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
        Die(ctx);
        return;
    }

    State = ES_INITED;

    ctx.Schedule(TDuration::Seconds(AppData(ctx)->PQConfig.GetACLRetryTimeoutSec()), new TEvents::TEvWakeup(EWakeupTag::RecheckAcl));

    //init completed; wait for first data chunk
    NextRequestInited = true;
    if (!Request->Read()) {
        YDB_LOG_INFO_CTX(ctx, "Session v1 grpc read failed",
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
        Die(ctx);
        return;
    }

    LogSession(ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(NPQ::TEvPartitionWriter::TEvInitResult::TPtr& ev, const TActorContext& ctx) {
    const auto& result = *ev->Get();

    if (State != ES_WAIT_WRITER_INIT) {
        return CloseSession("got init result but not wait for it", PersQueue::ErrorCode::ERROR, ctx);
    }

    AFL_ENSURE(!result.SessionId && !result.TxId);

    if (!result.IsSuccess()) {
        const auto& error = result.GetError();
        if (error.Response.HasErrorCode() && error.Response.GetErrorCode() != NPersQueue::NErrorCode::OK) {
            return CloseSession("status is not ok: " + error.Response.GetErrorReason(), ConvertOldCode(error.Response.GetErrorCode()), ctx);
        } else {
            return CloseSession("error at writer init: " + error.Reason, PersQueue::ErrorCode::ERROR, ctx);
        }
    }

    OwnerCookie = result.GetResult().OwnerCookie;

    const auto& maxSeqNo = result.GetResult().SourceIdInfo.GetSeqNo();

    // ToDo: uncomment after fixing KIKIMR-21124
    // if (!UseDeduplication) {
    //     if (maxSeqNo != 0) {
    //         return CloseSession("Internal server error: have maxSeqNo != with deduplication disabled",
    //                             PersQueue::ErrorCode::ERROR, ctx);
    //     }
    // }

    OwnerCookie = result.GetResult().OwnerCookie;
    MakeAndSendInitResponse(maxSeqNo, ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(NPQ::TEvPartitionWriter::TEvWriteAccepted::TPtr& ev, const TActorContext& ctx) {
    if (State != ES_INITED) {
        return CloseSession("got write permission but not wait for it", PersQueue::ErrorCode::ERROR, ctx);
    }

    AFL_ENSURE(!SentRequests.empty());
    auto writeRequest = std::move(SentRequests.front());

    if (ev->Get()->Cookie != writeRequest->Cookie) {
        return CloseSession("out of order reserve bytes response from server, may be previous is lost", PersQueue::ErrorCode::ERROR, ctx);
    }

    SentRequests.pop_front();

    ui64 diff = writeRequest->ByteSize;

    AcceptedRequests.emplace_back(std::move(writeRequest));

    BytesInflight_ -= diff;
    if (BytesInflight) {
        BytesInflight.Dec(diff);
    }
    if (!NextRequestInited && BytesInflight_ < AppData(ctx)->PQConfig.GetMaxWriteSessionBytesInflight()) { //allow only one big request to be readed but not sended
        NextRequestInited = true;
        if (!Request->Read()) {
            YDB_LOG_INFO_CTX(ctx, "Session v1 grpc read failed",
                {"cookie", Cookie},
                {"sessionId", OwnerCookie});
            Die(ctx);
            return;
        }
    }

    if (!IsQuotaRequired() && !PendingRequests.empty()) {
        SendWriteRequest(std::move(PendingRequests.front()), ctx);
        PendingRequests.pop_front();
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::ProcessWriteResponse(
        const NKikimrClient::TPersQueuePartitionResponse& response, const TActorContext& ctx
) {
    auto writeRequest = std::move(AcceptedRequests.front());
    AcceptedRequests.pop_front();
    writeRequest->Span.End();

    auto addAckMigration = [this](
            const TPersQueuePartitionResponse::TCmdWriteResult& res,
            StreamingWriteServerMessage::BatchWriteResponse* batchWriteResponse,
            StreamingWriteServerMessage::WriteStatistics* stat) {

        batchWriteResponse->add_sequence_numbers(res.GetSeqNo());
        batchWriteResponse->add_offsets(res.GetOffset());
        if (!UseDeduplication) {
            AFL_ENSURE(!res.GetAlreadyWritten());
        }
        batchWriteResponse->add_already_written(res.GetAlreadyWritten());
        stat->set_queued_in_partition_duration_ms(
                Max((i64)res.GetTotalTimeInPartitionQueueMs(), stat->queued_in_partition_duration_ms()));
        stat->set_throttled_on_partition_duration_ms(
                Max((i64)res.GetPartitionQuotedTimeMs(), stat->throttled_on_partition_duration_ms()));
        stat->set_throttled_on_topic_duration_ms(Max(static_cast<i64>(res.GetTopicQuotedTimeMs()), stat->throttled_on_topic_duration_ms()));
        stat->set_persist_duration_ms(
                Max((i64)res.GetWriteTimeMs(), stat->persist_duration_ms()));
    };

    auto addAck = [this](const TPersQueuePartitionResponse::TCmdWriteResult& res,
                         Topic::StreamWriteMessage::WriteResponse* writeResponse,
                         Topic::StreamWriteMessage::WriteResponse::WriteStatistics* stat) {
        auto ack = writeResponse->add_acks();
        // TODO (ildar-khisam@): validate res before filling ack fields
        ack->set_seq_no(res.GetSeqNo());
        if (res.GetAlreadyWritten()) {
            AFL_ENSURE(UseDeduplication);
            ack->mutable_skipped()->set_reason(Topic::StreamWriteMessage::WriteResponse::WriteAck::Skipped::REASON_ALREADY_WRITTEN);
        } else if (res.HasWrittenInTx() && res.GetWrittenInTx()) {
            ack->mutable_written_in_tx();
        } else {
            ack->mutable_written()->set_offset(res.GetOffset());
        }

        using ::google::protobuf::Duration;
        using ::google::protobuf::util::TimeUtil;

        auto persisting_time_ms = Max<i64>(res.GetWriteTimeMs(), TimeUtil::DurationToMilliseconds(stat->persisting_time()));
        *stat->mutable_persisting_time() = TimeUtil::MillisecondsToDuration(persisting_time_ms);

        auto min_queue_wait_time_ms = (stat->min_queue_wait_time() == Duration())
                                      ? (i64)res.GetTotalTimeInPartitionQueueMs()
                                      : Min<i64>(res.GetTotalTimeInPartitionQueueMs(), TimeUtil::DurationToMilliseconds(stat->min_queue_wait_time()));
        *stat->mutable_min_queue_wait_time() = TimeUtil::MillisecondsToDuration(min_queue_wait_time_ms);

        auto max_queue_wait_time_ms = Max<i64>(res.GetTotalTimeInPartitionQueueMs(), TimeUtil::DurationToMilliseconds(stat->max_queue_wait_time()));
        *stat->mutable_max_queue_wait_time() = TimeUtil::MillisecondsToDuration(max_queue_wait_time_ms);

        auto partition_quota_wait_time_ms = Max<i64>(res.GetPartitionQuotedTimeMs(), TimeUtil::DurationToMilliseconds(stat->partition_quota_wait_time()));
        *stat->mutable_partition_quota_wait_time() = TimeUtil::MillisecondsToDuration(partition_quota_wait_time_ms);

        auto topic_quota_wait_time_ms = Max<i64>(res.GetTopicQuotedTimeMs(), TimeUtil::DurationToMilliseconds(stat->topic_quota_wait_time()));
        *stat->mutable_topic_quota_wait_time() = TimeUtil::MillisecondsToDuration(topic_quota_wait_time_ms);
    };

    ui32 partitionCmdWriteResultIndex = 0;
    // TODO: Send single batch write response for all user write requests up to some max size/count
    for (const auto& [userWriteRequest] : writeRequest->UserWriteRequests) {
        TServerMessage result;
        result.set_status(Ydb::StatusIds::SUCCESS);

        if constexpr (UseMigrationProtocol) {
            auto batchWriteResponse = result.mutable_batch_write_response();
            batchWriteResponse->set_partition_id(Partition);

            for (size_t messageIndex = 0, endIndex = userWriteRequest->Request.write_request().sequence_numbers_size();
                    messageIndex != endIndex; ++messageIndex) {

                if (partitionCmdWriteResultIndex == response.CmdWriteResultSize()) {
                    CloseSession("too few responses from server", PersQueue::ErrorCode::ERROR, ctx);
                    return;
                }
                const auto& partitionCmdWriteResult = response.GetCmdWriteResult(partitionCmdWriteResultIndex);
                const auto writtenSequenceNumber = userWriteRequest->Request.write_request().sequence_numbers(messageIndex);
                if (UseDeduplication && partitionCmdWriteResult.GetSeqNo() != writtenSequenceNumber) {
                    CloseSession(TStringBuilder() << "Expected partition " << Partition << " write result for message with sequence number " << writtenSequenceNumber << " but got for " << partitionCmdWriteResult.GetSeqNo(), PersQueue::ErrorCode::ERROR, ctx);
                    return;
                }

                addAckMigration(partitionCmdWriteResult, batchWriteResponse, batchWriteResponse->mutable_write_statistics());
                ++partitionCmdWriteResultIndex;
            }

        } else {
            auto batchWriteResponse = result.mutable_write_response();
            batchWriteResponse->set_partition_id(Partition);

            const auto& topicWriteRequest = userWriteRequest->Request.write_request();
            const bool encodedBatches = topicWriteRequest.encoded_batch_size() > 0;
            const size_t messageCount = encodedBatches ? topicWriteRequest.encoded_batch_size() : topicWriteRequest.messages_size();
            for (size_t messageIndex = 0, endIndex = messageCount;
                    messageIndex != endIndex; ++messageIndex) {

                if (partitionCmdWriteResultIndex == response.CmdWriteResultSize()) {
                    CloseSession("too few responses from server", PersQueue::ErrorCode::ERROR, ctx);
                    return;
                }
                const auto& partitionCmdWriteResult = response.GetCmdWriteResult(partitionCmdWriteResultIndex);
                const i64 expectedPartitionSequenceNumber = encodedBatches
                    ? topicWriteRequest.encoded_batch(messageIndex).min_seq_no()
                    : topicWriteRequest.messages(messageIndex).seq_no();
                if (UseDeduplication && partitionCmdWriteResult.GetSeqNo() != expectedPartitionSequenceNumber) {
                    CloseSession(TStringBuilder() << "Expected partition " << Partition
                                                  << " write result for message with sequence number "
                                                  << expectedPartitionSequenceNumber << " but got for "
                                                  << partitionCmdWriteResult.GetSeqNo(), PersQueue::ErrorCode::ERROR, ctx);
                    return;
                }

                addAck(partitionCmdWriteResult, batchWriteResponse, batchWriteResponse->mutable_write_statistics());
                ++partitionCmdWriteResultIndex;
            }

        }

        if (!Request->Write(std::move(result))) {
            // TODO: Log gRPC write error code
            YDB_LOG_INFO_CTX(ctx, "Session v1 grpc write failed",
                {"cookie", Cookie},
                {"sessionId", OwnerCookie});
            Die(ctx);
            return;
        }
    }

    ui64 diff = writeRequest->ByteSize;

    BytesInflightTotal_ -= diff;
    if (BytesInflightTotal) {
        BytesInflightTotal.Dec(diff);
    }

    CheckFinish(ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(NPQ::TEvPartitionWriter::TEvWriteResponse::TPtr& ev, const TActorContext& ctx) {
    const auto& result = *ev->Get();
    if (!result.IsSuccess()) {
        const auto& record = result.Record;
        if (record.HasErrorCode()) {
            return CloseSession("status is not ok: " + record.GetErrorReason(), ConvertOldCode(record.GetErrorCode()), ctx);
        } else {
            return CloseSession("error at write: " + result.GetError().Reason, PersQueue::ErrorCode::ERROR, ctx);
        }
    }

    if (State != ES_INITED) {
        return CloseSession(TStringBuilder() << "got write response but not wait for it (" << static_cast<int>(State) << ")", PersQueue::ErrorCode::ERROR, ctx);
    }

    if (AcceptedRequests.empty()) {
        return CloseSession("got too many replies from server, internal error", PersQueue::ErrorCode::ERROR, ctx);
    }

    const auto& writeRequest = AcceptedRequests.front();
    const auto& resp = result.Record.GetPartitionResponse();

    if (resp.GetCookie() != writeRequest->Cookie) {
        return CloseSession("out of order write response from server, may be previous is lost", PersQueue::ErrorCode::ERROR, ctx);
    }

    ProcessWriteResponse(resp, ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(NPQ::TEvPartitionWriter::TEvDisconnected::TPtr& ev, const TActorContext& ctx) {
    CloseSession(TStringBuilder() << "pipe to partition's " << Partition << " tablet is dead #" << static_cast<int>(ev->Get()->ErrorCode),
             PersQueue::ErrorCode::TABLET_PIPE_DISCONNECTED, ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(TEvTabletPipe::TEvClientConnected::TPtr& ev, const TActorContext& ctx) {
    TEvTabletPipe::TEvClientConnected *msg = ev->Get();
    //TODO: add here retries for connecting to PQRB
    if (msg->Status != NKikimrProto::OK) {
        CloseSession(TStringBuilder() << "pipe to tablet is dead " << msg->TabletId, PersQueue::ErrorCode::TABLET_PIPE_DISCONNECTED, ctx);
        return;
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(TEvTabletPipe::TEvClientDestroyed::TPtr& ev, const TActorContext& ctx) {
    //TODO: add here retries for connecting to PQRB
    CloseSession(TStringBuilder() << "pipe to tablet is dead " << ev->Get()->TabletId, PersQueue::ErrorCode::TABLET_PIPE_DISCONNECTED, ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::PrepareRequest(THolder<TEvWrite>&& ev, const TActorContext& ctx) {
    const auto& writeRequest = ev->Request.write_request();

    if (PendingRequests.empty()) {
        PendingRequests.emplace_back(new TWriteRequestInfo(++NextRequestCookie, GenerateWriteSpan()));
    } else if constexpr (!UseMigrationProtocol) {
        AFL_ENSURE(!PendingRequests.back()->UserWriteRequests.empty());

        auto& last = PendingRequests.back()->UserWriteRequests.back().Write->Request.write_request();

        if (writeRequest.has_tx()) {
            if (last.has_tx()) {
                if ((writeRequest.tx().session() != last.tx().session()) ||
                    (writeRequest.tx().id() != last.tx().id())) {
                    PendingRequests.emplace_back(new TWriteRequestInfo(++NextRequestCookie, GenerateWriteSpan()));
                }
            } else {
                PendingRequests.emplace_back(new TWriteRequestInfo(++NextRequestCookie, GenerateWriteSpan()));
            }
        } else if (last.has_tx()) {
            PendingRequests.emplace_back(new TWriteRequestInfo(++NextRequestCookie, GenerateWriteSpan()));
        } else if (writeRequest.has_deferred_publish() != last.has_deferred_publish()) {
            PendingRequests.emplace_back(new TWriteRequestInfo(++NextRequestCookie, GenerateWriteSpan()));
        } else if (writeRequest.has_deferred_publish()) {
            if (writeRequest.deferred_publish().int_publication_id() !=
                last.deferred_publish().int_publication_id()) {
                PendingRequests.emplace_back(new TWriteRequestInfo(++NextRequestCookie, GenerateWriteSpan()));
            }
        }
    }

    const auto& pendingRequest = PendingRequests.back();
    auto& request = pendingRequest->PartitionWriteRequest->Record;
    ui64 payloadSize = 0;

    auto addDataMigration = [&](const StreamingWriteClientMessage::WriteRequest& writeRequest, const i32 messageIndex) {
        auto w = request.MutablePartitionRequest()->AddCmdWrite();
        w->SetData(GetSerializedData(InitMeta, writeRequest, messageIndex));
        if (UseDeduplication) {
            w->SetSourceId(NPQ::NSourceIdEncoding::EncodeSimple(SourceId));
        }
        w->SetSeqNo(writeRequest.sequence_numbers(messageIndex));

        w->SetCreateTimeMS(writeRequest.created_at_ms(messageIndex));
        w->SetUncompressedSize(writeRequest.blocks_uncompressed_sizes(messageIndex));
        w->SetClientDC(ClientDC);
        w->SetIgnoreQuotaDeadline(true);
        payloadSize += w->GetData().size() + w->GetSourceId().size();
    };

    ui64 maxMessageMetadataSize = 0;
    auto addTopicWrite = [&](i64 seqNo, i64 createTimeMs, i64 uncompressedSize) {
        auto w = request.MutablePartitionRequest()->AddCmdWrite();
        if (UseDeduplication) {
            w->SetSourceId(NPQ::NSourceIdEncoding::EncodeSimple(SourceId));
        } else {
            w->SetDisableDeduplication(true);
        }
        w->SetSeqNo(seqNo);
        w->SetCreateTimeMS(createTimeMs);
        w->SetUncompressedSize(uncompressedSize);
        w->SetClientDC(ClientDC);
        w->SetIgnoreQuotaDeadline(true);
        return w;
    };

    auto addData = [&](const Topic::StreamWriteMessage::WriteRequest& writeRequest, const i32 messageIndex) {
        const auto& msg = writeRequest.messages(messageIndex);
        auto* w = addTopicWrite(msg.seq_no(),
            ::google::protobuf::util::TimeUtil::TimestampToMilliseconds(msg.created_at()), msg.uncompressed_size());
        w->SetData(GetSerializedData(InitMeta, writeRequest, messageIndex));

        payloadSize += w->GetData().size() + w->GetSourceId().size();

        ui64 currMetadataSize = 0;
        for (const auto& metaItem : msg.metadata_items()) {
            if (metaItem.key() == PARTITION_KEY_META_KEY) {
                w->SetChoosePartitionKey(metaItem.value());
            }
            currMetadataSize += metaItem.key().size() + metaItem.value().size();
        }
        maxMessageMetadataSize = std::max(maxMessageMetadataSize, currMetadataSize);
    };

<<<<<<< HEAD
    if constexpr (UseMigrationProtocol) {
=======
    auto addEncodedBatch = [&](const Topic::StreamWriteMessage::WriteRequest& writeRequest,
                               const Topic::StreamWriteMessage::WriteRequest::EncodedBatch& batch) {
        const auto createTimeMs = ::google::protobuf::util::TimeUtil::TimestampToMilliseconds(batch.created_at());
        auto* w = addTopicWrite(batch.min_seq_no(), createTimeMs, batch.uncompressed_size());
        w->SetMaxSeqNo(batch.max_seq_no());
        w->SetLogicalMessageCount(batch.messages_count());
        w->SetIsBatch(true);
        auto chunk = InitMeta;
        chunk.SetSeqNo(batch.max_seq_no());
        chunk.SetCreateTime(createTimeMs);
        chunk.SetCodec(FromTopicCodec(static_cast<NYdb::NTopic::ECodec>(writeRequest.codec())));
        chunk.SetData(batch.data());
        w->SetData(chunk.SerializeAsString());
        const ui32 keyCount = batch.partition_keys_sample_size();
        const ui64 size = w->GetData().size();
        for (ui32 i = 0; i < keyCount; ++i) {
            auto* partitionKey = w->AddPartitionKeys();
            partitionKey->SetKey(batch.partition_keys_sample(i));
            partitionKey->SetSize(size / keyCount + (i < size % keyCount));
        }
        payloadSize += w->GetData().size() + w->GetSourceId().size();
    };

    if constexpr (Protocol == EProtocol::PQv1) {
>>>>>>> f4afded291a (LOGBROKER-10406 Add new batching api (#61504))
        for (i32 messageIndex = 0; messageIndex != writeRequest.sequence_numbers_size(); ++messageIndex) {
            addDataMigration(writeRequest, messageIndex);
        }
    } else {
        for (i32 messageIndex = 0; messageIndex != writeRequest.messages_size(); ++messageIndex) {
            addData(writeRequest, messageIndex);
        }
        for (const auto& batch : writeRequest.encoded_batch()) {
            addEncodedBatch(writeRequest, batch);
        }
    }

    pendingRequest->UserWriteRequests.emplace_back(std::move(ev));
    pendingRequest->ByteSize = request.ByteSize();

    if (maxMessageMetadataSize > MAX_METADATA_SIZE_PER_MESSAGE) {
        CloseSession(
                TStringBuilder() << "Message level metadata size is limited to " << MAX_METADATA_SIZE_PER_MESSAGE
                                 << " per message",
                PersQueue::ErrorCode::BAD_REQUEST, ctx
        );
        return;
    }

    if (const auto ru = CalcRuConsumption(payloadSize)) {
        pendingRequest->RequiredQuota += ru;
        PendingRequests.front()->StartQuotaSpan();
        MaybeRequestQuota(EWakeupTag::RlAllowed, ctx);
    } else {
        if (!PendingQuotaRequest) {
            SendWriteRequest(std::move(PendingRequests.front()), ctx);
            PendingRequests.pop_front();
        }
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::SendWriteRequest(typename TWriteRequestInfo::TPtr&& request, const TActorContext& ctx)
{
    AFL_ENSURE(request->PartitionWriteRequest);

    i64 diff = 0;
    for (const auto& [w] : request->UserWriteRequests) {
        diff -= w->Request.ByteSize();
    }

    AFL_ENSURE(-diff <= (i64)BytesInflight_);
    const auto byteSize = request->PartitionWriteRequest->Record.ByteSize();
    diff += byteSize;
    request->Span.Attribute("bytes", byteSize);

    BytesInflight_ += diff;
    BytesInflightTotal_ += diff;
    if (BytesInflight && BytesInflightTotal) {
        BytesInflight.Inc(diff);
        BytesInflightTotal.Inc(diff);
    }

    auto [sessionId, txId] = request->GetTransactionId();
    auto event =
        std::make_unique<NPQ::TEvPartitionWriter::TEvTxWriteRequest>(
            sessionId,
            txId,
            std::move(request->PartitionWriteRequest),
            request->GetDeferredPublishOpts());

    ctx.Send(PartitionWriterCache, std::move(event), 0, 0, request->Span.GetTraceId());

    BytesWrittenByUserAgent->Add(request->ByteSize);

    SentRequests.push_back(std::move(request));
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(typename TEvUpdateToken::TPtr& ev, const TActorContext& ctx) {
    UpdateTokenSpan = GenerateUpdateTokenSpan();
    if (State != ES_INITED) {
        CloseSession("got 'update_token_request' but write session is not initialized", PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }
    if (UpdateTokenInProgress) {
        CloseSession("got another 'update_token_request' while previous still in progress, only single token update is allowed at a time", PersQueue::ErrorCode::OVERLOAD, ctx);
        return;
    }

    const auto& token = ev->Get()->Request.update_token_request().token();
    if (token == Auth || (token.empty() && !(AppData(ctx)->EnforceUserTokenRequirement || AppData(ctx)->PQConfig.GetRequireCredentialsInNewProtocol()))) {
        // Got same token or empty token with no non-empty token requirement, do not trigger any checks
        TServerMessage serverMessage;
        serverMessage.set_status(Ydb::StatusIds::SUCCESS);
        serverMessage.mutable_update_token_response();
        if (!Request->Write(std::move(serverMessage))) {
            YDB_LOG_INFO_CTX(ctx, "Session v1 grpc write failed",
                {"cookie", Cookie},
                {"sessionId", OwnerCookie});
            Die(ctx);
            return;
        }
    }
    else if (token.empty()) {
        Request->ReplyUnauthenticated("'token' in 'update_token_request' is empty");
        Die(ctx);
        return;
    }
    else {
        UpdateTokenInProgress = true;
        UpdateTokenAuthenticated = false;
        Auth = token;
        Request->RefreshToken(Auth, ctx, ctx.SelfID, UpdateTokenSpan.GetTraceId());
    }

    NextRequestInited = true;
    if (!Request->Read()) {
        YDB_LOG_INFO_CTX(ctx, "Session v1 grpc read failed",
            {"cookie", Cookie},
            {"sessionId", OwnerCookie});
        Die(ctx);
        return;
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(NGRpcService::TGRpcRequestProxy::TEvRefreshTokenResponse::TPtr &ev , const TActorContext& ctx) {
    YDB_LOG_INFO_CTX(ctx, "Updating token");

    if (ev->Get()->Authenticated && ev->Get()->InternalToken && !ev->Get()->InternalToken->GetSerializedToken().empty()) {
        UpdateTokenSpan.EndOk();
        Token = ev->Get()->InternalToken;
        Request->SetInternalToken(ev->Get()->InternalToken);
        UpdateTokenAuthenticated = true;
        if (!ACLCheckInProgress) {
            InitCheckSchema(ctx);
        }
    } else {
        UpdateTokenSpan.EndError(ev->Get()->Issues.ToOneLineString());
        if (ev->Get()->Retryable) {
            TServerMessage serverMessage;
            serverMessage.set_status(Ydb::StatusIds::UNAVAILABLE);
            Request->WriteAndFinish(std::move(serverMessage), Ydb::StatusIds::UNAVAILABLE);
        } else {
            Request->RaiseIssues(ev->Get()->Issues);
            Request->ReplyUnauthenticated("refreshed token is invalid");
        }
        Die(ctx);
    }
    UpdateTokenSpan = {};
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(typename TEvWrite::TPtr& ev, const TActorContext& ctx) {
    if (!AppData(ctx)->FeatureFlags.GetEnableClientModifications()) {
        CloseSession("Client data writes are disabled", PersQueue::ErrorCode::PRECONDITION_FAILED, ctx,
            Ydb::StatusIds::PRECONDITION_FAILED);
        return;
    }
    RequestNotChecked = true;

    if (State != ES_INITED) {
        //answer error
        CloseSession("write in not inited session", PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }

    const auto& writeRequest = ev->Get()->Request.write_request();

    if constexpr (!UseMigrationProtocol) {
        if (writeRequest.has_deferred_publish()) {
            if (!AppData(ctx)->FeatureFlags.GetEnableTopicDeferredPublish()) {
                CloseSession(
                    TString(NPQ::NDeferredPublish::DisabledMessage),
                    PersQueue::ErrorCode::BAD_REQUEST,
                    ctx,
                    Ydb::StatusIds::UNSUPPORTED);
                return;
            }
            if (writeRequest.has_tx()) {
                CloseSession(
                    "WriteRequest must not contain both tx and deferred_publish",
                    PersQueue::ErrorCode::BAD_REQUEST,
                    ctx);
                return;
            }

            const auto& deferredPublish = writeRequest.deferred_publish();
            if (deferredPublish.int_publication_id() == 0) {
                CloseSession(
                    "WriteRequest.deferred_publish.int_publication_id must be greater than 0",
                    PersQueue::ErrorCode::BAD_REQUEST,
                    ctx);
                return;
            }
            if (deferredPublish.has_ext_publication_id()
                && deferredPublish.ext_publication_id().size() > NPQ::NDeferredPublish::MaxDeferredPublishStringLength) {
                CloseSession(
                    "WriteRequest.deferred_publish.ext_publication_id is too long",
                    PersQueue::ErrorCode::BAD_REQUEST,
                    ctx);
                return;
            }

            const ui64 intPublicationId = deferredPublish.int_publication_id();
            if (deferredPublish.has_ext_publication_id()) {
                const auto& extPublicationId = deferredPublish.ext_publication_id();
                const auto knownExt = DeferredPublicationExtByInt.FindPtr(intPublicationId);
                if (knownExt && *knownExt != extPublicationId) {
                    YDB_LOG_WARN_CTX(ctx, "Deferred publish ext_publication_id mismatch",
                        {"cookie", Cookie},
                        {"sessionId", OwnerCookie},
                        {"intPublicationId", intPublicationId},
                        {"expectedExtPublicationId", *knownExt},
                        {"actualExtPublicationId", extPublicationId});
                } else if (!knownExt) {
                    DeferredPublicationExtByInt[intPublicationId] = extPublicationId;
                }
            }
        }
    }

<<<<<<< HEAD
    if constexpr (UseMigrationProtocol) {
    if (!AllEqual(writeRequest.sequence_numbers_size(), writeRequest.created_at_ms_size(), writeRequest.sent_at_ms_size(), writeRequest.message_sizes_size())) {
        CloseSession(TStringBuilder() << "messages meta repeated fields do not have same size, 'sequence_numbers' size is " << writeRequest.sequence_numbers_size()
            << ", 'message_sizes' size is " << writeRequest.message_sizes_size() << ", 'created_at_ms' size is " << writeRequest.created_at_ms_size()
            << " and 'sent_at_ms' size is " << writeRequest.sent_at_ms_size(), PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }
    if (!AllEqual(writeRequest.blocks_offsets_size(), writeRequest.blocks_part_numbers_size(), writeRequest.blocks_message_counts_size(), writeRequest.blocks_uncompressed_sizes_size(), writeRequest.blocks_headers_size(), writeRequest.blocks_data_size())) {
        CloseSession(TStringBuilder() << "blocks repeated fields do no have same size, 'blocks_offsets' size is " << writeRequest.blocks_offsets_size()
            << ", 'blocks_part_numbers' size is " << writeRequest.blocks_part_numbers_size() << ", 'blocks_message_counts' size is " << writeRequest.blocks_message_counts_size()
            << ", 'blocks_uncompressed_sizes' size is " << writeRequest.blocks_uncompressed_sizes_size() << ", 'blocks_headers' size is " << writeRequest.blocks_headers_size()
            << " and 'blocks_data' size is " << writeRequest.blocks_data_size(), PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }

    const i32 messageCount = writeRequest.sequence_numbers_size();
    const i32 blockCount = writeRequest.blocks_offsets_size();
    if (messageCount == 0) {
        CloseSession(TStringBuilder() << "messages meta repeated fields are empty, write request contains no messages", PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }
    if (messageCount != blockCount) {
        CloseSession(TStringBuilder() << "messages meta repeated fields and blocks repeated fields do not have same size, messages meta fields size is " << messageCount
            << " and blocks fields size is " << blockCount << ", only one message per block is supported in blocks format version 0", PersQueue::ErrorCode::BAD_REQUEST, ctx);
        return;
    }
    auto dataCheck = [&](const StreamingWriteClientMessage::WriteRequest& data, const i32 messageIndex) -> bool {
        if (data.sequence_numbers(messageIndex) <= 0) {
            CloseSession(TStringBuilder() << "bad write request - 'sequence_numbers' items must be greater than 0. Value at position " << messageIndex << " is " << data.sequence_numbers(messageIndex), PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return false;
        }

        if (messageIndex > 0 && data.sequence_numbers(messageIndex) <= data.sequence_numbers(messageIndex - 1)) {
            CloseSession(TStringBuilder() << "bad write request - 'sequence_numbers' are unsorted. Value " << data.sequence_numbers(messageIndex) << " at position " << messageIndex
                << " is less than or equal to value " << data.sequence_numbers(messageIndex - 1) << " at position " << (messageIndex - 1), PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return false;
        }

        if (data.blocks_headers(messageIndex).size() != CODEC_ID_SIZE) {
            CloseSession(TStringBuilder() << "bad write request - 'blocks_headers' at position " << messageIndex <<  " has incorrect size " << data.blocks_headers(messageIndex).size() << " [B]. Only headers of size " << CODEC_ID_SIZE << " [B] (with codec identifier) are supported in block format version 0", PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return false;
        }

        const char& codecID = data.blocks_headers(messageIndex).front();
        TString error;
        if (!ValidateWriteWithCodec(InitialPQTabletConfig, codecID, error)) {
            CloseSession(TStringBuilder() << "bad write request - 'blocks_headers' at position " << messageIndex << " is invalid: " << error, PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return false;
        }
        ui32 intCodec = ((ui32)codecID + 1) < CodecCounters.size() ? ((ui32)codecID + 1) : 0;
        if (CodecCounters.size() > intCodec) {
            CodecCounters[intCodec].Inc();
        }

        if (data.blocks_message_counts(messageIndex) != 1) {
            CloseSession(TStringBuilder() << "bad write request - 'blocks_message_counts' at position " << messageIndex << " is " << data.blocks_message_counts(messageIndex)
                                          << ", only single message per block is supported by block format version 0", PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return false;
        }
        return true;
    };
    for (i32 messageIndex = 0; messageIndex != messageCount; ++messageIndex) {
        if (!dataCheck(writeRequest, messageIndex)) {
=======
    if constexpr (Protocol == EProtocol::PQv1) {
        if (!AllEqual(writeRequest.sequence_numbers_size(), writeRequest.created_at_ms_size(), writeRequest.sent_at_ms_size(), writeRequest.message_sizes_size())) {
            CloseSession(TStringBuilder() << "messages meta repeated fields do not have same size, 'sequence_numbers' size is " << writeRequest.sequence_numbers_size()
                << ", 'message_sizes' size is " << writeRequest.message_sizes_size() << ", 'created_at_ms' size is " << writeRequest.created_at_ms_size()
                << " and 'sent_at_ms' size is " << writeRequest.sent_at_ms_size(), PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }
        if (!AllEqual(writeRequest.blocks_offsets_size(), writeRequest.blocks_part_numbers_size(), writeRequest.blocks_message_counts_size(), writeRequest.blocks_uncompressed_sizes_size(), writeRequest.blocks_headers_size(), writeRequest.blocks_data_size())) {
            CloseSession(TStringBuilder() << "blocks repeated fields do no have same size, 'blocks_offsets' size is " << writeRequest.blocks_offsets_size()
                << ", 'blocks_part_numbers' size is " << writeRequest.blocks_part_numbers_size() << ", 'blocks_message_counts' size is " << writeRequest.blocks_message_counts_size()
                << ", 'blocks_uncompressed_sizes' size is " << writeRequest.blocks_uncompressed_sizes_size() << ", 'blocks_headers' size is " << writeRequest.blocks_headers_size()
                << " and 'blocks_data' size is " << writeRequest.blocks_data_size(), PersQueue::ErrorCode::BAD_REQUEST, ctx);
>>>>>>> f4afded291a (LOGBROKER-10406 Add new batching api (#61504))
            return;
        }

        const i32 messageCount = writeRequest.sequence_numbers_size();
        const i32 blockCount = writeRequest.blocks_offsets_size();
        if (messageCount == 0) {
            CloseSession(TStringBuilder() << "messages meta repeated fields are empty, write request contains no messages", PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }
        if (messageCount != blockCount) {
            CloseSession(TStringBuilder() << "messages meta repeated fields and blocks repeated fields do not have same size, messages meta fields size is " << messageCount
                << " and blocks fields size is " << blockCount << ", only one message per block is supported in blocks format version 0", PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }
        auto dataCheck = [&](const StreamingWriteClientMessage::WriteRequest& data, const i32 messageIndex) -> bool {
            if (data.sequence_numbers(messageIndex) <= 0) {
                CloseSession(TStringBuilder() << "bad write request - 'sequence_numbers' items must be greater than 0. Value at position " << messageIndex << " is " << data.sequence_numbers(messageIndex), PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }

            if (messageIndex > 0 && data.sequence_numbers(messageIndex) <= data.sequence_numbers(messageIndex - 1)) {
                CloseSession(TStringBuilder() << "bad write request - 'sequence_numbers' are unsorted. Value " << data.sequence_numbers(messageIndex) << " at position " << messageIndex
                    << " is less than or equal to value " << data.sequence_numbers(messageIndex - 1) << " at position " << (messageIndex - 1), PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }

            if (data.blocks_headers(messageIndex).size() != CODEC_ID_SIZE) {
                CloseSession(TStringBuilder() << "bad write request - 'blocks_headers' at position " << messageIndex <<  " has incorrect size " << data.blocks_headers(messageIndex).size() << " [B]. Only headers of size " << CODEC_ID_SIZE << " [B] (with codec identifier) are supported in block format version 0", PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }

            const char& codecID = data.blocks_headers(messageIndex).front();
            TString error;
            if (!ValidateWriteWithCodec(InitialPQTabletConfig, codecID, error)) {
                CloseSession(TStringBuilder() << "bad write request - 'blocks_headers' at position " << messageIndex << " is invalid: " << error, PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }
            ui32 intCodec = ((ui32)codecID + 1) < CodecCounters.size() ? ((ui32)codecID + 1) : 0;
            if (CodecCounters.size() > intCodec) {
                CodecCounters[intCodec].Inc();
            }

            if (data.blocks_message_counts(messageIndex) != 1) {
                CloseSession(TStringBuilder() << "bad write request - 'blocks_message_counts' at position " << messageIndex << " is " << data.blocks_message_counts(messageIndex)
                                            << ", only single message per block is supported by block format version 0", PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }
            return true;
        };
        for (i32 messageIndex = 0; messageIndex != messageCount; ++messageIndex) {
            if (!dataCheck(writeRequest, messageIndex)) {
                return;
            }
        }

    } else {
        const i32 messageCount = writeRequest.messages_size();
        const i32 encodedBatchCount = writeRequest.encoded_batch_size();
        if (messageCount == 0 && encodedBatchCount == 0) {
            CloseSession(TStringBuilder() << "messages meta repeated fields are empty, write request contains no messages", PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }
        if (messageCount && encodedBatchCount) {
            CloseSession("Write request contains both messages and encoded batches", PersQueue::ErrorCode::BAD_REQUEST, ctx);
            return;
        }

        auto batchDataCheck = [&](const Topic::StreamWriteMessage::WriteRequest& data, const i32 batchIndex) -> bool {
            const i32 codec = data.codec();
            if (!NYdb::NTopic::IsBatchCodec(static_cast<NYdb::NTopic::ECodec>(codec))) {
                CloseSession(TStringBuilder() << "Encoded batches require a codec in the range ["
                             << NYdb::NTopic::MinBatchCodecId << ", " << NYdb::NTopic::MaxBatchCodecId << "], got " << codec,
                             PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }

            const auto& batch = data.encoded_batch(batchIndex);
            TStringBuilder error;
            if (batch.min_seq_no() <= 0) {
                error << "min_seq_no must be greater than 0, got " << batch.min_seq_no();
            } else if (batchIndex > 0 && batch.min_seq_no() <= data.encoded_batch(batchIndex - 1).max_seq_no()) {
                error << "min_seq_no " << batch.min_seq_no()
                      << " must be greater than the previous batch's max_seq_no " << data.encoded_batch(batchIndex - 1).max_seq_no();
            } else if (batch.max_seq_no() < batch.min_seq_no()) {
                error << "max_seq_no " << batch.max_seq_no()
                      << " must be greater than or equal to min_seq_no " << batch.min_seq_no();
            } else if (batch.messages_count() <= 0) {
                error << "messages_count must be greater than 0, got " << batch.messages_count();
            } else if (batch.uncompressed_size() < 0 || batch.uncompressed_size() > Max<i32>()) {
                error << "uncompressed_size must be between 0 and " << Max<i32>()
                      << ", got " << batch.uncompressed_size();
            } else if (codec == Ydb::Topic::CODEC_BATCH_KAFKA) {
                if (const auto header = NKafka::ReadKafkaBatchHeader(batch.data()); !header) {
                    error << "failed to read the Kafka record batch header from " << batch.data().size() << " bytes";
                } else if (header->RecordsCount != batch.messages_count()) {
                    error << "messages_count " << batch.messages_count()
                          << " does not match Kafka record batch records count " << header->RecordsCount;
                }
            }
            if (!error.empty()) {
                CloseSession(TStringBuilder() << "Invalid encoded batch at position " << batchIndex << ": " << error,
                             PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }

            const ui32 codecID = static_cast<ui32>(codec);
            if (!CodecCounters.empty()) {
                CodecCounters[codecID < CodecCounters.size() ? codecID : 0].Inc();
            }

            return true;
        };

        auto dataCheck = [&](const Topic::StreamWriteMessage::WriteRequest& data, const i32 messageIndex) -> bool {
            if (data.messages(messageIndex).seq_no() <= 0) {
                CloseSession(TStringBuilder() << "bad write request - sequence number must be greater than 0. Value at position " << messageIndex << " has seq_no " << data.messages(messageIndex).seq_no(), PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }

            if (messageIndex > 0 && data.messages(messageIndex).seq_no() <= data.messages(messageIndex - 1).seq_no()) {
                CloseSession(TStringBuilder() << "bad write request - sequence numbers are unsorted. Value " << data.messages(messageIndex).seq_no() << " at position " << messageIndex
                    << " is less than or equal to value " << data.messages(messageIndex - 1).seq_no() << " at position " << (messageIndex - 1), PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }

            const ui32 codecID = data.codec();
            if (NYdb::NTopic::IsBatchCodec(static_cast<NYdb::NTopic::ECodec>(codecID))) {
                CloseSession(TStringBuilder() << "Batch codec " << codecID << " requires encoded_batch instead of messages",
                             PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }
            TString error = "unspecified (id 0)";
            if (codecID == 0 || !ValidateWriteWithCodec(InitialPQTabletConfig, FromTopicCodec(static_cast<NYdb::NTopic::ECodec>(codecID)), error)) {
                CloseSession(TStringBuilder() << "bad write request - codec is invalid: " << error, PersQueue::ErrorCode::BAD_REQUEST, ctx);
                return false;
            }
            ui32 intCodec = codecID < CodecCounters.size() ? codecID : 0;
            if (CodecCounters.size() > intCodec) {
                CodecCounters[intCodec].Inc();
            }

            return true;
        };

        for (i32 batchIndex = 0; batchIndex != encodedBatchCount; ++batchIndex) {
            if (!batchDataCheck(writeRequest, batchIndex)) {
                return;
            }
        }
        for (i32 messageIndex = 0; messageIndex != messageCount; ++messageIndex) {
            if (!dataCheck(writeRequest, messageIndex)) {
                return;
            }
        }

    }

    ui64 diff = ev->Get()->Request.ByteSize();
    BytesInflight_ += diff;
    BytesInflightTotal_ += diff;
    if (BytesInflight && BytesInflightTotal) {
        BytesInflight.Inc(diff);
        BytesInflightTotal.Inc(diff);
    }

    if (BytesInflight_ < AppData(ctx)->PQConfig.GetMaxWriteSessionBytesInflight()) { //allow only one big request to be readed but not sended
        AFL_ENSURE(NextRequestInited);
        if (!Request->Read()) {
            YDB_LOG_INFO_CTX(ctx, "Session v1 grpc read failed",
                {"cookie", Cookie},
                {"sessionId", OwnerCookie});
            Die(ctx);
            return;

        }
    } else {
        NextRequestInited = false;
    }

    PrepareRequest(THolder<TEvWrite>(ev->Release()), ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::HandlePoison(TEvPQProxy::TEvDieCommand::TPtr& ev, const TActorContext& ctx) {
    if (ev->Get()->ErrorCode == PersQueue::ErrorCode::CLUSTER_DISABLED
            && ev->Get()->ClustersList) {
        // Check the account at init once the topic schema is resolved.
        if (!FullConverter) {
            return;
        }
        TString account = FullConverter->GetAccount();
        account.to_lower();
        const auto& accounts = ev->Get()->ClustersList->Accounts;
        const auto it = accounts.find(account);
        if (it != accounts.end()) {
            const auto& overrides = it->second.ClusterClientWriteOverrides;
            const auto writeOverride = overrides.find(TopicsController.GetLocalCluster());
            if (writeOverride != overrides.end() && writeOverride->second) {
                return;
            }
        }
    }

    if constexpr (UseMigrationProtocol) {
        if (ev->Get()->ErrorCode == PersQueue::ErrorCode::PREFERRED_CLUSTER_MISMATCHED) {
            // Wait for the resolved account; the service retries rebalancing on the next poll.
            if (!FullConverter) {
                return;
            }
            TString account = FullConverter->GetAccount();
            account.to_lower();
            if (ev->Get()->ClustersList) {
                const auto& accounts = ev->Get()->ClustersList->Accounts;
                const auto it = accounts.find(account);
                if (it != accounts.end()) {
                    const auto& overrides = it->second.ClusterClientWriteOverrides;
                    const auto writeOverride = overrides.find(InitRequest.preferred_cluster());
                    if (writeOverride != overrides.end() && !writeOverride->second) {
                        return;
                    }
                }
            }
        }
    }
    CloseSession(ev->Get()->Reason, ev->Get()->ErrorCode, ctx);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(TEvPQProxy::TEvDieIfAccountDisabled::TPtr& ev, const TActorContext& ctx) {
    if (!FullConverter) {
        return;
    }
    TString account = FullConverter->GetAccount();
    account.to_lower();
    if (ev->Get()->Account == account) {
        CloseSession(ev->Get()->Reason, ev->Get()->ErrorCode, ctx);
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::LogSession(const TActorContext& ctx) {
    TString topic_path = [this]() {
        if constexpr (UseMigrationProtocol) {
            return InitRequest.topic();
        } else {
            return InitRequest.path();
        }
    }();
    if (DiscoveryConverter && DiscoveryConverter->IsValid()) {
        topic_path = DiscoveryConverter->GetPrintableString();
    }
    YDB_LOG_INFO_CTX(ctx, "Write session",
        {"cookie", Cookie},
        {"sessionId", OwnerCookie},
        {"userAgent", UserAgent},
        {"ipaddress", PeerName},
        {"proto", ProtoName},
        {"user", (Token ? Token->GetUserSID() : "-")},
        {"topic", topic_path},
        {"accountName", FullConverter->GetAccount()},
        {"database", Request->GetDatabaseName().GetOrElse("/Root")},
        {"topicPath", FullConverter->GetPrimaryPath()},
        {"nodeId", ctx.SelfID.NodeId()},
        {"authority", Authority},
        {"partition", Partition},
        {"durationSec", (ctx.Now() - StartTime).Seconds()});

    LogSessionDeadline = ctx.Now() + TDuration::Hours(1) + TDuration::Seconds(rand() % 60);
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::Handle(TEvents::TEvWakeup::TPtr& ev, const TActorContext& ctx) {
    const auto tag = static_cast<EWakeupTag>(ev->Get()->Tag);
    OnWakeup(tag);
    switch (tag) {
        case EWakeupTag::RlInit:
            return CheckACL(ctx);

        case EWakeupTag::RecheckAcl:
            return RecheckACL(ctx);

        case EWakeupTag::RlAllowed: {
            if (auto counters = Request->GetCounters()) {
                counters->AddConsumedRequestUnits(PendingQuotaRequest->RequiredQuota);
            }
            PendingQuotaRequest->QuotaSpan.EndOk();

            SendWriteRequest(std::move(PendingQuotaRequest), ctx);

            MaybeRequestQuota(EWakeupTag::RlAllowed, ctx);

            break;
        }

        case EWakeupTag::RlNoResource:
        case EWakeupTag::RlInitNoResource:
            if (PendingQuotaRequest) {
                PendingQuotaRequest->QuotaSpan.EndError("Timeout");
                PendingQuotaRequest->StartQuotaSpan(); // Start new quota span for second request
                PendingQuotaRequest->SetSpanParamRequestedQuota();
                AFL_ENSURE(MaybeRequestQuota(PendingQuotaRequest->RequiredQuota, EWakeupTag::RlAllowed, ctx));
            } else {
                return CloseSession("Throughput limit exceeded", PersQueue::ErrorCode::OVERLOAD, ctx);
            }
            break;
    }
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::RecheckACL(const TActorContext& ctx) {
    if (State != ES_INITED) {
        YDB_LOG_ERROR_CTX(ctx, "WriteSessionActor state is wrong. Actual state",
            {"state", (int)State});
        return CloseSession("erroneous internal state", PersQueue::ErrorCode::ERROR, ctx);
    }

    auto now = ctx.Now();

    ctx.Schedule(TDuration::Seconds(AppData(ctx)->PQConfig.GetACLRetryTimeoutSec()), new TEvents::TEvWakeup(EWakeupTag::RecheckAcl));
    if (Token && !ACLCheckInProgress && RequestNotChecked && (now - LastACLCheckTimestamp > TDuration::Seconds(AppData(ctx)->PQConfig.GetACLRetryTimeoutSec()))) {
        RequestNotChecked = false;
        InitCheckSchema(ctx);
    }

    if (PartitionChooser && now > LastSourceIdUpdate) {
        ctx.Send(PartitionChooser, new NPQ::TEvPartitionChooser::TEvRefreshRequest());
        LastSourceIdUpdate = now + SOURCEID_UPDATE_PERIOD;
    }
    if (now >= LogSessionDeadline) {
        LogSession(ctx);
    }
}

template<bool UseMigrationProtocol>
NWilson::TSpan TWriteSessionActor<UseMigrationProtocol>::GenerateSpan(NJaegerTracing::ERequestType subrequestType, const TStringBuf name) const {
    if (Span) {
        return Span.CreateChild(TWilsonTopic::TopicBasic, TString(name));
    }

    // Generate new request span similar to single grpc request
    NWilson::TTraceId traceId = NJaegerTracing::HandleTracing(NJaegerTracing::TRequestDiscriminator{
        .RequestType = subrequestType,
        .Database = Request->GetDatabaseName(),
    }, {});

    if (traceId) {
        return NWilson::TSpan(TWilsonTopic::TopicTopLevel, std::move(traceId), !UseMigrationProtocol ? TString(name)  : TStringBuilder() << name << "[migration]");
    }

    return {};
}

template<bool UseMigrationProtocol>
void TWriteSessionActor<UseMigrationProtocol>::MaybeRequestQuota(EWakeupTag tag, const TActorContext& ctx) {
    if (!PendingQuotaRequest && !PendingRequests.empty()) {
        auto& pending = PendingRequests.front();
        if (MaybeRequestQuota(pending->RequiredQuota, tag, ctx, pending->QuotaSpan.GetTraceId())) {
            PendingQuotaRequest = std::move(pending);
            PendingRequests.pop_front();
            PendingQuotaRequest->SetSpanParamRequestedQuota();
        }
    }
}

//explicit instantation
template class TWriteSessionActor<true>;
template class TWriteSessionActor<false>;

}
}
