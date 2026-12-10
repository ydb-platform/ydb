#include "mlp_reader.h"

#include <ydb/core/persqueue/public/constants.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/protos/grpc_pq_old.pb.h>
#include <ydb/core/protos/pqdata_mlp.pb.h>
#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/topic/codecs.h>
#include <ydb/public/sdk/cpp/src/library/kafka/kafka_records.h>

#define YDB_LOG_THIS_FILE_COMPONENT Service

namespace NKikimr::NPQ::NMLP {

namespace {

bool IsKafkaBatchDataChunk(const NKikimrPQClient::TDataChunk& proto) {
    return proto.HasCodec() && proto.GetCodec() + 1 == static_cast<i32>(Ydb::Topic::CODEC_KAFKA_BATCH);
}

} // namespace

TReaderActor::TReaderActor(const TActorId& parentId, const TReaderSettings& settings)
    : TBaseActor(NKikimrServices::EServiceKikimr::PQ_MLP_READER)
    , ParentId(parentId)
    , Settings(settings)
{
}

void TReaderActor::Bootstrap() {
    DoDescribe();
}

void TReaderActor::DoDescribe() {
    YDB_LOG_DEBUG("Start describe",
        {"logPrefix", NPQ_LOG_PREFIX});
    Become(&TReaderActor::DescribeState);

    NDescriber::TDescribeSettings settings = {
        .UserToken = Settings.UserToken,
        .AccessRights = NACLib::EAccessRights::SelectRow
    };
    ChildActorId = RegisterWithSameMailbox(NDescriber::CreateDescriberActor(SelfId(), Settings.DatabasePath, { Settings.TopicName }, settings));
}

void TReaderActor::Handle(NDescriber::TEvDescribeTopicsResponse::TPtr& ev) {
    YDB_LOG_DEBUG("Handle NDescriber::TEvDescribeTopicsResponse",
        {"logPrefix", NPQ_LOG_PREFIX});

    ChildActorId = {};

    auto& topics = ev->Get()->Topics;
    AFL_ENSURE(topics.size() == 1)("s", topics.size());

    auto& topic = topics.begin()->second;
    switch(topic.Status) {
        case NDescriber::EStatus::SUCCESS: {
            Info = topic.Info;
            ConsumerConfig = GetConsumer(Info->Description.GetPQTabletConfig(), Settings.Consumer);
            if (!ConsumerConfig) {
                return ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR,
                    TStringBuilder() << "Consumer '" << Settings.Consumer << "' does not exist");
            }
<<<<<<< HEAD
<<<<<<< HEAD
            // The tablet rejects reads in a restricted write mode, so fail before any tablet call.
            if (const auto error = GetWriteModeError(Info->Description.GetPQTabletConfig())) {
                return ReplyErrorAndDie(error->Status, TString(error->Reason));
=======
            if (auto error = GetWriteModeError(Info->Description.GetPQTabletConfig())) {
                return ReplyErrorAndDie(error->Status, std::move(error->Reason));
>>>>>>> 9df3f2bae6d (check write mode in read sessions)
=======
            if (GetWriteModeError(Info->Description.GetPQTabletConfig())) {
                auto response = std::make_unique<TEvReadResponse>();
                response->BalancerTabletId = Info->Description.GetBalancerTabletID();
                Send(ParentId, std::move(response));
                return PassAway();
>>>>>>> 94493b6e4dc (respond with empty body in mlp)
            }
            return DoSelectPartition();
        }
        default: {
            ReplyErrorAndDie(Ydb::StatusIds::SCHEME_ERROR,
                NDescriber::Description(Settings.TopicName, topic.Status));
        }
    }
}

STFUNC(TReaderActor::DescribeState) {
    switch (ev->GetTypeRewrite()) {
        hFunc(NDescriber::TEvDescribeTopicsResponse, Handle);
        sFunc(TEvents::TEvPoison, PassAway);
    }
}

void TReaderActor::DoSelectPartition() {
    YDB_LOG_DEBUG("Start select partition",
        {"logPrefix", NPQ_LOG_PREFIX});
    Become(&TReaderActor::SelectPartitionState);
    SendToTablet(Info->Description.GetBalancerTabletID(), new TEvPQ::TEvMLPGetPartitionRequest(Settings.TopicName, Settings.Consumer, Settings.ReceiveAttemptId));
}

void TReaderActor::Handle(TEvPQ::TEvMLPGetPartitionResponse::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvPQ::TEvMLPGetPartitionResponse",
        {"logPrefix", NPQ_LOG_PREFIX},
        {"ev", ev->Get()->Record.ShortDebugString()});
    auto* result = ev->Get();
    switch (result->GetStatus()) {
        case Ydb::StatusIds::SUCCESS: {
            PartitionId = result->GetPartitionId();
            PQTabletId = result->GetTabletId();
            return DoRead();
        }
        default:
            ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, "Partition choose error");
    }
}

void TReaderActor::HandleOnSelectPartition(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
    if (ev->Cookie != Cookie) {
        return;
    }
    YDB_LOG_DEBUG("Handle TEvPipeCache::TEvDeliveryProblem",
        {"logPrefix", NPQ_LOG_PREFIX});
    if (Backoff.HasMore()) {
        Backoff.Next();
        return DoSelectPartition();
    }
    ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, "Pipe error");
}

STFUNC(TReaderActor::SelectPartitionState) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvPQ::TEvMLPGetPartitionResponse, Handle);
        hFunc(TEvPQ::TEvMLPErrorResponse, Handle);
        hFunc(TEvPipeCache::TEvDeliveryProblem, HandleOnSelectPartition);
        sFunc(TEvents::TEvPoison, PassAway);
    }
}

void TReaderActor::DoRead() {
    YDB_LOG_DEBUG("Start read",
        {"logPrefix", NPQ_LOG_PREFIX});
    Become(&TReaderActor::ReadState);

    auto* request = new TEvPQ::TEvMLPReadRequest(
        Settings.TopicName,
        Settings.Consumer,
        PartitionId,
        Settings.WaitTime ? Settings.WaitTime->ToDeadLine() : TDuration::MilliSeconds(ConsumerConfig->GetDefaultReceiveMessageWaitTimeMs()).ToDeadLine(),
        Settings.ProcessingTimeout ? Settings.ProcessingTimeout.value() : TDuration::Seconds(ConsumerConfig->GetDefaultProcessingTimeoutSeconds()),
        Settings.MaxNumberOfMessage,
        Settings.SkipMessageGroups,
        Settings.ReceiveAttemptId
    );
    SendToTablet(PQTabletId, request);
}

void TReaderActor::Handle(TEvPQ::TEvMLPReadResponse::TPtr& ev) {
    YDB_LOG_DEBUG("Handle TEvPQ::TEvMLPReadResponse",
        {"logPrefix", NPQ_LOG_PREFIX});

    auto response = std::make_unique<TEvReadResponse>();
    response->BalancerTabletId = Info->Description.GetBalancerTabletID();
    for (auto& message : *ev->Get()->Record.MutableMessage()) {
        NKikimrPQClient::TDataChunk proto;
        bool res = proto.ParseFromString(message.GetData());
        if (!res) {
            YDB_LOG_WARN("Error parsing data. Offset",
                {"logPrefix", NPQ_LOG_PREFIX},
                {"messageIdOffset", message.GetId().GetOffset()});
            // Skip message
            continue;
        }

        TString messageGroupId;
        TString messageDeduplicationId;
        if (IsKafkaBatchDataChunk(proto)) {
            NKafka::SetKafkaBatchBaseOffset(*proto.MutableData(), message.GetId().GetOffset());
        }

        std::unordered_multimap<TString, TString> attributes(proto.GetMessageMeta().size());
        for (auto& meta : *proto.MutableMessageMeta()) {
            if (meta.key() == MESSAGE_ATTRIBUTE_KEY) {
                messageGroupId = std::move(*meta.mutable_value());
            } else if (meta.key() == MESSAGE_ATTRIBUTE_DEDUPLICATION_ID) {
                messageDeduplicationId = std::move(*meta.mutable_value());
            } else {
                attributes.emplace(std::move(*meta.mutable_key()), std::move(*meta.mutable_value()));
            }
        }

        response->Messages.push_back(TEvReadResponse::TMessage{
            .MessageId = {PartitionId, message.GetId().GetOffset()},
            .Codec = proto.has_codec() ? static_cast<Ydb::Topic::Codec>(proto.codec() + 1) : Ydb::Topic::CODEC_RAW,
            .Data = std::move(*proto.MutableData()),
            .SentTimestamp = TInstant::MilliSeconds(message.GetMessageMeta().GetSentTimestampMilliseconds()),
            .MessageGroupId = messageGroupId,
            .MessageDeduplicationId = messageDeduplicationId,
            .ApproximateReceiveCount = message.GetMessageMeta().HasApproximateReceiveCount()
                ? std::make_optional(message.GetMessageMeta().GetApproximateReceiveCount())
                : std::nullopt,
            .ApproximateFirstReceiveTimestamp = message.GetMessageMeta().HasApproximateFirstReceiveTimestampMilliseconds()
                ? std::make_optional(TInstant::MilliSeconds(message.GetMessageMeta().GetApproximateFirstReceiveTimestampMilliseconds()))
                : std::nullopt,
            .Attributes = std::move(attributes),
        });
    }

    Send(ParentId, std::move(response));
    PassAway();
}

void TReaderActor::Handle(TEvPQ::TEvMLPErrorResponse::TPtr& ev) {
    // TODO MLP Retry
    YDB_LOG_DEBUG("Handle TEvPQ::TEvMLPErrorResponse",
        {"logPrefix", NPQ_LOG_PREFIX},
        {"ev", ev->Get()->Record.ShortDebugString()});
    ReplyErrorAndDie(ev->Get()->GetStatus(), std::move(ev->Get()->GetErrorMessage()));
}

void TReaderActor::HandleOnRead(TEvPipeCache::TEvDeliveryProblem::TPtr& ev) {
    if (ev->Cookie != Cookie) {
        return;
    }
    YDB_LOG_DEBUG("Handle TEvPipeCache::TEvDeliveryProblem",
        {"logPrefix", NPQ_LOG_PREFIX});
    if (Backoff.HasMore()) {
        Backoff.Next();
        return DoRead();
    }
    ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR, "Pipe error");
}

STFUNC(TReaderActor::ReadState) {
    switch (ev->GetTypeRewrite()) {
        hFunc(TEvPQ::TEvMLPReadResponse, Handle);
        hFunc(TEvPQ::TEvMLPErrorResponse, Handle);
        hFunc(TEvPipeCache::TEvDeliveryProblem, HandleOnRead);
        sFunc(TEvents::TEvPoison, PassAway);
    }
}


void TReaderActor::SendToTablet(ui64 tabletId, IEventBase *ev) {
    auto forward = std::make_unique<TEvPipeCache::TEvForward>(ev, tabletId, true, ++Cookie);
    Send(MakePipePerNodeCacheID(false), forward.release(), IEventHandle::FlagTrackDelivery);
}

void TReaderActor::ReplyErrorAndDie(Ydb::StatusIds::StatusCode errorCode, TString&& errorMessage) {
    YDB_LOG_INFO("Reply error",
        {"logPrefix", NPQ_LOG_PREFIX},
        {"statusCodeName", Ydb::StatusIds::StatusCode_Name(errorCode)});
    Send(ParentId, new TEvReadResponse(errorCode, std::move(errorMessage)));
    PassAway();
}

void TReaderActor::PassAway() {
    if (ChildActorId) {
        Send(ChildActorId, new TEvents::TEvPoison());
    }
    Send(MakePipePerNodeCacheID(false), new TEvPipeCache::TEvUnlink(0));
    TBaseActor::PassAway();
}

bool TReaderActor::OnUnhandledException(const std::exception& exc) {
    ReplyErrorAndDie(Ydb::StatusIds::INTERNAL_ERROR,
        TStringBuilder() <<"Unhandled exception: " << exc.what());
    return TBaseActor::OnUnhandledException(exc);
}

IActor* CreateReader(const NActors::TActorId& parentId, TReaderSettings&& settings) {
    return new TReaderActor(parentId, std::move(settings));
}

} // namespace NKikimr::NPQ::NMLP
