#include "mlp_common.h"

#include <ydb/public/api/protos/ydb_topic.pb.h>
#include <ydb/public/lib/base/msgbus_status.h>

#include <cmath>

namespace NKikimr::NPQ::NMLP {

size_t EstimateFetchCountForNewGroups(size_t inflightMessageCount, size_t inflightGroupCount, size_t desiredNewGroups) {
    if (inflightMessageCount == 0 || desiredNewGroups == 0 || inflightGroupCount == 0 || inflightMessageCount <= inflightGroupCount) {
        return desiredNewGroups;
    }
    const float messagesPerGroup = static_cast<float>(inflightMessageCount) / inflightGroupCount;
    const float messages = desiredNewGroups * messagesPerGroup;
    const size_t result = std::ceil(messages);
    return result;
}

std::unique_ptr<TEvPersQueue::TEvRequest> MakeEvPQRead(
    const TString& consumerName,
    ui32 partitionId,
    ui64 startOffset,
    std::optional<ui64> count
) {
    auto request = std::make_unique<TEvPersQueue::TEvRequest>();

    auto* partitionRequest = request->Record.MutablePartitionRequest();
    partitionRequest->SetPartition(partitionId);
    auto* read = partitionRequest->MutableCmdRead();
    read->SetClientId(consumerName);
    read->SetOffset(startOffset);
    read->SetTimeoutMs(0);
<<<<<<< HEAD
    read->SetCanReadBatches(true);
    read->SetReadToBlobEnd(false);
=======
    read->AddSupportedBatchCodecs(Ydb::Topic::CODEC_BATCH_KAFKA);
>>>>>>> f4afded291a (LOGBROKER-10406 Add new batching api (#61504))
    if (count) {
        read->SetCount(count.value());
    }

    return request;
}

std::unique_ptr<TEvPQ::TEvSetClientInfo> MakeEvCommit(
    const NKikimrPQ::TPQTabletConfig::TConsumer& consumer,
    ui64 offset,
    ui64 cookie
) {
    return std::make_unique<TEvPQ::TEvSetClientInfo>(
        cookie,
        consumer.GetName(),
        offset,
        TString{}, // sessionId
        0, // partitionSessionId
        consumer.GetGeneration(),
        0, // step
        TActorId{}, // pipeClient
        TEvPQ::TEvSetClientInfo::ESetClientInfoType::ESCI_OFFSET,
        0, // readRuleGeneration
        false, // strict
        std::nullopt, // committedMetadata
        true // mlpRequest
    );
}

std::unique_ptr<TEvPersQueue::TEvHasDataInfo> MakeEvHasData(
    const TActorId& selfId,
    ui32 partitionId,
    ui64 offset,
    const NKikimrPQ::TPQTabletConfig::TConsumer& consumer
) {

    auto result = std::make_unique<TEvPersQueue::TEvHasDataInfo>();
    auto& record = result->Record;
    record.SetPartition(partitionId);
    record.SetOffset(offset);
    record.SetDeadline(TDuration::Seconds(5).MilliSeconds());
    ActorIdToProto(selfId, record.MutableSender());
    record.SetClientId(consumer.GetName());

    return result;
}

bool IsSucess(const TEvPQ::TEvProxyResponse::TPtr& ev) {
    return ev->Get()->Response->GetStatus() == NMsgBusProxy::MSTATUS_OK &&
        ev->Get()->Response->GetErrorCode() == NPersQueue::NErrorCode::OK;
}

bool IsSucess(const TEvPersQueue::TEvResponse::TPtr& ev) {
    return ev->Get()->Record.GetStatus() == NMsgBusProxy::MSTATUS_OK &&
        ev->Get()->Record.GetErrorCode() == NPersQueue::NErrorCode::OK;
}

ui64 GetCookie(const TEvPQ::TEvProxyResponse::TPtr& ev) {
    return ev->Get()->Response->GetCookie();
}

}

template<>
void Out<NKikimr::NPQ::NMLP::TDLQMessage>(IOutputStream& o, const NKikimr::NPQ::NMLP::TDLQMessage& p) {
    o << "(" << p.Offset << ", " << p.SeqNo << ")";
}
