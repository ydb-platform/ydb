
#include "write_request_bundle.h"

#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

namespace {

NProto::TError MakeWriteClientDestroyedError()
{
    return MakeError(E_REJECTED, "WriteClient destroyed");
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

TWriteRequestBundle::TWriteRequestBundle(
    NActors::TActorSystem* const actorSystem,
    IWriteClientWeakPtr writeClient,
    std::shared_ptr<TWriteBlocksLocalRequest> request,
    const NWilson::TTraceId& traceId,
    TCallContextPtr callContext,
    TBlockRange16 vchunkRange)
    : WriteClient(std::move(writeClient))
    , Request(std::move(request))
    , SgList(Request->Sglist.CreateDepender())
    , Span(
          NKikimr::TWilsonNbs::NbsBasic,
          traceId.Clone(),
          "TVChunk.Write",
          NWilson::EFlags::AUTO_END,
          actorSystem)
    , CallContext(std::move(callContext))
    , VChunkRange(vchunkRange)
    , Promise(NThreading::NewPromise<TWriteBlocksLocalResponse>())
{}

void TWriteRequestBundle::Reply(
    NProto::TError error,
    THostMask requestedWrites,
    THostMask completedWrites,
    THostMask hostsWithAllWritesAnswered)
{
    SgList.Close();

    if (auto client = WriteClient.lock()) {
        client->OnWriteBlocksResponse(
            shared_from_this(),
            TWriteRequestResponse{
                .Error = std::move(error),
                .PBufferKey = PBufferKey,
                .RequestedWrites = requestedWrites,
                .CompletedWrites = completedWrites,
                .HostsWithAllWritesAnswered = hostsWithAllWritesAnswered});
    } else {
        SendFinalReply(TWriteBlocksLocalResponse{
            .Error = MakeWriteClientDestroyedError()});
    }
}

void TWriteRequestBundle::NotifyBelated(
    THostMask hostsWithSuccessfulWrites,
    THostMask hostsWithAllWritesAnswered)
{
    if (auto client = WriteClient.lock()) {
        client->OnBelatedWriteBlocksResponse(
            shared_from_this(),
            hostsWithSuccessfulWrites,
            hostsWithAllWritesAnswered);
    }
}

void TWriteRequestBundle::NotifyAbandoned(THostMask hosts)
{
    if (auto client = WriteClient.lock()) {
        client->OnWritesAbandoned(shared_from_this(), hosts);
    }
}

void TWriteRequestBundle::SendFinalReply(TWriteBlocksLocalResponse response)
{
    auto span = Span.CreateChild(
        NKikimr::TWilsonNbs::NbsBasic,
        "Reply",
        NWilson::EFlags::AUTO_END);
    Promise.SetValue(std::move(response));
}

NThreading::TFuture<TWriteBlocksLocalResponse> TWriteRequestBundle::GetFuture()
{
    return Promise.GetFuture();
}

NWilson::TSpan& TWriteRequestBundle::GetSpan()
{
    return Span;
}

TBlockRange64 TWriteRequestBundle::GetRange() const
{
    return Request->Headers.Range;
}

TBlockRange16 TWriteRequestBundle::GetVChunkRange() const
{
    return VChunkRange;
}

void TWriteRequestBundle::SetPBufferKey(TPBufferKey pBufferKey)
{
    PBufferKey = pBufferKey;
}

TPBufferKey TWriteRequestBundle::GetPBufferKey() const
{
    return PBufferKey;
}

TGuardedSgList& TWriteRequestBundle::GetSgList()
{
    return SgList;
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
