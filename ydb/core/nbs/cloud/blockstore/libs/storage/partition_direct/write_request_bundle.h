#pragma once

#include "public.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/block_range/pbuffer_key.h>
#include <ydb/core/nbs/cloud/blockstore/libs/diagnostics/trace_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/request.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_mask.h>

#include <ydb/library/wilson_ids/wilson.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

struct TWriteRequestResponse
{
    NProto::TError Error;
    TPBufferKey PBufferKey;
    // The PBuffer hosts where the attempt was made to write the data.
    THostMask RequestedWrites;
    // The PBuffer hosts where exactly the data was written and confirmed.
    THostMask CompletedWrites;
    // PBuffer hosts whose direct and indirect write requests have all answered.
    THostMask HostsWithAllWritesAnswered;
};

// The class is designed to store the state during the execution of a write
// blocks request. All the layers through which the request passes exchange data
// through this object.
class TWriteRequestBundle
    : TDisableCopyMove
    , public std::enable_shared_from_this<TWriteRequestBundle>
{
public:
    TWriteRequestBundle(
        NActors::TActorSystem* const actorSystem,
        IWriteClientWeakPtr writeClient,
        std::shared_ptr<TWriteBlocksLocalRequest> request,
        const NWilson::TTraceId& traceId,
        TCallContextPtr callContext,
        TBlockRange16 vchunkRange);

    // Respond via WriteClient to VChunk.
    void Reply(
        NProto::TError error,
        THostMask requestedWrites,
        THostMask completedWrites,
        THostMask hostsWithAllWritesAnswered);
    // Reports hosts whose last write request answered after the client reply.
    void NotifyBelated(
        THostMask hostsWithSuccessfulWrites,
        THostMask hostsWithAllWritesAnswered);
    // Reports hosts whose writes are still in flight at the request timeout.
    void NotifyAbandoned(THostMask hosts);

    // Respond via Promise to FastPathService.
    void SendFinalReply(TWriteBlocksLocalResponse response);

    NThreading::TFuture<TWriteBlocksLocalResponse> GetFuture();
    NWilson::TSpan& GetSpan();
    TBlockRange64 GetRange() const;
    TBlockRange16 GetVChunkRange() const;
    void SetPBufferKey(TPBufferKey pBufferKey);
    TPBufferKey GetPBufferKey() const;
    TGuardedSgList& GetSgList();

private:
    IWriteClientWeakPtr WriteClient;
    std::shared_ptr<TWriteBlocksLocalRequest> Request;
    TGuardedSgList SgList;
    NWilson::TSpan Span;
    TCallContextPtr CallContext;
    TBlockRange16 VChunkRange;
    TPBufferKey PBufferKey;

    NThreading::TPromise<TWriteBlocksLocalResponse> Promise;
};

struct IWriteClient
{
    virtual ~IWriteClient() = default;

    virtual void OnWriteBlocksResponse(
        std::shared_ptr<TWriteRequestBundle> bundle,
        const TWriteRequestResponse& response) = 0;

    virtual void OnBelatedWriteBlocksResponse(
        std::shared_ptr<TWriteRequestBundle> bundle,
        THostMask hostsWithSuccessfulWrites,
        THostMask hostsWithAllWritesAnswered) = 0;

    virtual void OnWritesAbandoned(
        std::shared_ptr<TWriteRequestBundle> bundle,
        THostMask hosts) = 0;
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
