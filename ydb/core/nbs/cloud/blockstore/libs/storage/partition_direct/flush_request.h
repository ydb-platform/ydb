#pragma once

#include "direct_block_group.h"
#include "request_executor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/dirty_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <ydb/library/actors/core/actorsystem.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

class TFlushRequestExecutor
    : public IRequestExecutor
    , public std::enable_shared_from_this<TFlushRequestExecutor>
{
public:
    struct TResponse
    {
        THostRoute Route;
        TVector<TPBufferKey> FlushOk;
        TVector<TPBufferKey> FlushFailed;
    };

    TFlushRequestExecutor(
        NActors::TActorSystem* actorSystem,
        const TLogTitle& logTitle,
        const TVChunkConfig& vChunkConfig,
        IDirectBlockGroupPtr directBlockGroup,
        THostRoute route,
        TFlushHint hint,
        NWilson::TSpan span);

    ~TFlushRequestExecutor() override;

    // Implementation of IRequestExecutor
    void Run() override;
    TString Print() override;

    // Completes with the result of the transport request, or with every
    // segment failed when the request timeout expires first.
    NThreading::TFuture<TResponse> GetFuture() const;

    // Completes with the result of the transport request when it retires,
    // also after a timeout reply. Until then the destination DDisk may still
    // apply the Sync, so no overlapping Sync to that destination may start.
    NThreading::TFuture<TResponse> GetTransportFuture() const;

private:
    void DoRun();
    void SendFlushRequest(THostIndex host);
    void OnFlushResponse(const TDBGFlushResponse& response);
    void Reply(TVector<TPBufferKey> flushOk, TVector<TPBufferKey> flushFailed);

    void ScheduleRequestTimeout();
    void OnRequestTimeout();

    NActors::TActorSystem const* ActorSystem;
    const TChildLogTitle LogTitle;
    const TVChunkConfig VChunkConfig;
    const IDirectBlockGroupPtr DirectBlockGroup;
    const NWilson::TSpan Span;
    const THostRoute Route;
    const TFlushHint Hint;
    const TDuration Cooldown;
    const TDuration RequestTimeout;

    NThreading::TPromise<TResponse> Promise =
        NThreading::NewPromise<TResponse>();
    NThreading::TPromise<TResponse> TransportPromise =
        NThreading::NewPromise<TResponse>();
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
