#pragma once

#include "public.h"

#include "direct_block_group.h"
#include "request_executor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/service/public.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/request.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/dirty_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <ydb/library/actors/core/actorsystem.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

// Controls when a multi-location read reports its first error.
enum class EReadCompletion
{
    FailFast,   // Reply as soon as any subrequest fails.
    WaitAll,    // Wait until every subrequest releases its range lock.
};

class IReadRequestExecutor: public IRequestExecutor
{
public:
    struct TResponse
    {
        NProto::TError Error;
        // Only set for an early error. Resolves after the remaining reads
        // release their locks, independently of the client reply.
        NThreading::TFuture<void> RangeLocksReleased;
    };

    [[nodiscard]] virtual NThreading::TFuture<TResponse> GetFuture() const = 0;
};

using IReadRequestExecutorPtr = std::shared_ptr<IReadRequestExecutor>;

// Selects the executor based on the number of read locations.
IReadRequestExecutorPtr CreateReadRequestExecutor(
    NActors::TActorSystem const* actorSystem,
    const TLogTitle& logTitle,
    const TVChunkConfig& vChunkConfig,
    IDirectBlockGroupPtr directBlockGroup,
    TReadHint readHint,
    TCallContextPtr callContext,
    std::shared_ptr<TReadBlocksLocalRequest> request,
    NWilson::TTraceId traceId,
    EReadCompletion completion);

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
