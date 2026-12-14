#pragma once

#include "read_request_executor.h"

#include <ydb/core/nbs/cloud/blockstore/libs/service/request.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/model/log_title.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/direct_block_group.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/dirty_map/dirty_map.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/read_request_single_location.h>

#include <ydb/library/actors/core/actorsystem.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

// Class works with a multiple readHints.
// It encapsulates logic of splitting original request into N subrequests,
// sending them to different sources and collecting responses.
// ATTENTION: you should use factory method CreateReadRequestExecutor().
class TReadMultipleLocationRequestExecutor
    : public IReadRequestExecutor
    , public std::enable_shared_from_this<TReadMultipleLocationRequestExecutor>
{
public:
    TReadMultipleLocationRequestExecutor(
        NActors::TActorSystem const* actorSystem,
        const TLogTitle& logTitle,
        const TVChunkConfig& vChunkConfig,
        IDirectBlockGroupPtr directBlockGroup,
        TReadHint readHint,
        TCallContextPtr callContext,
        std::shared_ptr<TReadBlocksLocalRequest> request,
        NWilson::TTraceId traceId,
        EReadCompletion completion);

    ~TReadMultipleLocationRequestExecutor() override;

    // Implementation of IRequestExecutor
    void Run() override;
    TString Print() override;

    // Implementation of IReadRequestExecutor
    [[nodiscard]] NThreading::TFuture<TResponse> GetFuture() const override;

private:
    void OnSubRequestComplete(const TResponse& response, size_t index);
    void Reply(NProto::TError error, size_t index);

    NActors::TActorSystem const* ActorSystem;
    const TChildLogTitle LogTitle;
    const TVChunkConfig VChunkConfig;
    const IDirectBlockGroupPtr DirectBlockGroup;
    const TCallContextPtr CallContext;
    const std::shared_ptr<TReadBlocksLocalRequest> Request;
    const NWilson::TTraceId TraceId;
    const EReadCompletion Completion;

    TGuardedSgList SgList;
    TVector<TReadSingleLocationRequestExecutorPtr> SubRequestExecutors;
    size_t CompletedCount{0};
    NProto::TError FirstError;
    size_t FirstFailedIndex = 0;
    NThreading::TPromise<void> RangeLocksReleased;
    NThreading::TPromise<TResponse> Promise =
        NThreading::NewPromise<TResponse>();
};

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
