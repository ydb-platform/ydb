#include "read_request_multiple_location.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/future_helper.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/services/services.pb.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

TReadMultipleLocationRequestExecutor::TReadMultipleLocationRequestExecutor(
    NActors::TActorSystem const* actorSystem,
    const TLogTitle& logTitle,
    const TVChunkConfig& vChunkConfig,
    IDirectBlockGroupPtr directBlockGroup,
    TReadHint readHint,
    TCallContextPtr callContext,
    std::shared_ptr<TReadBlocksLocalRequest> request,
    NWilson::TTraceId traceId,
    EReadCompletion completion)
    : ActorSystem(actorSystem)
    , LogTitle(logTitle.GetChildWithTags(
          GetCycleCount(),
          {{"t", "MultiRead"}, {"r", request->Headers.Range}}))
    , VChunkConfig(vChunkConfig)
    , DirectBlockGroup(std::move(directBlockGroup))
    , CallContext(std::move(callContext))
    , Request(std::move(request))
    , TraceId(std::move(traceId))
    , Completion(completion)
    , SgList(Request->Sglist.CreateDepender())
{
    Y_ASSERT(Request->Headers.VolumeConfig);
    Y_ASSERT(Request->Headers.VolumeConfig->BlockSize != 0);

    const size_t blockSize = Request->Headers.VolumeConfig->BlockSize;

    auto guard = SgList.Acquire();
    if (!guard) {
        Reply(MakeCanNotAcquireDataError(), 0);
        return;
    }

    SubRequestExecutors.reserve(readHint.RangeHints.size());
    for (auto& hint: readHint.RangeHints) {
        // Compute offset for Sglist
        const size_t offsetBlocks = hint.RequestRelativeRange.Start;
        const size_t offsetBytes = offsetBlocks * blockSize;
        const size_t sizeBytes = hint.RequestRelativeRange.Size() * blockSize;

        auto subRequest =
            std::make_shared<TReadBlocksLocalRequest>(Request->Headers.Clone(
                ConvertRangeSafe<TBlockRange64>(hint.VChunkRange)));

        // Create subbuffer Sglist for current range
        subRequest->Sglist = SgList.CreateDepender(
            CreateSgListSubRange(guard.Get(), offsetBytes, sizeBytes));

        auto executor = std::make_shared<TReadSingleLocationRequestExecutor>(
            ActorSystem,
            logTitle,
            VChunkConfig,
            DirectBlockGroup,
            std::move(hint),
            CallContext,
            subRequest,
            NWilson::TTraceId(TraceId));

        SubRequestExecutors.push_back(std::move(executor));
    }
}

TReadMultipleLocationRequestExecutor::~TReadMultipleLocationRequestExecutor()
{
    if (!Promise.IsReady()) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s Reply has not been sent.",
            LogTitle.GetWithTime().c_str());

        Y_ABORT_UNLESS(false);
    }
}

void TReadMultipleLocationRequestExecutor::Run()
{
    for (size_t i = 0; i < SubRequestExecutors.size(); ++i) {
        auto future = SubRequestExecutors[i]->GetFuture();
        future.Subscribe([self = shared_from_this(), i]   //
                         (const NThreading::TFuture<TResponse>& f)
                         {   //
                             self->OnSubRequestComplete(f.GetValue(), i);
                         });

        SubRequestExecutors[i]->Run();
    }
}

TString TReadMultipleLocationRequestExecutor::Print()
{
    TStringBuilder result;
    result << LogTitle.GetWithTime();
    result << " Subrequests: " << CompletedCount << "/"
           << SubRequestExecutors.size();
    result << (Promise.IsReady() ? " Replied" : "Not replied");
    return result;
}

NThreading::TFuture<IReadRequestExecutor::TResponse>
TReadMultipleLocationRequestExecutor::GetFuture() const
{
    return Promise.GetFuture();
}

void TReadMultipleLocationRequestExecutor::OnSubRequestComplete(
    const TResponse& response,
    size_t index)
{
    const bool allDone = ++CompletedCount == SubRequestExecutors.size();
    if (RangeLocksReleased.Initialized()) {
        if (allDone) {
            RangeLocksReleased.SetValue();
        }
        return;
    }

    if (HasError(response.Error) && !HasError(FirstError)) {
        FirstError = response.Error;
        FirstFailedIndex = index;
    }

    if (allDone ||
        (Completion == EReadCompletion::FailFast && HasError(FirstError)))
    {
        Reply(std::move(FirstError), FirstFailedIndex);
    }
}

void TReadMultipleLocationRequestExecutor::Reply(
    NProto::TError error,
    size_t index)
{
    if (HasError(error)) {
        LOG_ERROR(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s SubRequest: %zu, Error: %s",
            LogTitle.GetWithTime().c_str(),
            index,
            FormatError(error).Quote().c_str());
    } else {
        LOG_DEBUG(
            *ActorSystem,
            NKikimrServices::NBS_PARTITION,
            "%s OK",
            LogTitle.GetWithTime().c_str());
    }

    SgList.Close();

    TResponse response{.Error = std::move(error)};
    if (CompletedCount < SubRequestExecutors.size()) {
        RangeLocksReleased = NThreading::NewPromise();
        response.RangeLocksReleased = RangeLocksReleased.GetFuture();
    }
    Promise.SetValue(std::move(response));
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
