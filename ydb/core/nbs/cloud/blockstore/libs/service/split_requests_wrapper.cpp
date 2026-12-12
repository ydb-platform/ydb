#include "split_requests_wrapper.h"

#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/storage.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/future_helper.h>

#include <util/string/builder.h>
#include <util/system/mutex.h>

#include <memory>

namespace NYdb::NBS::NBlockStore {

using namespace NThreading;

namespace {

////////////////////////////////////////////////////////////////////////////////

bool NeedToSplitRequest(const TRequestHeaders& headers)
{
    const ui64 blocksPerStripe = headers.VolumeConfig->BlocksPerStripe;
    if (!blocksPerStripe) {
        return false;
    }
    const bool needToSplit = headers.Range.Start / blocksPerStripe !=
                             headers.Range.End / blocksPerStripe;
    return needToSplit;
}

NProto::TError MakeFailedToAcquireSgListError()
{
    return MakeError(E_CANCELLED, "failed to acquire sglist");
}

void FillChecksums(const TSgList& sgList, TWriteBlocksLocalRequest* request)
{
    request->Checksums = CalculateBlockChecksums(sgList);
}

// With EChecksumMode::Enabled, each write sub-request gets the checksums of
// its own sub-range.
template <typename TRequest>
TVector<std::shared_ptr<TRequest>> SplitRequest(
    const TRequest& request,
    EChecksumMode checksumMode)
{
    const ui64 stripeSize = request.Headers.VolumeConfig->BlocksPerStripe;
    const ui32 blockSize = request.Headers.VolumeConfig->BlockSize;

    TVector<std::shared_ptr<TRequest>> result;

    auto guard = request.Sglist.Acquire();
    if (!guard) {
        return result;
    }
    const TSgList& sgList = guard.Get();

    auto subRanges = request.Headers.Range.Split(stripeSize);
    result.reserve(subRanges.size());
    for (auto subRange: subRanges) {
        auto subRequest =
            std::make_shared<TRequest>(request.Headers.Clone(subRange));
        auto subSgList = CreateSgListSubRange(
            sgList,
            (subRange.Start - request.Headers.Range.Start) * blockSize,
            subRange.Size() * blockSize);
        if constexpr (TRequestTraits<TRequest>::IsWriteRequest()) {
            if (checksumMode == EChecksumMode::Enabled) {
                FillChecksums(subSgList, subRequest.get());
            }
        }
        subRequest->Sglist =
            request.Sglist.CreateDepender(std::move(subSgList));
        result.push_back(std::move(subRequest));
    }

    return result;
}

template <>
TVector<std::shared_ptr<TZeroBlocksLocalRequest>> SplitRequest(
    const TZeroBlocksLocalRequest& request,
    EChecksumMode checksumMode)
{
    Y_UNUSED(checksumMode);

    const ui64 stripeSize = request.Headers.VolumeConfig->BlocksPerStripe;

    TVector<std::shared_ptr<TZeroBlocksLocalRequest>> result;

    auto subRanges = request.Headers.Range.Split(stripeSize);
    result.reserve(subRanges.size());
    for (auto subRange: subRanges) {
        auto subRequest = std::make_shared<TZeroBlocksLocalRequest>(
            request.Headers.Clone(subRange));
        result.push_back(std::move(subRequest));
    }

    return result;
}

template <typename TRequest, typename TResponse>
class TSplittedRequest
    : public std::enable_shared_from_this<TSplittedRequest<TRequest, TResponse>>
{
private:
    std::shared_ptr<TRequest> Request;
    TVector<std::shared_ptr<TRequest>> SubRequests;
    TPromise<TResponse> Promise = NewPromise<TResponse>();

    TMutex Lock;
    size_t SubResponseReceived = 0;

public:
    TSplittedRequest(
        std::shared_ptr<TRequest> request,
        EChecksumMode checksumMode)
        : Request(std::move(request))
        , SubRequests(SplitRequest(*Request, checksumMode))
    {}

    TFuture<TResponse> RunSubRequests(
        TCallContextPtr callContext,
        IStorage* storage)
    {
        if (SubRequests.empty()) {
            return MakeFuture(
                TResponse{.Error = MakeFailedToAcquireSgListError()});
        }

        // Acquire the future before subscribing to sub-request callbacks.
        // A sub-request can be completed synchronously and swapped with another
        // Promise inside the OnSubResponse() function.
        auto future = Promise.GetFuture();

        for (const auto& subRequest: SubRequests) {
            auto subFuture =
                TStorageAdapter::Execute(storage, callContext, subRequest);
            subFuture.Subscribe(
                [self = this->shared_from_this()]   //
                (const TFuture<TResponse>& f)
                {
                    self->OnSubResponse(UnsafeExtractValue(f));   //
                });
        }

        return future;
    }

private:
    void OnSubResponse(TResponse response)
    {
        const bool hasError = HasError(response.Error);
        TPromise<TResponse> promise;

        // Access Promise field with lock.
        with_lock (Lock) {
            ++SubResponseReceived;

            if (!Promise.Initialized()) {
                // We have already responded with an error.
                return;
            }

            const bool isLastResponse =
                SubResponseReceived == SubRequests.size();

            if (!isLastResponse && !hasError) {
                return;
            }

            promise.Swap(Promise);
        }

        // Reply to client without lock.
        promise.SetValue(std::move(response));

        if (hasError) {
            for (auto& subRequest: SubRequests) {
                if constexpr (TRequestTraits<TRequest>::IsReadWriteRequest()) {
                    // Cancel request in case of error.
                    subRequest->Sglist.Close();
                }
            }
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

class TSplitRequestsStorageWrapper final
    : public IStorage
    , public std::enable_shared_from_this<TSplitRequestsStorageWrapper>
{
private:
    const IStoragePtr Storage;
    const EChecksumMode ChecksumMode;

public:
    TSplitRequestsStorageWrapper(
        IStoragePtr storage,
        EChecksumMode checksumMode);
    ~TSplitRequestsStorageWrapper() override;

    // implements IStorage
    NThreading::TFuture<TReadBlocksLocalResponse> ReadBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<TReadBlocksLocalRequest> request) override;

    NThreading::TFuture<TWriteBlocksLocalResponse> WriteBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<TWriteBlocksLocalRequest> request) override;

    NThreading::TFuture<TZeroBlocksLocalResponse> ZeroBlocksLocal(
        TCallContextPtr callContext,
        std::shared_ptr<TZeroBlocksLocalRequest> request) override;

    void ReportIOError() override;

private:
    template <typename TResponse, typename TRequest>
    NThreading::TFuture<TResponse> ExecuteRequest(
        TCallContextPtr callContext,
        std::shared_ptr<TRequest> request);
};

////////////////////////////////////////////////////////////////////////////////

////////////////////////////////////////////////////////////////////////////////

TSplitRequestsStorageWrapper::TSplitRequestsStorageWrapper(
    IStoragePtr storage,
    EChecksumMode checksumMode)
    : Storage(std::move(storage))
    , ChecksumMode(checksumMode)
{}

TSplitRequestsStorageWrapper::~TSplitRequestsStorageWrapper() = default;

NThreading::TFuture<TReadBlocksLocalResponse>
TSplitRequestsStorageWrapper::ReadBlocksLocal(
    TCallContextPtr callContext,
    std::shared_ptr<TReadBlocksLocalRequest> request)
{
    return ExecuteRequest<TReadBlocksLocalResponse>(
        std::move(callContext),
        std::move(request));
}

NThreading::TFuture<TWriteBlocksLocalResponse>
TSplitRequestsStorageWrapper::WriteBlocksLocal(
    TCallContextPtr callContext,
    std::shared_ptr<TWriteBlocksLocalRequest> request)
{
    Y_DEBUG_ABORT_UNLESS(request->Checksums.empty());

    return ExecuteRequest<TWriteBlocksLocalResponse>(
        std::move(callContext),
        std::move(request));
}

NThreading::TFuture<TZeroBlocksLocalResponse>
TSplitRequestsStorageWrapper::ZeroBlocksLocal(
    TCallContextPtr callContext,
    std::shared_ptr<TZeroBlocksLocalRequest> request)
{
    return ExecuteRequest<TZeroBlocksLocalResponse>(
        std::move(callContext),
        std::move(request));
}

void TSplitRequestsStorageWrapper::ReportIOError()
{
    Storage->ReportIOError();
}

template <typename TResponse, typename TRequest>
NThreading::TFuture<TResponse> TSplitRequestsStorageWrapper::ExecuteRequest(
    TCallContextPtr callContext,
    std::shared_ptr<TRequest> request)
{
    if (NeedToSplitRequest(request->Headers)) {
        auto splittedRequest =
            std::make_shared<TSplittedRequest<TRequest, TResponse>>(
                std::move(request),
                ChecksumMode);

        return splittedRequest->RunSubRequests(
            std::move(callContext),
            Storage.get());
    }

    if constexpr (TRequestTraits<TRequest>::IsWriteRequest()) {
        if (ChecksumMode == EChecksumMode::Enabled) {
            auto guard = request->Sglist.Acquire();
            if (!guard) {
                return MakeFuture(
                    TResponse{.Error = MakeFailedToAcquireSgListError()});
            }
            FillChecksums(guard.Get(), request.get());
        }
    }

    return TStorageAdapter::Execute(
        Storage.get(),
        std::move(callContext),
        std::move(request));
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IStoragePtr CreateSplitRequestsStorageWrapper(
    IStoragePtr storage,
    EChecksumMode checksumMode)
{
    return std::make_shared<TSplitRequestsStorageWrapper>(
        std::move(storage),
        checksumMode);
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore
