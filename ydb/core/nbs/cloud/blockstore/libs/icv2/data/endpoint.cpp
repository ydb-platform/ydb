#include "endpoint.h"

#include "request_tracker.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/iovector.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/request_helpers.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/service_method.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/api/service.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

namespace {

////////////////////////////////////////////////////////////////////////////////

template <typename TResponse>
NThreading::TFuture<TResponse> Fail(
    const TRequestCounters& counters,
    const NProto::TError& error)
{
    CountError(counters, error);
    return NThreading::MakeFuture<TResponse>(TErrorResponse(error));
}

template <typename TResponse>
void ProcessThrottleTime(const TCallContextPtr& context, TResponse& response)
{
    auto& info = *response.MutableHeaders()->MutableThrottler();
    context->AddTime(
        EProcessingStage::Postponed,
        TDuration::MicroSeconds(info.GetDelay()));
    context->AddTime(
        EProcessingStage::Shaping,
        TDuration::MicroSeconds(info.GetShapingDelay()));
    context->SetPossiblePostponeDuration(TDuration::Zero());
    info.SetDelay(0);
    info.SetShapingDelay(0);
}

TSgList GetPayloadSgList(const TRope& payload)
{
    TSgList result;
    for (auto it = payload.Begin(); it != payload.End();
         it.AdvanceToNextContiguousBlock())
    {
        result.emplace_back(it.ContiguousData(), it.ContiguousSize());
    }
    return result;
}

TResultOrError<std::unique_ptr<NStorage::TEvService::TEvReadBlocksRequest>>
CreateRequest(const NProto::TReadBlocksRequest& request)
{
    if (!request.GetBlockSize()) {
        return MakeError(E_ARGUMENT, "empty IC V2 block size");
    }
    auto event = std::make_unique<NStorage::TEvService::TEvReadBlocksRequest>();
    event->Record.CopyFrom(request);
    return event;
}

TResultOrError<std::unique_ptr<NStorage::TEvService::TEvZeroBlocksRequest>>
CreateRequest(const NProto::TZeroBlocksRequest& request)
{
    auto event = std::make_unique<NStorage::TEvService::TEvZeroBlocksRequest>();
    event->Record.CopyFrom(request);
    return event;
}

TRope CopyWritePayload(const TSgList& sglist)
{
    auto payload = TRope::Uninitialized(SgListGetSize(sglist));
    auto dst = payload.GetContiguousSpanMut();
    SgListCopy(sglist, TBlockDataRef(dst.GetData(), dst.GetSize()));
    return payload;
}

TResultOrError<std::unique_ptr<NStorage::TEvService::TEvWriteBlocksRequest>>
CreateRequest(const NProto::TWriteBlocksRequest& request)
{
    if (!request.GetBlockSize()) {
        return MakeError(E_ARGUMENT, "empty IC V2 block size");
    }

    auto event =
        std::make_unique<NStorage::TEvService::TEvWriteBlocksRequest>();
    NProto::CopyWriteRequestMetadata(request, event->Record);
    event->AddPayload(CopyWritePayload(GetSgList(request)));
    return event;
}

TResultOrError<std::unique_ptr<NStorage::TEvService::TEvWriteBlocksRequest>>
CreateRequest(const NProto::TWriteBlocksLocalRequest& request)
{
    if (!request.GetBlockSize()) {
        return MakeError(E_ARGUMENT, "empty IC V2 block size");
    }

    auto guard = request.Sglist.Acquire();
    if (!guard) {
        return MakeError(E_CANCELLED, "IC V2 write sglist is closed");
    }
    if (SgListGetSize(guard.Get()) !=
        CalculateBytesCount(request, request.GetBlockSize()))
    {
        return MakeError(E_ARGUMENT, "invalid IC V2 write sglist size");
    }

    auto event =
        std::make_unique<NStorage::TEvService::TEvWriteBlocksRequest>();
    NProto::CopyWriteRequestMetadata(request, event->Record);
    event->AddPayload(CopyWritePayload(guard.Get()));
    return event;
}

NProto::TError CopyReadPayload(
    const NProto::TReadBlocksRequest& request,
    const TRope& payload,
    NProto::TReadBlocksResponse& response)
{
    auto dst = ResizeIOVector(
        *response.MutableBlocks(),
        GetBlocksCount(request),
        request.GetBlockSize());
    SgListCopy(GetPayloadSgList(payload), dst);
    return {};
}

NProto::TError CopyReadPayload(
    const NProto::TReadBlocksLocalRequest& request,
    const TRope& payload,
    NProto::TReadBlocksResponse& response)
{
    Y_UNUSED(response);
    auto guard = request.Sglist.Acquire();
    if (!guard) {
        return MakeError(E_CANCELLED, "IC V2 read sglist is closed");
    }
    if (SgListGetSize(guard.Get()) != payload.GetSize()) {
        return MakeError(E_ARGUMENT, "invalid IC V2 read sglist size");
    }
    SgListCopy(GetPayloadSgList(payload), guard.Get());
    return {};
}

template <typename TResponse>
TResponse DecodeResponse(
    const NProto::TWriteBlocksRequest& request,
    const TDataResponse& reply)
{
    Y_UNUSED(request);
    return TResponse(
        std::move(
            reply.Event->Get<NStorage::TEvService::TEvWriteBlocksResponse>()
                ->Record));
}

template <typename TResponse>
TResponse DecodeResponse(
    const NProto::TZeroBlocksRequest& request,
    const TDataResponse& reply)
{
    Y_UNUSED(request);
    return TResponse(
        std::move(
            reply.Event->Get<NStorage::TEvService::TEvZeroBlocksResponse>()
                ->Record));
}

template <typename TResponse, typename TRequest>
    requires std::is_base_of_v<NProto::TReadBlocksRequest, TRequest>
TResponse DecodeResponse(const TRequest& request, const TDataResponse& reply)
{
    auto& event =
        *reply.Event->Get<NStorage::TEvService::TEvReadBlocksResponse>();
    const ui64 bytes = CalculateBytesCount(request, request.GetBlockSize());
    const bool failed = HasError(event.Record.GetError());
    if (event.Record.GetBlocks().BuffersSize() ||
        event.GetPayloadCount() != (failed ? 0 : 1) ||
        (!failed && event.GetPayload(0).GetSize() != bytes))
    {
        if (const auto channel = reply.SourceChannel.lock()) {
            channel->Close(MakeError(E_BADMSG, "invalid IC V2 read payload"));
        }
        return TResponse(
            TErrorResponse(E_REJECTED, "invalid IC V2 read payload"));
    }

    TResponse response(std::move(event.Record));
    if (!failed) {
        if (auto error =
                CopyReadPayload(request, event.GetPayload(0), response);
            HasError(error))
        {
            return TResponse(TErrorResponse(error));
        }
    }
    return response;
}

////////////////////////////////////////////////////////////////////////////////

class TDataEndpoint final: public TBlockStoreImpl<TDataEndpoint, IDataEndpoint>
{
    const IDataRequestSenderPtr Sender;
    const TDataPlaneCounters Counters;
    const std::shared_ptr<TRequestTracker> Tracker;
    NThreading::TPromise<void> Closed = NThreading::NewPromise<void>();

public:
    TDataEndpoint(
        IDataRequestSenderPtr sender,
        TDataConfig config,
        TDataPlaneCounters counters)
        : Sender(std::move(sender))
        , Counters(std::move(counters))
        , Tracker(std::make_shared<TRequestTracker>(config, Counters.Tracker))
    {}

    ~TDataEndpoint() override
    {
        RequestStop();
    }

    void Start() override
    {}

    NThreading::TFuture<void> RequestStop() override
    {
        auto closed = Closed;
        const auto tracker = Tracker;
        const auto sender = Sender;
        const auto requestsClosed = tracker->RequestStop();
        const auto senderClosed = sender->Close();
        NThreading::WaitAll(requestsClosed, senderClosed)
            .Subscribe(
                [closed](const NThreading::TFuture<void>& completed) mutable
                {
                    Y_UNUSED(completed);
                    closed.TrySetValue();
                });
        return closed.GetFuture();
    }

    NThreading::TFuture<void> WhenClosed() const override
    {
        return Closed.GetFuture();
    }

    void Stop() override
    {
        RequestStop().Wait();
    }

    TStorageBuffer AllocateBuffer(size_t bytesCount) override
    {
        Y_UNUSED(bytesCount);

        return nullptr;
    }

    NThreading::TFuture<NProto::TReadBlocksResponse> ReadBlocks(
        TCallContextPtr context,
        std::shared_ptr<NProto::TReadBlocksRequest> request) override
    {
        const auto bytes =
            CalculateBytesCount(*request, request->GetBlockSize());
        return ExecuteDataRequest<NProto::TReadBlocksResponse>(
            std::move(context),
            std::move(request),
            0,
            bytes,
            Counters.Read);
    }

    NThreading::TFuture<NProto::TReadBlocksLocalResponse> ReadBlocksLocal(
        TCallContextPtr context,
        std::shared_ptr<NProto::TReadBlocksLocalRequest> request) override
    {
        const auto bytes =
            CalculateBytesCount(*request, request->GetBlockSize());
        return ExecuteDataRequest<NProto::TReadBlocksLocalResponse>(
            std::move(context),
            std::move(request),
            0,
            bytes,
            Counters.Read);
    }

    NThreading::TFuture<NProto::TWriteBlocksResponse> WriteBlocks(
        TCallContextPtr context,
        std::shared_ptr<NProto::TWriteBlocksRequest> request) override
    {
        Y_DEBUG_ABORT_UNLESS(request);

        const auto bytes =
            CalculateBytesCount(*request, request->GetBlockSize());
        if (!bytes) {
            ++*Counters.Write->Requests;
            return Fail<NProto::TWriteBlocksResponse>(
                *Counters.Write,
                MakeError(E_ARGUMENT, "empty IC V2 write payload"));
        }

        return ExecuteDataRequest<NProto::TWriteBlocksResponse>(
            std::move(context),
            std::move(request),
            bytes,
            bytes,
            Counters.Write);
    }

    NThreading::TFuture<NProto::TWriteBlocksLocalResponse> WriteBlocksLocal(
        TCallContextPtr context,
        std::shared_ptr<NProto::TWriteBlocksLocalRequest> request) override
    {
        Y_DEBUG_ABORT_UNLESS(request);

        const auto bytes =
            CalculateBytesCount(*request, request->GetBlockSize());
        if (!bytes) {
            ++*Counters.Write->Requests;
            return Fail<NProto::TWriteBlocksLocalResponse>(
                *Counters.Write,
                MakeError(E_ARGUMENT, "empty IC V2 write payload"));
        }

        return ExecuteDataRequest<NProto::TWriteBlocksLocalResponse>(
            std::move(context),
            std::move(request),
            bytes,
            bytes,
            Counters.Write);
    }

    NThreading::TFuture<NProto::TZeroBlocksResponse> ZeroBlocks(
        TCallContextPtr context,
        std::shared_ptr<NProto::TZeroBlocksRequest> request) override
    {
        return ExecuteDataRequest<NProto::TZeroBlocksResponse>(
            std::move(context),
            std::move(request),
            0,
            0,
            Counters.Zero);
    }

    template <typename TMethod>
    static NThreading::TFuture<typename TMethod::TResponse> Execute(
        const TCallContextPtr& context,
        const std::shared_ptr<typename TMethod::TRequest>& request)
    {
        Y_UNUSED(context);
        Y_UNUSED(request);
        return NThreading::MakeFuture<typename TMethod::TResponse>(
            TErrorResponse(MakeError(
                E_NOT_IMPLEMENTED,
                "unsupported IC V2 data operation")));
    }

private:
    // Reads carry no payload but return data: admittedBytes are reserved,
    // dataBytes are reported.
    template <typename TResponse, typename TRequest>
    NThreading::TFuture<TResponse> ExecuteDataRequest(
        TCallContextPtr context,
        std::shared_ptr<TRequest> request,
        ui64 admittedBytes,
        ui64 dataBytes,
        TRequestCountersPtr requestCounters)
    {
        Y_DEBUG_ABORT_UNLESS(request && context);

        ++*requestCounters->Requests;

        auto [reservation, error] = Tracker->Acquire(admittedBytes);
        if (HasError(error)) {
            return Fail<TResponse>(*requestCounters, error);
        }
        auto [event, preparationError] = CreateRequest(*request);
        if (HasError(preparationError)) {
            return Fail<TResponse>(*requestCounters, preparationError);
        }
        const auto timeout =
            TDuration::MilliSeconds(request->GetHeaders().GetRequestTimeout());
        return Sender->Request(std::move(event), timeout)
            .Apply(
                [reservation = std::move(reservation),
                 request = std::move(request),
                 context = std::move(context),
                 counters = std::move(requestCounters),
                 dataBytes]   //
                (TDataResponseFuture future) mutable
                {
                    auto response = SafeExecute<TResponse>(
                        [&]() -> TResponse
                        {
                            auto result = future.ExtractValue();
                            if (HasError(result.GetError())) {
                                return TErrorResponse(result.GetError());
                            }
                            auto response = DecodeResponse<TResponse>(
                                *request,
                                result.GetResult());
                            ProcessThrottleTime(context, response);
                            return response;
                        });
                    if (HasError(response.GetError())) {
                        CountError(*counters, response.GetError());
                    } else {
                        CountBytes(*counters, dataBytes);
                    }
                    reservation.reset();
                    return response;
                });
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDataRequestSender::~IDataRequestSender() = default;

IDataEndpointPtr CreateDataEndpoint(
    IDataRequestSenderPtr sender,
    TDataConfig config,
    TDataPlaneCounters counters)
{
    Y_DEBUG_ABORT_UNLESS(sender && config.IsValid());

    return std::make_shared<TDataEndpoint>(
        std::move(sender),
        config,
        std::move(counters));
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
