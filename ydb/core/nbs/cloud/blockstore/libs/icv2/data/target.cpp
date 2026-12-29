#include "target.h"

#include "compat.h"
#include "request_tracker.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/service/context.h>

#include <ydb/core/nbs/cloud/storage/core/libs/common/future_helper.h>
#include <ydb/core/nbs/cloud/storage/core/libs/common/sglist.h>

namespace NYdb::NBS::NBlockStore::NIcV2 {

namespace {

using NYdb::NBS::NIcV2::IIncomingRequest;
using NYdb::NBS::NIcV2::IIncomingRequestPtr;

////////////////////////////////////////////////////////////////////////////////

using NStorage::TEvService;
using TReservationPtr = std::shared_ptr<TRequestTracker::TReservation>;

template <typename TResponse>
void ReplyError(
    IIncomingRequest& request,
    const NProto::TError& error,
    const TRequestCounters& counters)
{
    CountError(counters, error);
    if (HasError(request.Reply(std::make_unique<TResponse>(error)))) {
        ++*counters.ReplyErrors;
    }
}

// Payload size has already been checked. Compact a fragmented
// payload once so each storage block has a contiguous data reference.
TSgList GetBlockSgList(TRope& payload, ui32 blockSize)
{
    const auto data = payload.GetContiguousSpan();
    TSgList result(data.GetSize() / blockSize);
    for (size_t i = 0; i < result.size(); ++i) {
        result[i] = TBlockDataRef(data.GetData() + (i * blockSize), blockSize);
    }
    return result;
}

////////////////////////////////////////////////////////////////////////////////

template <typename TRequest, typename TResponse>
struct TOperation
{
    using TResponseEvent = TResponse;

    // Released last, after request/response buffers and SG access are gone.
    TReservationPtr Reservation;
    IBlockStorePtr Service;
    std::shared_ptr<TRequest> Request = std::make_shared<TRequest>();
    TRope Payload;
    TGuardedSgList Sglist;
    IIncomingRequestPtr Incoming;
    TCallContextPtr Context;
    TRequestCountersPtr Counters;

    ~TOperation()
    {
        // Storage SG lists point into Payload. Close access before releasing
        // its backing buffer, even if storage retained the local request.
        if (!Sglist.Empty()) {
            Sglist.Close();
        }
    }
};

////////////////////////////////////////////////////////////////////////////////

template <typename TOperation>
void SetStorageSgList(TOperation& op)
{
    op.Sglist =
        TGuardedSgList(GetBlockSgList(op.Payload, op.Request->GetBlockSize()));
    op.Request->Sglist = op.Sglist;
}

template <typename TResponse>
NProto::TError PrepareStorageRequest(
    TOperation<NCompatProto::TReadBlocksLocalRequest, TResponse>& op,
    const TEvService::TEvReadBlocksRequest& event)
{
    if (event.GetPayloadCount()) {
        return MakeError(E_ARGUMENT, "unexpected IC V2 read payload");
    }
    if (!op.Request->GetBlockSize()) {
        return MakeError(E_ARGUMENT, "empty IC V2 block size");
    }
    const auto bytes =
        CalculateBytesCount(*op.Request, op.Request->GetBlockSize());
    if (bytes > MaxSubRequestSize) {
        return MakeError(E_REJECTED, "IC V2 read size exceeds limit");
    }
    if (auto error = op.Reservation->ReserveBytes(bytes); HasError(error)) {
        return error;
    }

    op.Payload = TRope(TString(bytes, '\0'));
    SetStorageSgList(op);
    return {};
}

template <typename TResponse>
NProto::TError PrepareStorageRequest(
    TOperation<NCompatProto::TWriteBlocksLocalRequest, TResponse>& op,
    const TEvService::TEvWriteBlocksRequest& event)
{
    const auto blockSize = op.Request->GetBlockSize();
    if (!blockSize || op.Request->GetBlocks().BuffersSize() ||
        event.GetPayloadCount() != 1)
    {
        return MakeError(E_ARGUMENT, "invalid IC V2 write payload");
    }
    op.Payload = event.GetPayload(0);
    const ui64 size = op.Payload.GetSize();
    const ui64 count = size / blockSize;
    if (!size || size % blockSize || count > Max<ui32>()) {
        return MakeError(E_ARGUMENT, "unaligned IC V2 write size");
    }
    op.Request->BlocksCount = count;
    SetStorageSgList(op);
    return {};
}

template <typename TResponse>
NProto::TError PrepareStorageRequest(
    TOperation<NCompatProto::TZeroBlocksRequest, TResponse>& op,
    const TEvService::TEvZeroBlocksRequest& event)
{
    Y_UNUSED(op);
    if (event.GetPayloadCount()) {
        return MakeError(E_ARGUMENT, "unexpected IC V2 zero payload");
    }
    return {};
}

template <typename TEvent, typename TResponse>
void PrepareStorageResponse(TEvent& event, TResponse& response, TRope& payload)
{
    Y_UNUSED(payload);
    event.Record.Swap(&response);
}

void PrepareStorageResponse(
    TEvService::TEvReadBlocksResponse& event,
    NCompatProto::TReadBlocksLocalResponse& response,
    TRope& payload)
{
    response.ClearBlocks();
    if (!HasError(response.GetError())) {
        event.AddPayload(std::move(payload));
    }
    event.Record.Swap(&response);
}

////////////////////////////////////////////////////////////////////////////////

class TDataTarget final
    : public IDataTarget
    , public std::enable_shared_from_this<TDataTarget>
{
    const IBlockStorePtr Service;
    const ITaskQueuePtr Executor;
    const bool SyncExecute;
    const TDataPlaneCounters Counters;
    const std::shared_ptr<TRequestTracker> Tracker;

public:
    TDataTarget(
        IBlockStorePtr service,
        ITaskQueuePtr executor,
        TDataConfig config,
        TDataPlaneCounters counters)
        : Service(std::move(service))
        , Executor(std::move(executor))
        , SyncExecute(config.SyncExecute)
        , Counters(std::move(counters))
        , Tracker(std::make_shared<TRequestTracker>(config, Counters.Tracker))
    {}

    void RequestStop() override
    {
        Tracker->RequestStop();
    }

    void Stop() override
    {
        Tracker->Stop();
    }

    void HandleRequest(IIncomingRequestPtr request) override
    {
        Y_DEBUG_ABORT_UNLESS(request);

        switch (request->GetEvent().Type) {
            case TEvService::EvReadBlocksRequest:
                HandleDataRequest<
                    TEvService::TReadBlocksMethod,
                    TBlockStoreReadBlocksLocalMethod>(
                    std::move(request),
                    Counters.Read);
                break;
            case TEvService::EvWriteBlocksRequest:
                HandleDataRequest<
                    TEvService::TWriteBlocksMethod,
                    TBlockStoreWriteBlocksLocalMethod>(
                    std::move(request),
                    Counters.Write);
                break;
            case TEvService::EvZeroBlocksRequest:
                HandleDataRequest<
                    TEvService::TZeroBlocksMethod,
                    TBlockStoreZeroBlocksMethod>(
                    std::move(request),
                    Counters.Zero);
                break;
            default:
                request->CloseChannel();
        }
    }

private:
    template <typename TEventMethod, typename TMethod>
    void HandleDataRequest(
        IIncomingRequestPtr request,
        const TRequestCountersPtr& requestCounters)
    {
        ++*requestCounters->Requests;
        auto [reservation, error] =
            Tracker->Acquire(request->GetEvent().GetSize());
        if (HasError(error)) {
            ReplyError<typename TEventMethod::TResponse>(
                *request,
                error,
                *requestCounters);
            return;
        }
        auto execute = [weak = weak_from_this(),
                        reservation = std::move(reservation),
                        request = std::move(request),
                        counters = requestCounters]() mutable
        {
            auto self = weak.lock();
            if (!self) {
                auto error = MakeError(E_REJECTED, "IC V2 data target is gone");
                ReplyError<typename TEventMethod::TResponse>(
                    *request,
                    error,
                    *counters);
                return;
            }
            NProto::TError error;
            try {
                error = self->Tracker->CheckRunning();
                if (!HasError(error)) {
                    error = self->ExecuteRequest<TEventMethod, TMethod>(
                        request,
                        reservation,
                        counters);
                }
            } catch (...) {
                error = MakeError(E_FAIL, CurrentExceptionMessage());
            }
            if (request && HasError(error)) {
                ReplyError<typename TEventMethod::TResponse>(
                    *request,
                    error,
                    *counters);
            }
        };
        if (SyncExecute) {
            execute();
            return;
        }
        Executor->ExecuteSimple(std::move(execute));
    }

    template <typename TEventMethod, typename TMethod>
    NProto::TError ExecuteRequest(
        IIncomingRequestPtr& incoming,
        TReservationPtr reservation,
        TRequestCountersPtr& counters)
    {
        auto event =
            incoming->GetEvent().Release<typename TEventMethod::TRequest>();
        auto op = std::make_shared<TOperation<
            typename TMethod::TRequest,
            typename TEventMethod::TResponse>>();
        op->Reservation = std::move(reservation);
        op->Service = Service;
        op->Request->Swap(&event->Record);

        if (auto error = PrepareStorageRequest(*op, *event); HasError(error)) {
            return error;
        }
        op->Incoming = std::move(incoming);
        op->Counters = std::move(counters);
        ExecuteStorageRequest<TMethod>(std::move(op));
        return {};
    }

    template <typename TMethod, typename TOperation>
    void ExecuteStorageRequest(std::shared_ptr<TOperation> op)
    {
        try {
            op->Context = MakeIntrusive<TCallContext>(
                op->Request->GetHeaders().GetRequestId());
            auto future =
                TMethod::Execute(op->Service.get(), op->Context, op->Request);
            future.Subscribe(
                [op, executor = Executor](auto future)
                {
                    using TStorageResponse = typename TMethod::TResponse;
                    auto extract = [&future]
                    {
                        return SafeExecute<TStorageResponse>(
                            [&]
                            { return NYdb::NBS::UnsafeExtractValue(future); });
                    };
                    if (op->Sglist.Empty() || op->Sglist.TryClose()) {
                        SendReply(*op, extract());
                        return;
                    }

                    // The thread completing the future may still hold a guard.
                    executor->ExecuteSimple(
                        [op, future]() mutable
                        {
                            using TStorageResponse =
                                typename TMethod::TResponse;
                            op->Sglist.Close();
                            SendReply(
                                *op,
                                SafeExecute<TStorageResponse>(
                                    [&] {
                                        return NYdb::NBS::UnsafeExtractValue(
                                            future);
                                    }));
                        });
                });
        } catch (...) {
            auto error = MakeError(E_FAIL, CurrentExceptionMessage());
            ReplyError<typename TOperation::TResponseEvent>(
                *op->Incoming,
                error,
                *op->Counters);
        }
    }

    template <typename TOperation, typename TResponse>
    static void SendReply(TOperation& op, TResponse response)
    {
        if (HasError(response.GetError())) {
            CountError(*op.Counters, response.GetError());
        } else {
            CountBytes(*op.Counters, op.Payload.GetSize());
        }
        auto& info = *response.MutableHeaders()->MutableThrottler();
        info.SetDelay(
            op.Context->Time(EProcessingStage::Postponed).MicroSeconds());
        info.SetShapingDelay(
            op.Context->Time(EProcessingStage::Shaping).MicroSeconds());
        auto event = std::make_unique<typename TOperation::TResponseEvent>();
        PrepareStorageResponse(*event, response, op.Payload);
        if (HasError(op.Incoming->Reply(std::move(event)))) {
            ++*op.Counters->ReplyErrors;
        }
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

IDataTarget::~IDataTarget() = default;

TResultOrError<IDataTargetPtr> CreateDataTarget(
    IBlockStorePtr service,
    ITaskQueuePtr executor,
    TDataConfig config,
    TDataPlaneCounters counters)
{
    if (!service || !executor || !config.IsValid() || !counters.Read ||
        !counters.Read->ReplyErrors || !counters.Write ||
        !counters.Write->ReplyErrors || !counters.Zero ||
        !counters.Zero->ReplyErrors)
    {
        return MakeError(E_ARGUMENT, "invalid IC V2 data target configuration");
    }
    return IDataTargetPtr(std::make_shared<TDataTarget>(
        std::move(service),
        std::move(executor),
        config,
        std::move(counters)));
}

}   // namespace NYdb::NBS::NBlockStore::NIcV2
