#define INCLUDE_YDB_INTERNAL_H
#include "actions.h"
#include "grpc_connections.h"

#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>

using namespace std::chrono_literals;

namespace NYdb::inline Dev {

constexpr TDeadline::Duration MAX_DEFERRED_CALL_DELAY = 10s; // The max delay between GetOperation calls for one operation

void TGRpcConnectionsImpl::PollOperation(std::string id, TDeferredOperationCb cb, IQueueClientContextPtr context,
    TDeadline::Duration delay, TDeadline deadline, TDbDriverStatePtr state, std::string endpoint, bool discovery, bool longPoll) {
    auto fire = [this, id = std::move(id), cb = std::move(cb), context, delay, deadline,
                 state = std::move(state), endpoint = std::move(endpoint), discovery, longPoll](bool ok) mutable {
        if (!ok) {
            NYdbGrpc::TGrpcStatus status = {"Deferred timer interrupted", -1, true};
            if (!discovery || !context->IsCancelled()) {
                state->StatCollector.IncDiscoveryFailDueTransportError();
            }
            EnqueueResponse(new TGRpcErrorResponse<Ydb::Operations::Operation>(
                std::move(status), std::move(cb), this, std::move(context), endpoint), discovery);
            return;
        }
        Ydb::Operations::GetOperationRequest request;
        request.set_id(TStringType{id});
        TRpcRequestSettings settings;
        settings.PreferredEndpoint = TEndpointKey(endpoint, 0);
        settings.Deadline = deadline;
        settings.InternalDiscovery = discovery;
        settings.DiscoveryLongPoll = longPoll;
        if (discovery) {
            settings.EndpointPolicy = TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint;
        }
        using TService = Ydb::Operation::V1::OperationService;
        RunDeferred<TService, Ydb::Operations::GetOperationRequest, Ydb::Operations::GetOperationResponse>(
            std::move(request), std::move(cb), &TService::Stub::AsyncGetOperation, std::move(state),
            std::min(delay * 2, MAX_DEFERRED_CALL_DELAY), settings, true, std::move(context));
    };
    ScheduleAlarm(std::min(deadline, TDeadline::AfterDuration(delay)), std::move(fire), *context);
}

} // namespace NYdb
