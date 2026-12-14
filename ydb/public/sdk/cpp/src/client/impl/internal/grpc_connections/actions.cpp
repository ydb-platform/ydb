#define INCLUDE_YDB_INTERNAL_H
#include "actions.h"
#include "grpc_connections.h"

#include <ydb/public/api/grpc/ydb_operation_v1.grpc.pb.h>

using namespace std::chrono_literals;

namespace NYdb::inline Dev {

constexpr TDeadline::Duration MAX_DEFERRED_CALL_DELAY = 10s; // The max delay between GetOperation calls for one operation

TSimpleCbResult::TSimpleCbResult(TSimpleCb&& cb)
    : UserResponseCb_(std::move(cb))
{ }

void TSimpleCbResult::Process(void*) {
    UserResponseCb_();
    delete this;
}

TDeferredAction::TDeferredAction(const std::string& operationId,
        TDeferredOperationCb&& userCb,
        TGRpcConnectionsImpl* connection,
        std::shared_ptr<IQueueClientContext> context,
        TDeadline::Duration delay,
        TDeadline globalDeadline,
        TDbDriverStatePtr dbState,
        const std::string& endpoint,
        bool internalDiscovery,
        bool longPoll)
    : TAlarmActionBase(std::move(userCb), connection, std::move(context))
    , NextDelay_(std::min(delay * 2, MAX_DEFERRED_CALL_DELAY))
    , GlobalDeadline_(globalDeadline)
    , DbDriverState_(dbState)
    , OperationId_(operationId)
    , Endpoint_(endpoint)
    , InternalDiscovery_(internalDiscovery)
    , LongPoll_(longPoll)
{
    Deadline_ = std::min(GlobalDeadline_, TDeadline::AfterDuration(delay));
}

void TDeferredAction::OnAlarm() {
    Y_ABORT_UNLESS(Connection_);

    Ydb::Operations::GetOperationRequest getOperationRequest;
    getOperationRequest.set_id(TStringType{OperationId_});

    TRpcRequestSettings settings;
    settings.PreferredEndpoint = TEndpointKey(Endpoint_, 0);
    settings.Deadline = GlobalDeadline_;
    settings.InternalDiscovery = InternalDiscovery_;
    settings.DiscoveryLongPoll = LongPoll_;
    if (InternalDiscovery_) {
        settings.EndpointPolicy = TRpcRequestSettings::TEndpointPolicy::UseDiscoveryEndpoint;
    }

    Connection_->RunDeferred<Ydb::Operation::V1::OperationService, Ydb::Operations::GetOperationRequest, Ydb::Operations::GetOperationResponse>(
        std::move(getOperationRequest),
        std::move(UserResponseCb_),
        &Ydb::Operation::V1::OperationService::Stub::AsyncGetOperation,
        DbDriverState_,
        NextDelay_,
        settings,
        true,
        std::move(Context_));
}

void TDeferredAction::OnError() {
    Y_ABORT_UNLESS(Connection_);
    const bool cancelledPoll = LongPoll_ && Context_->IsCancelled();
    auto status = cancelledPoll
        ? NYdbGrpc::TGrpcStatus(grpc::StatusCode::CANCELLED, "Discovery poll cancelled")
        : NYdbGrpc::TGrpcStatus::Internal("Deferred timer interrupted");
    if (!cancelledPoll) {
        DbDriverState_->StatCollector.IncDiscoveryFailDueTransportError();
    }

    auto resp = new TGRpcErrorResponse<Ydb::Operations::Operation>(
        std::move(status),
        std::move(UserResponseCb_),
        Connection_,
        std::move(Context_),
        Endpoint_);
    Connection_->EnqueueResponse(resp, InternalDiscovery_);
}

TPeriodicAction::TPeriodicAction(
    TPeriodicCb&& userCb,
    TGRpcConnectionsImpl* connection,
    std::shared_ptr<NYdbGrpc::IQueueClientContext> context,
    TDeadline::Duration period)
    : TAlarmActionBase(std::move(userCb), connection, std::move(context))
    , Period_(period)
{
    Deadline_ = TDeadline::AfterDuration(period);
}

void TPeriodicAction::OnAlarm() {
    NYdb::NIssue::TIssues issues;
    if (!UserResponseCb_(std::move(issues), EStatus::SUCCESS)) {
        return;
    }

    auto ctx = Connection_->CreateContext();
    if (!ctx)
        return;
    Context_ = ctx;

    auto action = MakeIntrusive<TPeriodicAction>(
        std::move(UserResponseCb_),
        Connection_,
        Context_,
        Period_);
    action->Start();
}

void TPeriodicAction::OnError() {
    NYdb::NIssue::TIssues issues;
    issues.AddIssue(NYdb::NIssue::TIssue("Deferred timer interrupted"));
    UserResponseCb_(std::move(issues), EStatus::CLIENT_INTERNAL_ERROR);
}

TDelayedAction::TDelayedAction(
    TDelayedCb&& userCb,
    TGRpcConnectionsImpl* connection,
    std::shared_ptr<IQueueClientContext> context,
    TDeadline deadline)
    : TAlarmActionBase(std::move(userCb), connection, std::move(context))
{
    Deadline_ = deadline;
}

void TDelayedAction::OnAlarm() {
    UserResponseCb_(true);
}

void TDelayedAction::OnError() {
    UserResponseCb_(false);
}

} // namespace NYdb
