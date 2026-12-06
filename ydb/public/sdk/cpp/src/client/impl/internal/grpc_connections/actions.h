#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/api/protos/ydb_operation.pb.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/balancing_policies.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/types.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/db_driver_state/state.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>

#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <util/generic/scope.h>

#include <grpcpp/alarm.h>

#include <memory>
#include <optional>
#include <utility>

namespace NYdb::inline Dev {

using NYdbGrpc::IQueueClientContext;
using NYdbGrpc::IQueueClientEvent;

class TGRpcConnectionsImpl;
struct TPlainStatus;


template<typename TResponse>
using TResponseCb = std::function<void(TResponse*, TPlainStatus status)>;
using TDeferredOperationCb = std::function<void(Ydb::Operations::Operation*, TPlainStatus status)>;
using TDelayedCb = std::function<void(bool ok)>;

inline TPlainStatus MakeClientStoppedStatus() {
    return TPlainStatus(EStatus::CLIENT_CANCELLED, "Client is stopped");
}

class TQueueResponse : public TThrRefBase {
public:
    // Release the callback and its payload during delivery, even if the executor retains this action.
    virtual void Complete(bool deliver) = 0;
};

template<typename TCb>
class TGenericCbHolder {
protected:
    TGenericCbHolder(
            TCb&& userCb,
            std::shared_ptr<IQueueClientContext> context)
        : UserResponseCb_(std::exchange(userCb, nullptr))
        , Context_(std::move(context))
    {}

    TCb UserResponseCb_;
    std::shared_ptr<IQueueClientContext> Context_;
};

template<typename TCb>
class TAlarmActionBase
    : public TThrRefBase
    , public TGenericCbHolder<TCb>
    , private IQueueClientEvent
{
public:
    using TPtr = TIntrusivePtr<TAlarmActionBase<TCb>>;
    TAlarmActionBase(TCb&& callback, TGRpcConnectionsImpl* connections, std::shared_ptr<IQueueClientContext> context)
        : TGenericCbHolder<TCb>(std::move(callback), std::move(context))
        , Connection_(connections)
    {}

    virtual void OnAlarm() = 0;
    virtual void OnError() = 0;

    void Start() {
        Y_ABORT_UNLESS(this->Context_, "Missing shared context");
        auto context = this->Context_->CreateContext();
        {
            std::lock_guard lock(Mutex_);
            LocalContext_ = context;
            Alarm_.Set(this->Context_->CompletionQueue(), Deadline_, PrepareTag());
        }
        context->SubscribeStop([self = TPtr(this)] {
            self->Stop();
        });
    }

    void Stop() {
        Alarm_.Cancel();
    }

private:
    IQueueClientEvent* PrepareTag() {
        Ref();
        return this;
    }

    bool Execute(bool ok) override {
        {
            std::lock_guard lock(Mutex_);
            LocalContext_.reset();
        }

        auto guardFactory = this->Context_
            ? this->Context_->GetCallbackGuardFactory()
            : NYdbGrpc::TQueueClientCallbackGuardFactory();
        NYdbGrpc::RunQueueClientCallback(guardFactory, [&] {
            if (ok) {
                OnAlarm();
            } else {
                OnError();
            }
        });

        return false;
    }

    void Destroy() override {
        UnRef();
    }

protected:
    TGRpcConnectionsImpl* Connection_;
    TDeadline Deadline_;

private:
    std::mutex Mutex_;
    grpc::Alarm Alarm_;
    std::shared_ptr<IQueueClientContext> LocalContext_;
};

template<typename TResponse>
class TGRpcErrorResponse
    : public TGenericCbHolder<TResponseCb<TResponse>>
    , public TQueueResponse
{
public:
    TGRpcErrorResponse(
            NYdbGrpc::TGrpcStatus&& status,
            TResponseCb<TResponse>&& userCb,
            std::shared_ptr<IQueueClientContext> context,
            std::string endpoint)
        : TGenericCbHolder<TResponseCb<TResponse>>(std::move(userCb), std::move(context))
        , GRpcStatus_(std::move(status))
        , Endpoint_(std::move(endpoint))
    { }

    void Complete(bool deliver) override {
        if (auto callback = std::exchange(this->UserResponseCb_, nullptr); callback && GRpcStatus_) {
            auto endpoint = std::move(Endpoint_);
            this->Context_.reset();
            Y_DEFER { GRpcStatus_.reset(); };
            if (deliver) {
                TPlainStatus status(*GRpcStatus_, endpoint);
                if (!endpoint.empty()) {
                    status.Issues.AddIssue(NYdb::NIssue::TIssue("Grpc error response on endpoint " + endpoint));
                }
                callback(nullptr, std::move(status));
            } else {
                callback(nullptr, MakeClientStoppedStatus());
            }
        }
    }

private:
    std::optional<NYdbGrpc::TGrpcStatus> GRpcStatus_;
    std::string Endpoint_;
};

template<typename TResponse>
class TResult
    : public TGenericCbHolder<TResponseCb<TResponse>>
    , public TQueueResponse
{
public:
    TResult(
            TResponse&& response,
            NYdbGrpc::TGrpcStatus&& status,
            TResponseCb<TResponse>&& userCb,
            std::shared_ptr<IQueueClientContext> context,
            std::string endpoint,
            std::multimap<std::string, std::string>&& metadata)
        : TGenericCbHolder<TResponseCb<TResponse>>(std::move(userCb), std::move(context))
        , Response_(std::move(response))
        , Endpoint_(std::move(endpoint))
        , Metadata_(std::move(metadata)) {
        Metadata_.merge(status.ServerTrailingMetadata);
    }

    void Complete(bool deliver) override {
        if (auto callback = std::exchange(this->UserResponseCb_, nullptr); callback && Response_) {
            auto endpoint = std::move(Endpoint_);
            auto metadata = std::move(Metadata_);
            this->Context_.reset();
            Y_DEFER { Response_.reset(); };
            if (deliver) {
                callback(&*Response_, TPlainStatus(EStatus::SUCCESS, {}, endpoint, std::move(metadata)));
            } else {
                callback(nullptr, MakeClientStoppedStatus());
            }
        }
    }

private:
    std::optional<TResponse> Response_;
    std::string Endpoint_;
    std::multimap<std::string, std::string> Metadata_;
};

class TSimpleCbResult : public TQueueResponse
{
public:
    TSimpleCbResult(TSimpleCb&& cb);
    void Complete(bool deliver) override;

private:
    TSimpleCb UserResponseCb_;
};

////////////////////////////////////////////////////////////////////////////////

class TDeferredAction
    : public TAlarmActionBase<TDeferredOperationCb>
{
public:
    using TPtr = TIntrusivePtr<TDeferredAction>;

    TDeferredAction(
        const std::string& operationId,
        TDeferredOperationCb&& userCb,
        TGRpcConnectionsImpl* connection,
        std::shared_ptr<IQueueClientContext> context,
        TDeadline::Duration delay,
        TDeadline globalDeadline,
        TDbDriverStatePtr dbState,
        const std::string& endpoint);

    void OnAlarm() override;
    void OnError() override;

private:
    TDeadline::Duration NextDelay_;
    TDeadline GlobalDeadline_;

    TDbDriverStatePtr DbDriverState_;
    const std::string OperationId_;
    const std::string Endpoint_;
};

class TPeriodicAction
    : public TAlarmActionBase<TPeriodicCb>
{
public:
    TPeriodicAction(
        TPeriodicCb&& userCb,
        TGRpcConnectionsImpl* connection,
        std::shared_ptr<IQueueClientContext> context,
        TDeadline::Duration period);

    void OnAlarm() override;
    void OnError() override;
private:
    TDeadline::Duration Period_;
};

class TDelayedAction
    : public TAlarmActionBase<TDelayedCb>
{
public:
    TDelayedAction(
        TDelayedCb&& userCb,
        TGRpcConnectionsImpl* connection,
        std::shared_ptr<IQueueClientContext> context,
        TDeadline deadline);

    void OnAlarm() override;
    void OnError() override;
};

} // namespace NYdb
