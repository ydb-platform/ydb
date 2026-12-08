#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/api/protos/ydb_operation.pb.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/balancing_policies.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/common/types.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/db_driver_state/state.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/plain_status/status.h>

#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <util/thread/pool.h>

#include <grpcpp/alarm.h>

#include <memory>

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

class TQueueResponse : public IObjectInQueue {
public:
    virtual void Cancel() = 0;
};

template<typename TCb>
class TGenericCbHolder {
protected:
    TGenericCbHolder(
            TCb&& userCb,
            TGRpcConnectionsImpl* connections,
            std::shared_ptr<IQueueClientContext> context)
        : UserResponseCb_(std::move(userCb))
        , Connection_(connections)
        , Context_(std::move(context))
    {}

    TCb UserResponseCb_;
    TGRpcConnectionsImpl* Connection_;
    std::shared_ptr<IQueueClientContext> Context_;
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
            TGRpcConnectionsImpl* connections,
            std::shared_ptr<IQueueClientContext> context,
            const std::string& endpoint)
        : TGenericCbHolder<TResponseCb<TResponse>>(std::move(userCb), connections, std::move(context))
        , GRpcStatus_(std::move(status))
        , Endpoint_(endpoint)
    { }

    void Process(void*) override {
        TPlainStatus status(GRpcStatus_, Endpoint_, {});

        if (!Endpoint_.empty()) {
            std::string msg = "Grpc error response on endpoint ";
            msg += Endpoint_;
            status.Issues.AddIssue(NYdb::NIssue::TIssue(msg));
        }

        this->Context_.reset();
        this->UserResponseCb_(nullptr, status);
        delete this;
    }

    void Cancel() override {
        this->Context_.reset();
        this->UserResponseCb_(nullptr, MakeClientStoppedStatus());
        delete this;
    }

private:
    NYdbGrpc::TGrpcStatus GRpcStatus_;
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
            TGRpcConnectionsImpl* connections,
            std::shared_ptr<IQueueClientContext> context,
            const std::string& endpoint,
            std::multimap<std::string, std::string>&& metadata)
        : TGenericCbHolder<TResponseCb<TResponse>>(std::move(userCb), connections, std::move(context))
        , Response_(std::move(response))
        , GRpcStatus_(std::move(status))
        , Endpoint_(endpoint)
        , Metadata_(std::move(metadata)) {}

    void Process(void*) override {
        this->Context_.reset();
        this->UserResponseCb_(&Response_, TPlainStatus{GRpcStatus_, Endpoint_, std::move(Metadata_)});
        delete this;
    }

    void Cancel() override {
        this->Context_.reset();
        this->UserResponseCb_(nullptr, MakeClientStoppedStatus());
        delete this;
    }

private:
    TResponse Response_;
    NYdbGrpc::TGrpcStatus GRpcStatus_;
    const std::string Endpoint_;
    std::multimap<std::string, std::string> Metadata_;
};

} // namespace NYdb
