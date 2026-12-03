#pragma once

#include "appdata.h"
#include "mvp_log.h"
#include "mvp_security_printer.h"

#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>

#include <util/system/hp_timer.h>

#include <memory>

namespace NMVP {

template <typename TGRpcService>
class TLoggedGrpcServiceConnection {
    std::unique_ptr<NYdbGrpc::TServiceConnection<TGRpcService>> Connection;
    const TString host;
    using TStub = typename TGRpcService::Stub;

    TString Prefix() const {
        return TStringBuilder() << '[' << (unsigned long)this << "] ";
    }

    static TString Trim(const TString& line) {
        if (line.size() > 512) {
            return line.substr(0, 512) + "...(truncated)";
        }
        return line;
    }

public:
    TLoggedGrpcServiceConnection(const NYdbGrpc::TGRpcClientConfig& config, std::unique_ptr<NYdbGrpc::TServiceConnection<TGRpcService>> connection)
        : Connection(std::move(connection)), host(config.Locator)
    {
        YDB_LOG_DEBUG_COMP(EService::GRPC, "Connect",
            {"logPrefix", GetLogPrefix()},
            {"prefix", Prefix()},
            {"#_num_0", ((config.EnableSsl || !config.SslCredentials.pem_root_certs.empty()) ? "grpcs://" : "grpc://")},
            {"#_config.Locator", config.Locator});
    }

    template<typename TRequest, typename TResponse>
    void DoRequest(const TRequest& request,
                   NYdbGrpc::TResponseCallback<TResponse>&& callback,
                   typename NYdbGrpc::TSimpleRequestProcessor<TStub, TRequest, TResponse>::TAsyncRequest asyncRequest,
                   const NYdbGrpc::TCallMeta& metas = {},
                   NYdbGrpc::IQueueClientContextProvider* provider = nullptr)
    {
        const TString& requestName = request.GetDescriptor()->name();
        YDB_LOG_DEBUG_COMP(EService::GRPC, "Request",
            {"logPrefix", GetLogPrefix()},
            {"prefix", Prefix()},
            {"requestName", requestName},
            {"#_Trim(SecureShortDebugString(request))", Trim(SecureShortDebugString(request))});
        NActors::TActorSystem* actorSystem = NActors::TlsActivationContext->ActorSystem();
        THPTimer timer;
        NYdbGrpc::TResponseCallback<TResponse> cb =
                [actorSystem, requestName, host = host, timer = std::move(timer), prefix = Prefix(), callback = std::move(callback)](NYdbGrpc::TGrpcStatus&& status, TResponse&& response) -> void {
            if (status.Ok()) {
                YDB_LOG_DEBUG_CTX_COMP(*actorSystem, EService::GRPC, "Response",
                    {"logPrefix", GetLogPrefix()},
                    {"prefix", prefix},
                    {"#_response.GetDescriptor()->name", response.GetDescriptor()->name()},
                    {"#_Trim(SecureShortDebugString(response))", Trim(SecureShortDebugString(response))});
            } else {
                YDB_LOG_DEBUG_CTX_COMP(*actorSystem, EService::GRPC, "Status",
                    {"logPrefix", GetLogPrefix()},
                    {"prefix", prefix},
                    {"#_status.GRpcStatusCode", status.GRpcStatusCode},
                    {"#_status.Msg", status.Msg});
            }
            TMVPAppData* appData = actorSystem->template AppData<TMVPAppData>();
            appData->MetricRegistry->HistogramRate({
                                    {"sensor", "time_us"},
                                    {"request", requestName},
                                    {"peer", host},
                                    {"status", std::to_string(status.GRpcStatusCode)}
                                },
                                NMonitoring::ExplicitHistogram({1, 5, 10, 50, 100, 500, 1000, 5000, 10000, 30000, 60000})
                        )->Record(TDuration::Seconds(std::abs(timer.Passed())).MicroSeconds());
            callback(std::move(status), std::move(response));
        };
        Connection->DoRequest(request, std::move(cb), std::move(asyncRequest), metas, provider);
    }

    template<typename TRequest, typename TResponse>
    void DoAdvancedRequest(const TRequest& request,
                           NYdbGrpc::TAdvancedResponseCallback<TResponse>&& callback,
                           typename NYdbGrpc::TAdvancedRequestProcessor<TStub, TRequest, TResponse>::TAsyncRequest asyncRequest,
                           const NYdbGrpc::TCallMeta& metas = { },
                           NYdbGrpc::IQueueClientContextProvider* provider = nullptr)
    {
        const TString& requestName = request.GetDescriptor()->name();
        YDB_LOG_DEBUG_COMP(EService::GRPC, "Request",
            {"logPrefix", GetLogPrefix()},
            {"prefix", Prefix()},
            {"requestName", requestName},
            {"#_Trim(SecureShortDebugString(request))", Trim(SecureShortDebugString(request))});
        NActors::TActorSystem* actorSystem = NActors::TlsActivationContext->ActorSystem();
        THPTimer timer;
        NYdbGrpc::TAdvancedResponseCallback<TResponse> cb =
            [actorSystem, requestName, host = host, timer = std::move(timer), prefix = Prefix(), callback = std::move(callback)](const grpc::ClientContext& context, NYdbGrpc::TGrpcStatus&& status, TResponse&& response) -> void {
            if (status.Ok()) {
                YDB_LOG_DEBUG_CTX_COMP(*actorSystem, EService::GRPC, "Response",
                    {"logPrefix", GetLogPrefix()},
                    {"prefix", prefix},
                    {"#_response.GetDescriptor()->name", response.GetDescriptor()->name()},
                    {"#_Trim(SecureShortDebugString(response))", Trim(SecureShortDebugString(response))});
            } else {
                YDB_LOG_DEBUG_CTX_COMP(*actorSystem, EService::GRPC, "Status",
                    {"logPrefix", GetLogPrefix()},
                    {"prefix", prefix},
                    {"#_status.GRpcStatusCode", status.GRpcStatusCode},
                    {"#_status.Msg", status.Msg});
            }
            TMVPAppData* appData = actorSystem->template AppData<TMVPAppData>();
            appData->MetricRegistry->HistogramRate({
                                    {"sensor", "time_us"},
                                    {"request", requestName},
                                    {"peer", host},
                                    {"status", std::to_string(status.GRpcStatusCode)}
                                },
                                NMonitoring::ExplicitHistogram({1, 5, 10, 50, 100, 500, 1000, 5000, 10000, 30000, 60000})
                        )->Record(TDuration::Seconds(std::abs(timer.Passed())).MicroSeconds());
            callback(context, std::move(status), std::move(response));
        };
        Connection->DoAdvancedRequest(request, std::move(cb), std::move(asyncRequest), metas, provider);
    }
};


}
