#pragma once
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/protobuf_printer/security_printer.h>
#include <library/cpp/digest/crc32c/crc32c.h>
#include <ydb/public/sdk/cpp/src/library/grpc/client/grpc_client_low.h>
#include <ydb/library/services/services.pb.h>
#include <util/string/ascii.h>
#include <atomic>
#include <memory>
#include "grpc_service_settings.h"

#define BLOG_GRPC_D(stream) LOG_DEBUG_S(*NActors::TlsActivationContext, NKikimrServices::GRPC_CLIENT, stream)
#define BLOG_GRPC_DC(context, stream) LOG_DEBUG_S(context, NKikimrServices::GRPC_CLIENT, stream)

inline IOutputStream& operator <<(IOutputStream& out, const NYdbGrpc::TGrpcStatus& status) {
    return out << status.GRpcStatusCode << " " << status.Msg;
}

namespace NGrpcActorClient {

namespace NPrivate {

std::shared_ptr<grpc::CallCredentials> MakeDeadlineCredentials(TMonotonic deadline, std::shared_ptr<std::atomic_bool> expiredBeforeSend);

} // namespace NPrivate

template <typename TGrpcService>
class TGrpcServiceClient  {
    using TServiceConnection = NYdbGrpc::TServiceConnection<TGrpcService>;

    NYdbGrpc::TGRpcClientConfig Config;
    std::unordered_map<TString, TString> Headers;
    const EGrpcResponseLog ResponseLog;
    NYdbGrpc::TGRpcClientLow Client;
    std::unique_ptr<TServiceConnection> Connection;

    TString Prefix(const TString& requestId = {}) const {
        if (requestId) {
            return Sprintf("[%08lx]{%s} ", (ptrdiff_t)this, requestId.c_str());
        } else {
            return Sprintf("[%08lx] ", (ptrdiff_t)this);
        }
    }

    static TString Trim(const TString& line) {
        if (line.size() > 512) {
            return line.substr(0, 512) + "...(truncated)";
        }
        return line;
    }

    template <typename TProtoMessageType>
    static TString Trim(const TProtoMessageType& message) {
        TStringBuilder log;
        log << message.GetDescriptor()->name() << " { " << Trim(NKikimr::SecureDebugString(message)) << " }";
        return log;
    }

public:
    static TString MaskToken(const TString& token) {
        TStringBuilder mask;
        if (token.size() >= 16) {
            mask << token.substr(0, 4);
            mask << "****";
            mask << token.substr(token.size() - 4, 4);
        } else {
            mask << "****";
        }
        mask << " (";
        mask << Sprintf("%08X", Crc32c(token.data(), token.size()));
        mask << ")";
        return mask;
    }

    struct TGrpcRequest {
        static const google::protobuf::Message& Obfuscate(const google::protobuf::Message& p) {
            return p;
        }
    };

    template <typename TCallType>
    void MakeCall(typename TCallType::TRequestEventType::TPtr ev, TMonotonic deadline = TMonotonic::Max()) {
        using TRequestType = decltype(typename TCallType::TRequestEventType().Request);
        using TResponseType = decltype(typename TCallType::TResponseEventType().Response);
        const auto& requestId = ev->Get()->RequestId;
        const auto& peerName = ev->Get()->PeerName;
        const TRequestType& request = ev->Get()->Request;
        NYdbGrpc::TCallMeta meta;
        if (auto token = ev->Get()->Token) {
            if (!AsciiHasPrefixIgnoreCase(token, "Bearer "sv)) {
                token = "Bearer " + token;
            }
            meta.Aux.push_back({"authorization", token});
        }
        if (requestId) {
            meta.Aux.push_back({"x-request-id", requestId});
        }
        if (peerName) {
            meta.Aux.push_back({"x-user-ip", peerName});
        }
        for (const auto& [k, v] : ev->Get()->Headers) {
            meta.Aux.push_back({k, v});
        }
        for (auto [k ,v]: Headers) {
            meta.Aux.push_back({k, v});
        }

        auto expiredBeforeSend = deadline != TMonotonic::Max() ? std::make_shared<std::atomic_bool>(false) : nullptr;
        NYdbGrpc::TResponseCallback<TResponseType> callback =
            [actorSystem = NActors::TActivationContext::ActorSystem(), prefix = Prefix(requestId), responseLog = ResponseLog, request = ev, expiredBeforeSend](NYdbGrpc::TGrpcStatus&& status, TResponseType&& response) -> void {
                // gRPC translates a rejected metadata plugin into UNAVAILABLE.
                if (status.GRpcStatusCode == grpc::StatusCode::UNAVAILABLE && expiredBeforeSend && expiredBeforeSend->load()) {
                    status.GRpcStatusCode = grpc::StatusCode::DEADLINE_EXCEEDED;
                }
                if (responseLog == EGrpcResponseLog::StatusCode) {
                    BLOG_GRPC_DC(*actorSystem, prefix << "Status " << status.GRpcStatusCode);
                } else if (status.Ok()) {
                    BLOG_GRPC_DC(*actorSystem, prefix << "Response " << Trim(TCallType::Obfuscate(response)));
                } else {
                    BLOG_GRPC_DC(*actorSystem, prefix << "Status " << status);
                }
                auto respEv = MakeHolder<typename TCallType::TResponseEventType>();
                const auto sender = request->Sender;
                const auto cookie = request->Cookie;
                respEv->Request = request;
                respEv->Status = status;
                respEv->Response = response;
                actorSystem->Send(sender, respEv.Release(), 0, cookie);
            };

        const auto timeout = Config.Timeout ? NYdb::TDeadline::SafeDurationCast(Config.Timeout) : NYdb::TDeadline::Duration::max();
        if (deadline != TMonotonic::Max()) {
            const auto grpcNow = NYdb::TDeadline::Now();
            // The scheduler caches its clock. Sample it directly at gRPC dispatch.
            const auto now = TMonotonic::Now();
            if (deadline <= now) {
                callback({grpc::StatusCode::DEADLINE_EXCEEDED, "Request deadline exceeded before gRPC dispatch"}, {});
                return;
            }
            meta.Timeout = grpcNow + Min(timeout, NYdb::TDeadline::SafeDurationCast(deadline - now));
            meta.CallCredentials = NPrivate::MakeDeadlineCredentials(deadline, std::move(expiredBeforeSend));
        } else {
            meta.Timeout = timeout;
        }
        if (!Connection) {
            TString schema;
            if (!Config.UseXds) {
                schema = ((Config.EnableSsl || !Config.SslCredentials.pem_root_certs.empty()) ? "grpcs://" : "grpc://");
            }
            BLOG_GRPC_D(Prefix(requestId) << "Connect to " << schema << Config.Locator);
            Connection = Client.CreateGRpcServiceConnection<TGrpcService>(Config);
        }
        BLOG_GRPC_D(Prefix(requestId) << "Request " << Trim(TCallType::Obfuscate(request)));
        Connection->DoRequest(request, std::move(callback), TCallType::Request, meta);
    }

    static NYdbGrpc::TGRpcClientConfig InitGrpcConfig(const NGrpcActorClient::TGrpcClientSettings& settings) {
        const TDuration requestTimeout = TDuration::MilliSeconds(settings.RequestTimeoutMs);
        NYdbGrpc::TGRpcClientConfig config(settings.Endpoint, requestTimeout, NYdb::NGrpc::DEFAULT_GRPC_MESSAGE_SIZE_LIMIT, 0, settings.CertificateRootCA);
        config.EnableSsl = settings.EnableSsl;
        config.UserAgentPrefix = settings.UserAgentPrefix;
        if (settings.Retries == EGrpcRetries::Disabled) {
            config.IntChannelParams[GRPC_ARG_ENABLE_RETRIES] = 0;
        }
        config.IntChannelParams[GRPC_ARG_KEEPALIVE_TIME_MS] = settings.GrpcKeepAliveTimeMs;
        config.IntChannelParams[GRPC_ARG_KEEPALIVE_TIMEOUT_MS] = settings.GrpcKeepAliveTimeoutMs;
        config.IntChannelParams[GRPC_ARG_KEEPALIVE_PERMIT_WITHOUT_CALLS] = 1;
        config.IntChannelParams[GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA] = 0;
        config.IntChannelParams[GRPC_ARG_HTTP2_MIN_SENT_PING_INTERVAL_WITHOUT_DATA_MS] = settings.GrpcKeepAlivePingInterval;
        config.IntChannelParams[GRPC_ARG_HTTP2_MIN_RECV_PING_INTERVAL_WITHOUT_DATA_MS] = settings.GrpcKeepAlivePingInterval;
        if (!settings.SslTargetNameOverride.empty()) {
            config.SslTargetNameOverride = settings.SslTargetNameOverride;
        }
        return config;
    }

    TGrpcServiceClient(const NGrpcActorClient::TGrpcClientSettings& settings)
        : Config(InitGrpcConfig(settings))
        , Headers(settings.Headers)
        , ResponseLog(settings.ResponseLog)
    {}
};

} // namespace NGrpcActorClient
