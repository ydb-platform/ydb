#pragma once

#include "list_endpoints_log_throttler.h"
#include "rpc_calls.h"

#include <ydb/library/actors/core/log.h>

#include <util/stream/str.h>

namespace NKikimr::NGRpcService {

class TGrpcRequestLogger {
public:
    template <typename TEvent>
    void Log(const TEvent& event, const NActors::TActorContext& ctx) {
        constexpr bool isDiscovery = std::is_same_v<TEvent, TEvListEndpointsRequest::TPtr>;
        constexpr auto component = isDiscovery ? NKikimrServices::GRPC_LIST_ENDPOINTS : NKikimrServices::GRPC_SERVER;
        constexpr auto priority = isDiscovery ? NActors::NLog::PRI_INFO : NActors::NLog::PRI_DEBUG;
        // Apply the logger's filter once, before touching the cache or formatting the message.
        if (!IS_CTX_LOG_PRIORITY_ENABLED(ctx, priority, component, 0ull)) {
            return;
        }

        const auto* request = event->Get();
        const auto sdk = request->GetSdkBuildInfo();
        auto database = request->GetDatabaseName();
        if constexpr (isDiscovery) {
            if (!database && !request->GetProtoRequest()->database().empty()) {
                database = request->GetProtoRequest()->database();
            }
            if (!Throttler.ShouldLog(database.GetOrElse("undef"), sdk.GetOrElse("undef"), ctx.Monotonic())) {
                return;
            }
        }

        TStringStream ss;
        ss << "Got grpc request# " << request->GetRequestName();
        ss << ", traceId# " << request->GetTraceId().GetOrElse("undef");
        ss << ", sdkBuildInfo# " << sdk.GetOrElse("undef");
        ss << ", state# " << request->GetAuthState().State;
        ss << ", database# " << database.GetOrElse("undef");
        ss << ", peer# " << request->GetPeerName();
        ss << ", grpcInfo# " << request->GetGrpcUserAgent().GetOrElse("undef");
        if (request->GetDeadline() == TInstant::Max()) {
            ss << ", timeout# undef";
        } else {
            ss << ", timeout# " << request->GetDeadline() - TInstant::Now();
        }
        NActors::NStructuredLog::TStructuredMessage fields = NActors::NStructuredLog::TLogStack::GetTop();
        NActors::MemStructLogAdapter(ctx, priority, component, __FILE_NAME__, __LINE__, ss.Str(), std::move(fields));
    }

private:
    TListEndpointsLogThrottler Throttler;
};

} // namespace NKikimr::NGRpcService
