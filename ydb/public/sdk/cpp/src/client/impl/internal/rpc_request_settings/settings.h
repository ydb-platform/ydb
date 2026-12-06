#pragma once

#include <ydb/public/sdk/cpp/src/client/impl/endpoints/endpoints.h>
#include <ydb/public/sdk/cpp/src/client/impl/internal/internal_header.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/library/time/time.h>

#include <utility>

namespace NYdb::inline Dev {

struct TRpcEndpointSettings {
    TEndpointKey PreferredEndpoint = {};
    std::shared_ptr<const TSessionNode> SessionNode;
    std::shared_ptr<TSessionNodeSnapshot> CreateSessionNodes;
    enum class TEndpointPolicy {
        UsePreferredEndpointOptionally, // Try to use the preferred endpoint
        UsePreferredEndpointStrictly,   // Use only the preferred endpoint
        UseDiscoveryEndpoint            // Use single discovery endpoint
    } EndpointPolicy = TEndpointPolicy::UsePreferredEndpointOptionally;

    const char* GetSessionError() const {
        return SessionNode && SessionNode->Removed.load() ? "Session owner is absent from discovery" : nullptr;
    }
};

struct TRpcRequestSettings : TRpcEndpointSettings {
    std::string TraceId;
    std::string RequestType;
    std::vector<std::pair<std::string, std::string>> Header;
    bool UseAuth = true;
    bool IncludeObservabilityInBuildInfo = false;
    bool DiscoveryLongPoll = false;
    NYdb::TDeadline Deadline = NYdb::TDeadline::Max();
    std::string TraceParent;

    template <typename TRequestSettings>
    static TRpcRequestSettings Make(const TRequestSettings& settings,
                                    const TEndpointKey& preferredEndpoint = {},
                                    TEndpointPolicy endpointPolicy = TEndpointPolicy::UsePreferredEndpointOptionally) {
        TRpcRequestSettings rpcSettings;
        rpcSettings.TraceId = settings.TraceId_;
        rpcSettings.RequestType = settings.RequestType_;
        rpcSettings.Header = settings.Header_;
        rpcSettings.TraceParent = settings.TraceParent_;
        rpcSettings.PreferredEndpoint = preferredEndpoint;
        rpcSettings.EndpointPolicy = endpointPolicy;
        rpcSettings.UseAuth = true;
        rpcSettings.Deadline = std::min(settings.Deadline_, NYdb::TDeadline::AfterDuration(settings.ClientTimeout_));
        return rpcSettings;
    }

    TRpcRequestSettings& TryUpdateDeadline(const std::optional<TDeadline>& deadline) {
        if (deadline) {
            Deadline = std::min(Deadline, *deadline);
        }
        return *this;
    }

    template <class TSettings, class TSession>
    static TRpcRequestSettings ForSession(const TSettings& settings, const TSession& session, const TEndpointKey& endpoint) {
        auto rpc = Make(settings, endpoint);
        rpc.SessionNode = session.GetOwnerNode();
        rpc.TryUpdateDeadline(session.PropagatedDeadline_);
        return rpc;
    }

    template <class TSettings, class TSession>
    static TRpcRequestSettings ForSession(const TSettings& settings, const TSession& session) {
        return ForSession(settings, session, session.GetEndpointKey());
    }
};

} // namespace NYdb
