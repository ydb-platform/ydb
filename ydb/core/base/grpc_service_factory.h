#pragma once

#include <ydb/library/grpc/server/grpc_server.h>

namespace NKikimr {

// Parameterize YDB binary with grpc services registry
class TGrpcServiceFactory {
private:
    using TServicePtr = TIntrusivePtr<NYdbGrpc::IGRpcService>;
    using TFactoryMethod = std::function<
            TServicePtr(
                NActors::TActorSystem*,
                TIntrusivePtr<::NMonitoring::TDynamicCounters>,
                NActors::TActorId,
                bool
            )
        >;

    struct TServiceParams {
        TServiceParams(TFactoryMethod method, bool enableByDefault, std::optional<NActors::TActorId> proxyId)
            : Method(method)
            , EnableByDefault(enableByDefault)
            , GrpcRequestProxyId(proxyId)
        {}

        TFactoryMethod Method;
        bool EnableByDefault;
        std::optional<NActors::TActorId> GrpcRequestProxyId;
    };

private:
    std::unordered_map<TString, std::vector<TServiceParams>> Registry;

public:
    void Register(
        const TString& name,
        TFactoryMethod method,
        bool enableByDefault = false,
        std::optional<NActors::TActorId> grpcRequestProxyIdForService = std::nullopt
    ) {
        Registry[name].emplace_back(std::move(method), enableByDefault, grpcRequestProxyIdForService);
    }

    template <class TService, typename...TParams>
    void Register(
        const TString& name,
        bool enableByDefault = false,
        std::optional<NActors::TActorId> grpcRequestProxyIdForService = std::nullopt,
        TParams...params
    ) {
        const auto method = [params...](
            NActors::TActorSystem* actorSystem,
            TIntrusivePtr<::NMonitoring::TDynamicCounters> counters,
            NActors::TActorId grpcRequestProxyId,
            bool /*rlAllowed*/
        ) {
            return TServicePtr(new TService(actorSystem, counters, grpcRequestProxyId, params...));
        };
        Registry[name].emplace_back(
            method,
            enableByDefault,
            grpcRequestProxyIdForService
        );
    }

    std::vector<TServicePtr> Create(
        const std::unordered_set<TString>& enabled,
        const std::unordered_set<TString>& disabled,
        NActors::TActorSystem* actorSystem,
        TIntrusivePtr<::NMonitoring::TDynamicCounters> counters,
        NActors::TActorId grpcRequestProxyId,
        const std::unordered_set<TString>& rateLimiterDisabled = {}
    ) {
        std::vector<TServicePtr> services;
        for (const auto& [name, methods] : Registry) {
            for (const auto& [method, enableByDefault, grpcRequestProxyIdForService] : methods) {
                if (!disabled.count(name) && (enabled.count(name) || enableByDefault)) {
                    services.emplace_back(method(
                        actorSystem,
                        counters,
                        grpcRequestProxyIdForService.value_or(grpcRequestProxyId),
                        !rateLimiterDisabled.contains(name)
                    ));
                }
            }
        }
        return services;
    }

    bool Has(const TString& name) const {
        return Registry.find(name) != Registry.end();
    }
};

} // NKikimr
