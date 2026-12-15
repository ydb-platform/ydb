#include "grpc_factory.h"

#include <ydb/services/fq/grpc_service.h>
#include <ydb/services/fq/private_grpc.h>
#include <ydb/services/fq/ydb_over_fq.h>

namespace NKikimr {
    namespace {

        class TFederatedQueryGrpcServicesFactory final: public IFederatedQueryGrpcServicesFactory {
        public:
            TVector<TIntrusivePtr<NYdbGrpc::IGRpcService>> CreateGrpcServices(
                const TFederatedQueryGrpcConfig& config, NActors::TActorSystem* actorSystem,
                const ::NMonitoring::TDynamicCounterPtr& counters, NActors::TActorId requestProxy) const override {
                TVector<TIntrusivePtr<NYdbGrpc::IGRpcService>> services;
                if (config.Public) {
                    services.emplace_back(new NGRpcService::TGRpcFederatedQueryService(actorSystem, counters, requestProxy));
                    services.emplace_back(new NGRpcService::TGRpcFqPrivateTaskService(actorSystem, counters, requestProxy));
                    if (!config.Table && !config.Scheme) {
                        services.emplace_back(new NGRpcService::TGrpcTableOverFqService(actorSystem, counters, requestProxy));
                        services.emplace_back(new NGRpcService::TGrpcSchemeOverFqService(actorSystem, counters, requestProxy));
                    }
                } else if (config.Private) {
                    services.emplace_back(new NGRpcService::TGRpcFqPrivateTaskService(actorSystem, counters, requestProxy));
                }
                return services;
            }
        };

    } // namespace

    IFederatedQueryGrpcServicesFactory* CreateFederatedQueryGrpcServicesFactory() {
        return new TFederatedQueryGrpcServicesFactory;
    }

} // namespace NKikimr
