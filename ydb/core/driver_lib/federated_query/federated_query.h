#pragma once

#include <ydb/library/actors/core/actorsystem_fwd.h>
#include <ydb/library/grpc/server/grpc_server.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

#include <util/generic/vector.h>

namespace NKikimr {

    struct TFederatedQueryGrpcConfig {
        bool Public = false;
        bool Private = false;
        bool Table = false;
        bool Scheme = false;
    };

    class IFederatedQueryGrpcServicesFactory {
    public:
        virtual ~IFederatedQueryGrpcServicesFactory() = default;
        virtual TVector<TIntrusivePtr<NYdbGrpc::IGRpcService>> CreateGrpcServices(
            const TFederatedQueryGrpcConfig& config, NActors::TActorSystem* actorSystem,
            const ::NMonitoring::TDynamicCounterPtr& counters, NActors::TActorId requestProxy) const = 0;
    };

} // namespace NKikimr
