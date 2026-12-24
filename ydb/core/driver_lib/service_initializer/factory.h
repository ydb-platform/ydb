#pragma once

#include "service_initializer.h"
#include "service_mask.h"

#include <ydb/library/actors/core/actorid.h>

#include <functional>

namespace NKikimrConfig {
    class TAppConfig;
} // namespace NKikimrConfig

namespace NKikimr {

    namespace NKqp {
        class IQueryReplayBackendFactory;
    } // namespace NKqp

    struct TActorSystemInitializationInfo {
        ui32 InterconnectPort = 0;
    };

    struct TServiceInitializerContext {
        const NKikimrConfig::TAppConfig& AppConfig;
        const TBasicKikimrServicesMask& ServicesMask;
        ui32 NodeId;
        TAppData* AppData;
        std::shared_ptr<TActorSystemInitializationInfo> ActorSystemInfo;
        IGlobalObjectStorage* GlobalObjects = nullptr;
        std::shared_ptr<NKqp::IQueryReplayBackendFactory> QueryReplayBackendFactory = {};
        NActors::TActorId GrpcServersManagerId = {};
    };

    struct TAppDataInitializerContext {
        const NKikimrConfig::TAppConfig& AppConfig;
        IGlobalObjectStorage* GlobalObjects = nullptr;
    };

    using TAppDataInitializersFactory = std::function<TIntrusivePtr<IAppDataInitializer>(const TAppDataInitializerContext&)>;
    // A factory may return nullptr when the service is disabled in its context.
    using TServiceInitializersFactory = std::function<TIntrusivePtr<IServiceInitializer>(const TServiceInitializerContext&)>;

} // namespace NKikimr
