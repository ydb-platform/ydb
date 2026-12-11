#pragma once

#include "service_initializer.h"
#include "service_mask.h"

#include <functional>

namespace NKikimrConfig {
    class TAppConfig;
} // namespace NKikimrConfig

namespace NKikimr {

    struct TActorSystemInitializationInfo {
        ui32 InterconnectPort = 0;
    };

    struct TServiceInitializerContext {
        const NKikimrConfig::TAppConfig& AppConfig;
        const TBasicKikimrServicesMask& ServicesMask;
        ui32 NodeId;
        TAppData* AppData;
        std::shared_ptr<TActorSystemInitializationInfo> ActorSystemInfo;
    };

    // A factory may return nullptr when the service is disabled in its context.
    using TServiceInitializersFactory = std::function<TIntrusivePtr<IServiceInitializer>(const TServiceInitializerContext&)>;

} // namespace NKikimr
