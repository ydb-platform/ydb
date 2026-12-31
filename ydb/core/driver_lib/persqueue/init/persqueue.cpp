#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/core/persqueue/deferred_publish/registry_actor.h>
#include <ydb/core/persqueue/pq.h>
#include <ydb/core/persqueue/public/write_sessions_quoter/quoter.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>
#include <ydb/core/protos/node_limits.pb.h>

#include <ydb/library/actors/core/actorsystem.h>

#include <util/generic/yexception.h>

namespace NKikimr {
namespace {

void InitializeL2Cache(NActors::TActorSystemSetup* setup, const TAppData* appData, const NKikimrConfig::TAppConfig& appConfig)
{
    static const ui64 DEFAULT_PQ_L2_MAX_SIZE_MB =
        NKikimrNodeLimits::TNodeLimitsConfig_TPersQueueNodeConfig::default_instance().GetSharedCacheSizeMb();
    static const TDuration DEFAULT_PQ_L2_KEEP_TIMEOUT = TDuration::Seconds(10);

    NPQ::TCacheL2Parameters params;
    params.MaxSizeMB = DEFAULT_PQ_L2_MAX_SIZE_MB;
    params.KeepTime = DEFAULT_PQ_L2_KEEP_TIMEOUT;

    if (appConfig.HasBootstrapConfig() && appConfig.GetBootstrapConfig().HasNodeLimits()) {
        auto nodeLimits = appConfig.GetBootstrapConfig().GetNodeLimits();
        if (nodeLimits.HasPersQueueNodeConfig()) {
            auto cfg = nodeLimits.GetPersQueueNodeConfig();
            if (cfg.HasSharedCacheSizeMb()) {
                params.MaxSizeMB = cfg.GetSharedCacheSizeMb();
            }
            if (cfg.HasCacheKeepTimeSec()) {
                params.KeepTime = TDuration::Seconds(cfg.GetCacheKeepTimeSec());
            }
        }
    }

    if (appConfig.HasPQConfig() && appConfig.GetPQConfig().HasPersQueueNodeConfig()) {
        auto cfg = appConfig.GetPQConfig().GetPersQueueNodeConfig();
        if (cfg.HasSharedCacheSizeMb()) {
            params.MaxSizeMB = cfg.GetSharedCacheSizeMb();
        }
        if (cfg.HasCacheKeepTimeSec()) {
            params.KeepTime = TDuration::Seconds(cfg.GetCacheKeepTimeSec());
        }
    }

    TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
    TIntrusivePtr<::NMonitoring::TDynamicCounters> pqCacheGroup = tabletGroup->GetSubgroup("type", "PQ_CACHE");

    IActor* actor = NPQ::CreateNodePersQueueL2Cache(params, pqCacheGroup);
    setup->LocalServices.push_back(
        std::pair<TActorId, TActorSetupCmd>(NPQ::MakePersQueueL2CacheID(), TActorSetupCmd(actor, TMailboxType::HTSwap, appData->UserPoolId)));
}

class TPersQueueAppDataInitializer final: public IAppDataInitializer {
    const NKikimrConfig::TAppConfig& Config;
    IGlobalObjectStorage* const GlobalObjects;

public:
    explicit TPersQueueAppDataInitializer(const TAppDataInitializerContext& context)
        : Config(context.AppConfig)
        , GlobalObjects(context.GlobalObjects)
    {
    }

    void Initialize(TAppData* appData) override {
        if (!appData->PersQueueMirrorReaderFactory && Config.GetFeatureFlags().GetEnableInsecureMirrorFactory()) {
            Y_ENSURE(GlobalObjects, "Global object storage is required for the PersQueue mirror reader factory");
            auto factory = std::make_shared<NPQ::TPersQueueInsecureMirrorReaderFactory>();
            appData->PersQueueMirrorReaderFactory = factory.get();
            GlobalObjects->AddGlobalObject(std::move(factory));
        }
    }
};

class TPersQueueServiceInitializer final: public IServiceInitializer {
    const NKikimrConfig::TAppConfig& Config;
    const TBasicKikimrServicesMask ServicesMask;
    TAppData* const AppData;

public:
    explicit TPersQueueServiceInitializer(const TServiceInitializerContext& context)
        : Config(context.AppConfig)
        , ServicesMask(context.ServicesMask)
        , AppData(context.AppData)
    {
    }

    void RegisterTablets(TLocalConfig* localConfig, const TAppData* appData) override {
        localConfig->TabletClassInfo.emplace(
            TTabletTypes::PersQueue, new TTabletSetupInfo(&CreatePersQueue, TMailboxType::ReadAsFilled, appData->UserPoolId,
                                         TMailboxType::ReadAsFilled, appData->SystemPoolId));
        localConfig->TabletClassInfo.emplace(
            TTabletTypes::PersQueueReadBalancer, new TTabletSetupInfo(&CreatePersQueueReadBalancer, TMailboxType::ReadAsFilled,
                                                     appData->UserPoolId, TMailboxType::ReadAsFilled, appData->SystemPoolId));
    }

    void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override {
        if (ServicesMask.EnablePersQueueClusterTracker) {
            setup->LocalServices.emplace_back(NPQ::NClusterTracker::MakeClusterTrackerID(),
                TActorSetupCmd(NPQ::NClusterTracker::CreateClusterTracker(), TMailboxType::HTSwap, appData->UserPoolId));
        }

        setup->LocalServices.emplace_back(
            NPQ::MakeWriteSessionsQuoterId(), TActorSetupCmd(NPQ::CreateWriteSessionsQuoter(), TMailboxType::HTSwap, appData->UserPoolId));

        setup->LocalServices.emplace_back(NPQ::NDeferredPublish::MakeDeferredPublishRegistryActorId(),
            TActorSetupCmd(NPQ::NDeferredPublish::CreateDeferredPublishRegistryActor(), TMailboxType::HTSwap, appData->UserPoolId));

        if (ServicesMask.EnablePersQueueDirectReadCache) {
            setup->LocalServices.emplace_back(NPQ::MakePQDReadCacheServiceActorId(),
                TActorSetupCmd(NPQ::CreatePQDReadCacheService(appData->Counters), TMailboxType::HTSwap, appData->UserPoolId));
        }

        if (ServicesMask.EnablePersQueueL2Cache) {
            InitializeL2Cache(setup, appData, Config);
        }
    }

    void OnActorSystemCreated(NActors::TActorSystem* actorSystem) override {
        const auto& config = Config.GetPQConfig();
        if (Config.HasPQConfig() && config.GetEnabled() && config.GetMirrorConfig().GetEnabled() && AppData->PersQueueMirrorReaderFactory) {
            AppData->PersQueueMirrorReaderFactory->Initialize(actorSystem, config.GetMirrorConfig().GetPQLibSettings());
        }
    }
};

}   // namespace

TIntrusivePtr<IAppDataInitializer> CreatePersQueueAppDataInitializer(const TAppDataInitializerContext& context) {
    return new TPersQueueAppDataInitializer(context);
}

TIntrusivePtr<IServiceInitializer> CreatePersQueueServiceInitializer(const TServiceInitializerContext& context) {
    return new TPersQueueServiceInitializer(context);
}

}   // namespace NKikimr
