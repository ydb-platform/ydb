#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tablet/tablet_setup.h>
#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/column_fetching/cache_policy.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/consumers.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/policy.h>
#include <ydb/core/tx/columnshard/flow_control_manager/flow_control_manager_service.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_service.h>
#include <ydb/core/tx/conveyor_composite/common/config/config.h>
#include <ydb/core/tx/conveyor_composite/service/service.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/core/tx/general_cache/service/service.h>
#include <ydb/core/tx/general_cache/usage/service.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/config.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/service.h>
#include <ydb/core/tx/priorities/service/service.h>
#include <ydb/core/tx/priorities/usage/config.h>
#include <ydb/core/tx/priorities/usage/service.h>

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/library/slide_limiter/service/service.h>
#include <ydb/library/slide_limiter/usage/config.h>
#include <ydb/library/slide_limiter/usage/service.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr {
namespace {

using namespace NActors;

class TColumnShardServiceInitializer final: public IServiceInitializer {
    NKikimrConfig::TAppConfig& Config;
    const TBasicKikimrServicesMask ServicesMask;
    const ui32 NodeId;

    void InitializeBlobCache(TActorSystemSetup* setup, const TAppData* appData);
    void InitializePortionsMetadataCache(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeColumnDataCache(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeOverloadManager(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeFlowControlManager(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeCompositeConveyor(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeScanGroupedMemoryLimiter(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeCompGroupedMemoryLimiter(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeDeduplicationGroupedMemoryLimiter(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeCompDiskLimiter(TActorSystemSetup* setup, const TAppData* appData);
    void InitializeCompPriorities(TActorSystemSetup* setup, const TAppData* appData);

public:
    explicit TColumnShardServiceInitializer(const TServiceInitializerContext& context)
        : Config(context.AppConfig)
        , ServicesMask(context.ServicesMask)
        , NodeId(context.NodeId)
    {
    }

    void RegisterTablets(TLocalConfig* localConfig, const TAppData* appData) override {
        localConfig->TabletClassInfo.emplace(
            TTabletTypes::ColumnShard, new TTabletSetupInfo(&CreateColumnShard, TMailboxType::ReadAsFilled, appData->UserPoolId,
                                           TMailboxType::ReadAsFilled, appData->SystemPoolId));
    }

    void InitializeServices(TActorSystemSetup* setup, const TAppData* appData) override {
        if (ServicesMask.EnableBlobCache) {
            InitializeBlobCache(setup, appData);
        }
        if (ServicesMask.EnableGeneralCachePortionsMetadata) {
            InitializePortionsMetadataCache(setup, appData);
        }
        if (ServicesMask.EnableGeneralCacheColumnData) {
            InitializeColumnDataCache(setup, appData);
        }
        if (ServicesMask.EnableOverloadManager) {
            InitializeOverloadManager(setup, appData);
        }
        if (ServicesMask.EnableCsFlowControlManager) {
            InitializeFlowControlManager(setup, appData);
        }
        if (ServicesMask.EnableCompConveyor || ServicesMask.EnableInsertConveyor || ServicesMask.EnableScanConveyor) {
            InitializeCompositeConveyor(setup, appData);
        }
        if (ServicesMask.EnableCompDiskLimiter) {
            InitializeCompDiskLimiter(setup, appData);
        }
        if (ServicesMask.EnableGroupedMemoryLimiter) {
            InitializeScanGroupedMemoryLimiter(setup, appData);
            InitializeCompGroupedMemoryLimiter(setup, appData);
            InitializeDeduplicationGroupedMemoryLimiter(setup, appData);
        }
        if (ServicesMask.EnableCompPriorities) {
            InitializeCompPriorities(setup, appData);
        }
    }
};

void TColumnShardServiceInitializer::InitializeBlobCache(TActorSystemSetup* setup, const TAppData* appData) {
    TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
    TIntrusivePtr<::NMonitoring::TDynamicCounters> blobCacheGroup = tabletGroup->GetSubgroup("type", "BLOB_CACHE");

    const NBlobCache::TBlobCacheSettings settings = NBlobCache::TBlobCacheSettings::FromProto(Config.GetBlobCacheConfig());
    setup->LocalServices.push_back(std::pair<TActorId, TActorSetupCmd>(NBlobCache::MakeBlobCacheServiceId(),
        TActorSetupCmd(NBlobCache::CreateBlobCache(settings, blobCacheGroup), TMailboxType::ReadAsFilled, appData->UserPoolId)));
}

void TColumnShardServiceInitializer::InitializePortionsMetadataCache(TActorSystemSetup* setup, const TAppData* appData) {
    const auto serviceConfig = NOlap::NGeneralCache::BuildCacheConfig(
        "portions metadata cache", Config.GetPortionsMetadataCache(), appData->FeatureFlags.GetEnableCsGeneralCacheConsumerWeights(), true);

    TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
    TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorGroup = tabletGroup->GetSubgroup("type", "TX_GENERAL_CACHE_PORTIONS_METADATA");

    auto service = NGeneralCache::CreateService<NOlap::NGeneralCache::TPortionsMetadataCachePolicy>(serviceConfig, conveyorGroup);

    setup->LocalServices.push_back(
        std::make_pair(NGeneralCache::TServiceOperator<NOlap::NGeneralCache::TPortionsMetadataCachePolicy>::MakeServiceId(NodeId),
            TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
}

void TColumnShardServiceInitializer::InitializeColumnDataCache(TActorSystemSetup* setup, const TAppData* appData) {
    const auto serviceConfig = NOlap::NGeneralCache::BuildCacheConfig(
        "column data cache", Config.GetColumnDataCache(), appData->FeatureFlags.GetEnableCsGeneralCacheConsumerWeights(), false);

    TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
    TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorGroup = tabletGroup->GetSubgroup("type", "TX_GENERAL_CACHE_COLUMN_DATA");

    auto service = NGeneralCache::CreateService<NOlap::NGeneralCache::TColumnDataCachePolicy>(serviceConfig, conveyorGroup);

    setup->LocalServices.push_back(std::make_pair(NGeneralCache::TServiceOperator<NOlap::NGeneralCache::TColumnDataCachePolicy>::MakeServiceId(
                                                      NodeId), TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
}

void TColumnShardServiceInitializer::InitializeOverloadManager(TActorSystemSetup* setup, const TAppData* appData) {
    TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
    TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup = tabletGroup->GetSubgroup("type", "CS_OVERLOAD_MANAGER");

    setup->LocalServices.push_back(std::make_pair(NColumnShard::NOverload::TOverloadManagerServiceOperator::MakeServiceId(),
        TActorSetupCmd(
            NColumnShard::NOverload::TOverloadManagerServiceOperator::CreateService(countersGroup), TMailboxType::HTSwap, appData->UserPoolId)));
}

void TColumnShardServiceInitializer::InitializeFlowControlManager(TActorSystemSetup* setup, const TAppData* appData) {
    TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup =
        NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::BuildCountersGroup(appData->Counters);

    setup->LocalServices.push_back(std::make_pair(NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::MakeServiceId(NodeId),
        TActorSetupCmd(NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::CreateService(countersGroup), TMailboxType::HTSwap,
            appData->UserPoolId)));
}

void TColumnShardServiceInitializer::InitializeCompositeConveyor(TActorSystemSetup* setup, const TAppData* appData) {
    const NKikimrConfig::TCompositeConveyorConfig protoConfig = [&]() {
        NKikimrConfig::TCompositeConveyorConfig result;
        if (Config.HasCompConveyorConfig()) {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Compaction));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Compaction));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Compaction));
            protoLink.SetWeight(1);
            if (Config.GetCompConveyorConfig().HasWorkersCountDouble()) {
                protoWorkersPool.SetWorkersCount(Config.GetCompConveyorConfig().GetWorkersCountDouble());
            } else if (Config.GetCompConveyorConfig().HasWorkersCount()) {
                protoWorkersPool.SetWorkersCount(Config.GetCompConveyorConfig().GetWorkersCount());
            } else if (Config.GetCompConveyorConfig().HasDefaultFractionOfThreadsCount()) {
                protoWorkersPool.SetDefaultFractionOfThreadsCount(Config.GetCompConveyorConfig().GetDefaultFractionOfThreadsCount());
            } else {
                protoWorkersPool.SetDefaultFractionOfThreadsCount(0.33);
            }
        } else {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Compaction));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Compaction));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Compaction));
            protoLink.SetWeight(1);
            protoWorkersPool.SetDefaultFractionOfThreadsCount(0.33);
            protoWorkersPool.SetMaxBatchSize(1);
        }

        if (Config.HasInsertConveyorConfig()) {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Insert));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Insert));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Insert));
            protoLink.SetWeight(1);
            if (Config.GetInsertConveyorConfig().HasWorkersCountDouble()) {
                protoWorkersPool.SetWorkersCount(Config.GetInsertConveyorConfig().GetWorkersCountDouble());
            } else if (Config.GetInsertConveyorConfig().HasWorkersCount()) {
                protoWorkersPool.SetWorkersCount(Config.GetInsertConveyorConfig().GetWorkersCount());
            } else if (Config.GetInsertConveyorConfig().HasDefaultFractionOfThreadsCount()) {
                protoWorkersPool.SetDefaultFractionOfThreadsCount(Config.GetInsertConveyorConfig().GetDefaultFractionOfThreadsCount());
            } else {
                protoWorkersPool.SetDefaultFractionOfThreadsCount(0.2);
            }
        } else {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Insert));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Insert));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Insert));
            protoLink.SetWeight(1);
            protoWorkersPool.SetDefaultFractionOfThreadsCount(0.2);
            protoWorkersPool.SetMaxBatchSize(1);
        }
        if (Config.HasScanConveyorConfig()) {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Scan));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Scan));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Scan));
            protoLink.SetWeight(1);
            if (Config.GetScanConveyorConfig().HasWorkersCountDouble()) {
                protoWorkersPool.SetWorkersCount(Config.GetScanConveyorConfig().GetWorkersCountDouble());
            } else if (Config.GetScanConveyorConfig().HasWorkersCount()) {
                protoWorkersPool.SetWorkersCount(Config.GetScanConveyorConfig().GetWorkersCount());
            } else if (Config.GetScanConveyorConfig().HasDefaultFractionOfThreadsCount()) {
                protoWorkersPool.SetDefaultFractionOfThreadsCount(Config.GetScanConveyorConfig().GetDefaultFractionOfThreadsCount());
            } else {
                protoWorkersPool.SetDefaultFractionOfThreadsCount(0.4);
            }
        } else {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Scan));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Scan));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Scan));
            protoLink.SetWeight(1);
            protoWorkersPool.SetDefaultFractionOfThreadsCount(0.4);
        }

        {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Deduplication));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Deduplication));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Deduplication));
            protoLink.SetWeight(1);
            protoWorkersPool.SetDefaultFractionOfThreadsCount(0.3);
        }

        {
            NKikimrConfig::TCompositeConveyorConfig::TCategory& protoCategory = *result.AddCategories();
            protoCategory.SetName(::ToString(NConveyorComposite::ESpecialTaskCategory::Normalizer));
            NKikimrConfig::TCompositeConveyorConfig::TWorkersPool& protoWorkersPool = *result.AddWorkerPools();
            protoWorkersPool.SetName("WP::" + ::ToString(NConveyorComposite::ESpecialTaskCategory::Normalizer));
            NKikimrConfig::TCompositeConveyorConfig::TWorkerPoolCategoryLink& protoLink = *protoWorkersPool.AddLinks();
            protoLink.SetCategory(::ToString(NConveyorComposite::ESpecialTaskCategory::Normalizer));
            protoLink.SetWeight(1);
            protoWorkersPool.SetDefaultFractionOfThreadsCount(0.33);
        }

        if (!Config.HasCompositeConveyorConfig()) {
            return result;
        }
        auto overlaid = NConveyorComposite::NConfig::TConfig::OverlayYamlOnDefaults(result, Config.GetCompositeConveyorConfig());
        if (overlaid.IsFail()) {
            YDB_LOG_ERROR("Cannot overlay composite conveyor config",
                {"error", overlaid.GetErrorMessage()},
                {"action", "keeping synthesized composite conveyor defaults"});
            return result;
        }
        return overlaid.DetachResult();
    }();

    auto serviceConfig = NConveyorComposite::NConfig::TConfig::BuildFromProto(protoConfig);
    if (serviceConfig.IsFail()) {
        YDB_LOG_ERROR("",
            {"error", "cannot parse composite conveyor config"},
            {"action", "default_usage"},
            {"serviceConfigError", serviceConfig.GetErrorMessage()},
            {"default", NConveyorComposite::NConfig::TConfig::BuildDefault().DebugString()});
        serviceConfig = NConveyorComposite::NConfig::TConfig::BuildDefault();
    }
    YDB_LOG_VERIFY(!serviceConfig.IsFail());

    if (serviceConfig->IsEnabled()) {
        TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
        TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorGroup = tabletGroup->GetSubgroup("type", "TX_COMPOSITE_CONVEYOR");

        const auto registerService = [&](const ui32 poolId, bool useBatchPool) {
            auto poolConveyorGroup = conveyorGroup->GetSubgroup("actor_system_pool_id", ::ToString(poolId));
            auto service = NConveyorComposite::CreateService(*serviceConfig, poolConveyorGroup);
            setup->LocalServices.push_back(std::make_pair(NConveyorComposite::TServiceOperator::MakeServiceId(NodeId, useBatchPool),
                TActorSetupCmd(service, TMailboxType::HTSwap, poolId)));
        };

        registerService(appData->UserPoolId, false);
        registerService(appData->BatchPoolId, true);
    }
}

void TColumnShardServiceInitializer::InitializeScanGroupedMemoryLimiter(TActorSystemSetup* setup, const TAppData* appData) {
    NOlap::NGroupedMemoryManager::TConfig serviceConfig;
    auto& protoConfig = *Config.MutableScanGroupedMemoryLimiterConfig();
    if (protoConfig.GetCountBuckets() == 0) {
        protoConfig.SetCountBuckets(10);
    }
    Y_ABORT_UNLESS(
        serviceConfig.DeserializeFromProto(protoConfig), "invalid ScanGroupedMemoryLimiterConfig: %s", protoConfig.ShortDebugString().c_str());

    if (serviceConfig.IsEnabled()) {
        TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
        TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup = tabletGroup->GetSubgroup("type", "TX_SCAN_GROUPED_MEMORY_LIMITER");

        auto service = NOlap::NGroupedMemoryManager::TScanMemoryLimiterOperator::CreateService(serviceConfig, countersGroup);

        setup->LocalServices.push_back(std::make_pair(NOlap::NGroupedMemoryManager::TScanMemoryLimiterOperator::MakeServiceId(NodeId),
            TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
    }
}

void TColumnShardServiceInitializer::InitializeCompGroupedMemoryLimiter(TActorSystemSetup* setup, const TAppData* appData) {
    NOlap::NGroupedMemoryManager::TConfig serviceConfig;
    auto& protoConfig = *Config.MutableCompGroupedMemoryLimiterConfig();
    if (protoConfig.GetCountBuckets() == 0) {
        protoConfig.SetCountBuckets(1);
    }
    Y_ABORT_UNLESS(
        serviceConfig.DeserializeFromProto(protoConfig), "invalid CompGroupedMemoryLimiterConfig: %s", protoConfig.ShortDebugString().c_str());

    if (serviceConfig.IsEnabled()) {
        TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
        TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup = tabletGroup->GetSubgroup("type", "TX_COMP_GROUPED_MEMORY_LIMITER");

        auto service = NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::CreateService(serviceConfig, countersGroup);

        setup->LocalServices.push_back(std::make_pair(NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::MakeServiceId(NodeId),
            TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
    }
}

void TColumnShardServiceInitializer::InitializeDeduplicationGroupedMemoryLimiter(TActorSystemSetup* setup, const TAppData* appData) {
    NOlap::NGroupedMemoryManager::TConfig serviceConfig;
    auto& protoConfig = *Config.MutableDeduplicationGroupedMemoryLimiterConfig();
    if (protoConfig.GetCountBuckets() == 0) {
        protoConfig.SetCountBuckets(1);
    }
    Y_ABORT_UNLESS(serviceConfig.DeserializeFromProto(protoConfig), "invalid DeduplicationGroupedMemoryLimiterConfig: %s",
        protoConfig.ShortDebugString().c_str());

    if (serviceConfig.IsEnabled()) {
        TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
        TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup = tabletGroup->GetSubgroup("type", "TX_DEDU_GROUPED_MEMORY_LIMITER");

        auto service = NOlap::NGroupedMemoryManager::TDeduplicationMemoryLimiterOperator::CreateService(serviceConfig, countersGroup);

        setup->LocalServices.push_back(std::make_pair(NOlap::NGroupedMemoryManager::TDeduplicationMemoryLimiterOperator::MakeServiceId(NodeId),
            TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
    }
}

void TColumnShardServiceInitializer::InitializeCompDiskLimiter(TActorSystemSetup* setup, const TAppData* appData) {
    NLimiter::TConfig serviceConfig;
    Y_ABORT_UNLESS(serviceConfig.DeserializeFromProto<NLimiter::TCompDiskLimiterPolicy>(Config.GetCompDiskLimiterConfig()));

    if (serviceConfig.IsEnabled()) {
        TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
        TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup = tabletGroup->GetSubgroup("type", "TX_COMP_DISK_LIMITER");

        auto service = NLimiter::CreateService<NLimiter::TCompDiskLimiterPolicy>(serviceConfig, countersGroup);

        setup->LocalServices.push_back(std::make_pair(
            NLimiter::TCompDiskOperator::MakeServiceId(NodeId), TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
    }
}

void TColumnShardServiceInitializer::InitializeCompPriorities(TActorSystemSetup* setup, const TAppData* appData) {
    NPrioritiesQueue::TConfig serviceConfig;
    if (Config.HasCompPrioritiesConfig()) {
        Y_ABORT_UNLESS(serviceConfig.DeserializeFromProto(Config.GetCompPrioritiesConfig()));
    }

    if (serviceConfig.IsEnabled()) {
        TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
        TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorGroup = tabletGroup->GetSubgroup("type", "TX_COMP_PRIORITIES");

        auto service = NPrioritiesQueue::CreateService<NPrioritiesQueue::TCompConveyorPolicy>(serviceConfig, conveyorGroup);

        setup->LocalServices.push_back(std::make_pair(
            NPrioritiesQueue::TCompServiceOperator::MakeServiceId(NodeId), TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
    }
}

}   // namespace

TIntrusivePtr<IServiceInitializer> CreateColumnShardServiceInitializer(const TServiceInitializerContext& context) {
    return new TColumnShardServiceInitializer(context);
}

}   // namespace NKikimr
