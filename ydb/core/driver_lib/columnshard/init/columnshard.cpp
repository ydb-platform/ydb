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
#include <ydb/core/tx/general_cache/service/service.h>
#include <ydb/core/tx/general_cache/usage/service.h>

#include <ydb/library/actors/core/actorsystem.h>

namespace NKikimr {
    namespace {

        using namespace NActors;

        class TColumnShardServiceInitializer final: public IServiceInitializer {
            const NKikimrConfig::TAppConfig& Config;
            const TBasicKikimrServicesMask ServicesMask;
            const ui32 NodeId;

            void InitializeBlobCache(TActorSystemSetup* setup, const TAppData* appData);
            void InitializePortionsMetadataCache(TActorSystemSetup* setup, const TAppData* appData);
            void InitializeColumnDataCache(TActorSystemSetup* setup, const TAppData* appData);
            void InitializeOverloadManager(TActorSystemSetup* setup, const TAppData* appData);
            void InitializeFlowControlManager(TActorSystemSetup* setup, const TAppData* appData);

        public:
            explicit TColumnShardServiceInitializer(const TServiceInitializerContext& context)
                : Config(context.AppConfig)
                , ServicesMask(context.ServicesMask)
                , NodeId(context.NodeId)
            {
            }

            void RegisterTablets(TLocalConfig* localConfig, const TAppData* appData) override {
                localConfig->TabletClassInfo.emplace(TTabletTypes::ColumnShard,
                                                     new TTabletSetupInfo(&CreateColumnShard, TMailboxType::ReadAsFilled, appData->UserPoolId,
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
            const auto serviceConfig = NOlap::NGeneralCache::BuildCacheConfig("portions metadata cache", Config.GetPortionsMetadataCache(),
                                                                              appData->FeatureFlags.GetEnableCsGeneralCacheConsumerWeights(), true);

            TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
            TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorGroup = tabletGroup->GetSubgroup("type", "TX_GENERAL_CACHE_PORTIONS_METADATA");

            auto service = NGeneralCache::CreateService<NOlap::NGeneralCache::TPortionsMetadataCachePolicy>(serviceConfig, conveyorGroup);

            setup->LocalServices.push_back(
                std::make_pair(NGeneralCache::TServiceOperator<NOlap::NGeneralCache::TPortionsMetadataCachePolicy>::MakeServiceId(NodeId),
                               TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
        }

        void TColumnShardServiceInitializer::InitializeColumnDataCache(TActorSystemSetup* setup, const TAppData* appData) {
            const auto serviceConfig = NOlap::NGeneralCache::BuildCacheConfig("column data cache", Config.GetColumnDataCache(),
                                                                              appData->FeatureFlags.GetEnableCsGeneralCacheConsumerWeights(), false);

            TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
            TIntrusivePtr<::NMonitoring::TDynamicCounters> conveyorGroup = tabletGroup->GetSubgroup("type", "TX_GENERAL_CACHE_COLUMN_DATA");

            auto service = NGeneralCache::CreateService<NOlap::NGeneralCache::TColumnDataCachePolicy>(serviceConfig, conveyorGroup);

            setup->LocalServices.push_back(
                std::make_pair(NGeneralCache::TServiceOperator<NOlap::NGeneralCache::TColumnDataCachePolicy>::MakeServiceId(NodeId),
                               TActorSetupCmd(service, TMailboxType::HTSwap, appData->UserPoolId)));
        }

        void TColumnShardServiceInitializer::InitializeOverloadManager(TActorSystemSetup* setup, const TAppData* appData) {
            TIntrusivePtr<::NMonitoring::TDynamicCounters> tabletGroup = GetServiceCounters(appData->Counters, "tablets");
            TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup = tabletGroup->GetSubgroup("type", "CS_OVERLOAD_MANAGER");

            setup->LocalServices.push_back(std::make_pair(NColumnShard::NOverload::TOverloadManagerServiceOperator::MakeServiceId(),
                                                          TActorSetupCmd(NColumnShard::NOverload::TOverloadManagerServiceOperator::CreateService(countersGroup), TMailboxType::HTSwap, appData->UserPoolId)));
        }

        void TColumnShardServiceInitializer::InitializeFlowControlManager(TActorSystemSetup* setup, const TAppData* appData) {
            TIntrusivePtr<::NMonitoring::TDynamicCounters> countersGroup =
                NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::BuildCountersGroup(appData->Counters);

            setup->LocalServices.push_back(std::make_pair(NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::MakeServiceId(NodeId),
                                                          TActorSetupCmd(NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::CreateService(countersGroup), TMailboxType::HTSwap, appData->UserPoolId)));
        }

    } // namespace

    TIntrusivePtr<IServiceInitializer> CreateColumnShardServiceInitializer(const TServiceInitializerContext& context) {
        return new TColumnShardServiceInitializer(context);
    }

} // namespace NKikimr
