#include "initializers.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/conveyor_composite/common/config/config.h>
#include <ydb/core/tx/conveyor_composite/service/service.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr {
    namespace {

        class TCompositeConveyorInitializer final: public IServiceInitializer {
            const NKikimrConfig::TAppConfig& Config;
            const ui32 NodeId;

        public:
            explicit TCompositeConveyorInitializer(const TServiceInitializerContext& context)
                : Config(context.AppConfig)
                , NodeId(context.NodeId)
            {
            }

            void InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) override;
        };

        void TCompositeConveyorInitializer::InitializeServices(NActors::TActorSystemSetup* setup, const TAppData* appData) {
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
                    setup->LocalServices.push_back(std::make_pair(
                        NConveyorComposite::TServiceOperator::MakeServiceId(NodeId, useBatchPool),
                        TActorSetupCmd(service, TMailboxType::HTSwap, poolId)));
                };

                registerService(appData->UserPoolId, false);
                registerService(appData->BatchPoolId, true);
            }
        }

    } // namespace

    TIntrusivePtr<IServiceInitializer> CreateConveyorServiceInitializer(const TServiceInitializerContext& context) {
        if (!context.ServicesMask.EnableCompConveyor &&
            !context.ServicesMask.EnableInsertConveyor &&
            !context.ServicesMask.EnableScanConveyor)
        {
            return nullptr;
        }
        return new TCompositeConveyorInitializer(context);
    }

} // namespace NKikimr
