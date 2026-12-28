#include <ydb/core/base/appdata.h>
#include <ydb/core/driver_lib/columnshard/init/initializers.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/columnshard/blob_cache.h>
#include <ydb/core/tx/columnshard/column_fetching/cache_policy.h>
#include <ydb/core/tx/columnshard/data_accessor/cache_policy/policy.h>
#include <ydb/core/tx/columnshard/flow_control_manager/flow_control_manager_service.h>
#include <ydb/core/tx/columnshard/overload_manager/overload_manager_service.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/core/tx/general_cache/usage/service.h>
#include <ydb/core/tx/limiter/grouped_memory/usage/service.h>
#include <ydb/core/tx/priorities/usage/service.h>

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/library/slide_limiter/usage/service.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/hash_set.h>

namespace NKikimr {
namespace {

struct TFixture {
    static constexpr ui32 NodeId = 42;
    TAppData AppData{ 1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr };
    NKikimrConfig::TAppConfig Config;
    TBasicKikimrServicesMask ServicesMask;

    TFixture() {
        AppData.Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        ServicesMask.DisableAll();
    }

    TIntrusivePtr<IServiceInitializer> CreateInitializer() {
        return CreateColumnShardServiceInitializer({ Config, ServicesMask, NodeId, &AppData, {} });
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TColumnShardInitializerTest) {
    Y_UNIT_TEST(RegistersColumnShardAndPreservesOtherTablets) {
        TFixture fixture;
        TLocalConfig local;
        local.TabletClassInfo[TTabletTypes::DataShard].Priority = 42;
        TServiceInitializersList initializers;
        initializers.AddServiceInitializer(fixture.CreateInitializer());
        initializers.RegisterTablets(&local, &fixture.AppData);

        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.size(), 2);
        const auto& columnShard = local.TabletClassInfo.at(TTabletTypes::ColumnShard);
        UNIT_ASSERT(columnShard.SetupInfo);
        UNIT_ASSERT(!columnShard.MaxCount.has_value());
        UNIT_ASSERT_VALUES_EQUAL(columnShard.Priority, 0);
        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.at(TTabletTypes::DataShard).Priority, 42);
    }

    Y_UNIT_TEST(ServiceFlagsSelectServicesIndependently) {
        using TMetadataPolicy = NOlap::NGeneralCache::TPortionsMetadataCachePolicy;
        using TColumnDataPolicy = NOlap::NGeneralCache::TColumnDataCachePolicy;
        for (ui32 flags = 0; flags < 256; ++flags) {
            TFixture fixture;
            auto& mask = fixture.ServicesMask;
            mask.EnableBlobCache = flags & 1;
            mask.EnableGeneralCachePortionsMetadata = flags & 2;
            mask.EnableGeneralCacheColumnData = flags & 4;
            mask.EnableOverloadManager = flags & 8;
            mask.EnableCsFlowControlManager = flags & 16;
            mask.EnableCompConveyor = flags & 32;
            mask.EnableInsertConveyor = flags & 64;
            mask.EnableScanConveyor = flags & 128;
            THashSet<NActors::TActorId> expectedIds;
            if (mask.EnableBlobCache) {
                expectedIds.insert(NBlobCache::MakeBlobCacheServiceId());
            }
            if (mask.EnableGeneralCachePortionsMetadata) {
                expectedIds.insert(NGeneralCache::TServiceOperator<TMetadataPolicy>::MakeServiceId(TFixture::NodeId));
            }
            if (mask.EnableGeneralCacheColumnData) {
                expectedIds.insert(NGeneralCache::TServiceOperator<TColumnDataPolicy>::MakeServiceId(TFixture::NodeId));
            }
            if (mask.EnableOverloadManager) {
                expectedIds.insert(NColumnShard::NOverload::TOverloadManagerServiceOperator::MakeServiceId());
            }
            if (mask.EnableCsFlowControlManager) {
                expectedIds.insert(NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::MakeServiceId(TFixture::NodeId));
            }

            if (mask.EnableCompConveyor || mask.EnableInsertConveyor || mask.EnableScanConveyor) {
                expectedIds.insert(NConveyorComposite::TServiceOperator::MakeServiceId(TFixture::NodeId, false));
                expectedIds.insert(NConveyorComposite::TServiceOperator::MakeServiceId(TFixture::NodeId, true));
            }

            NActors::TActorSystemSetup setup;
            fixture.CreateInitializer()->InitializeServices(&setup, &fixture.AppData);
            UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), expectedIds.size());
            for (const auto& [id, command] : setup.LocalServices) {
                UNIT_ASSERT(command.Actor);
                UNIT_ASSERT_VALUES_EQUAL(expectedIds.erase(id), 1);
                UNIT_ASSERT_VALUES_EQUAL(command.PoolId, id == NConveyorComposite::TServiceOperator::MakeServiceId(TFixture::NodeId, true)
                                                             ? fixture.AppData.BatchPoolId
                                                             : fixture.AppData.UserPoolId);
                UNIT_ASSERT_VALUES_EQUAL(command.MailboxType,
                    id == NBlobCache::MakeBlobCacheServiceId() ? NActors::TMailboxType::ReadAsFilled : NActors::TMailboxType::HTSwap);
            }
            UNIT_ASSERT(expectedIds.empty());
        }
    }

    Y_UNIT_TEST(ResourceServiceFlagsSelectServicesIndependently) {
        for (ui32 flags = 0; flags < 8; ++flags) {
            TFixture fixture;
            auto& mask = fixture.ServicesMask;
            mask.EnableGroupedMemoryLimiter = flags & 1;
            mask.EnableCompDiskLimiter = flags & 2;
            mask.EnableCompPriorities = flags & 4;
            THashSet<NActors::TActorId> expectedIds;
            if (mask.EnableGroupedMemoryLimiter) {
                expectedIds.insert(NOlap::NGroupedMemoryManager::TScanMemoryLimiterOperator::MakeServiceId(TFixture::NodeId));
                expectedIds.insert(NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::MakeServiceId(TFixture::NodeId));
                expectedIds.insert(NOlap::NGroupedMemoryManager::TDeduplicationMemoryLimiterOperator::MakeServiceId(TFixture::NodeId));
            }
            if (mask.EnableCompDiskLimiter) {
                expectedIds.insert(NLimiter::TCompDiskOperator::MakeServiceId(TFixture::NodeId));
            }
            if (mask.EnableCompPriorities) {
                expectedIds.insert(NPrioritiesQueue::TCompServiceOperator::MakeServiceId(TFixture::NodeId));
            }

            NActors::TActorSystemSetup setup;
            fixture.CreateInitializer()->InitializeServices(&setup, &fixture.AppData);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Config.HasScanGroupedMemoryLimiterConfig(), mask.EnableGroupedMemoryLimiter);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Config.HasCompGroupedMemoryLimiterConfig(), mask.EnableGroupedMemoryLimiter);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Config.HasDeduplicationGroupedMemoryLimiterConfig(), mask.EnableGroupedMemoryLimiter);
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Config.GetScanGroupedMemoryLimiterConfig().GetCountBuckets(), mask.EnableGroupedMemoryLimiter ? 10 : 0);
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Config.GetCompGroupedMemoryLimiterConfig().GetCountBuckets(), mask.EnableGroupedMemoryLimiter ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(
                fixture.Config.GetDeduplicationGroupedMemoryLimiterConfig().GetCountBuckets(), mask.EnableGroupedMemoryLimiter ? 1 : 0);
            UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), expectedIds.size());
            for (const auto& [id, command] : setup.LocalServices) {
                UNIT_ASSERT(command.Actor);
                UNIT_ASSERT_VALUES_EQUAL(expectedIds.erase(id), 1);
                UNIT_ASSERT_VALUES_EQUAL(command.PoolId, fixture.AppData.UserPoolId);
                UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::HTSwap);
            }
            UNIT_ASSERT(expectedIds.empty());
        }
    }

    Y_UNIT_TEST(ResourceServiceConfigsOverrideDefaults) {
        for (const bool enabled : { false, true }) {
            for (const ui64 countBuckets : { 0, 3 }) {
                TFixture fixture;
                fixture.ServicesMask.EnableGroupedMemoryLimiter = true;
                fixture.ServicesMask.EnableCompDiskLimiter = true;
                fixture.ServicesMask.EnableCompPriorities = true;
                for (auto* config :
                    { fixture.Config.MutableScanGroupedMemoryLimiterConfig(), fixture.Config.MutableCompGroupedMemoryLimiterConfig(),
                        fixture.Config.MutableDeduplicationGroupedMemoryLimiterConfig() }) {
                    config->SetEnabled(enabled);
                    config->SetCountBuckets(countBuckets);
                }
                fixture.Config.MutableCompDiskLimiterConfig()->SetEnabled(enabled);
                fixture.Config.MutableCompPrioritiesConfig()->SetEnabled(enabled);

                NActors::TActorSystemSetup setup;
                fixture.CreateInitializer()->InitializeServices(&setup, &fixture.AppData);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Config.GetScanGroupedMemoryLimiterConfig().GetCountBuckets(), countBuckets ? countBuckets : 10);
                UNIT_ASSERT_VALUES_EQUAL(fixture.Config.GetCompGroupedMemoryLimiterConfig().GetCountBuckets(), countBuckets ? countBuckets : 1);
                UNIT_ASSERT_VALUES_EQUAL(
                    fixture.Config.GetDeduplicationGroupedMemoryLimiterConfig().GetCountBuckets(), countBuckets ? countBuckets : 1);
                UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), enabled ? 5 : 0);
                if (enabled) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        NOlap::NGroupedMemoryManager::TScanMemoryLimiterOperator::GetCountBuckets(), countBuckets ? countBuckets : 10);
                    UNIT_ASSERT_VALUES_EQUAL(
                        NOlap::NGroupedMemoryManager::TCompMemoryLimiterOperator::GetCountBuckets(), countBuckets ? countBuckets : 1);
                    UNIT_ASSERT_VALUES_EQUAL(
                        NOlap::NGroupedMemoryManager::TDeduplicationMemoryLimiterOperator::GetCountBuckets(), countBuckets ? countBuckets : 1);
                }
            }
        }
    }

    Y_UNIT_TEST(DisabledCompositeConfigDoesNotDisableFlowControl) {
        TFixture fixture;
        fixture.ServicesMask.EnableCompConveyor = true;
        fixture.ServicesMask.EnableCsFlowControlManager = true;
        fixture.Config.MutableCompositeConveyorConfig()->SetEnabled(false);
        NActors::TActorSystemSetup setup;
        fixture.CreateInitializer()->InitializeServices(&setup, &fixture.AppData);
        UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), 1);
        const auto& [id, command] = setup.LocalServices.front();
        UNIT_ASSERT_VALUES_EQUAL(id, NColumnShard::NFlowControl::TFlowControlManagerServiceOperator::MakeServiceId(TFixture::NodeId));
        UNIT_ASSERT(command.Actor);
        UNIT_ASSERT_VALUES_EQUAL(command.PoolId, fixture.AppData.UserPoolId);
        UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::HTSwap);
    }
}   // Y_UNIT_TEST_SUITE(TColumnShardInitializerTest)

}   // namespace NKikimr
