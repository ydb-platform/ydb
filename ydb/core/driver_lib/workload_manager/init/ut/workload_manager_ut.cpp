#include <ydb/core/driver_lib/workload_manager/init/initializers.h>
#include <ydb/core/driver_lib/service_initializer/factory.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/services/workload_manager/actors/resource_pool_registry.h>
#include <ydb/services/workload_manager/actors/workload_manager_state_actor.h>
#include <ydb/services/workload_manager/service/service.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash_set.h>

namespace NKikimr {
    namespace {

        struct TFixture {
            NKikimrConfig::TAppConfig Config;
            TBasicKikimrServicesMask ServicesMask;

            TIntrusivePtr<IServiceInitializer> CreateInitializer(ui32 nodeId, TAppData* appData) {
                return CreateWorkloadManagerServiceInitializer({Config, ServicesMask, nodeId, appData, {}});
            }
        };

    } // namespace

    Y_UNIT_TEST_SUITE(TWorkloadManagerInitializerTest) {
        Y_UNIT_TEST(GatewaysAreIndependentAndSurviveServiceInitializer) {
            TAppData first{1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr};
            TAppData second{1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr};
            TFixture fixture;
            auto firstServices = fixture.CreateInitializer(1, &first);
            auto secondServices = fixture.CreateInitializer(2, &second);
            UNIT_ASSERT(first.WorkloadManagerGateway);
            UNIT_ASSERT(second.WorkloadManagerGateway);
            UNIT_ASSERT(first.WorkloadManagerGateway != second.WorkloadManagerGateway);
            std::weak_ptr<NWorkloadManager::IGateway> gateway = first.WorkloadManagerGateway;
            firstServices.Reset();
            UNIT_ASSERT(!gateway.expired());
            first.WorkloadManagerGateway.reset();
            UNIT_ASSERT(gateway.expired());
        }

        Y_UNIT_TEST(RegistersAllServicesWithNodeIdAndUserPool) {
            TFixture fixture;
            constexpr ui32 nodeId = 42;
            TAppData appData{1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr};
            appData.Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            TServiceInitializersList services;
            services.AddServiceInitializer(fixture.CreateInitializer(nodeId, &appData));
            NActors::TActorSystemSetup setup;
            services.InitializeServices(&setup, &appData);
            UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), 3);
            THashSet<NActors::TActorId> ids;
            for (const auto& [id, command] : setup.LocalServices) {
                UNIT_ASSERT(command.Actor);
                UNIT_ASSERT_VALUES_EQUAL(command.PoolId, appData.UserPoolId);
                UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::HTSwap);
                UNIT_ASSERT(ids.insert(id).second);
            }
            UNIT_ASSERT(ids.contains(NWorkloadManager::MakeWorkloadManagerStateActorId(nodeId)));
            UNIT_ASSERT(ids.contains(NWorkloadManager::MakeResourcePoolRegistryId(nodeId)));
            UNIT_ASSERT(ids.contains(NWorkloadManager::MakeServiceId(nodeId)));
        }

        Y_UNIT_TEST(DisabledServicesStillPrepareGateway) {
            TFixture fixture;
            fixture.ServicesMask.EnableWorkloadManagerService = false;
            TAppData appData{1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr};
            UNIT_ASSERT(!fixture.CreateInitializer(42, &appData));
            UNIT_ASSERT(appData.WorkloadManagerGateway);
        }
    } // Y_UNIT_TEST_SUITE(TWorkloadManagerInitializerTest)

} // namespace NKikimr
