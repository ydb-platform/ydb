#include <ydb/core/driver_lib/kqp/init/initializers.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/domain.h>
#include <ydb/core/driver_lib/service_initializer/factory.h>
#include <ydb/core/driver_lib/workload_manager/init/initializers.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/common/warmup/warmup.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/services/scheme_secret/service.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/yexception.h>

namespace NKikimr {
    namespace {

        struct TFixture: IGlobalObjectStorage {
            static constexpr ui32 NodeId = 42;
            NKikimrConfig::TAppConfig Config;
            TBasicKikimrServicesMask ServicesMask;
            TAppData AppData{0, 0, 7, 0, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr};
            std::vector<std::shared_ptr<void>> GlobalObjects;
            NActors::TActorSystemSetup ActorSetup;

            TFixture() {
                AppData.Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
                AppData.DomainsInfo = MakeIntrusive<TDomainsInfo>();
                AppData.DomainsInfo->AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("Root").Release());
                AppData.TenantName = "/Root";
                AppData.FeatureFlags.SetEnableScriptExecutionOperations(false);
            }

            TServiceInitializerContext Context() {
                return {Config, ServicesMask, NodeId, &AppData, {}, this, {}, NActors::TActorId(NodeId, "grpcmanager")};
            }

            void InitializeServices() {
                TServiceInitializersList initializers;
                if (auto initializer = CreateKqpServiceInitializer(Context())) {
                    initializers.AddServiceInitializer(std::move(initializer));
                }
                initializers.InitializeServices(&ActorSetup, &AppData);
            }

            void AddGlobalObject(std::shared_ptr<void> object) override {
                GlobalObjects.push_back(std::move(object));
            }

            void CheckService(NActors::TActorId id) {
                size_t count = 0;
                for (const auto& [serviceId, command] : ActorSetup.LocalServices) {
                    if (serviceId == id) {
                        ++count;
                        UNIT_ASSERT(command.Actor);
                        UNIT_ASSERT_VALUES_EQUAL(command.PoolId, AppData.UserPoolId);
                        UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::HTSwap);
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(count, 1);
            }
        };

    } // namespace

    Y_UNIT_TEST_SUITE(TKqpInitializersTest) {
        Y_UNIT_TEST(DisabledKqpDoesNotRegisterServices) {
            TFixture fixture;
            fixture.Config.MutableKQPConfig()->SetEnable(false);
            auto context = fixture.Context();
            context.GlobalObjects = nullptr;
            UNIT_ASSERT(!CreateKqpServiceInitializer(context));
            fixture.InitializeServices();
            UNIT_ASSERT(fixture.ActorSetup.LocalServices.empty());
            UNIT_ASSERT(fixture.GlobalObjects.empty());
        }

        Y_UNIT_TEST(ServiceMaskCanDisableKqp) {
            TFixture fixture;
            fixture.ServicesMask.EnableKqp = false;
            auto context = fixture.Context();
            context.GlobalObjects = nullptr;
            UNIT_ASSERT(!CreateKqpServiceInitializer(context));
            fixture.InitializeServices();
            UNIT_ASSERT(fixture.ActorSetup.LocalServices.empty());
            UNIT_ASSERT(fixture.GlobalObjects.empty());
        }

        Y_UNIT_TEST(EnabledRequiresGlobalObjectStorage) {
            TFixture fixture;
            const TServiceInitializerContext context{
                fixture.Config, fixture.ServicesMask, TFixture::NodeId, &fixture.AppData, {}};
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                CreateKqpServiceInitializer(context), yexception,
                "Global object storage is required for KQP");
        }

        Y_UNIT_TEST(WorkloadManagerAndKqpSupportEitherFactoryOrder) {
            for (bool workloadManagerFirst : {false, true}) {
                for (bool enableWorkloadManager : {false, true}) {
                    TFixture fixture;
                    fixture.ServicesMask.EnableWorkloadManagerService = enableWorkloadManager;
                    TServiceInitializersList initializers;
                    TServiceInitializersFactory factories[] = {
                        CreateKqpServiceInitializer,
                        CreateWorkloadManagerServiceInitializer,
                    };
                    if (workloadManagerFirst) {
                        std::swap(factories[0], factories[1]);
                    }
                    for (const auto& factory : factories) {
                        if (auto initializer = factory(fixture.Context())) {
                            initializers.AddServiceInitializer(std::move(initializer));
                        }
                    }
                    UNIT_ASSERT(fixture.AppData.WorkloadManagerGateway);
                    initializers.InitializeServices(&fixture.ActorSetup, &fixture.AppData);
                    UNIT_ASSERT_VALUES_EQUAL(fixture.ActorSetup.LocalServices.size(), enableWorkloadManager ? 5 : 3);
                    fixture.CheckService(NKqp::MakeKqpProxyID(TFixture::NodeId));
                }
            }
        }

        Y_UNIT_TEST(RootDomainRegistersServicesWithoutWarmup) {
            TFixture fixture;
            fixture.Config.MutableTableServiceConfig()->SetEnableCompileCacheWarmup(true);
            fixture.InitializeServices();
            UNIT_ASSERT_VALUES_EQUAL(fixture.ActorSetup.LocalServices.size(), 3);
            fixture.CheckService(NKqp::MakeKqpRmServiceID(TFixture::NodeId));
            fixture.CheckService(NKqp::MakeKqpProxyID(TFixture::NodeId));
            fixture.CheckService(NSecret::MakeDescribeSchemaSecretServiceId(TFixture::NodeId));
            UNIT_ASSERT_VALUES_EQUAL(fixture.GlobalObjects.size(), 1);
        }

        Y_UNIT_TEST(TenantRegistersWarmupActor) {
            TFixture fixture;
            fixture.AppData.TenantName = "/Root/database";
            fixture.Config.MutableTableServiceConfig()->SetEnableCompileCacheWarmup(true);
            fixture.InitializeServices();
            UNIT_ASSERT_VALUES_EQUAL(fixture.ActorSetup.LocalServices.size(), 4);
            fixture.CheckService(NKqp::MakeKqpWarmupActorId(TFixture::NodeId));
        }

        Y_UNIT_TEST(InitializesComputeScheduler) {
            TFixture fixture;
            UNIT_ASSERT(!fixture.AppData.KqpComputeScheduler);
            TAppDataInitializersList initializers;
            initializers.AddAppDataInitializer(CreateKqpAppDataInitializer({fixture.Config}));
            initializers.Initialize(&fixture.AppData);
            UNIT_ASSERT(fixture.AppData.KqpComputeScheduler);
        }
    } // Y_UNIT_TEST_SUITE(TKqpInitializersTest)

} // namespace NKikimr
