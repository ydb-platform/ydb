#include <ydb/core/driver_lib/conveyor/init/initializers.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/driver_lib/service_initializer/factory.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/conveyor_composite/usage/service.h>
#include <ydb/library/actors/core/actorsystem.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash_set.h>

namespace NKikimr {
    namespace {

        struct TFixture {
            static constexpr ui32 NodeId = 42;
            TAppData AppData{1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr};
            NKikimrConfig::TAppConfig Config;
            TBasicKikimrServicesMask ServicesMask;

            TFixture() {
                AppData.Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
                ServicesMask.DisableAll();
            }

            TIntrusivePtr<IServiceInitializer> CreateInitializer() {
                return CreateConveyorServiceInitializer({Config, ServicesMask, NodeId, &AppData, {}});
            }
        };

    } // namespace

    Y_UNIT_TEST_SUITE(TConveyorInitializerTest) {
        Y_UNIT_TEST(AnyConveyorFlagRegistersBothExecutorPools) {
            for (ui32 flags = 0; flags < 8; ++flags) {
                TFixture fixture;
                fixture.ServicesMask.EnableCompConveyor = flags & 1;
                fixture.ServicesMask.EnableInsertConveyor = flags & 2;
                fixture.ServicesMask.EnableScanConveyor = flags & 4;
                auto initializer = fixture.CreateInitializer();
                UNIT_ASSERT_VALUES_EQUAL(bool(initializer), flags != 0);
                if (!initializer) {
                    continue;
                }

                NActors::TActorSystemSetup setup;
                initializer->InitializeServices(&setup, &fixture.AppData);
                THashSet<NActors::TActorId> expectedIds{
                    NConveyorComposite::TServiceOperator::MakeServiceId(TFixture::NodeId, false),
                    NConveyorComposite::TServiceOperator::MakeServiceId(TFixture::NodeId, true),
                };
                UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), expectedIds.size());
                for (const auto& [id, command] : setup.LocalServices) {
                    UNIT_ASSERT(command.Actor);
                    UNIT_ASSERT_VALUES_EQUAL(expectedIds.erase(id), 1);
                    UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::HTSwap);
                    UNIT_ASSERT_VALUES_EQUAL(command.PoolId,
                                             id == NConveyorComposite::TServiceOperator::MakeServiceId(TFixture::NodeId, true)
                                                 ? fixture.AppData.BatchPoolId
                                                 : fixture.AppData.UserPoolId);
                }
                UNIT_ASSERT(expectedIds.empty());
            }
        }

        Y_UNIT_TEST(DisabledCompositeConfigDoesNotRegisterServices) {
            TFixture fixture;
            fixture.ServicesMask.EnableCompConveyor = true;
            fixture.Config.MutableCompositeConveyorConfig()->SetEnabled(false);
            auto initializer = fixture.CreateInitializer();
            UNIT_ASSERT(initializer);
            NActors::TActorSystemSetup setup;
            initializer->InitializeServices(&setup, &fixture.AppData);
            UNIT_ASSERT(setup.LocalServices.empty());
        }
    } // Y_UNIT_TEST_SUITE(TConveyorInitializerTest)

} // namespace NKikimr
