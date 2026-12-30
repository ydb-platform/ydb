#include <ydb/core/base/appdata.h>
#include <ydb/core/base/services/blobstorage_service_id.h>
#include <ydb/core/driver_lib/load_test/init/initializers.h>
#include <ydb/core/driver_lib/service_initializer/factory.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/library/actors/core/actorsystem.h>

#include <library/cpp/testing/unittest/registar.h>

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
        return CreateLoadTestServiceInitializer({ Config, ServicesMask, NodeId, &AppData, {} });
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TLoadTestInitializerTest) {
    Y_UNIT_TEST(ServiceFlagControlsLoadActorCreation) {
        for (const bool enabled : { false, true }) {
            TFixture fixture;
            fixture.ServicesMask.EnableLoadService = enabled;
            NActors::TActorSystemSetup setup;
            fixture.CreateInitializer()->InitializeServices(&setup, &fixture.AppData);
            UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), enabled ? 1 : 0);
            if (enabled) {
                const auto& [id, command] = setup.LocalServices.front();
                UNIT_ASSERT_VALUES_EQUAL(id, MakeLoadServiceID(TFixture::NodeId));
                UNIT_ASSERT(command.Actor);
                UNIT_ASSERT_VALUES_EQUAL(command.PoolId, fixture.AppData.UserPoolId);
                UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::HTSwap);
            }
        }
    }

    Y_UNIT_TEST(DisabledLoadServiceStillRegistersTabletAndPreservesOtherTablets) {
        TFixture fixture;
        TLocalConfig local;
        local.TabletClassInfo[TTabletTypes::DataShard].Priority = 42;
        TServiceInitializersList initializers;
        initializers.AddServiceInitializer(fixture.CreateInitializer());
        initializers.RegisterTablets(&local, &fixture.AppData);
        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.size(), 2);
        UNIT_ASSERT(local.TabletClassInfo.at(TTabletTypes::NbsLoadTablet).SetupInfo);
        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.at(TTabletTypes::DataShard).Priority, 42);
    }
}

}   // namespace NKikimr
