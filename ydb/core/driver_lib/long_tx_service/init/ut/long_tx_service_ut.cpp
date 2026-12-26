#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/driver_lib/long_tx_service/init/initializers.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/tx/long_tx_service/public/events.h>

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
        return CreateLongTxServiceInitializer({ Config, ServicesMask, NodeId, &AppData, {} });
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TLongTxServiceInitializerTest) {
    Y_UNIT_TEST(DisabledServiceIsNotRegistered) {
        TFixture fixture;
        fixture.ServicesMask.EnableTxProxy = true;
        UNIT_ASSERT(!fixture.CreateInitializer());
    }

    Y_UNIT_TEST(EnabledServicePreservesRegistrationAndCounters) {
        TFixture fixture;
        fixture.ServicesMask.EnableLongTxService = true;
        auto initializer = fixture.CreateInitializer();
        UNIT_ASSERT(initializer);

        NActors::TActorSystemSetup setup;
        initializer->InitializeServices(&setup, &fixture.AppData);
        UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), 1);
        const auto& [id, command] = setup.LocalServices.front();
        UNIT_ASSERT_VALUES_EQUAL(id, NLongTxService::MakeLongTxServiceID(TFixture::NodeId));
        UNIT_ASSERT(command.Actor);
        UNIT_ASSERT_VALUES_EQUAL(command.PoolId, fixture.AppData.UserPoolId);
        UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::ReadAsFilled);

        auto tabletGroup = GetServiceCounters(fixture.AppData.Counters, "tablets");
        auto longTxGroup = tabletGroup->FindSubgroup("type", "LONG_TX");
        UNIT_ASSERT(longTxGroup);
        UNIT_ASSERT(longTxGroup->FindCounter("AcquireReadSnapshotInRequests"));
    }
}

}   // namespace NKikimr
