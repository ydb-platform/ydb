#include <ydb/core/base/appdata.h>
#include <ydb/core/driver_lib/http_proxy/init/initializers.h>
#include <ydb/core/http_proxy/auth_factory.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/library/actors/core/actorsystem.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace {

class TAuthFactory final: public NHttpProxy::IAuthFactory {
public:
    void Initialize(NActors::TActorSystemSetup::TLocalServices& services, const TAppData& appData, const THttpConfig& config,
        const NKikimrConfig::TGRpcConfig& grpcConfig) override {
        ++InitializeCalls;
        Services = &services;
        AppData = &appData;
        HttpConfig = config;
        GrpcConfig = grpcConfig;
    }

    NActors::IActor* CreateAuthActor(NActors::TActorId, NHttpProxy::THttpRequestContext&, THolder<NSQS::TAwsRequestSignV4>&&) const override {
        return nullptr;
    }

public:
    size_t InitializeCalls = 0;
    NActors::TActorSystemSetup::TLocalServices* Services = nullptr;
    const TAppData* AppData = nullptr;
    THttpConfig HttpConfig;
    NKikimrConfig::TGRpcConfig GrpcConfig;
};

struct TFixture {
    TAuthFactory AuthFactory;
    TAppData AppData{ 1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr };
    NKikimrConfig::TAppConfig Config;
    TBasicKikimrServicesMask ServicesMask;

    TFixture() {
        ServicesMask.DisableAll();
        AppData.DataStreamsAuthFactory = &AuthFactory;
    }

    TIntrusivePtr<IServiceInitializer> CreateInitializer() {
        return CreateHttpProxyServiceInitializer({ Config, ServicesMask, 42, &AppData, {} });
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(THttpProxyInitializerTest) {
    Y_UNIT_TEST(DisabledServiceNeedsNoAuthFactory) {
        TFixture fixture;
        fixture.AppData.DataStreamsAuthFactory = nullptr;
        fixture.Config.MutableHttpProxyConfig()->SetEnabled(true);
        UNIT_ASSERT(!fixture.CreateInitializer());
    }

    Y_UNIT_TEST(DelegatesConfigurationToAuthFactory) {
        for (const bool enabled : { false, true }) {
            TFixture fixture;
            fixture.ServicesMask.EnableHttpProxy = true;
            fixture.Config.MutableHttpProxyConfig()->SetEnabled(enabled);
            fixture.Config.MutableHttpProxyConfig()->SetPort(8123);
            fixture.Config.MutableGRpcConfig()->SetPort(2135);

            auto initializer = fixture.CreateInitializer();
            UNIT_ASSERT(initializer);
            fixture.Config.Clear();

            NActors::TActorSystemSetup setup;
            initializer->InitializeServices(&setup, &fixture.AppData);
            UNIT_ASSERT_VALUES_EQUAL(fixture.AuthFactory.InitializeCalls, 1);
            UNIT_ASSERT(fixture.AuthFactory.Services == &setup.LocalServices);
            UNIT_ASSERT(fixture.AuthFactory.AppData == &fixture.AppData);
            UNIT_ASSERT_VALUES_EQUAL(fixture.AuthFactory.HttpConfig.GetEnabled(), enabled);
            UNIT_ASSERT_VALUES_EQUAL(fixture.AuthFactory.HttpConfig.GetPort(), 8123);
            UNIT_ASSERT_VALUES_EQUAL(fixture.AuthFactory.GrpcConfig.GetPort(), 2135);
        }
    }
}

}   // namespace NKikimr
