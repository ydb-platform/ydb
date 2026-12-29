#include <ydb/core/base/appdata.h>
#include <ydb/core/base/grpc_service_factory.h>
#include <ydb/core/driver_lib/udf_store/init/initializers.h>
#include <ydb/core/driver_lib/udf_store/init/ydb_udf.h>
#include <ydb/core/kqp/common/dynamic_function_registry/dynamic_function_registry.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/protos/config.pb.h>

#include <ydb/library/actors/core/actorsystem.h>
#include <ydb/services/udf_store/service.h>

#include <library/cpp/testing/unittest/registar.h>
#include <yql/essentials/minikql/invoke_builtins/mkql_builtins.h>

namespace NKikimr {
namespace {

struct TFixture {
    static constexpr ui32 NodeId = 42;
    TAppData AppData{ 1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr };
    NKikimrConfig::TAppConfig Config;
    TBasicKikimrServicesMask ServicesMask;
    TIntrusivePtr<NMiniKQL::IMutableFunctionRegistry> FunctionRegistry;

    TFixture() {
        ServicesMask.DisableAll();
    }

    TIntrusivePtr<IServiceInitializer> CreateInitializer() {
        return CreateUdfStoreServiceInitializer({ Config, ServicesMask, NodeId, &AppData, {}, nullptr, {}, {}, FunctionRegistry.Get() });
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TUdfStoreServiceInitializerTest) {
    Y_UNIT_TEST(GrpcServiceHonorsEnableDisableAndRateLimiter) {
        TGrpcServiceFactory factory;
        RegisterUdfGrpcService(factory);
        UNIT_ASSERT(factory.Has("udf"));

        UNIT_ASSERT(factory.Create({}, {}, nullptr, {}, {}).empty());
        UNIT_ASSERT(factory.Create({ "table_service" }, {}, nullptr, {}, {}).empty());
        UNIT_ASSERT(factory.Create({ "udf" }, { "udf" }, nullptr, {}, {}).empty());

        for (const std::unordered_set<TString>& rlDisabled : { std::unordered_set<TString>{}, { "udf" } }) {
            auto services = factory.Create({ "udf" }, {}, nullptr, {}, {}, rlDisabled);
            UNIT_ASSERT_VALUES_EQUAL(services.size(), 1);
            auto* udfService = dynamic_cast<NGRpcService::TGRpcYdbUdfService*>(services.front().Get());
            UNIT_ASSERT(udfService);
            UNIT_ASSERT_VALUES_EQUAL(udfService->IsRlAllowed(), !rlDisabled.contains("udf"));
        }
    }

    Y_UNIT_TEST(LegacyGrpcRegistrationKeepsExplicitConstructorArguments) {
        TGrpcServiceFactory factory;
        factory.Register<NGRpcService::TGRpcYdbUdfService>("legacy", true, std::nullopt, true);
        auto services = factory.Create({}, {}, nullptr, {}, {}, { "legacy" });
        UNIT_ASSERT_VALUES_EQUAL(services.size(), 1);
        auto* service = dynamic_cast<NGRpcService::TGRpcYdbUdfService*>(services.front().Get());
        UNIT_ASSERT(service);
        UNIT_ASSERT(service->IsRlAllowed());
        UNIT_ASSERT(factory.Create({}, { "legacy" }, nullptr, {}, {}).empty());
    }

    Y_UNIT_TEST(RegistersCompileControllerEvenWhenServiceIsDisabled) {
        TFixture fixture;
        TLocalConfig local;
        local.TabletClassInfo[TTabletTypes::DataShard].Priority = 42;
        TServiceInitializersList initializers;
        initializers.AddServiceInitializer(fixture.CreateInitializer());
        initializers.RegisterTablets(&local, &fixture.AppData);

        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.size(), 2);
        UNIT_ASSERT(local.TabletClassInfo.at(TTabletTypes::WasmCompileController).SetupInfo);
        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.at(TTabletTypes::DataShard).Priority, 42);
    }

    Y_UNIT_TEST(ServiceRequiresBothMaskAndEnabledConfig) {
        for (bool enableMask : { false, true }) {
            for (ui32 configState = 0; configState < 3; ++configState) {
                TFixture fixture;
                fixture.ServicesMask.EnableUdfStore = enableMask;
                if (enableMask) {
                    fixture.FunctionRegistry = NKqp::CreateDynamicFunctionRegistry(NMiniKQL::CreateBuiltinRegistry());
                }
                if (configState > 0) {
                    fixture.Config.MutableUdfStoreConfig()->SetEnabled(configState == 2);
                }

                NActors::TActorSystemSetup setup;
                fixture.CreateInitializer()->InitializeServices(&setup, &fixture.AppData);
                const bool expectService = enableMask && configState == 2;
                UNIT_ASSERT_VALUES_EQUAL(setup.LocalServices.size(), expectService ? 1 : 0);
                if (expectService) {
                    const auto& [id, command] = setup.LocalServices.front();
                    UNIT_ASSERT_VALUES_EQUAL(id, NUdfStore::MakeServiceId(TFixture::NodeId));
                    UNIT_ASSERT(command.Actor);
                    UNIT_ASSERT_VALUES_EQUAL(command.PoolId, fixture.AppData.UserPoolId);
                    UNIT_ASSERT_VALUES_EQUAL(command.MailboxType, NActors::TMailboxType::HTSwap);
                }
            }
        }
    }
}

}   // namespace NKikimr
