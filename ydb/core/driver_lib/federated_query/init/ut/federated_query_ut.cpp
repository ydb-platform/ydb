#include <ydb/core/driver_lib/federated_query/init/initializers.h>
#include <ydb/core/driver_lib/service_initializer/factory.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/fq/libs/config/protos/fq_config.pb.h>
#include <ydb/core/protos/config.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

    namespace {
        struct TGlobalObjectStorage: IGlobalObjectStorage {
            void AddGlobalObject(std::shared_ptr<void>) override {
            }
        };
    } // namespace

    Y_UNIT_TEST_SUITE(FederatedQueryServiceInitializer) {
        Y_UNIT_TEST(DisabledByMaskOrConfig) {
            NKikimrConfig::TAppConfig config;
            TBasicKikimrServicesMask mask;
            TGlobalObjectStorage globalObjects;
            auto factory = CreateFederatedQueryServiceInitializerFactory({});
            for (bool enabled : {false, true}) {
                config.MutableFederatedQueryConfig()->SetEnabled(enabled);
                mask.EnableYandexQuery = false;
                UNIT_ASSERT(!factory({config, mask, 42, nullptr, globalObjects, {}, {}}));
            }
            config.MutableFederatedQueryConfig()->SetEnabled(false);
            mask.EnableYandexQuery = true;
            UNIT_ASSERT(!factory({config, mask, 42, nullptr, globalObjects, {}, {}}));
        }

        Y_UNIT_TEST(EnabledRequiresActorSystemInfo) {
            NKikimrConfig::TAppConfig config;
            config.MutableFederatedQueryConfig()->SetEnabled(true);
            TBasicKikimrServicesMask mask;
            TGlobalObjectStorage globalObjects;
            auto factory = CreateFederatedQueryServiceInitializerFactory({});
            UNIT_ASSERT_EXCEPTION_CONTAINS(
                factory({config, mask, 42, nullptr, globalObjects, {}, {}}), yexception,
                "Actor system initialization info is required");
        }

        Y_UNIT_TEST(EnabledCreatesAndStopsSharedResources) {
            NKikimrConfig::TAppConfig config;
            config.MutableFederatedQueryConfig()->SetEnabled(true);
            TBasicKikimrServicesMask mask;
            TGlobalObjectStorage globalObjects;
            TAppData appData(0, 0, 0, 0, {}, nullptr, nullptr, nullptr, nullptr);
            appData.Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
            auto factory = CreateFederatedQueryServiceInitializerFactory({});
            auto initializer = factory({config, mask, 42, &appData, globalObjects, {}, {}, std::make_shared<TActorSystemInitializationInfo>()});
            UNIT_ASSERT(initializer);
            initializer->Stop();
        }
    } // Y_UNIT_TEST_SUITE(FederatedQueryServiceInitializer)

} // namespace NKikimr
