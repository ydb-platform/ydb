#include <ydb/core/driver_lib/service_initializer/service_initializer.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/vector.h>

using namespace NKikimr;

Y_UNIT_TEST_SUITE(ServiceInitializers) {
    Y_UNIT_TEST(DispatchesSubsystemLifecycleAndStopsInReverseOrder) {
        class TInitializer: public IServiceInitializer {
            TVector<ui32>& Events;
            const ui32 Id;

        public:
            TInitializer(TVector<ui32>& events, ui32 id)
                : Events(events)
                , Id(id)
            {
            }

            void RegisterTablets(TLocalConfig*, const TAppData*) override {
                Events.push_back(10 + Id);
            }

            void InitializeServices(NActors::TActorSystemSetup*, const TAppData*) override {
                Events.push_back(20 + Id);
            }

            void OnActorSystemCreated(NActors::TActorSystem*) override {
                Events.push_back(30 + Id);
            }

            void Stop() override {
                Events.push_back(40 + Id);
            }
        };
        TVector<ui32> events;
        TServiceInitializersList initializers;
        initializers.AddServiceInitializer(new TInitializer(events, 1));
        initializers.AddServiceInitializer(new TInitializer(events, 2));
        initializers.RegisterTablets(nullptr, nullptr);
        initializers.InitializeServices(nullptr, nullptr);
        initializers.OnActorSystemCreated(nullptr);
        initializers.Stop();
        UNIT_ASSERT_VALUES_EQUAL(events, (TVector<ui32>{11, 12, 21, 22, 31, 32, 42, 41}));
    }

} // Y_UNIT_TEST_SUITE(ServiceInitializers)
