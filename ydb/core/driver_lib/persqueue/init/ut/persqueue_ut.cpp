#include <ydb/core/base/appdata.h>
#include <ydb/core/driver_lib/persqueue/init/initializers.h>
#include <ydb/core/mind/local.h>
#include <ydb/core/persqueue/common/proxy/actor_persqueue_client_iface.h>
#include <ydb/core/persqueue/deferred_publish/registry_actor.h>
#include <ydb/core/persqueue/pq.h>
#include <ydb/core/persqueue/public/write_sessions_quoter/quoter.h>
#include <ydb/core/protos/config.pb.h>
#include <ydb/core/protos/feature_flags.pb.h>

#include <ydb/library/actors/core/actorsystem.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace {

struct TFixture: IGlobalObjectStorage {
    TAppData AppData{ 1, 2, 7, 3, TMap<TString, ui32>{}, nullptr, nullptr, nullptr, nullptr };
    NKikimrConfig::TAppConfig Config;
    TBasicKikimrServicesMask ServicesMask;
    std::vector<std::shared_ptr<void>> GlobalObjects;
    NActors::TActorSystemSetup ActorSetup;

    TFixture() {
        AppData.Counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
    }

    TIntrusivePtr<IServiceInitializer> CreateInitializer() {
        return CreatePersQueueServiceInitializer({ Config, ServicesMask, 42, &AppData, {}, this });
    }

    void AddGlobalObject(std::shared_ptr<void> object) override {
        GlobalObjects.push_back(std::move(object));
    }

    bool HasService(NActors::TActorId id) const {
        size_t count = 0;
        for (const auto& [serviceId, command] : ActorSetup.LocalServices) {
            UNIT_ASSERT(command.Actor);
            UNIT_ASSERT_VALUES_EQUAL(command.PoolId, AppData.UserPoolId);
            if (serviceId == id) {
                ++count;
            }
        }
        UNIT_ASSERT(count <= 1);
        return count == 1;
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(TPersQueueInitializersTest) {
    Y_UNIT_TEST(RegistersPqTabletsAndPreservesOtherTablets) {
        TFixture fixture;
        TLocalConfig local;
        local.TabletClassInfo[TTabletTypes::DataShard].Priority = 42;
        TServiceInitializersList initializers;
        initializers.AddServiceInitializer(fixture.CreateInitializer());
        initializers.RegisterTablets(&local, &fixture.AppData);
        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.size(), 3);
        UNIT_ASSERT(local.TabletClassInfo.at(TTabletTypes::PersQueue).SetupInfo);
        UNIT_ASSERT(local.TabletClassInfo.at(TTabletTypes::PersQueueReadBalancer).SetupInfo);
        UNIT_ASSERT_VALUES_EQUAL(local.TabletClassInfo.at(TTabletTypes::DataShard).Priority, 42);
    }

    Y_UNIT_TEST(ServiceFlagsSelectCachesIndependently) {
        for (ui32 flags = 0; flags < 8; ++flags) {
            TFixture fixture;
            auto& mask = fixture.ServicesMask;
            mask.EnablePersQueueL2Cache = flags & 1;
            mask.EnablePersQueueClusterTracker = flags & 2;
            mask.EnablePersQueueDirectReadCache = flags & 4;
            fixture.CreateInitializer()->InitializeServices(&fixture.ActorSetup, &fixture.AppData);
            UNIT_ASSERT(fixture.HasService(NPQ::MakeWriteSessionsQuoterId()));
            UNIT_ASSERT(fixture.HasService(NPQ::NDeferredPublish::MakeDeferredPublishRegistryActorId()));
            UNIT_ASSERT_VALUES_EQUAL(fixture.HasService(NPQ::MakePersQueueL2CacheID()), mask.EnablePersQueueL2Cache);
            UNIT_ASSERT_VALUES_EQUAL(fixture.HasService(NPQ::NClusterTracker::MakeClusterTrackerID()), mask.EnablePersQueueClusterTracker);
            UNIT_ASSERT_VALUES_EQUAL(fixture.HasService(NPQ::MakePQDReadCacheServiceActorId()), mask.EnablePersQueueDirectReadCache);
            UNIT_ASSERT_VALUES_EQUAL(fixture.ActorSetup.LocalServices.size(),
                2 + ui32(mask.EnablePersQueueL2Cache) + ui32(mask.EnablePersQueueClusterTracker) + ui32(mask.EnablePersQueueDirectReadCache));
        }
    }

    Y_UNIT_TEST(InsecureMirrorFactoryLivesUntilRunnerDestruction) {
        TFixture fixture;
        fixture.Config.MutableFeatureFlags()->SetEnableInsecureMirrorFactory(true);
        CreatePersQueueAppDataInitializer({ fixture.Config, &fixture })->Initialize(&fixture.AppData);
        UNIT_ASSERT(fixture.AppData.PersQueueMirrorReaderFactory);
        UNIT_ASSERT_VALUES_EQUAL(fixture.GlobalObjects.size(), 1);
        std::weak_ptr<void> factory = fixture.GlobalObjects.front();
        UNIT_ASSERT(!factory.expired());
        fixture.GlobalObjects.clear();
        UNIT_ASSERT(factory.expired());
    }

    Y_UNIT_TEST(InsecureMirrorFactoryIsNotCreatedUnlessEnabled) {
        TFixture fixture;
        fixture.Config.MutableFeatureFlags()->SetEnableInsecureMirrorFactory(false);
        CreatePersQueueAppDataInitializer({ fixture.Config, &fixture })->Initialize(&fixture.AppData);
        UNIT_ASSERT(!fixture.AppData.PersQueueMirrorReaderFactory);
        UNIT_ASSERT(fixture.GlobalObjects.empty());
    }

    Y_UNIT_TEST(CustomMirrorFactoryIsPreservedAndInitializedAccordingToConfig) {
        class TMirrorFactory: public NPQ::TPersQueueInsecureMirrorReaderFactory {
        public:
            mutable ui32 Calls = 0;
            mutable ui32 Threads = 0;

            void Initialize(NActors::TActorSystem*, const NKikimrPQ::TPQConfig::TPQLibSettings& settings) const override {
                ++Calls;
                Threads = settings.GetThreadsCount();
            }
        };

        for (bool pqEnabled : { false, true }) {
            for (bool mirrorEnabled : { false, true }) {
                TFixture fixture;
                TMirrorFactory mirrorFactory;
                fixture.AppData.PersQueueMirrorReaderFactory = &mirrorFactory;
                fixture.Config.MutableFeatureFlags()->SetEnableInsecureMirrorFactory(true);
                fixture.CreateInitializer()->OnActorSystemCreated(nullptr);
                UNIT_ASSERT_VALUES_EQUAL(mirrorFactory.Calls, 0);
                auto* pq = fixture.Config.MutablePQConfig();
                pq->SetEnabled(pqEnabled);
                pq->MutableMirrorConfig()->SetEnabled(mirrorEnabled);
                pq->MutableMirrorConfig()->MutablePQLibSettings()->SetThreadsCount(3);
                CreatePersQueueAppDataInitializer({ fixture.Config, &fixture })->Initialize(&fixture.AppData);
                UNIT_ASSERT(fixture.AppData.PersQueueMirrorReaderFactory == &mirrorFactory);
                UNIT_ASSERT(fixture.GlobalObjects.empty());
                fixture.CreateInitializer()->OnActorSystemCreated(nullptr);
                UNIT_ASSERT_VALUES_EQUAL(mirrorFactory.Calls, pqEnabled && mirrorEnabled ? 1 : 0);
                if (mirrorFactory.Calls) {
                    UNIT_ASSERT_VALUES_EQUAL(mirrorFactory.Threads, 3);
                }
            }
        }
    }
}

}   // namespace NKikimr
