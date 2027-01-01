#include "test_tracker_context.h"

#include <ydb/services/workload_manager/registry/pools_tracker.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NWorkloadManager::NPrivate {
namespace {

struct TPoolsFixture: NUnitTest::TBaseFixture {
    TTestTrackerContext Ctx;
    TPoolsTracker Pools{ Ctx, "/Root/db" };
    const TActorId Subscriber{ 1, 0, 100, 0 };
    const TPathId Domain{ 1, 10 };
    const TPathId Pool{ 2, 20 };

    void SetUp(NUnitTest::TTestContext&) override {
        Pools.StartWatching(Domain, Pool.OwnerId);
    }
};

}   // namespace

Y_UNIT_TEST_SUITE(PoolsTracker) {
    Y_UNIT_TEST_F(ShouldRegisterCachedPoolOnlyOnce, TPoolsFixture) {
        Pools.Subscribe("p", Subscriber);
        Pools.Subscribe("p", Subscriber);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Watches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Watches.front().DatabaseId, "/Root/db");
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Watches.front().PoolId, "p");
        Pools.OnPoolUpdate("p", Domain, Pool, {});
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Notifications.size(), 1);
        const auto& notification = Ctx.Notifications.front();
        UNIT_ASSERT_VALUES_EQUAL(notification.DatabaseId, "/Root/db");
        UNIT_ASSERT_VALUES_EQUAL(notification.PoolId, "p");
        UNIT_ASSERT(notification.Subscriber == Subscriber);
        UNIT_ASSERT(Ctx.Registrations.empty());
        Pools.Track("p", Pool);
        Pools.Track("p", Pool);
        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = 25;
        Pools.OnPoolUpdate("p", Domain, Pool, settings);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Registrations.size(), 1);
        UNIT_ASSERT(Ctx.Registrations.front().Watcher == Ctx.Watches.front().Id);
        UNIT_ASSERT(Ctx.Registrations.front().PathId == Pool);
        const auto* config = Pools.GetRegistrationConfig("p", Pool);
        UNIT_ASSERT(config);
        UNIT_ASSERT_VALUES_EQUAL(config->TotalCpuLimitPercentPerNode, 25);
    }

    Y_UNIT_TEST_F(ShouldKeepWatcherUntilDirectoryConfirmsDeletion, TPoolsFixture) {
        Pools.Track("p", Pool);
        Pools.OnPoolUpdate("p", { 1, 9 }, Pool, {});
        UNIT_ASSERT(Ctx.Registrations.empty());
        Pools.OnPoolUpdate("p", Domain, Pool, {});
        Pools.Subscribe("p", Subscriber);
        Pools.OnPoolDelete("p", { 2, 19 });
        UNIT_ASSERT(Pools.GetRegistrationConfig("p", Pool));
        Pools.OnPoolDelete("p", { 2, 21 });
        UNIT_ASSERT(!Pools.GetRegistrationConfig("p", Pool));
        Pools.Subscribe("p", Subscriber);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Notifications.size(), 3);
        UNIT_ASSERT(Ctx.Notifications[0].Config);
        UNIT_ASSERT(!Ctx.Notifications[1].Config && !Ctx.Notifications[2].Config);
        Pools.Track("p", { 2, 22 });
        Pools.OnPoolUpdate("p", Domain, { 2, 22 }, {});
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Notifications.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Registrations.size(), 2);
        UNIT_ASSERT(!Pools.GetRegistrationConfig("p", Pool));
        UNIT_ASSERT(Ctx.Stopped.empty());
        Pools.OnPoolDelete("p", { 2, 22 });
        Pools.Untrack("p");
        UNIT_ASSERT(Pools.Empty());
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Stopped.size(), 1);
    }

    Y_UNIT_TEST_F(ShouldReplaceWatcherWhenOwnerChanges, TPoolsFixture) {
        Pools.Subscribe("p", Subscriber);
        Pools.OnPoolUpdate("p", Domain, Pool, {});
        Pools.OnPoolDelete("p", { 3, 10 });
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Watches.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Stopped.size(), 1);
        UNIT_ASSERT(Ctx.Stopped.front() == Ctx.Watches.front().Id);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Notifications.size(), 1);
        Pools.OnPoolDelete("p", {});
        UNIT_ASSERT(Pools.Empty());
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Stopped.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(Ctx.Notifications.size(), 2);
        UNIT_ASSERT(!Ctx.Notifications.back().Config);
    }
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
