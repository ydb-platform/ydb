#include "test_tracker_context.h"

#include <ydb/library/testlib/helpers.h>
#include <ydb/services/workload_manager/registry/databases_tracker.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NWorkloadManager::NPrivate {

Y_UNIT_TEST_SUITE(DatabasesTracker) {
    Y_UNIT_TEST(ShouldRestoreTrackedPoolsWhenDatabaseIsRecreated) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        const TActorId subscriber(1, 0, 100, 0);
        databases.TrackPool(db, "tracked");
        databases.Subscribe(db, "ordinary", subscriber);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 1);
        UNIT_ASSERT(ctx.Watches.front().PoolId.empty());
        databases.OnDatabaseUpdate(db, { 1, 10 }, 2);
        databases.OnDatabaseUpdate(db, { 1, 10 }, 2);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);

        // A new TrackPool can race with the previous generation's deletion.
        databases.TrackPool(db, "tracked");
        databases.OnDatabaseDelete(db, { 1, 10 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 2);
        databases.Subscribe(db, "ordinary", subscriber);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 2);
        UNIT_ASSERT(!ctx.Notifications[0].Config && !ctx.Notifications[1].Config);
        databases.OnDatabaseUpdate(db, { 1, 11 }, 3);
        databases.OnDatabaseDelete(db, { 1, 10 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().PoolId, "tracked");
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().SchemeShardId, 3);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 2);
        databases.Clear();
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), ctx.Watches.size());
    }

    Y_UNIT_TEST(ShouldRestartWatchersWhenDatabaseGenerationChanges) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        databases.TrackPool(db, "p");
        databases.OnDatabaseUpdate(db, { 1, 10 }, 2);
        databases.OnDatabaseUpdate(db, { 1, 10 }, 3);
        databases.OnDatabaseUpdate(db, { 1, 11 }, 4);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 2);
        UNIT_ASSERT(ctx.Stopped[0] == ctx.Watches[1].Id);
        UNIT_ASSERT(ctx.Stopped[1] == ctx.Watches[2].Id);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().SchemeShardId, 4);
    }

    Y_UNIT_TEST(ShouldRestoreOnlyTrackedNamesAfterReenable) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        const TActorId subscriber(1, 0, 100, 0);
        databases.TrackPool(db, "tracked");
        databases.Subscribe(db, "ordinary", subscriber);
        databases.OnDatabaseUpdate(db, { 1, 10 }, 2);
        databases.UpdateSettings({ false, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 1);
        UNIT_ASSERT(!ctx.Notifications.front().Config);
        UNIT_ASSERT(databases.GetPools(db).Empty());

        databases.OnDatabaseDelete(db, { 1, 10 });
        databases.OnDatabaseUpdate(db, { 1, 11 }, 3);
        databases.TrackPool(db, "tracked");
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);
        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().PoolId, "tracked");
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().SchemeShardId, 3);
    }

    Y_UNIT_TEST(ShouldRestoreServerlessPoolsWithoutRestartingDedicatedWatches) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "1:10:/Root/db";
        databases.UpdateSettings({ true, false });
        databases.TrackPool("/Root", "dedicated");
        databases.OnDatabaseUpdate("/Root", { 1, 1 }, 1);
        databases.TrackPool(db, "tracked");
        databases.OnDatabaseUpdate(db, { 1, 10 }, 2);
        databases.Subscribe(db, "tracked", TActorId(1, 0, 100, 0));
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 1);
        UNIT_ASSERT(!ctx.Notifications.back().Config);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);

        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().PoolId, "tracked");
        databases.UpdateSettings({ true, false });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 1);
        UNIT_ASSERT(ctx.Stopped.back() == ctx.Watches.back().Id);
        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 5);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().PoolId, "tracked");
    }

    Y_UNIT_TEST_TWIN(ShouldStopTrackingWhenServerlessDatabaseIsDeleted, DisableBeforeDelete) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "1:10:/Root/db";
        databases.UpdateSettings({ true, true });
        databases.TrackPool(db, "p");
        databases.OnDatabaseUpdate(db, { 1, 10 }, 2);
        if (DisableBeforeDelete) {
            databases.UpdateSettings({ false, true });
        }
        databases.OnDatabaseDelete(db, { 1, 10 });
        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 2);
        UNIT_ASSERT(ctx.Stopped.back() == ctx.Watches.front().Id);
        databases.TrackPool("1:11:/Root/db", "other");
        databases.OnDatabaseUpdate("1:11:/Root/db", { 1, 11 }, 3);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().PoolId, "other");
    }
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
