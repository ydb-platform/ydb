#include "test_tracker_context.h"

#include <ydb/library/testlib/helpers.h>
#include <ydb/services/workload_manager/registry/databases_tracker.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NWorkloadManager::NPrivate {

Y_UNIT_TEST_SUITE(DatabasesTracker) {
    using TDatabaseInfo = TDatabasesTracker::TDatabaseInfo;

    Y_UNIT_TEST(ShouldDistinguishMissingDirectoryFromPendingCheck) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        const TActorId actor(1, 0, 100, 0);
        const TPathId domain{ 1, 10 };
        const TPoolCheck check{ "p", actor, 1, TMonotonic::Seconds(5) };
        UNIT_ASSERT(databases.CheckPoolExists(db, check));
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, domain, 2 });
        auto& directory = databases.GetPoolsDirectoryTracker(db);
        directory.OnUpdate({ 1, 9 }, { 2, 15 }, {});
        UNIT_ASSERT(ctx.CheckResults.empty());
        directory.OnDelete({});
        UNIT_ASSERT_VALUES_EQUAL(ctx.CheckResults.size(), 1);
        UNIT_ASSERT(ctx.CheckResults.back().Exists == false);
        directory.OnUpdate(domain, { 2, 16 }, { { "p", { 2, 20 } } });
        UNIT_ASSERT(!databases.CheckPoolExists(db, check));
        UNIT_ASSERT(ctx.CheckResults.back().Exists == true);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, domain, 3 });
        UNIT_ASSERT(databases.CheckPoolExists(db, check));
        databases.OnDatabaseDelete(db, domain);
        UNIT_ASSERT_VALUES_EQUAL(ctx.CheckResults.size(), 3);
        UNIT_ASSERT(!ctx.CheckResults.back().Exists.has_value());
        databases.ExpireChecks(db, check.Deadline);
        UNIT_ASSERT_VALUES_EQUAL(ctx.CheckResults.size(), 3);
    }

    Y_UNIT_TEST(ShouldFailPendingChecksWhenDisabled) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TPoolCheck check{ "p", TActorId(1, 0, 100, 0), 42, TMonotonic::Seconds(5) };
        UNIT_ASSERT(databases.CheckPoolExists("/Root", check));
        databases.UpdateSettings({ false, false });
        UNIT_ASSERT(!databases.CheckPoolExists("/Root", check));
        databases.ExpireChecks("/Root", check.Deadline);
        UNIT_ASSERT_VALUES_EQUAL(ctx.CheckResults.size(), 2);
        for (const auto& result : ctx.CheckResults) {
            UNIT_ASSERT(!result.Exists.has_value());
        }
    }

    Y_UNIT_TEST(ShouldStopWatchingWhenDatabaseIsReplacedByAnotherObject) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        databases.Subscribe(db, "p", TActorId(1, 0, 100, 0));
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 2 });
        databases.OnDatabaseUpdate(db, std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 1);
        UNIT_ASSERT(!ctx.Notifications.front().Config);
    }

    Y_UNIT_TEST(ShouldRejectAnotherServerlessGenerationOnFirstUpdate) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        databases.UpdateSettings({ true, true });
        const TString db = "1:10:/Root/db";
        databases.TrackDatabase(db);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ "1:11:/Root/db", { 1, 11 }, 3 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 1);
        UNIT_ASSERT(ctx.Stopped.front() == ctx.Watches.front().Id);
    }

    Y_UNIT_TEST_TWIN(ShouldDiscoverRecreatedPool, DirectoryFirst) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        const TPathId domain{ 1, 10 };
        const TPathId dir{ 2, 15 };
        const TPathId first{ 2, 20 };
        const TPathId second{ 2, 21 };
        databases.TrackDatabase(db);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, domain, 2 });
        databases.GetPoolsDirectoryTracker(db).OnDelete({});
        databases.GetPoolsDirectoryTracker(db).OnUpdate({ 1, 9 }, dir, { { "stale", first } });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 2);
        databases.GetPoolsDirectoryTracker(db).OnUpdate(domain, dir, { { "p", first } });
        databases.GetPoolsDirectoryTracker(db).OnUpdate(domain, dir, { { "p", first } });
        auto& pools = databases.GetPoolsTracker(db);
        pools.OnPoolUpdate("p", domain, first, {});
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Registrations.size(), 1);

        // A directory notification may skip the empty listing between generations.
        if (DirectoryFirst) {
            databases.GetPoolsDirectoryTracker(db).OnUpdate(domain, dir, { { "p", second } });
        }
        pools.OnPoolDelete("p", first);
        pools.OnPoolUpdate("p", domain, second, {});
        if (!DirectoryFirst) {
            databases.GetPoolsDirectoryTracker(db).OnUpdate(domain, dir, { { "p", second } });
        }
        UNIT_ASSERT_VALUES_EQUAL(ctx.Registrations.size(), 2);
        UNIT_ASSERT(ctx.Registrations.back().PathId == second);
        UNIT_ASSERT(!pools.GetRegistrationConfig("p", first));
        databases.GetPoolsDirectoryTracker(db).OnDelete(dir);
        pools.OnPoolDelete("p", second);
        UNIT_ASSERT(pools.Empty());
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 1);
        databases.GetPoolsDirectoryTracker(db).OnUpdate(domain, { 2, 22 }, { { "p", { 2, 23 } } });
        databases.GetPoolsDirectoryTracker(db).OnDelete(dir);
        pools.OnPoolUpdate("p", domain, { 2, 23 }, {});
        UNIT_ASSERT_VALUES_EQUAL(ctx.Registrations.size(), 3);
    }

    Y_UNIT_TEST(ShouldTrackWholeDatabaseOnPoolSubscription) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        const TActorId subscriber(1, 0, 100, 0);
        const TPathId domain{ 1, 10 };
        databases.Subscribe(db, "p", subscriber);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, domain, 2 });
        databases.GetPoolsDirectoryTracker(db).OnUpdate(domain, { 2, 15 }, { { "p", { 2, 20 } }, { "other", { 2, 21 } } });
        databases.TrackDatabase(db);
        databases.Subscribe(db, "p", subscriber);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        auto& pools = databases.GetPoolsTracker(db);
        pools.OnPoolUpdate("p", domain, { 2, 20 }, {});
        pools.OnPoolUpdate("other", domain, { 2, 21 }, {});
        UNIT_ASSERT_VALUES_EQUAL(ctx.Registrations.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.front().PoolId, "p");
    }

    Y_UNIT_TEST(ShouldRequireNewTrackDatabaseAfterDrop) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        const TActorId subscriber(1, 0, 100, 0);
        databases.TrackDatabase(db);
        databases.Subscribe(db, "ordinary", subscriber);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 1);
        UNIT_ASSERT(ctx.Watches.front().Type == EWatchType::Database);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 2 });
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 2 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);

        databases.OnDatabaseDelete(db, { 1, 10 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 3);
        UNIT_ASSERT(ctx.Stopped.back() == ctx.Watches.front().Id);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 1);
        UNIT_ASSERT(!ctx.Notifications.front().Config);

        databases.TrackDatabase(db);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT(ctx.Watches.back().Type == EWatchType::Database);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 11 }, 3 });
        databases.OnDatabaseDelete(db, { 1, 10 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 5);
        UNIT_ASSERT(ctx.Watches.back().Type == EWatchType::PoolsDirectory);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().SchemeShardId, 3);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 3);
        databases.Clear();
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), ctx.Watches.size());
    }

    Y_UNIT_TEST(ShouldStopWatchersWhenDatabaseGenerationChanges) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        databases.TrackDatabase(db);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 2 });
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 3 });
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 11 }, 4 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 3);
        UNIT_ASSERT(ctx.Stopped[0] == ctx.Watches[1].Id);
        UNIT_ASSERT(ctx.Stopped[1] == ctx.Watches[2].Id);
        UNIT_ASSERT(ctx.Stopped[2] == ctx.Watches[0].Id);
    }

    Y_UNIT_TEST(ShouldRestoreOnlyDirectoryAfterReenable) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "/Root/db";
        const TActorId subscriber(1, 0, 100, 0);
        databases.TrackDatabase(db);
        databases.Subscribe(db, "ordinary", subscriber);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 2 });
        databases.UpdateSettings({ false, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 1);
        UNIT_ASSERT(!ctx.Notifications.front().Config);
        UNIT_ASSERT(databases.GetPoolsTracker(db).Empty());

        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 3 });
        databases.TrackDatabase(db);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);
        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT(ctx.Watches.back().Type == EWatchType::PoolsDirectory);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.back().SchemeShardId, 3);
    }

    Y_UNIT_TEST(ShouldRestoreServerlessPoolsWithoutRestartingDedicatedWatches) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "1:10:/Root/db";
        databases.UpdateSettings({ true, false });
        databases.TrackDatabase("/Root");
        databases.OnDatabaseUpdate("/Root", TDatabaseInfo{ "/Root", { 1, 1 }, 1 });
        databases.TrackDatabase(db);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 2 });
        databases.Subscribe(db, "tracked", TActorId(1, 0, 100, 0));
        UNIT_ASSERT_VALUES_EQUAL(ctx.Notifications.size(), 1);
        UNIT_ASSERT(!ctx.Notifications.back().Config);
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 3);

        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT(ctx.Watches.back().Type == EWatchType::PoolsDirectory);
        databases.UpdateSettings({ true, false });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 1);
        UNIT_ASSERT(ctx.Stopped.back() == ctx.Watches.back().Id);
        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 5);
        UNIT_ASSERT(ctx.Watches.back().Type == EWatchType::PoolsDirectory);
    }

    Y_UNIT_TEST_TWIN(ShouldStopTrackingWhenServerlessDatabaseIsDeleted, DisableBeforeDelete) {
        TTestTrackerContext ctx;
        TDatabasesTracker databases(ctx);
        const TString db = "1:10:/Root/db";
        databases.UpdateSettings({ true, true });
        databases.TrackDatabase(db);
        databases.OnDatabaseUpdate(db, TDatabaseInfo{ db, { 1, 10 }, 2 });
        if (DisableBeforeDelete) {
            databases.UpdateSettings({ false, true });
        }
        databases.OnDatabaseDelete(db, { 1, 10 });
        databases.UpdateSettings({ true, true });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Stopped.size(), 2);
        UNIT_ASSERT(ctx.Stopped.back() == ctx.Watches.front().Id);
        databases.TrackDatabase("1:11:/Root/db");
        databases.OnDatabaseUpdate("1:11:/Root/db", TDatabaseInfo{ "1:11:/Root/db", { 1, 11 }, 3 });
        UNIT_ASSERT_VALUES_EQUAL(ctx.Watches.size(), 4);
        UNIT_ASSERT(ctx.Watches.back().Type == EWatchType::PoolsDirectory);
    }
}

}   // namespace NKikimr::NWorkloadManager::NPrivate
