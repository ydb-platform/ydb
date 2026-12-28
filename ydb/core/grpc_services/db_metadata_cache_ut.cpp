#include "db_metadata_cache.h"

#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(DatabaseMetadataCache) {
    Y_UNIT_TEST(IgnoreOldBoardUpdateAfterReenable) {
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        const auto proxy = runtime.AllocateEdgeActor();
        const auto config = runtime.AllocateEdgeActor();
        const auto health = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeStateStorageProxyID(), proxy);
        runtime.RegisterService(NConsole::MakeConfigsDispatcherID(runtime.GetNodeId(0)), config);
        runtime.RegisterService(NHealthCheck::MakeHealthCheckID(), health);

        const TString database = "/Root/db";
        const auto path = MakeDatabaseMetadataCacheBoardPath(database);
        const auto cache = runtime.Register(new TDatabaseMetadataCache(database,
            MakeIntrusive<::NMonitoring::TDynamicCounters>()));
        runtime.GrabEdgeEvent<NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest>(config);

        auto enable = [&](bool enabled) {
            auto* event = new NConsole::TEvConsole::TEvConfigNotificationRequest();
            event->Record.MutableConfig()->MutableFeatureFlags()->SetEnableDbMetadataCache(enabled);
            runtime.Send(cache, config, event);
            runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(config);
        };
        auto lookup = [&] {
            const auto request = runtime.GrabEdgeEventIf<TEvStateStorage::TEvResolveBoard>(proxy,
                [&](const auto& ev) {
                    const auto* actor = runtime.FindActor(ev->Sender);
                    return actor && actor->GetActivityType() == NKikimrServices::TActivity::BOARD_LOOKUP_ACTOR;
                }, TDuration::Seconds(1));
            UNIT_ASSERT(request);
            return request->Sender;
        };

        enable(true);
        const auto oldLookup = lookup();
        enable(false);
        enable(true);
        const auto newLookup = lookup();
        UNIT_ASSERT(oldLookup != newLookup);

        // Both messages were queued by the old lookup before it received the poison pill.
        using TInfo = TEvStateStorage::TEvBoardInfo;
        runtime.Send(cache, oldLookup, new TInfo(TInfo::EStatus::Ok, path));
        runtime.Send(cache, oldLookup, new TEvStateStorage::TEvBoardInfoUpdate(TInfo::EStatus::NotAvailable, path));

        NKikimrMetadataCache::TDatabaseMetadataCacheInfo info;
        info.SetStartTimestamp(1);
        auto* current = new TInfo(TInfo::EStatus::Ok, path);
        current->InfoEntries[cache] = {info.SerializeAsString(), false};
        runtime.Send(cache, newLookup, current);
        const auto check = runtime.GrabEdgeEvent<NHealthCheck::TEvSelfCheckRequest>(health, TDuration::Seconds(1));
        UNIT_ASSERT(check);
        UNIT_ASSERT_VALUES_EQUAL(check->Sender, cache);
        UNIT_ASSERT_VALUES_EQUAL(check->Get()->Database, database);
    }

    Y_UNIT_TEST(BoardRetryBacksOffAndResetsAfterRecovery) {
        TDatabaseMetadataCache::TBoardRetry retry;
        for (ui32 delayMs : {2000, 4000, 5000, 5000}) {
            const auto timer = retry.OnFailure();
            UNIT_ASSERT(timer);
            UNIT_ASSERT_VALUES_EQUAL(timer->second, TDuration::MilliSeconds(delayMs));
            UNIT_ASSERT(!retry.OnFailure());
            UNIT_ASSERT(retry.OnTimer(timer->first));
            UNIT_ASSERT(!retry.OnTimer(timer->first));
        }
        retry.Reset();
        const auto first = retry.OnFailure();
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(first->second, TBoardRetrySettings{}.StartDelayMs);
    }

    Y_UNIT_TEST(BoardRetryIgnoresTimerFromBeforeDisable) {
        TDatabaseMetadataCache::TBoardRetry retry;
        const auto stale = retry.OnFailure();
        retry.Reset();
        UNIT_ASSERT(!retry.OnTimer(stale->first));
        const auto current = retry.OnFailure();
        UNIT_ASSERT(!retry.OnTimer(stale->first));
        UNIT_ASSERT(retry.OnTimer(current->first));
    }
}

} // namespace NKikimr
