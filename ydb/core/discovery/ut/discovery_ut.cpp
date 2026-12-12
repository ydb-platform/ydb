#include <ydb/core/discovery/discovery.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDiscovery {

Y_UNIT_TEST_SUITE(DiscoveryCache) {
    Y_UNIT_TEST(ResetOnlyParkedPolls) {
        NActors::TTestActorRuntime runtime;
        TAppPrepare app(TAppPrepare::TLightweightTag{});
        app.AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("Root").Release());
        app.FeatureFlags.SetEnableDiscoveryLongPolling(true);
        app.FeatureFlags.SetEnableSubscriptionsInDiscovery(true);
        runtime.Initialize(app.Unwrap());
        const auto edge = runtime.AllocateEdgeActor();
        const auto scheme = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), scheme);
        const auto cache = runtime.Register(CreateDiscoveryCache({}, edge));
        runtime.EnableScheduleForActor(cache);
        runtime.GrabEdgeEvent<TEvInterconnect::TEvGetNode>(edge);

        auto node = MakeHolder<TEvInterconnect::TEvNodeInfo>(runtime.GetNodeId(0));
        using TBoard = TEvStateStorage::TEvBoardInfo;
        auto board = MakeHolder<TBoard>(TBoard::EStatus::Ok, MakeEndpointsBoardPath("/Root"));
        NKikimrStateStorage::TEndpointBoardEntry endpoint;
        endpoint.SetAddress("localhost");
        endpoint.SetPort(2135);
        UNIT_ASSERT(endpoint.SerializeToString(&board->InfoEntries[edge].Payload));
        const TCachedMessageData snapshot(board->InfoEntries, node, {}, {}, {}, TBoard::EStatus::Ok, true);
        UNIT_ASSERT(!snapshot.SnapshotHash.empty());
        runtime.Send(cache, edge, node.Release());
        runtime.Send(cache, edge, board.Release());

        const TPathId id(1, 1);
        for (const auto& hash : {TString("stale"), snapshot.SnapshotHash}) {
            runtime.Register(CreateDiscoverer(&MakeEndpointsBoardPath, "/Root", true, edge, cache, {hash}));
            auto navigate = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvNavigateKeySet>(scheme);
            runtime.Send(cache, edge, new TEvDiscovery::TEvTriggerRediscovery(id));
            runtime.GrabEdgeEvent<TEvDiscovery::TEvRediscoveryComplete>(edge);

            auto& request = navigate->Get()->Request;
            auto& entry = request->ResultSet.front();
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(id, id);
            runtime.Send(navigate->Sender, scheme, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request.Release()));
            if (hash == snapshot.SnapshotHash) {
                UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvDiscovery::TEvError>(edge, TDuration::MilliSeconds(100)));
                runtime.Send(cache, edge, new TEvDiscovery::TEvTriggerRediscovery(id));
                runtime.GrabEdgeEvent<TEvDiscovery::TEvRediscoveryComplete>(edge);
                const auto error = runtime.GrabEdgeEvent<TEvDiscovery::TEvError>(edge, TDuration::Seconds(5));
                UNIT_ASSERT(error && error->Get()->Status == TEvDiscovery::TEvError::REDISCOVERY_REQUESTED);
            } else {
                const auto data = runtime.GrabEdgeEvent<TEvDiscovery::TEvDiscoveryData>(edge, TDuration::Seconds(5));
                UNIT_ASSERT(data);
                UNIT_ASSERT_VALUES_EQUAL(data->Get()->CachedMessage, snapshot.CachedMessage);
            }
        }
    }
}

}
