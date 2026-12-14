#include <ydb/core/discovery/discovery.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDiscovery {

Y_UNIT_TEST_SUITE(DatabaseNodeDiscovery) {
    Y_UNIT_TEST(FollowsComputeModeChanges) {
        NActors::TTestActorRuntime runtime;
        TAppPrepare app(TAppPrepare::TLightweightTag{});
        app.AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("Root").Release());
        runtime.Initialize(app.Unwrap());
        const auto edge = runtime.AllocateEdgeActor();
        const auto scheme = runtime.AllocateEdgeActor();
        const auto board = runtime.AllocateEdgeActor();
        const auto replica = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeSchemeCacheID(), scheme);
        runtime.RegisterService(MakeStateStorageProxyID(), board);

        using TEvNavigate = TEvTxProxySchemeCache::TEvNavigateKeySet;
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        using TMode = NKikimrSubDomains::EServerlessComputeResourcesMode;
        const TString tenant = "/Root/Tenant";
        const TString shared = "/Root/Shared";
        const TPathId tenantId(1, 2);
        const TPathId sharedId(1, 3);

        const auto reply = [&](TEvNavigate::TPtr& ev, const TString& database, TNavigate::EKind kind,
            const TPathId& domain, const TPathId& resources, TMode mode = TMode::EServerlessComputeResourcesModeUnspecified)
        {
            auto& request = ev->Get()->Request;
            auto& entry = request->ResultSet.front();
            entry.Status = TNavigate::EStatus::Ok;
            entry.Kind = kind;
            entry.Path = SplitPath(database);
            entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(domain, resources);
            if (mode != TMode::EServerlessComputeResourcesModeUnspecified) {
                entry.DomainInfo->ServerlessComputeResourcesMode = mode;
            }
            runtime.Send(ev->Sender, scheme, new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request.Release()));
        };

        struct TScenario {
            TMode Initial;
            TMode Final;
            bool NoPublisher = false;
        };
        const TVector<TScenario> modes = {
            {TMode::EServerlessComputeResourcesModeUnspecified, TMode::EServerlessComputeResourcesModeUnspecified},
            {TMode::EServerlessComputeResourcesModeShared, TMode::EServerlessComputeResourcesModeShared},
            {TMode::EServerlessComputeResourcesModeExclusive, TMode::EServerlessComputeResourcesModeExclusive},
            {TMode::EServerlessComputeResourcesModeShared, TMode::EServerlessComputeResourcesModeExclusive},
            {TMode::EServerlessComputeResourcesModeExclusive, TMode::EServerlessComputeResourcesModeShared},
            {TMode::EServerlessComputeResourcesModeUnspecified, TMode::EServerlessComputeResourcesModeUnspecified, true},
        };
        for (const auto& [mode, finalMode, noPublisher] : modes) {
            const bool legacy = mode == TMode::EServerlessComputeResourcesModeUnspecified;
            const bool useShared = mode == TMode::EServerlessComputeResourcesModeShared;
            const auto& expected = useShared ? shared : tenant;
            runtime.Register(CreateDiscoverer(&MakeEndpointsBoardPath, tenant, edge));
            auto navigate = runtime.GrabEdgeEvent<TEvNavigate>(scheme);
            UNIT_ASSERT_VALUES_EQUAL(CanonizePath(navigate->Get()->Request->ResultSet.front().Path), tenant);
            UNIT_ASSERT(!navigate->Get()->Request->ResultSet.front().SyncVersion);
            reply(navigate, tenant, legacy ? TNavigate::KindSubdomain : TNavigate::KindExtSubdomain,
                tenantId, legacy ? tenantId : sharedId, mode);
            if (useShared) {
                navigate = runtime.GrabEdgeEvent<TEvNavigate>(scheme);
                UNIT_ASSERT_VALUES_EQUAL(navigate->Get()->Request->ResultSet.front().TableId.PathId, sharedId);
                reply(navigate, shared, TNavigate::KindExtSubdomain, sharedId, sharedId);
            }

            const auto resolve = runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveBoard>(board);
            auto resolved = MakeHolder<TEvStateStorage::TEvResolveReplicasList>();
            resolved->ClusterStateGeneration = 1;
            resolved->ClusterStateGuid = 1;
            resolved->ReplicaGroups.push_back({{replica}, false, ERingGroupState::PRIMARY});
            runtime.Send(resolve->Sender, board, resolved.Release());

            const auto lookup = runtime.GrabEdgeEvent<TEvStateStorage::TEvReplicaBoardLookup>(replica);
            const auto& record = lookup->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(record.GetPath(), MakeEndpointsBoardPath(expected));
            auto info = MakeHolder<TEvStateStorage::TEvReplicaBoardInfo>(
                record.GetPath(), noPublisher, record.GetClusterStateGeneration(), record.GetClusterStateGuid());
            if (!noPublisher) {
                NActors::ActorIdToProto(edge, info->Record.AddInfo()->MutableOwner());
            }
            runtime.Send(new NActors::IEventHandle(lookup->Sender, replica, info.Release(), 0, lookup->Cookie));

            if (noPublisher) {
                const auto error = runtime.GrabEdgeEvent<TEvDiscovery::TEvError>(edge);
                UNIT_ASSERT(error->Get()->Status == TEvDiscovery::TEvError::RESOLVE_ERROR);
                UNIT_ASSERT_STRING_CONTAINS(error->Get()->Error,
                    TStringBuilder() << "Compute nodes are unavailable for database '" << tenant << "'");
                continue;
            }
            if (!legacy) {
                // The old board remains reachable while the logical compute mode changes.
                navigate = runtime.GrabEdgeEvent<TEvNavigate>(scheme);
                UNIT_ASSERT_VALUES_EQUAL(CanonizePath(navigate->Get()->Request->ResultSet.front().Path), tenant);
                UNIT_ASSERT(navigate->Get()->Request->ResultSet.front().SyncVersion);
                reply(navigate, tenant, TNavigate::KindExtSubdomain, tenantId, sharedId, finalMode);
            }
            if (mode != finalMode) {
                const auto error = runtime.GrabEdgeEvent<TEvDiscovery::TEvError>(edge);
                UNIT_ASSERT(error->Get()->Status == TEvDiscovery::TEvError::RESOLVE_ERROR);
                continue;
            }
            const auto data = runtime.GrabEdgeEvent<TEvDiscovery::TEvDiscoveryData>(edge);
            UNIT_ASSERT_VALUES_EQUAL(data->Get()->Database, expected);
            UNIT_ASSERT(data->Get()->InfoEntries.contains(edge));
        }
    }
}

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
