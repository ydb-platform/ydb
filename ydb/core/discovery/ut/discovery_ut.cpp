#include <ydb/core/discovery/discovery.h>
#include <ydb/core/base/path.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDiscovery {

Y_UNIT_TEST_SUITE(DatabaseNodeDiscovery) {
    Y_UNIT_TEST(SelectsComputeDatabase) {
        NActors::TTestActorRuntime runtime;
        TAppPrepare app(TAppPrepare::TLightweightTag{});
        app.AddDomain(TDomainsInfo::TDomain::ConstructEmptyDomain("Root").Release());
        runtime.Initialize(app.Unwrap());
        const auto edge = runtime.AllocateEdgeActor();
        const auto scheme = runtime.AllocateEdgeActor();
        const auto board = runtime.AllocateEdgeActor();
        const auto replica = runtime.AllocateEdgeActor();
        const auto localActor = runtime.AllocateEdgeActor();
        const TActorId localService(runtime.GetNodeId(), "testCompile1");
        runtime.RegisterService(MakeSchemeCacheID(), scheme);
        runtime.RegisterService(MakeStateStorageProxyID(), board);
        runtime.RegisterService(localService, localActor);

        using TEvNavigate = TEvTxProxySchemeCache::TEvNavigateKeySet;
        using TNavigate = NSchemeCache::TSchemeCacheNavigate;
        using TMode = NKikimrSubDomains::EServerlessComputeResourcesMode;
        const TString tenant = "/Root/Tenant";
        const TString shared = "/Root/Shared";
        const TPathId tenantId(1, 2);
        const TPathId sharedId(1, 3);
        runtime.GetAppData().TenantName = shared;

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
            runtime.Send(ev->Sender, scheme, NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(request.Release()));
        };

        enum class ELocalTenant { Skip, Available, Unknown };
        struct TScenario {
            TMode Mode;
            bool NoPublisher = false;
            ELocalTenant LocalTenant = ELocalTenant::Skip;
        };
        const TVector<TScenario> modes = {
            {TMode::EServerlessComputeResourcesModeUnspecified},
            {TMode::EServerlessComputeResourcesModeShared},
            {TMode::EServerlessComputeResourcesModeExclusive},
            {TMode::EServerlessComputeResourcesModeUnspecified, true},
            {TMode::EServerlessComputeResourcesModeShared, false, ELocalTenant::Available},
            {TMode::EServerlessComputeResourcesModeExclusive, false, ELocalTenant::Available},
            {TMode::EServerlessComputeResourcesModeShared, false, ELocalTenant::Unknown},
        };
        for (const auto& [mode, noPublisher, localTenant] : modes) {
            const bool legacy = mode == TMode::EServerlessComputeResourcesModeUnspecified;
            const bool useShared = mode == TMode::EServerlessComputeResourcesModeShared;
            const auto& expected = useShared ? shared : tenant;
            const auto preferLocal = localTenant == ELocalTenant::Skip ? TActorId{} : localService;
            runtime.Register(CreateDiscoverer(&MakeEndpointsBoardPath, tenant, edge, preferLocal));
            auto navigate = runtime.GrabEdgeEvent<TEvNavigate>(scheme);
            auto& request = *navigate->Get()->Request;
            UNIT_ASSERT_VALUES_EQUAL(request.ResultSet.size(), preferLocal ? 2u : 1u);
            UNIT_ASSERT_VALUES_EQUAL(CanonizePath(request.ResultSet.front().Path), tenant);
            UNIT_ASSERT(!request.ResultSet.front().SyncVersion);
            if (preferLocal) {
                auto& local = request.ResultSet.back();
                UNIT_ASSERT_VALUES_EQUAL(CanonizePath(local.Path), shared);
                if (localTenant == ELocalTenant::Unknown) {
                    local.Status = TNavigate::EStatus::PathErrorUnknown;
                    ++request.ErrorCount;
                } else {
                    local.Status = TNavigate::EStatus::Ok;
                    local.Kind = TNavigate::KindExtSubdomain;
                    local.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(sharedId, sharedId);
                }
            }
            reply(navigate, tenant, legacy ? TNavigate::KindSubdomain : TNavigate::KindExtSubdomain,
                tenantId, legacy ? tenantId : sharedId, mode);
            if (useShared && localTenant == ELocalTenant::Available) {
                const auto data = runtime.GrabEdgeEvent<TEvDiscovery::TEvDiscoveryData>(edge, TDuration::Seconds(5));
                UNIT_ASSERT(data);
                UNIT_ASSERT_VALUES_EQUAL(data->Get()->Database, shared);
                UNIT_ASSERT_VALUES_EQUAL(data->Get()->LocalNodeId, runtime.GetNodeId());
                UNIT_ASSERT(data->Get()->InfoEntries.empty());
                continue;
            }
            if (useShared) {
                navigate = runtime.GrabEdgeEvent<TEvNavigate>(scheme);
                UNIT_ASSERT_VALUES_EQUAL(navigate->Get()->Request->ResultSet.front().TableId.PathId, sharedId);
                reply(navigate, shared, TNavigate::KindExtSubdomain, sharedId, sharedId);
            }

            const auto resolve = runtime.GrabEdgeEvent<TEvStateStorage::TEvResolveBoard>(board);
            auto resolved = THolder<TEvStateStorage::TEvResolveReplicasList>(NActors::NewEvent<TEvStateStorage::TEvResolveReplicasList>());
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
            runtime.Send(NActors::IEventHandle::Create(lookup->Sender, replica, info.Release(), 0, lookup->Cookie));

            if (noPublisher) {
                const auto error = runtime.GrabEdgeEvent<TEvDiscovery::TEvError>(edge);
                UNIT_ASSERT(error->Get()->Status == TEvDiscovery::TEvError::RESOLVE_ERROR);
                UNIT_ASSERT_STRING_CONTAINS(error->Get()->Error,
                    TStringBuilder() << "Compute nodes are unavailable for database '" << tenant << "'");
                continue;
            }
            const auto data = runtime.GrabEdgeEvent<TEvDiscovery::TEvDiscoveryData>(edge);
            UNIT_ASSERT_VALUES_EQUAL(data->Get()->Database, expected);
            UNIT_ASSERT_VALUES_EQUAL(data->Get()->LocalNodeId, 0u);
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

        auto node = THolder<TEvInterconnect::TEvNodeInfo>(NActors::NewEvent<TEvInterconnect::TEvNodeInfo>(runtime.GetNodeId(0)));
        using TBoard = TEvStateStorage::TEvBoardInfo;
        auto board = THolder<TBoard>(NActors::NewEvent<TBoard>(TBoard::EStatus::Ok, MakeEndpointsBoardPath("/Root")));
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
            runtime.Send(cache, edge, NActors::NewEvent<TEvDiscovery::TEvTriggerRediscovery>(id));
            runtime.GrabEdgeEvent<TEvDiscovery::TEvRediscoveryComplete>(edge);

            auto& request = navigate->Get()->Request;
            auto& entry = request->ResultSet.front();
            entry.Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
            entry.DomainInfo = MakeIntrusive<NSchemeCache::TDomainInfo>(id, id);
            runtime.Send(navigate->Sender, scheme, NActors::NewEvent<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(request.Release()));
            if (hash == snapshot.SnapshotHash) {
                UNIT_ASSERT(!runtime.GrabEdgeEvent<TEvDiscovery::TEvError>(edge, TDuration::MilliSeconds(100)));
                runtime.Send(cache, edge, NActors::NewEvent<TEvDiscovery::TEvTriggerRediscovery>(id));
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
