#include <ydb/core/discovery/discovery.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>

#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/public/api/grpc/ydb_discovery_v1.grpc.pb.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NKikimr::NKqp;

namespace NKikimr::NDiscovery {

auto UnpackDiscoveryData(const TString& data) {
    Ydb::Discovery::ListEndpointsResponse leResponse;
    Ydb::Discovery::ListEndpointsResult leResult;
    auto ok = leResponse.ParseFromString(data);
    UNIT_ASSERT(ok);
    ok = leResponse.operation().result().UnpackTo(&leResult);
    UNIT_ASSERT(ok);
    return leResult;
}

void ValidateDiscovererResponse(TTestActorRuntime& runtime, TActorId edge) {
    auto discoveryDataEvent = runtime.GrabEdgeEvent<TEvDiscovery::TEvDiscoveryData>(edge)->Release();
    UNIT_ASSERT(discoveryDataEvent);

    auto discoveryData = UnpackDiscoveryData(discoveryDataEvent->CachedMessage);
    auto discoverySslData = UnpackDiscoveryData(discoveryDataEvent->CachedMessageSsl);

    UNIT_ASSERT_EQUAL(discoveryData.endpoints_size(), 1);
    UNIT_ASSERT_EQUAL(discoverySslData.endpoints_size(), 0);
}

namespace {

TBridgeInfo::TPtr MakeBridgeInfo(NKikimrBridge::TClusterState::EPileState secondaryState) {
    auto info = std::make_shared<TBridgeInfo>();
    info->Piles.resize(2);
    for (ui32 i = 0; i != 2; ++i) {
        auto& pile = info->Piles[i];
        pile.BridgePileId = TBridgePileId::FromPileIndex(i);
        pile.Name = i ? "secondary" : "primary";
        pile.State = i ? secondaryState : NKikimrBridge::TClusterState::SYNCHRONIZED;
        pile.IsPrimary = i == 0;
    }
    info->PrimaryPile = info->SelfNodePile = &info->Piles[0];
    return info;
}

TMap<TActorId, TEvStateStorage::TBoardInfoEntry> MakeBoardEntries() {
    TMap<TActorId, TEvStateStorage::TBoardInfoEntry> entries;
    for (bool ssl : {false, true}) {
        for (const TString pile : {"primary", "secondary"}) {
            NKikimrStateStorage::TEndpointBoardEntry entry;
            entry.SetAddress(pile);
            entry.SetPort(ssl ? 2136 : 2135);
            entry.SetSsl(ssl);
            entry.SetBridgePileName(pile);
            UNIT_ASSERT(entry.SerializeToString(&entries[TActorId(ssl + 1, pile)].Payload));
        }
    }
    return entries;
}

void CheckEndpoints(const TString& serialized, bool secondaryVisible, bool ssl) {
    const auto result = UnpackDiscoveryData(serialized);
    TSet<TString> addresses;
    for (const auto& endpoint : result.endpoints()) {
        UNIT_ASSERT_VALUES_EQUAL(endpoint.ssl(), ssl);
        addresses.insert(endpoint.address());
    }
    UNIT_ASSERT_VALUES_EQUAL(result.endpoints_size(), secondaryVisible ? 2 : 1);
    UNIT_ASSERT(addresses.contains("primary"));
    UNIT_ASSERT_VALUES_EQUAL(addresses.contains("secondary"), secondaryVisible);
}

} // anonymous namespace

Y_UNIT_TEST_SUITE(Discovery) {
    Y_UNIT_TEST(EndpointsFollowPileServingState) {
        using TState = NKikimrBridge::TClusterState;
        const auto nodeInfo = MakeHolder<TEvInterconnect::TEvNodeInfo>(1);
        for (auto state : {TState::SYNCHRONIZED, TState::HOT_STANDBY, TState::DISCONNECTED, TState::INACTIVE,
                TState::NOT_SYNCHRONIZED_1, TState::NOT_SYNCHRONIZED_2, TState::SUSPENDED}) {
            const bool secondaryVisible = state == TState::SYNCHRONIZED || state == TState::NOT_SYNCHRONIZED_2
                || state == TState::SUSPENDED;
            TCachedMessageData cache(MakeBoardEntries(), nodeInfo, MakeBridgeInfo(state));
            CheckEndpoints(cache.CachedMessage, secondaryVisible, false);
            CheckEndpoints(cache.CachedMessageSsl, secondaryVisible, true);
            if (state == TState::HOT_STANDBY) {
                const auto result = UnpackDiscoveryData(cache.CachedMessage);
                UNIT_ASSERT_VALUES_EQUAL(result.pile_states_size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(result.pile_states(1).pile_name(), "secondary");
                UNIT_ASSERT_EQUAL(result.pile_states(1).state(), Ydb::Bridge::PileState::HOT_STANDBY);
            }
        }
        TCachedMessageData nonBridged(MakeBoardEntries(), nodeInfo, nullptr);
        CheckEndpoints(nonBridged.CachedMessage, true, false);
        CheckEndpoints(nonBridged.CachedMessageSsl, true, true);
    }

    Y_UNIT_TEST(PileStateChangesRefreshCachedEndpoints) {
        TKikimrRunner kikimr(TKikimrSettings{});
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.GetAppData(0).FeatureFlags.SetEnableSubscriptionsInDiscovery(true);
        const auto edge = runtime.AllocateEdgeActor();
        const auto cache = runtime.Register(CreateDiscoveryCache({}, edge));
        runtime.GrabEdgeEvent<TEvInterconnect::TEvGetNode>(edge);

        auto setState = [&](NKikimrBridge::TClusterState::EPileState state) {
            runtime.Send(cache, edge, new TEvNodeWardenStorageConfig(nullptr, true, MakeBridgeInfo(state)));
        };
        setState(NKikimrBridge::TClusterState::SYNCHRONIZED);
        runtime.Send(cache, edge, new TEvInterconnect::TEvNodeInfo(runtime.GetNodeId(0)));
        auto board = MakeHolder<TEvStateStorage::TEvBoardInfo>(TEvStateStorage::TEvBoardInfo::EStatus::Ok,
            MakeEndpointsBoardPath("/Root"));
        board->InfoEntries = MakeBoardEntries();
        runtime.Send(cache, edge, board.Release());

        auto check = [&](bool secondaryVisible, bool serialized) {
            runtime.Register(CreateDiscoverer(&MakeEndpointsBoardPath, "/Root", serialized, edge, cache));
            const auto response = runtime.GrabEdgeEvent<TEvDiscovery::TEvDiscoveryData>(edge);
            UNIT_ASSERT_EQUAL(response->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
            if (serialized) {
                CheckEndpoints(response->Get()->CachedMessage, secondaryVisible, false);
                CheckEndpoints(response->Get()->CachedMessageSsl, secondaryVisible, true);
            } else {
                const auto nodeInfo = MakeHolder<TEvInterconnect::TEvNodeInfo>(runtime.GetNodeId(0));
                TCachedMessageData data(response->Get()->InfoEntries, nodeInfo, response->Get()->BridgeInfo);
                CheckEndpoints(data.CachedMessage, secondaryVisible, false);
                CheckEndpoints(data.CachedMessageSsl, secondaryVisible, true);
            }
        };
        check(true, true);
        // No board update accompanies these transitions; both response paths must use the latest pile state.
        setState(NKikimrBridge::TClusterState::HOT_STANDBY);
        check(false, true);
        setState(NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_1);
        check(false, false);
        setState(NKikimrBridge::TClusterState::NOT_SYNCHRONIZED_2);
        check(true, true);
    }

    Y_UNIT_TEST(RepeatedBoardUpdate) {
        const TActorId owner(1, 42);
        TCachedMessageData data("", "", {});
        UNIT_ASSERT(data.UpdateEntries({{owner, {"endpoint", false}}}));
        UNIT_ASSERT(!data.UpdateEntries({{owner, {"endpoint", false}}}));
        UNIT_ASSERT(data.UpdateEntries({{owner, {"", true}}}));
        UNIT_ASSERT(!data.UpdateEntries({{owner, {"", true}}}));
    }

    Y_UNIT_TEST(LongPollReturnsCoalescedBoardUpdates) {
        TKikimrRunner kikimr(TKikimrSettings{}.SetUseRealThreads(false).SetWithSampleTables(false));
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        runtime.GetAppData(0).FeatureFlags.SetEnableDiscoveryLongPolling(true);
        runtime.GetAppData(0).FeatureFlags.SetEnableSubscriptionsInDiscovery(false);
        const auto edge = runtime.AllocateEdgeActor();
        const auto cache = runtime.Register(CreateDiscoveryCache({}, edge, true));
        runtime.EnableScheduleForActor(cache, false);
        runtime.GrabEdgeEvent<TEvInterconnect::TEvGetNode>(edge);
        runtime.Send(cache, edge, new TEvInterconnect::TEvNodeInfo(runtime.GetNodeId(0)));

        auto lookupPath = [](const TString&) { return MakeEndpointsBoardPath("/Root/test-poll"); };
        const TString path = lookupPath("/Root");
        NKikimrStateStorage::TEndpointBoardEntry endpoint;
        endpoint.SetAddress("host");
        endpoint.SetPort(2135);
        const auto initialPayload = endpoint.SerializeAsString();
        size_t lookups = 0;
        auto board = runtime.AddObserver<TEvStateStorage::TEvBoardInfo>([&](TEvStateStorage::TEvBoardInfo::TPtr& ev) {
            if (ev->Recipient == cache) {
                ++lookups;
                ev->Get()->InfoEntries[edge] = {initialPayload, false};
            }
        });
        runtime.Register(CreateDiscoverer(lookupPath, "/Root", true, edge, cache));
        auto read = [&] {
            return UnpackDiscoveryData(runtime.GrabEdgeEvent<TEvDiscovery::TEvDiscoveryData>(edge)->Get()->CachedMessage);
        };
        auto poll = std::make_shared<TListEndpointsOptions>();
        poll->SnapshotHash = read().snapshot_hash();
        UNIT_ASSERT(!poll->SnapshotHash.empty());
        const auto discoverer = runtime.Register(CreateDiscoverer(lookupPath, "/Root", true, edge, cache, poll));
        bool parked = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->Recipient == cache && ev->Sender == discoverer) {
                parked = true;
            }
        });
        runtime.WaitFor("long poll to reach the cache", [&] { return parked; });

        auto tick = [&] { runtime.Send(cache, edge, new TEvents::TEvWakeup()); };
        tick();
        tick();
        for (ui32 port : {2136, 2137}) {
            endpoint.SetPort(port);
            auto delta = MakeHolder<TEvStateStorage::TEvBoardInfoUpdate>(TEvStateStorage::TEvBoardInfo::EStatus::Ok, path);
            delta->Updates[edge] = {endpoint.SerializeAsString(), false};
            runtime.Send(cache, edge, delta.Release());
        }
        auto stale = std::make_shared<TListEndpointsOptions>();
        stale->SnapshotHash = "stale";
        runtime.Register(CreateDiscoverer(lookupPath, "/Root", true, edge, cache, stale));
        UNIT_ASSERT_VALUES_EQUAL(read().snapshot_hash(), poll->SnapshotHash);
        tick();
        const auto result = read();
        UNIT_ASSERT_VALUES_EQUAL(result.endpoints_size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(result.endpoints(0).port(), 2137);
        UNIT_ASSERT_UNEQUAL(result.snapshot_hash(), poll->SnapshotHash);
        UNIT_ASSERT_VALUES_EQUAL(lookups, 1);

        // The last waiter received its change. An idle subscription expires after the grace tick.
        tick();
        tick();
        runtime.Register(CreateDiscoverer(lookupPath, "/Root", true, edge, cache, stale));
        UNIT_ASSERT_VALUES_EQUAL(read().snapshot_hash(), poll->SnapshotHash);
        UNIT_ASSERT_VALUES_EQUAL(lookups, 2);
    }

    Y_UNIT_TEST(SnapshotHashUsesVisibleEndpoints) {
        const TActorId first(1, 42), second(2, 42);
        const auto node = MakeHolder<TEvInterconnect::TEvNodeInfo>(1);
        NKikimrStateStorage::TEndpointBoardEntry a, b;
        a.SetAddress("a");
        a.AddServices("a");
        a.AddServices("z");
        a.AddAddressesV4("192.0.2.1");
        a.AddAddressesV4("192.0.2.3");
        a.AddAddressesV6("2001:db8::1");
        a.AddAddressesV6("2001:db8::3");
        a.SetNodeId(1);
        a.SetDataCenter("dc-a");
        b.SetAddress("a");
        b.AddServices("a");
        b.SetNodeId(2);
        b.SetDataCenter("dc-b");
        auto snapshot = [&](bool swap, const TSet<TString>& services = {}) {
            return TCachedMessageData({{first, {(swap ? b : a).SerializeAsString(), false}},
                                       {second, {(swap ? a : b).SerializeAsString(), false}}},
                node, nullptr, {}, services, TEvStateStorage::TEvBoardInfo::EStatus::Ok, true);
        };
        node->Node = MakeHolder<TEvInterconnect::TNodeInfo>();
        node->Node->Location = TNodeLocation("dc-a");
        const auto initial = snapshot(false);
        node->Node->Location = TNodeLocation("dc-b");
        const auto peer = snapshot(false);
        UNIT_ASSERT_VALUES_EQUAL(UnpackDiscoveryData(initial.CachedMessage).self_location(), "dc-a");
        UNIT_ASSERT_VALUES_EQUAL(UnpackDiscoveryData(peer.CachedMessage).self_location(), "dc-b");
        UNIT_ASSERT_VALUES_EQUAL(initial.SnapshotHash, peer.SnapshotHash);
        UNIT_ASSERT_VALUES_EQUAL(initial.SnapshotHashSsl, peer.SnapshotHashSsl);
        UNIT_ASSERT_VALUES_EQUAL(UnpackDiscoveryData(initial.CachedMessage).endpoints_size(), 1);
        a.MutableServices()->SwapElements(0, 1);
        a.MutableAddressesV4()->SwapElements(0, 1);
        a.MutableAddressesV6()->SwapElements(0, 1);
        UNIT_ASSERT_VALUES_EQUAL(initial.SnapshotHash, snapshot(true).SnapshotHash);
        b.SetPort(0);
        UNIT_ASSERT_VALUES_EQUAL(initial.SnapshotHash, snapshot(true).SnapshotHash);
        b.ClearPort();
        b.AddServices("a");
        UNIT_ASSERT_VALUES_EQUAL(initial.SnapshotHash, snapshot(true).SnapshotHash);
        const auto filtered = snapshot(false, {"z"});
        b.SetPort(2345);
        UNIT_ASSERT_UNEQUAL(initial.SnapshotHash, snapshot(false).SnapshotHash);
        UNIT_ASSERT_VALUES_EQUAL(filtered.SnapshotHash, snapshot(false, {"z"}).SnapshotHash);
        UNIT_ASSERT_VALUES_EQUAL(initial.SnapshotHashSsl, snapshot(false).SnapshotHashSsl);
    }

    Y_UNIT_TEST(DelayedNameserviceResponse) {
        TKikimrRunner kikimr(TKikimrSettings{});

        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        auto edge = runtime.AllocateEdgeActor();
 
        auto cache = runtime.Register(CreateDiscoveryCache({}, edge));
        auto discoverer = runtime.Register(CreateDiscoverer(&MakeEndpointsBoardPath, "/Root", true, edge, cache));
        Y_UNUSED(discoverer);

        auto getNodeEvent = runtime.GrabEdgeEvent<TEvInterconnect::TEvGetNode>(edge)->Release();

        runtime.Send(GetNameserviceActorId(), edge, getNodeEvent.Release());

        auto nodeInfoEvent = runtime.GrabEdgeEvent<TEvInterconnect::TEvNodeInfo>(edge)->Release();

        Sleep(TDuration::Seconds(1));

        runtime.Send(cache, edge, nodeInfoEvent.Release());

        ValidateDiscovererResponse(runtime, edge);
    }

    Y_UNIT_TEST(SecondDiscovererRequestBeforeNameserviceResponse) {
        TKikimrRunner kikimr(TKikimrSettings{});

        auto& runtime = *kikimr.GetTestServer().GetRuntime();

        auto edge = runtime.AllocateEdgeActor();

        auto discovererEdge1 = runtime.AllocateEdgeActor();
        auto discovererEdge2 = runtime.AllocateEdgeActor();

        auto cache = runtime.Register(CreateDiscoveryCache({}, edge));
        auto discoverer1 = runtime.Register(CreateDiscoverer(&MakeEndpointsBoardPath, "/Root", true, discovererEdge1, cache));
        Y_UNUSED(discoverer1);

        auto getNodeEvent = runtime.GrabEdgeEvent<TEvInterconnect::TEvGetNode>(edge)->Release();

        runtime.Send(GetNameserviceActorId(), edge, getNodeEvent.Release());

        auto nodeInfoEvent = runtime.GrabEdgeEvent<TEvInterconnect::TEvNodeInfo>(edge)->Release();

        Sleep(TDuration::Seconds(1));

        auto discoverer2 = runtime.Register(CreateDiscoverer(&MakeEndpointsBoardPath, "/Root", true, discovererEdge2, cache));
        Y_UNUSED(discoverer2);

        Sleep(TDuration::Seconds(1));

        runtime.Send(cache, edge, nodeInfoEvent.Release());

        ValidateDiscovererResponse(runtime, discovererEdge1);
        ValidateDiscovererResponse(runtime, discovererEdge2);
    }
}

}
