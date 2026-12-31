#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/base/tablet_pipe.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TTabletResolver) {

    Y_UNIT_TEST(TabletResolvePriority) {
        TEvTabletResolver::TEvForward::TResolveFlags flags;
        flags.SetAllowFollower(true); // this actually sets PreferFollower
        flags.SetPreferLocal(true);
        auto localNodeLeader = flags.GetTabletPriority(true, true, false);
        auto localNodeFollower = flags.GetTabletPriority(true, true, true);
        auto localDcLeader = flags.GetTabletPriority(false, true, false);
        auto localDcFollower = flags.GetTabletPriority(false, true, true);
        auto remoteDcLeader = flags.GetTabletPriority(false, false, false);
        auto remoteDcFollower = flags.GetTabletPriority(false, false, true);

        // Since PreferLocal is set we must prefer local node follower
        UNIT_ASSERT_GT(localNodeFollower, localDcFollower);
        UNIT_ASSERT_GT(localNodeFollower, remoteDcFollower);
        UNIT_ASSERT_GT(localDcFollower, remoteDcFollower);

        // Since PreferFollower is set we must prefer local dc follower over
        // any leader, even when that leader is on local node
        UNIT_ASSERT_GT(localNodeFollower, remoteDcLeader);
        UNIT_ASSERT_GT(localDcFollower, remoteDcLeader);
        UNIT_ASSERT_GT(localNodeFollower, localDcLeader);
        UNIT_ASSERT_GT(localDcFollower, localDcLeader);
        UNIT_ASSERT_GT(localNodeFollower, localNodeLeader);
        UNIT_ASSERT_GT(localDcFollower, localNodeLeader);

        // We still expect local dc leader to be preferred to remote dc follower
        UNIT_ASSERT_GT(localNodeLeader, remoteDcFollower);
        UNIT_ASSERT_GT(localDcLeader, remoteDcFollower);
    }

    class TRegisterTabletInfo : public TActorBootstrapped<TRegisterTabletInfo> {
    public:
        TRegisterTabletInfo(const TActorId& edge, ui64 tabletId, ui32 gen, TActorId leader, TActorId leaderTablet)
            : Edge(edge)
            , TabletId(tabletId)
            , Generation(gen)
            , Leader(leader)
            , LeaderTablet(leaderTablet)
        { }

        void Bootstrap() {
            ProxyId = MakeStateStorageProxyID();
            Send(ProxyId, NActors::NewEvent<TEvStateStorage::TEvLookup>(TabletId, 0, TEvStateStorage::TProxyOptions(TEvStateStorage::TProxyOptions::SigSync)));
            Become(&TThis::StateLookup);
        }

        STFUNC(StateLookup) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvStateStorage::TEvInfo, HandleLookup);
            }
        }

        void HandleLookup(TEvStateStorage::TEvInfo::TPtr& ev) {
            auto* msg = ev->Get();
            Y_ABORT_UNLESS(msg->Signature.Size());
            Signature = msg->Signature;

            Send(ProxyId, NActors::NewEvent<TEvStateStorage::TEvUpdate>(TabletId, 0, Leader, LeaderTablet, Generation, 0, Signature, TEvStateStorage::TProxyOptions::SigSync));
            Become(&TThis::StateUpdate);
        }

        STFUNC(StateUpdate) {
            switch (ev->GetTypeRewrite()) {
                hFunc(TEvStateStorage::TEvInfo, HandleUpdate);
            }
        }

        void HandleUpdate(TEvStateStorage::TEvInfo::TPtr& ev) {
            Send(Edge, ev->Release().Release());
            PassAway();
        }

    private:
        const TActorId Edge;
        const ui64 TabletId;
        const ui32 Generation;
        const TActorId Leader;
        const TActorId LeaderTablet;
        TActorId ProxyId;

        TEvStateStorage::TSignature Signature;
    };

    void DoRegisterTabletInfo(TTestBasicRuntime& runtime, ui64 tabletId, ui32 gen, TActorId leader, TActorId leaderTablet) {
        const TActorId edge = runtime.AllocateEdgeActor();
        runtime.Register(new TRegisterTabletInfo(edge, tabletId, gen, leader, leaderTablet));
        auto ev = runtime.GrabEdgeEventRethrow<TEvStateStorage::TEvInfo>(edge);
        auto* msg = ev->Get();
        UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
    }

    THolder<TEvTabletResolver::TEvForwardResult> DoResolveTablet(TTestBasicRuntime& runtime, ui64 tabletId,
            TEvTabletResolver::TEvForward::TResolveFlags flags = {}) {
        const TActorId edge = runtime.AllocateEdgeActor();
        runtime.Send(IEventHandle::Create(MakeTabletResolverID(), edge, NActors::NewEvent<TEvTabletResolver::TEvForward>(tabletId, nullptr, flags)));
        auto ev = runtime.GrabEdgeEventRethrow<TEvTabletResolver::TEvForwardResult>(edge);
        return std::move(ev->Release());
    }

    void DoSendNodeProblem(TTestBasicRuntime& runtime, ui32 nodeId, ui64 problemEpoch) {
        runtime.Send(IEventHandle::Create(MakeTabletResolverID(), TActorId(), NActors::NewEvent<TEvTabletResolver::TEvNodeProblem>(nodeId, problemEpoch)));
    }

    Y_UNIT_TEST(ResolveEndpointPoolUsesBestDatacenter) {
        TTestBasicRuntime runtime(2, 2, false);
        SetupTabletServices(runtime);

        const ui64 tablet = 123;
        const auto leader = runtime.AllocateEdgeActor(1);
        const auto userLeader = runtime.AllocateEdgeActor(1);
        DoRegisterTabletInfo(runtime, tablet, 1, leader, userLeader);
        UNIT_ASSERT_VALUES_EQUAL(DoResolveTablet(runtime, tablet)->Tablet, leader);
        const auto watch = runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(leader);
        auto update = MakeHolder<TEvTablet::TEvTabletStateUpdate>(tablet, watch->Get()->Record.GetSeqNo(),
            NKikimrTabletBase::TEvTabletStateUpdate::StateActive, userLeader);
        TVector<TActorId> local;
        TVector<TActorId> remote;
        for (ui32 id = 1; id <= 100; ++id) {
            const ui32 node = id <= 4 ? 0 : 1;
            const auto actor = runtime.AllocateEdgeActor(node);
            (node == 0 ? local : remote).push_back(actor);
            auto* follower = update->Record.AddReadyFollowers();
            ActorIdToProto(actor, follower->MutableActorId());
            TEvTablet::SetReadyFollower(follower, id, runtime.AllocateEdgeActor(node));
        }
        THashSet<TActorId> watched;
        const auto followerWatch = runtime.AddObserver<TEvTablet::TEvTabletStateSubscribe>([&](const auto& ev) {
            if (ev->Sender == watch->Sender && ev->GetRecipientRewrite() != leader) {
                watched.insert(ev->GetRecipientRewrite());
            }
        });
        runtime.Send(new IEventHandle(watch->Sender, leader, update.Release(), 0, watch->Cookie), 1, true);
        runtime.WaitFor("followers registered at the resolver", [&] { return watched.size() == 100; }, TDuration::Seconds(5));

        auto resolve = [&](TVector<TActorId> preferred, TVector<TActorId> avoid = {}, TVector<TActorId> unavailable = {}) {
            const auto sender = runtime.AllocateEdgeActor();
            auto request = MakeHolder<TEvTabletResolver::TEvForward>(tablet, nullptr);
            request->ResolveFlags.SetAllowFollower(true);
            request->MaxEndpoints = 3;
            request->PreferredTablets = std::move(preferred);
            request->AvoidTablets = std::move(avoid);
            request->UnavailableTablets = std::move(unavailable);
            runtime.Send(new IEventHandle(MakeTabletResolverID(), sender, request.Release()), 0, true);
            auto reply = runtime.GrabEdgeEventRethrow<TEvTabletResolver::TEvForwardResult>(sender);
            UNIT_ASSERT_VALUES_EQUAL(reply->Get()->Status, NKikimrProto::OK);
            return std::move(reply->Get()->Endpoints);
        };
        auto checkFollowers = [](const auto& endpoints, ui32 node) {
            UNIT_ASSERT_VALUES_EQUAL(endpoints.size(), 3u);
            THashSet<TActorId> unique;
            for (const auto& endpoint : endpoints) {
                UNIT_ASSERT(!endpoint.Leader);
                UNIT_ASSERT(endpoint.TabletActor && endpoint.TabletActor.NodeId() == node);
                UNIT_ASSERT_VALUES_EQUAL(endpoint.Tablet.NodeId(), node);
                UNIT_ASSERT(unique.insert(endpoint.Tablet).second);
            }
        };
        const auto endpoints = resolve({local.back(), remote.back()});
        checkFollowers(endpoints, runtime.GetNodeId(0));
        UNIT_ASSERT_VALUES_EQUAL(endpoints.front().Tablet, local.back());
        checkFollowers(resolve({}, local), runtime.GetNodeId(1));

        auto unavailable = local;
        unavailable.insert(unavailable.end(), remote.begin(), remote.end());
        auto backedOff = unavailable;
        backedOff.push_back(leader);
        const auto retried = resolve({}, backedOff, unavailable);
        UNIT_ASSERT_VALUES_EQUAL(retried.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(retried.front().Tablet, leader);

        auto retire = [&](const auto& replicas) {
            for (const auto& replica : replicas) {
                runtime.Send(new IEventHandle(MakeTabletResolverID(), {},
                    new TEvTabletResolver::TEvTabletProblem(tablet, replica,
                        TEvTabletResolver::TEvTabletProblem::EReason::ActorGone)), 0, true);
            }
        };
        retire(local);
        checkFollowers(resolve({local.back()}), runtime.GetNodeId(1));
        retire(remote);
        const auto fallback = resolve({});
        UNIT_ASSERT_VALUES_EQUAL(fallback.size(), 1u);
        UNIT_ASSERT(fallback.front().Leader);
        UNIT_ASSERT_VALUES_EQUAL(fallback.front().Tablet, leader);
    }

    Y_UNIT_TEST(ReadyFollowerSurvivesOlderNodeProblem) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        const ui64 tabletId = 123;
        const ui64 otherTabletId = 234;
        const auto leader = runtime.AllocateEdgeActor(0);
        const auto userLeader = runtime.AllocateEdgeActor(0);
        const auto otherLeader = runtime.AllocateEdgeActor(1);
        DoRegisterTabletInfo(runtime, tabletId, 1, leader, userLeader);
        DoRegisterTabletInfo(runtime, otherTabletId, 1, otherLeader, runtime.AllocateEdgeActor(1));

        UNIT_ASSERT_VALUES_EQUAL(DoResolveTablet(runtime, tabletId)->Tablet, leader);
        auto subscription = runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(leader);
        const auto other = DoResolveTablet(runtime, otherTabletId);
        UNIT_ASSERT_VALUES_EQUAL(other->Tablet, otherLeader);
        const auto follower = runtime.AllocateEdgeActor(1);
        const auto userFollower = runtime.AllocateEdgeActor(1);
        const ui32 followerId = 1;

        // A pipe to the other tablet reports a disconnect on the follower's node.
        DoSendNodeProblem(runtime, follower.NodeId(), other->CacheEpoch);
        auto update = MakeHolder<TEvTablet::TEvTabletStateUpdate>(tabletId, subscription->Get()->Record.GetSeqNo(),
            NKikimrTabletBase::TEvTabletStateUpdate::StateActive, userLeader);
        auto* ready = update->Record.AddReadyFollowers();
        ActorIdToProto(follower, ready->MutableActorId());
        TEvTablet::SetReadyFollower(ready, followerId, userFollower);
        runtime.Send(new IEventHandle(subscription->Sender, leader, update.Release(), 0, subscription->Cookie), 0, true);

        // State Storage still has no followers. Only the announcement can resolve this ID.
        TEvTabletResolver::TEvForward::TResolveFlags flags;
        flags.SetFollowerId(followerId);
        const auto resolved = DoResolveTablet(runtime, tabletId, flags);
        UNIT_ASSERT_VALUES_EQUAL(resolved->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(resolved->Tablet, follower);
        UNIT_ASSERT_VALUES_EQUAL(resolved->TabletActor, userFollower);

        using TSubscribe = TEvTablet::TEvTabletStateSubscribe;
        auto initialWatch = runtime.GrabEdgeEventRethrow<TSubscribe>(follower, TDuration::Seconds(5));
        UNIT_ASSERT(initialWatch);
        const auto pipeOwner = runtime.AllocateEdgeActor();
        NTabletPipe::TClientConfig config;
        config.FollowerId = followerId;
        const auto pipe = runtime.Register(NTabletPipe::CreateClient(pipeOwner, tabletId, config));
        auto connect = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvConnect>(follower, TDuration::Seconds(5));
        UNIT_ASSERT(connect);
        // Delivery to a vanished local interconnect session preserves the original remote sender.
        runtime.Send(new IEventHandle(pipe, follower, new TEvents::TEvUndelivered(
            TEvTabletPipe::TEvConnect::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 0, connect->Cookie));
        auto failed = runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(pipeOwner, TDuration::Seconds(5));
        UNIT_ASSERT(failed);
        UNIT_ASSERT_UNEQUAL(failed->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_UNEQUAL(DoResolveTablet(runtime, tabletId, flags)->Status, NKikimrProto::OK);

        auto probe = runtime.GrabEdgeEventRethrow<TSubscribe>(follower, TDuration::Seconds(5));
        UNIT_ASSERT(probe);
        UNIT_ASSERT_UNEQUAL(probe->Cookie, initialWatch->Cookie);
        auto active = MakeHolder<TEvTablet::TEvTabletStateUpdate>(tabletId, probe->Get()->Record.GetSeqNo(),
            NKikimrTabletBase::TEvTabletStateUpdate::StateActive, userFollower);
        active->Record.SetLeader(false);
        runtime.Send(new IEventHandle(probe->Sender, follower, active.Release(), 0, probe->Cookie), 1, true);
        UNIT_ASSERT_VALUES_EQUAL(DoResolveTablet(runtime, tabletId, flags)->Tablet, follower);
    }

    Y_UNIT_TEST(NodeProblem) {
        TTestBasicRuntime runtime(/* nodes */ 3);
        SetupTabletServices(runtime);

        runtime.SetLogPriority(NKikimrServices::TABLET_RESOLVER, NActors::NLog::PRI_DEBUG);

        TActorId firstLeader = runtime.AllocateEdgeActor(0);
        TActorId firstLeaderTablet = runtime.AllocateEdgeActor(0);
        DoRegisterTabletInfo(runtime, 123, 1, firstLeader, firstLeaderTablet);
        TActorId secondLeader = runtime.AllocateEdgeActor(0);
        TActorId secondLeaderTablet = runtime.AllocateEdgeActor(0);
        DoRegisterTabletInfo(runtime, 234, 1, secondLeader, secondLeaderTablet);

        {
            auto msg = DoResolveTablet(runtime, 123);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, firstLeader);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, firstLeaderTablet);
        }

        {
            auto msg = DoResolveTablet(runtime, 234);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, secondLeader);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, secondLeaderTablet);
        }

        // Move both tablets to node 2
        TActorId firstLeaderNode2 = runtime.AllocateEdgeActor(1);
        TActorId firstLeaderTabletNode2 = runtime.AllocateEdgeActor(1);
        DoRegisterTabletInfo(runtime, 123, 2, firstLeaderNode2, firstLeaderTabletNode2);
        TActorId secondLeaderNode2 = runtime.AllocateEdgeActor(1);
        TActorId secondLeaderTabletNode2 = runtime.AllocateEdgeActor(1);
        DoRegisterTabletInfo(runtime, 234, 2, secondLeaderNode2, secondLeaderTabletNode2);

        // We expect tablet resolver to return old cached results
        ui64 problemEpoch;
        {
            auto msg = DoResolveTablet(runtime, 123);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, firstLeader);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, firstLeaderTablet);
            problemEpoch = msg->CacheEpoch;
        }

        {
            auto msg = DoResolveTablet(runtime, 234);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, secondLeader);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, secondLeaderTablet);
        }

        // Let's send a node problem signal, it should invalidate both tablets
        DoSendNodeProblem(runtime, firstLeader.NodeId(), problemEpoch);

        // Check both tablets resolve to a new node
        ui64 nextProblemEpoch1;
        {
            auto msg = DoResolveTablet(runtime, 123);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, firstLeaderNode2);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, firstLeaderTabletNode2);
            UNIT_ASSERT(msg->CacheEpoch > problemEpoch);
            nextProblemEpoch1 = msg->CacheEpoch;
        }

        ui64 nextProblemEpoch2;
        {
            auto msg = DoResolveTablet(runtime, 234);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, secondLeaderNode2);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, secondLeaderTabletNode2);
            UNIT_ASSERT(msg->CacheEpoch > problemEpoch);
            nextProblemEpoch2 = msg->CacheEpoch;
        }

        // Move both tablets to node 3
        TActorId firstLeaderNode3 = runtime.AllocateEdgeActor(2);
        TActorId firstLeaderTabletNode3 = runtime.AllocateEdgeActor(2);
        DoRegisterTabletInfo(runtime, 123, 3, firstLeaderNode3, firstLeaderTabletNode3);
        TActorId secondLeaderNode3 = runtime.AllocateEdgeActor(2);
        TActorId secondLeaderTabletNode3 = runtime.AllocateEdgeActor(2);
        DoRegisterTabletInfo(runtime, 234, 3, secondLeaderNode3, secondLeaderTabletNode3);

        // Send an outdated node problem signal, it should not cause an invalidation
        DoSendNodeProblem(runtime, firstLeaderNode2.NodeId(), problemEpoch);

        // Check both tablets still resolve to node 2
        {
            auto msg = DoResolveTablet(runtime, 123);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, firstLeaderNode2);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, firstLeaderTabletNode2);
        }

        {
            auto msg = DoResolveTablet(runtime, 234);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, secondLeaderNode2);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, secondLeaderTabletNode2);
        }

        // Send a proper node problem signal, it should invalidate the first tablet
        DoSendNodeProblem(runtime, firstLeaderNode2.NodeId(), nextProblemEpoch1);

        // Check the first tablet resolves to node 3
        {
            auto msg = DoResolveTablet(runtime, 123);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, firstLeaderNode3);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, firstLeaderTabletNode3);
        }

        {
            auto msg = DoResolveTablet(runtime, 234);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, secondLeaderNode2);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, secondLeaderTabletNode2);
        }

        // Send a proper node problem signal, it should invalidate the second tablet too
        DoSendNodeProblem(runtime, firstLeaderNode2.NodeId(), nextProblemEpoch2);

        // Check the second tablet resolves to node 3 too
        {
            auto msg = DoResolveTablet(runtime, 123);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, firstLeaderNode3);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, firstLeaderTabletNode3);
        }

        {
            auto msg = DoResolveTablet(runtime, 234);
            UNIT_ASSERT_VALUES_EQUAL(msg->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(msg->Tablet, secondLeaderNode3);
            UNIT_ASSERT_VALUES_EQUAL(msg->TabletActor, secondLeaderTabletNode3);
        }
    }

}

} // namespace NKikimr
