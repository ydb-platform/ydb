#include <ydb/core/base/counters.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/base/tablet_resolver.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/tablet/bootstrapper.h>
#include <ydb/core/tablet/tablet_setup.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/actors/wait_events.h>
#include <ydb/core/testlib/tablet_helpers.h>

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect_impl.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/generic/algorithm.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TabletState) {

    class TSimpleTablet
        : public NKikimr::NTabletFlatExecutor::TTabletActor<TActor<TSimpleTablet>>
        , public NTabletFlatExecutor::TTabletExecutedFlat
    {
    public:
        TSimpleTablet(const TActorId& tablet, TTabletStorageInfo* info)
            : TTabletActor(&TThis::StateInit)
            , TTabletExecutedFlat(info, tablet, nullptr)
        {}

    private:
        void DefaultSignalTabletActive(const TActorContext&) override {
            // must be empty
        }

        void OnActivateExecutor(const TActorContext& ctx) override {
            Become(&TThis::StateWork);
            SignalTabletActive(ctx);
        }

        void OnDetach(const TActorContext& ctx) override {
            return Die(ctx);
        }

        void OnTabletDead(TEvTablet::TEvTabletDead::TPtr&, const TActorContext& ctx) override {
            return Die(ctx);
        }

        STFUNC(StateInit) {
            StateInitImpl(ev, SelfId());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
            default:
                HandleDefaultEvents(ev, SelfId());
            }
        }
    };

    struct TFollowerDiscovery : NUnitTest::TBaseFixture {
        using TFlags = TEvTabletResolver::TEvForward::TResolveFlags;
        using TUpdate = TEvTablet::TEvTabletStateUpdate;
        using TResult = TEvTabletResolver::TEvForwardResult;

        static constexpr ui32 MissingFollowerId = Max<ui32>();

        TTestBasicRuntime Runtime{1, false};
        const ui64 TabletId = TTestTxConfig::TxTablet0;
        TActorId Sender;
        TActorId Leader;
        TActorId Resolver;

        static IActor* CreateUserTablet(const TActorId& tablet, TTabletStorageInfo* info) {
            return new TSimpleTablet(tablet, info);
        }

        void SetUp(NUnitTest::TTestContext&) override {
            SetupTabletServices(Runtime);
            Sender = Runtime.AllocateEdgeActor();
            Resolver = Runtime.GetLocalServiceId(MakeTabletResolverID());
            Leader = StartTestTablet(Runtime, CreateTestTabletInfo(TabletId, TTabletTypes::Dummy), CreateUserTablet);

            TWaitForFirstEvent<TUpdate> active(Runtime, [&](const auto& ev) {
                return ev->Sender == Leader && ev->GetRecipientRewrite() == Sender &&
                    ev->Get()->Record.GetState() == NKikimrTabletBase::TEvTabletStateUpdate::StateActive;
            });
            Runtime.Send(IEventHandle::Create(Leader, Sender, new TEvTablet::TEvTabletStateSubscribe(TabletId, 1)), 0, true);
            active.Wait(TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        }

        static TFlags Follower(ui32 id) {
            TFlags flags;
            flags.SetFollowerId(id);
            return flags;
        }

        void SendResolve(const TActorId& sender, TFlags flags = {}, ui64 cookie = 0) {
            Runtime.Send(IEventHandle::Create(Resolver, sender,
                NActors::NewEvent<TEvTabletResolver::TEvForward>(TabletId, nullptr, flags), 0, cookie), 0, true);
        }

        TResult::TPtr Resolve(TFlags flags, TDuration timeout = TDuration::Seconds(30)) {
            SendResolve(Sender, flags);
            auto ev = Runtime.GrabEdgeEventRethrow<TResult>(Sender, timeout);
            UNIT_ASSERT(ev);
            return ev;
        }

        TResult::TPtr ExpectResolveError(const TActorId& recipient, TDuration timeout) {
            auto result = Runtime.GrabEdgeEventRethrow<TResult>(recipient, timeout);
            UNIT_ASSERT(result);
            UNIT_ASSERT_UNEQUAL(result->Get()->Status, NKikimrProto::OK);
            return result;
        }

        TActorId LaunchFollower(ui32 id) {
            auto setup = MakeIntrusive<TTabletSetupInfo>(CreateUserTablet, TMailboxType::Simple, 0u, TMailboxType::Simple, 0u);
            return Runtime.Register(CreateTabletFollower(Sender,
                CreateTestTabletInfo(TabletId, TTabletTypes::Dummy), setup.Get(), id));
        }

        auto ObserveReadyFollower(const TActorId& actor) {
            return TWaitForFirstEvent<TUpdate>(Runtime, [this, actor](const auto& ev) {
                return ev->Sender == Leader && ev->GetRecipientRewrite() == Resolver &&
                    AnyOf(ev->Get()->Record.GetReadyFollowers(), [&](const auto& follower) {
                        return ActorIdFromProto(follower.GetActorId()) == actor;
                    });
            });
        }

        void WaitForReadyFollower(const TActorId& actor) {
            ObserveReadyFollower(actor).Wait(TDuration::Seconds(30));
        }

        TActorId StartFollower(ui32 id) {
            const auto actor = LaunchFollower(id);
            WaitForReadyFollower(actor);
            return actor;
        }

        void ReattachFollower(const TActorId& follower, ui32 generation) {
            // A leader probes the same live actor after losing its interconnect session.
            auto ready = ObserveReadyFollower(follower);
            Runtime.Send(IEventHandle::Create(follower, Leader,
                new TEvTablet::TEvFollowerRefresh(TabletId, generation)), 0, true);
            ready.Wait(TDuration::Seconds(10));
        }

        bool IsResolverInfo(const TEvStateStorage::TEvInfo::TPtr& ev) const {
            return ev->GetRecipientRewrite() == Resolver && ev->Get()->TabletID == TabletId;
        }

        auto BlockResolverInfo() {
            return TBlockEvents<TEvStateStorage::TEvInfo>(Runtime, [&](const auto& ev) {
                return IsResolverInfo(ev);
            });
        }

        auto BlockResolverLookups() {
            return TBlockEvents<TEvStateStorage::TEvLookup>(Runtime, [&](const auto& ev) {
                return ev->Sender == Resolver && ev->Get()->TabletID == TabletId;
            });
        }

        auto BlockFollowerSubscriptions(THashSet<TActorId> followers) {
            return TBlockEvents<TEvTablet::TEvTabletStateSubscribe>(Runtime, [this, followers = std::move(followers)](const auto& ev) {
                return ev->Sender == Resolver && followers.contains(ev->GetRecipientRewrite()) &&
                    !ev->Get()->Record.GetWatchFollowers();
            });
        }

        void DisconnectFollowerWatch(TBlockEvents<TEvTablet::TEvTabletStateSubscribe>& subscribe) {
            Runtime.WaitFor("follower subscription", [&]{ return !subscribe.empty(); }, TDuration::Seconds(5));
            const auto follower = subscribe.front()->Recipient;
            const auto cookie = subscribe.front()->Cookie;
            subscribe.pop_front();
            Runtime.Send(IEventHandle::Create(Resolver, follower, new TEvents::TEvUndelivered(
                TEvTablet::TEvTabletStateSubscribe::EventType, TEvents::TEvUndelivered::Disconnected), 0, cookie), 0, true);
        }

        auto OmitTabletRole(TActorId actor) {
            return Runtime.AddObserver<TUpdate>([this, actor](auto& ev) {
                if (ev->Sender == actor && ev->GetRecipientRewrite() == Resolver) {
                    ev->Get()->Record.ClearLeader();
                }
            });
        }

        auto ObserveActiveUpdate(const TActorId& actor) {
            return TWaitForFirstEvent<TUpdate>(Runtime, [this, actor](const auto& ev) {
                return ev->Sender == actor && ev->GetRecipientRewrite() == Resolver &&
                    ev->Get()->Record.GetState() == NKikimrTabletBase::TEvTabletStateUpdate::StateActive;
            });
        }

        void ResumeFollowerWatch(const TActorId& follower, TBlockEvents<TEvTablet::TEvTabletStateSubscribe>& subscribe) {
            auto active = ObserveActiveUpdate(follower);
            subscribe.Stop().Unblock();
            active.Wait(TDuration::Seconds(5));
        }

        TActorId StartWatchedFollower(ui32 id) {
            const auto follower = LaunchFollower(id);
            ObserveActiveUpdate(follower).Wait(TDuration::Seconds(5));
            return follower;
        }

        void StopTabletAndWaitForResolver(const TActorId& tablet) {
            TWaitForFirstEvent<TUpdate> dead(Runtime, [&](const auto& ev) {
                return ev->Sender == tablet && ev->GetRecipientRewrite() == Resolver &&
                    (ev->Get()->Record.GetState() == NKikimrTabletBase::TEvTabletStateUpdate::StateTerminating ||
                     ev->Get()->Record.GetState() == NKikimrTabletBase::TEvTabletStateUpdate::StateDead);
            });
            Runtime.Send(IEventHandle::Create(tablet, Sender, new TEvents::TEvPoisonPill()), 0, true);
            dead.Wait(TDuration::Seconds(5));
        }

        TActorId RequestLookupContaining(TBlockEvents<TEvStateStorage::TEvInfo>& lookup, const TActorId& follower) {
            const auto waiting = Runtime.AllocateEdgeActor();
            const auto deadline = Runtime.GetCurrentTime() + TDuration::Seconds(5);
            while (Runtime.GetCurrentTime() < deadline) {
                SendResolve(waiting, Follower(MissingFollowerId));
                Runtime.WaitFor("resolver lookup reply", [&]{ return !lookup.empty(); }, deadline - Runtime.GetCurrentTime());
                if (AnyOf(lookup.front()->Get()->Followers, [&](const auto& f) { return f.Follower == follower; })) {
                    return waiting;
                }
                lookup.Unblock(1);
                ExpectResolveError(waiting, deadline - Runtime.GetCurrentTime());
                Runtime.SimulateSleep(TDuration::MilliSeconds(1));
            }
            UNIT_FAIL("State Storage did not report follower " << follower);
            return {};
        }

        TEvTablet::TEvReady::TPtr PromoteFollower(const TActorId& follower) {
            Runtime.Send(IEventHandle::Create(follower, Sender, NActors::NewEvent<TEvTablet::TEvPromoteToLeader>(0,
                CreateTestTabletInfo(TabletId, TTabletTypes::Dummy))), 0, true);
            auto ready = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvReady>(Sender, TDuration::Seconds(30));
            UNIT_ASSERT(ready);
            UNIT_ASSERT_VALUES_EQUAL(ready->Sender, follower);
            return ready;
        }

        void CheckRegisteredFollower(const TActorId& follower) {
            auto lookup = BlockResolverInfo();
            const auto waiting = RequestLookupContaining(lookup, follower);
            lookup.Stop().Unblock();
            ExpectResolveError(waiting, TDuration::Seconds(1));
        }

        auto BlockFollowerRegistrations(TActorId replica = {}) {
            return TBlockEvents<TEvStateStorage::TEvReplicaRegFollower>(Runtime, [this, replica](const auto& ev) {
                return ev->Get()->Record.GetTabletID() == TabletId && (!replica || ev->GetRecipientRewrite() == replica);
            });
        }

        auto ReportLockedLeader(TActorId replica) {
            return Runtime.AddObserver<TEvStateStorage::TEvReplicaInfo>([this, replica](auto& ev) {
                if (ev->Sender == replica && ev->Get()->Record.GetTabletID() == TabletId) {
                    ev->Get()->Record.ClearCurrentLeaderTablet();
                    ev->Get()->Record.SetLocked(true);
                }
            });
        }

        void WithLookupTimeout(TActorId respondingReplica, TActorId reportedFollower, auto&& sendRequests) {
            auto enableLookupTimeout = Runtime.AddObserver<TEvStateStorage::TEvLookup>([&](const auto& ev) {
                if (ev->Get()->TabletID == TabletId) {
                    Runtime.EnableScheduleForActor(ev->GetRecipientRewrite());
                }
            });
            TBlockEvents<TEvStateStorage::TEvReplicaLookup> silence(Runtime, [&](const auto& ev) {
                return ev->Get()->Record.GetTabletID() == TabletId && ev->GetRecipientRewrite() != respondingReplica;
            });
            TWaitForFirstEvent<TEvStateStorage::TEvInfo> timeout(Runtime, [&](const auto& ev) {
                if (!IsResolverInfo(ev) || ev->Get()->Status != NKikimrProto::TIMEOUT ||
                        ev->Get()->CurrentLeader != (respondingReplica ? Leader : TActorId{})) {
                    return false;
                }
                const auto& followers = ev->Get()->Followers;
                return reportedFollower ? AnyOf(followers, [&](const auto& item) { return item.Follower == reportedFollower; })
                                        : followers.empty();
            });
            sendRequests();
            timeout.Wait(TDuration::Seconds(35));
        }

        void ExpectLookupTimeout(TFlags flags, TActorId respondingReplica = {}) {
            WithLookupTimeout(respondingReplica, {}, [&] { SendResolve(Sender, flags); });
            ExpectResolveError(Sender, TDuration::Seconds(1));
        }

        void ReplyToLookup(const TEvStateStorage::TEvLookup::TPtr& request, NKikimrProto::EReplyStatus status,
                const TActorId& reportedLeader, TVector<TEvStateStorage::TEvInfo::TFollowerInfo> followers = {}) {
            Runtime.Send(IEventHandle::Create(Resolver, request->Recipient,
                NActors::NewEvent<TEvStateStorage::TEvInfo>(status, TabletId, request->Get()->Cookie,
                    reportedLeader, TActorId{}, 1, 0, false, 0, TEvStateStorage::TSignature{}, std::move(followers)), 0, request->Cookie), 0, true);
        }

        void ExpectPartialLookup(TFlags flags, NKikimrProto::EReplyStatus status, const TActorId& reportedLeader,
                TVector<TEvStateStorage::TEvInfo::TFollowerInfo> followers = {}) {
            auto lookup = BlockResolverLookups();
            SendResolve(Sender, flags);
            Runtime.WaitFor("resolver lookup", [&]{ return !lookup.empty(); }, TDuration::Seconds(5));
            ReplyToLookup(lookup.front(), status, reportedLeader, std::move(followers));
            ExpectResolveError(Sender, TDuration::Seconds(5));
        }

        auto HideRegisteredFollowers() {
            return Runtime.AddObserver<TEvStateStorage::TEvInfo>([&](auto& ev) {
                if (IsResolverInfo(ev)) {
                    ev->Get()->Followers.clear();
                }
            });
        }

        auto BlockReadyAnnouncements() {
            return TBlockEvents<TUpdate>(Runtime, [&](const auto& ev) {
                return ev->Sender == Leader && ev->GetRecipientRewrite() == Resolver &&
                    ev->Get()->Record.ReadyFollowersSize();
            });
        }

        void SendWatchedState(const TEvTablet::TEvTabletStateSubscribe::TPtr& watch,
                NKikimrTabletBase::TEvTabletStateUpdate::EState state, TActorId userActor = {}) {
            auto* update = new TUpdate(TabletId, watch->Get()->Record.GetSeqNo(), state, userActor);
            Runtime.Send(IEventHandle::Create(Resolver, watch->Recipient, update, 0, watch->Cookie), 0, true);
        }

        void WithLegacyRoleHandshake(TFlags flags, auto&& check) {
            Runtime.EnableScheduleForActor(Resolver);
            auto announcements = BlockReadyAnnouncements();
            const auto follower = LaunchFollower(1);
            auto subscribe = BlockFollowerSubscriptions({follower});
            CheckRegisteredFollower(follower);
            DisconnectFollowerWatch(subscribe);

            auto legacy = OmitTabletRole(follower);
            TBlockEvents<TEvTabletPipe::TEvConnectResult> handshake(Runtime, [&](const auto& ev) {
                return ev->GetRecipientRewrite() == Resolver && ev->Get()->Record.GetTabletId() == TabletId;
            });
            ResumeFollowerWatch(follower, subscribe);
            Runtime.WaitFor("legacy follower role", [&] { return !handshake.empty(); }, TDuration::Seconds(5));
            const auto& reply = handshake.front()->Get()->Record;
            UNIT_ASSERT_VALUES_EQUAL(reply.GetStatus(), NKikimrProto::OK);
            UNIT_ASSERT(!reply.GetLeader());
            const auto server = ActorIdFromProto(reply.GetServerId());
            TWaitForFirstEvent<TEvTabletPipe::TEvPeerClosed> closed(Runtime, [&](const auto& ev) {
                return ev->Sender == Resolver && ev->GetRecipientRewrite() == server;
            });

            auto lookup = BlockResolverInfo();
            SendResolve(Sender, flags);
            Runtime.WaitFor("lookup while confirming role", [&] { return !lookup.empty(); }, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(lookup.front()->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT(AnyOf(lookup.front()->Get()->Followers, [&](const auto& f) { return f.Follower == follower; }));
            announcements.Stop();
            check(follower, lookup, handshake);
            closed.Wait(TDuration::Seconds(1));
            UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::MilliSeconds(1)));
        }

        void ExpectRoute(TActorId client, TActorId actor) {
            const auto result = Runtime.GrabEdgeEventRethrow<TResult>(client, TDuration::Seconds(1));
            UNIT_ASSERT(result);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
            UNIT_ASSERT_VALUES_EQUAL(result->Get()->Tablet, actor);
        }

        TActorId FillDeadLeaderHistory() {
            TActorId last;
            // More system actors than the resolver can remember for one tablet.
            for (size_t i = 0; i < 65; ++i) {
                last = Runtime.AllocateEdgeActor();
                ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::TIMEOUT, last);
                auto watch = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(last, TDuration::Seconds(5));
                UNIT_ASSERT(watch);
                SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateDead);
            }
            ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::TIMEOUT, {});
            return last;
        }

        void UseSingleEntryCache() {
            auto config = MakeIntrusive<TTabletResolverConfig>();
            config->TabletCacheLimit = 1;
            Resolver = Runtime.Register(CreateTabletResolver(config));
            Runtime.EnableScheduleForActor(Resolver);
            UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        }

        void EvictTablet() {
            const auto other = Runtime.AllocateEdgeActor();
            Runtime.Send(IEventHandle::Create(Resolver, other,
                NActors::NewEvent<TEvTabletResolver::TEvForward>(TabletId + 1, nullptr)), 0, true);
            ExpectResolveError(other, TDuration::Seconds(5));
        }

        void ReleaseLookupAndExpectPending(TBlockEvents<TEvStateStorage::TEvInfo>& lookup, TActorId client) {
            lookup.Stop().Unblock();
            UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(client, TDuration::MilliSeconds(1)));
        }

        void CheckEvictedRoleHandshake(bool evictBeforeLookupReply) {
            UseSingleEntryCache();
            WithLegacyRoleHandshake(Follower(1), [&](TActorId follower, auto& lookup, auto& handshake) {
                if (evictBeforeLookupReply) {
                    EvictTablet();
                }
                ReleaseLookupAndExpectPending(lookup, Sender);
                if (!evictBeforeLookupReply) {
                    EvictTablet();
                }
                const auto seqNo = handshake.front()->Cookie;
                TWaitForFirstEvent<TEvTablet::TEvTabletStateUnsubscribe> unsubscribed(Runtime, [&](const auto& ev) {
                    return ev->Sender == Resolver && ev->GetRecipientRewrite() == follower &&
                        ev->Get()->Record.GetSeqNo() == seqNo;
                });
                handshake.Stop().Unblock();
                ExpectRoute(Sender, follower);
                unsubscribed.Wait(TDuration::Seconds(1));
            });
            // The verification finished and the evicted entry released its watches.
            auto lookup = BlockResolverLookups();
            SendResolve(Sender);
            Runtime.WaitFor("fresh leader lookup", [&] { return !lookup.empty(); }, TDuration::Seconds(5));
            lookup.Stop().Unblock();
            ExpectRoute(Sender, Leader);
        }

        void CheckLegacyPromotion(bool disconnect) {
            const auto healthy = StartWatchedFollower(2);
            // An older follower is discovered through State Storage and omits the role in state updates.
            auto announcements = BlockReadyAnnouncements();
            const auto follower = LaunchFollower(1);
            auto subscribe = BlockFollowerSubscriptions({follower});
            CheckRegisteredFollower(follower);
            if (disconnect) {
                DisconnectFollowerWatch(subscribe);
            }
            auto lookup = BlockResolverInfo();
            const auto waiting = RequestLookupContaining(lookup, follower);

            PromoteFollower(follower);
            auto legacy = OmitTabletRole(follower);
            ResumeFollowerWatch(follower, subscribe);
            const auto explicitRequest = Runtime.AllocateEdgeActor();
            SendResolve(explicitRequest, Follower(1));
            UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(explicitRequest, TDuration::MilliSeconds(1)));
            TFlags flags;
            flags.SetForceFollower(true);
            UNIT_ASSERT_VALUES_EQUAL(Resolve(flags)->Get()->Tablet, healthy);

            lookup.Stop().Unblock();
            ExpectResolveError(waiting, TDuration::Seconds(5));
            ExpectResolveError(explicitRequest, TDuration::Seconds(5));
            UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, follower);
        }

        void CheckDelayedAnnouncementAfterDeath(TBlockEvents<TUpdate>& ready) {
            auto hide = HideRegisteredFollowers();
            auto lookup = BlockResolverInfo();
            const auto waiting = Runtime.AllocateEdgeActor();
            SendResolve(waiting, Follower(1));
            Runtime.WaitFor("lookup for the dead follower", [&]{ return !lookup.empty(); }, TDuration::Seconds(5));
            UNIT_ASSERT(!ready.empty());
            ready.Stop().Unblock();
            UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(waiting, TDuration::MilliSeconds(1)));
            lookup.Stop().Unblock();
            ExpectResolveError(waiting, TDuration::Seconds(5));
        }
    };

    Y_UNIT_TEST_F(ResolverDiscoversNewFollowerBeforeStateStorage, TFollowerDiscovery) {
        const auto stateStorageProxy = Runtime.GetLocalServiceId(MakeStateStorageProxyID());
        size_t resolverLookups = 0;
        auto countLookups = Runtime.AddObserver<TEvStateStorage::TEvLookup>([&](auto& ev) {
            if (ev->Sender == Resolver && ev->GetRecipientRewrite() == stateStorageProxy &&
                    ev->Get()->TabletID == TabletId) {
                ++resolverLookups;
            }
        });

        const auto follower = StartFollower(1);
        const auto restored = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvRestored>(Sender);
        TFlags flags;
        flags.SetAllowFollower(true);
        const auto preferred = Resolve(flags);
        UNIT_ASSERT_VALUES_EQUAL(preferred->Get()->Tablet, follower);
        UNIT_ASSERT_VALUES_EQUAL(preferred->Get()->TabletActor, restored->Get()->UserTabletActor);
        UNIT_ASSERT_VALUES_EQUAL(resolverLookups, 0u);

        auto staleLookup = HideRegisteredFollowers();
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(2))->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
        UNIT_ASSERT_VALUES_EQUAL(resolverLookups, 1u);

        Runtime.AdvanceCurrentTime(TDuration::Minutes(6));
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        UNIT_ASSERT_VALUES_EQUAL(resolverLookups, 1u);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(resolverLookups, 2u);

        const auto next = StartFollower(2);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(2))->Get()->Tablet, next);
        UNIT_ASSERT_VALUES_EQUAL(resolverLookups, 2u);
    }

    Y_UNIT_TEST_F(PartialLookupKeepsConfirmedLeaderAnnouncements, TFollowerDiscovery) {
        auto registration = BlockFollowerRegistrations();
        const auto follower = StartFollower(1);
        const auto oldLeader = Runtime.AllocateEdgeActor();
        for (auto status : {NKikimrProto::TIMEOUT, NKikimrProto::ERROR, NKikimrProto::RACE}) {
            ExpectPartialLookup(Follower(MissingFollowerId), status, oldLeader);
            UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
        }
        const auto next = StartFollower(2);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(2))->Get()->Tablet, next);
    }

    Y_UNIT_TEST_F(PartialLookupRestoresWatchedLeaderUserActor, TFollowerDiscovery) {
        const auto userActor = Resolve({})->Get()->TabletActor;
        UNIT_ASSERT(userActor);
        ExpectLookupTimeout(Follower(MissingFollowerId));

        // One replica still has the lock record for this leader, without its user actor.
        const auto replica = Runtime.GetLocalServiceId(MakeStateStorageReplicaID(Runtime.GetNodeId(0), 0));
        auto locked = ReportLockedLeader(replica);
        ExpectLookupTimeout(Follower(MissingFollowerId), replica);
        auto resolve = Resolve({});
        UNIT_ASSERT_VALUES_EQUAL(resolve->Get()->Tablet, Leader);
        UNIT_ASSERT_VALUES_EQUAL(resolve->Get()->TabletActor, userActor);

        const auto other = Runtime.AllocateEdgeActor();
        ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::TIMEOUT, other);
        resolve = Resolve({});
        UNIT_ASSERT_VALUES_EQUAL(resolve->Get()->Tablet, other);
        UNIT_ASSERT(!resolve->Get()->TabletActor);
    }

    Y_UNIT_TEST_F(PartialLookupCannotRestoreDeadWatchedLeader, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        CheckRegisteredFollower(follower);
        const auto followerTablet = Resolve(Follower(1))->Get()->TabletActor;
        ExpectLookupTimeout(Follower(MissingFollowerId));

        const auto replica = Runtime.GetLocalServiceId(MakeStateStorageReplicaID(Runtime.GetNodeId(0), 0));
        auto locked = ReportLockedLeader(replica);
        WithLookupTimeout(replica, follower, [&] {
            TWaitForFirstEvent<TEvStateStorage::TEvReplicaInfo> reply(Runtime, [&](const auto& ev) {
                return ev->Sender == replica && ev->Get()->Record.GetTabletID() == TabletId &&
                    ActorIdFromProto(ev->Get()->Record.GetCurrentLeader()) == Leader;
            });
            SendResolve(Sender);
            reply.Wait(TDuration::Seconds(5));
            StopTabletAndWaitForResolver(Leader);
        });
        ExpectResolveError(Sender, TDuration::Seconds(1));

        // A NODATA quorum withdraws the leader watch while a lagging replica still reports both actors.
        const TEvStateStorage::TEvInfo::TFollowerInfo registered(follower, followerTablet,
            TEvStateStorage::TEvInfo::TFollowerIdHolder(1));
        ExpectPartialLookup({}, NKikimrProto::NODATA, Leader, {registered});
        ExpectPartialLookup({}, NKikimrProto::TIMEOUT, Leader, {registered});

        // A second confirmed leader dies. The same lagging replica still names the first one.
        const auto next = Runtime.AllocateEdgeActor();
        ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::OK, next);
        auto watch = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(next, TDuration::Seconds(5));
        UNIT_ASSERT(watch);
        UNIT_ASSERT(watch->Get()->Record.GetWatchFollowers());
        SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateDead);
        ExpectPartialLookup({}, NKikimrProto::TIMEOUT, Leader, {registered});
    }

    Y_UNIT_TEST_F(RecoveredPartialLeaderWakesQueuedRequest, TFollowerDiscovery) {
        const auto reported = Runtime.AllocateEdgeActor();
        ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::TIMEOUT, reported);
        auto watch = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(reported, TDuration::Seconds(5));
        UNIT_ASSERT(watch);
        UNIT_ASSERT(!watch->Get()->Record.GetWatchFollowers());

        Runtime.Send(IEventHandle::Create(Resolver, Sender, NActors::NewEvent<TEvTabletResolver::TEvTabletProblem>(TabletId, reported)), 0, true);
        auto lookup = BlockResolverLookups();
        SendResolve(Sender);
        Runtime.WaitFor("queued leader lookup", [&] { return !lookup.empty(); }, TDuration::Seconds(5));
        SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
        const auto userActor = Runtime.AllocateEdgeActor();
        SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateActive, userActor);
        const auto result = Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Tablet, reported);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->TabletActor, userActor);
    }

    Y_UNIT_TEST_F(PartialLeaderRouteObservesDeath, TFollowerDiscovery) {
        const auto reported = Runtime.AllocateEdgeActor();
        ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::TIMEOUT, reported);
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, reported);
        auto watch = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(reported, TDuration::Seconds(5));
        UNIT_ASSERT(watch);
        UNIT_ASSERT(!watch->Get()->Record.GetWatchFollowers());
        SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateDead);
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        // After another lookup drops the route, a minority may still name the dead actor.
        ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::TIMEOUT, {});
        const TEvStateStorage::TEvInfo::TFollowerInfo registered(Runtime.AllocateEdgeActor(), Runtime.AllocateEdgeActor(),
            TEvStateStorage::TEvInfo::TFollowerIdHolder(1));
        ExpectPartialLookup({}, NKikimrProto::TIMEOUT, reported, {registered});
    }

    Y_UNIT_TEST_F(LeaderHistoryOverflowRequiresDirectConfirmation, TFollowerDiscovery) {
        const auto last = FillDeadLeaderHistory();
        auto lookup = BlockResolverLookups();
        SendResolve(Sender);
        Runtime.WaitFor("leader lookup", [&] { return !lookup.empty(); }, TDuration::Seconds(5));
        lookup.Stop();
        ReplyToLookup(lookup.front(), NKikimrProto::OK, last);
        auto watch = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(last, TDuration::Seconds(5));
        UNIT_ASSERT(watch);
        UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::MilliSeconds(1)));
        SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateDead);
        ExpectResolveError(Sender, TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
    }

    Y_UNIT_TEST_F(DelayedLookupAfterPromotedFollowerWatchReportsActorGone, TFollowerDiscovery) {
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        Runtime.WaitFor("follower subscription", [&] { return !subscribe.empty(); }, TDuration::Seconds(5));
        const auto cookie = subscribe.front()->Cookie;
        ExpectLookupTimeout(Follower(MissingFollowerId));
        PromoteFollower(follower);

        auto lookup = BlockResolverInfo();
        SendResolve(Sender);
        Runtime.WaitFor("new leader from State Storage", [&] { return !lookup.empty(); }, TDuration::Seconds(5));
        UNIT_ASSERT_VALUES_EQUAL(lookup.front()->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(lookup.front()->Get()->CurrentLeader, follower);

        TWaitForFirstEvent<TEvTablet::TEvTabletDead> dead(Runtime, [&](const auto& ev) {
            return ev->Sender == follower && ev->GetRecipientRewrite() == Sender;
        });
        Runtime.Send(IEventHandle::Create(follower, Sender, new TEvents::TEvPoisonPill()), 0, true);
        dead.Wait(TDuration::Seconds(5));
        TWaitForFirstEvent<TEvents::TEvUndelivered> gone(Runtime, [&](const auto& ev) {
            return ev->Sender == follower && ev->GetRecipientRewrite() == Resolver && ev->Cookie == cookie &&
                ev->Get()->SourceType == TEvTablet::TEvTabletStateSubscribe::EventType &&
                ev->Get()->Reason == TEvents::TEvUndelivered::ReasonActorUnknown;
        });
        subscribe.Stop().Unblock();
        gone.Wait(TDuration::Seconds(5));
        lookup.Stop().Unblock();
        ExpectResolveError(Sender, TDuration::Seconds(1));
    }

    Y_UNIT_TEST_F(PipeReportsDeadLeaderAfterQuorumWithdrawsWatch, TFollowerDiscovery) {
        TBlockEvents<TEvTabletPipe::TEvConnect> connect(Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == Leader;
        });
        auto client = Runtime.ConnectToPipe(TabletId, Sender, 0, {});
        Runtime.WaitFor("connect to original leader", [&]{ return !connect.empty(); }, TDuration::Seconds(5));
        ExpectPartialLookup(Follower(MissingFollowerId), NKikimrProto::NODATA, {});
        TWaitForFirstEvent<TEvTabletResolver::TEvTabletProblem> invalidated(Runtime, [&](const auto& ev) {
            return ev->Sender == client && ev->Get()->Actor == Leader &&
                ev->Get()->Reason == TEvTabletResolver::TEvTabletProblem::EReason::ActorGone;
        });
        TWaitForFirstEvent<TUpdate> dead(Runtime, [&](const auto& ev) {
            return ev->Sender == Leader && ev->GetRecipientRewrite() == Sender &&
                ev->Get()->Record.GetState() == NKikimrTabletBase::TEvTabletStateUpdate::StateDead;
        });
        Runtime.Send(IEventHandle::Create(Leader, Sender, new TEvents::TEvPoisonPill()), 0, true);
        dead.Wait(TDuration::Seconds(5));
        connect.Stop().Unblock();
        invalidated.Wait(TDuration::Seconds(5));
        const TEvStateStorage::TEvInfo::TFollowerInfo registered(Runtime.AllocateEdgeActor(), Runtime.AllocateEdgeActor(),
            TEvStateStorage::TEvInfo::TFollowerIdHolder(1));
        ExpectPartialLookup({}, NKikimrProto::TIMEOUT, Leader, {registered});
    }

    Y_UNIT_TEST_F(WaitingLeaderRequestsFollowTheNextLookup, TFollowerDiscovery) {
        FillDeadLeaderHistory();
        auto lookups = BlockResolverLookups();
        const auto first = Runtime.AllocateEdgeActor();
        const auto second = Runtime.AllocateEdgeActor();
        const auto a = Runtime.AllocateEdgeActor();
        const auto b = Runtime.AllocateEdgeActor();
        SendResolve(first);
        Runtime.WaitFor("first lookup", [&] { return lookups.size() == 1; }, TDuration::Seconds(5));
        ReplyToLookup(lookups.front(), NKikimrProto::OK, a);
        UNIT_ASSERT(Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(a, TDuration::Seconds(1)));
        SendResolve(second);
        Runtime.WaitFor("replacement lookup", [&] { return lookups.size() == 2; }, TDuration::Seconds(5));
        ReplyToLookup(lookups.back(), NKikimrProto::OK, b);
        auto watch = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(b, TDuration::Seconds(1));
        UNIT_ASSERT(watch);
        UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(first, TDuration::MilliSeconds(1)));
        SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateActive, Runtime.AllocateEdgeActor());
        ExpectRoute(first, b);
        ExpectRoute(second, b);
    }

    Y_UNIT_TEST_F(WaitingLeaderRequestRespectsLatestLookupTimeout, TFollowerDiscovery) {
        FillDeadLeaderHistory();
        auto lookups = BlockResolverLookups();
        const auto candidate = Runtime.AllocateEdgeActor();
        SendResolve(Sender);
        Runtime.WaitFor("first lookup", [&] { return lookups.size() == 1; }, TDuration::Seconds(5));
        ReplyToLookup(lookups.front(), NKikimrProto::OK, candidate);
        auto watch = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletStateSubscribe>(candidate, TDuration::Seconds(1));
        UNIT_ASSERT(watch);
        const auto second = Runtime.AllocateEdgeActor();
        SendResolve(second);
        Runtime.WaitFor("replacement lookup", [&] { return lookups.size() == 2; }, TDuration::Seconds(5));
        ReplyToLookup(lookups.back(), NKikimrProto::TIMEOUT, candidate);
        ExpectResolveError(second, TDuration::Seconds(1));
        SendWatchedState(watch, NKikimrTabletBase::TEvTabletStateUpdate::StateActive, Runtime.AllocateEdgeActor());
        ExpectResolveError(Sender, TDuration::Seconds(1));
    }

    Y_UNIT_TEST_F(NoDataQuorumDoesNotTrustMinorityLeaderAnnouncements, TFollowerDiscovery) {
        auto registration = BlockFollowerRegistrations();
        const auto follower = StartFollower(1);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
        // For each lookup one replica still knows the leader and the other two have lost the record.
        THashSet<TActorId> replied;
        auto minority = Runtime.AddObserver<TEvStateStorage::TEvReplicaInfo>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (record.GetTabletID() == TabletId && !replied.insert(ev->Recipient).second) {
                record.SetStatus(NKikimrProto::ERROR);
                record.ClearCurrentLeader();
                record.ClearCurrentLeaderTablet();
            }
        });
        TWaitForFirstEvent<TEvStateStorage::TEvInfo> noData(Runtime, [&](const auto& ev) {
            return IsResolverInfo(ev) && ev->Get()->Status == NKikimrProto::NODATA && ev->Get()->CurrentLeader == Leader;
        });
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(MissingFollowerId))->Get()->Status, NKikimrProto::OK);
        noData.Wait(TDuration::Seconds(5));
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(NodeProblemDuringLookupRequiresDirectConfirmation, TFollowerDiscovery) {
        const auto follower = StartWatchedFollower(1);
        CheckRegisteredFollower(follower);
        const auto epoch = Resolve(Follower(1))->Get()->CacheEpoch;
        auto lookup = BlockResolverInfo();
        const auto waiting = RequestLookupContaining(lookup, follower);
        auto subscribe = BlockFollowerSubscriptions({follower});
        Runtime.Send(IEventHandle::Create(Resolver, Sender,
            NActors::NewEvent<TEvTabletResolver::TEvNodeProblem>(follower.NodeId(), epoch)), 0, true);
        lookup.Stop().Unblock();
        ExpectResolveError(waiting, TDuration::Seconds(5));
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);

        ResumeFollowerWatch(follower, subscribe);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
    }

    Y_UNIT_TEST_F(DelayedAnnouncementAfterRetirementNeedsDirectConfirmation, TFollowerDiscovery) {
        auto ready = BlockReadyAnnouncements();
        const auto follower = LaunchFollower(1);
        auto active = ObserveActiveUpdate(follower);
        CheckRegisteredFollower(follower);
        active.Wait(TDuration::Seconds(5));
        StopTabletAndWaitForResolver(follower);
        Runtime.AdvanceCurrentTime(TDuration::Minutes(6));
        auto hide = HideRegisteredFollowers();
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(MissingFollowerId))->Get()->Status, NKikimrProto::OK);
        auto subscribe = BlockFollowerSubscriptions({follower});
        CheckDelayedAnnouncementAfterDeath(ready);
    }

    Y_UNIT_TEST_F(UndeliveredPipeConnectRetiresDeadSystemActor, TFollowerDiscovery) {
        auto ready = BlockReadyAnnouncements();
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        CheckRegisteredFollower(follower);
        TBlockEvents<TEvTabletPipe::TEvConnect> connect(Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == follower;
        });
        const auto client = Runtime.ConnectToPipe(TabletId, Sender, 0, {.FollowerId = 1});
        Runtime.WaitFor("pipe connecting to follower", [&]{ return !connect.empty(); }, TDuration::Seconds(5));
        Runtime.Send(IEventHandle::Create(follower, Sender, new TEvents::TEvPoisonPill()), 0, true);
        auto dead = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletDead>(Sender, TDuration::Seconds(5));
        UNIT_ASSERT(dead);
        UNIT_ASSERT_VALUES_EQUAL(dead->Sender, follower);
        TWaitForFirstEvent<TEvTabletResolver::TEvTabletProblem> invalidated(Runtime, [&](const auto& ev) {
            return ev->Sender == client && ev->Get()->Actor == follower;
        });
        connect.Stop().Unblock(1);
        invalidated.Wait(TDuration::Seconds(5));
        const auto result = Runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(Sender, TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT_UNEQUAL(result->Get()->Status, NKikimrProto::OK);
        CheckDelayedAnnouncementAfterDeath(ready);
    }

    Y_UNIT_TEST_F(ReadyFollowerWakesOnlyMatchingRequests, TFollowerDiscovery) {
        auto lookup = BlockResolverInfo();
        for (ui32 id : {2u, 1u}) {
            SendResolve(Sender, Follower(id), id);
        }
        TFlags anyFollower;
        anyFollower.SetForceFollower(true);
        SendResolve(Sender, anyFollower, 3);
        auto remoteOnly = Follower(1);
        remoteOnly.LocalNodePrio = TEvTabletResolver::TEvForward::EResolvePrio::ResPrioDisallow;
        SendResolve(Sender, remoteOnly, 4);
        Runtime.WaitFor("resolver lookup reply", [&]{ return !lookup.empty(); }, TDuration::Seconds(5));
        const auto misses = GetServiceCounters(Runtime.GetAppData(0).Counters, "tablets")
            ->GetCounter("TabletResolver/SelectedNone", true);
        auto ready = BlockReadyAnnouncements();
        const auto follower = LaunchFollower(1);
        Runtime.WaitFor("ready follower announcement", [&]{ return !ready.empty(); }, TDuration::Seconds(5));
        // Deliver only the announcement while measuring the node-wide counter.
        ready.Stop();
        const auto beforeReady = misses->Val();
        Runtime.Send(ready.front().Release(), 0, /*viaActorSystem=*/false);
        UNIT_ASSERT_VALUES_EQUAL(misses->Val(), beforeReady);
        const auto first = Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::Seconds(1));
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(first->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Tablet, follower);
        const auto second = Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::Seconds(1));
        UNIT_ASSERT(second);
        UNIT_ASSERT_VALUES_EQUAL(second->Cookie, 3u);
        UNIT_ASSERT_VALUES_EQUAL(second->Get()->Tablet, follower);
        UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::MilliSeconds(1)));

        lookup.Stop().Unblock();
        UNIT_ASSERT_VALUES_EQUAL(ExpectResolveError(Sender, TDuration::Seconds(1))->Cookie, 2u);
        UNIT_ASSERT_VALUES_EQUAL(ExpectResolveError(Sender, TDuration::Seconds(1))->Cookie, 4u);
    }

    Y_UNIT_TEST_F(FollowerWatchRetriesTransientFailureWithoutRefreshingLeader, TFollowerDiscovery) {
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        DisconnectFollowerWatch(subscribe);
        Runtime.WaitFor("follower subscription retry", [&]{ return !subscribe.empty(); }, TDuration::Seconds(5));

        // A successful lookup may still list the unreachable actor.
        CheckRegisteredFollower(follower);
        TFlags prefer;
        prefer.SetAllowFollower(true);
        {
            auto refresh = BlockResolverLookups();
            for (ui32 i = 0; i < 3; ++i) {
                UNIT_ASSERT_VALUES_EQUAL(Resolve(prefer)->Get()->Tablet, Leader);
            }
            UNIT_ASSERT(refresh.empty());
        }

        auto stale = HideRegisteredFollowers();
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(2))->Get()->Status, NKikimrProto::OK);
        auto refresh = BlockResolverLookups();
        ResumeFollowerWatch(follower, subscribe);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1), TDuration::Seconds(1))->Get()->Tablet, follower);
        UNIT_ASSERT(refresh.empty());
    }

    Y_UNIT_TEST_F(PartialLookupCannotReleaseQueuedLeaderUsingFollowerAnnouncement, TFollowerDiscovery) {
        const auto replica = Runtime.GetLocalServiceId(MakeStateStorageReplicaID(Runtime.GetNodeId(0), 0));
        auto registration = BlockFollowerRegistrations(replica);
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        DisconnectFollowerWatch(subscribe);

        const auto waiting = Runtime.AllocateEdgeActor();
        auto sendRequests = [&] {
            SendResolve(Sender, Follower(1));
            SendResolve(waiting);
        };

        // Both timeouts complete within the five-minute lifetime of the leader's announcement.
        ExpectLookupTimeout(Follower(1));
        WithLookupTimeout(replica, {}, sendRequests);
        ExpectResolveError(Sender, TDuration::Seconds(1));
        ExpectResolveError(waiting, TDuration::Seconds(1));

        // A follower in the reply itself has always allowed the queued leader request to proceed.
        const auto registeredReplica = Runtime.GetLocalServiceId(MakeStateStorageReplicaID(Runtime.GetNodeId(0), 1));
        ExpectLookupTimeout(Follower(1));
        WithLookupTimeout(registeredReplica, follower, sendRequests);
        ExpectResolveError(Sender, TDuration::Seconds(1));
        auto result = Runtime.GrabEdgeEventRethrow<TResult>(waiting, TDuration::Seconds(1));
        UNIT_ASSERT(result);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Tablet, Leader);
    }

    Y_UNIT_TEST_F(UnreachableFollowerSurvivesOmissionFromSuccessfulLookup, TFollowerDiscovery) {
        auto registration = BlockFollowerRegistrations();
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        DisconnectFollowerWatch(subscribe);
        Runtime.AdvanceCurrentTime(TDuration::Minutes(6));

        TWaitForFirstEvent<TEvStateStorage::TEvInfo> omitted(Runtime, [&](const auto& ev) {
            return IsResolverInfo(ev) && ev->Get()->Status == NKikimrProto::OK &&
                ev->Get()->CurrentLeader == Leader && ev->Get()->Followers.empty();
        });
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
        omitted.Wait(TDuration::Seconds(1));

        registration.Stop().Unblock();
        auto lookup = BlockResolverInfo();
        const auto waiting = RequestLookupContaining(lookup, follower);
        UNIT_ASSERT_VALUES_EQUAL(lookup.front()->Get()->Status, NKikimrProto::OK);
        SendResolve(Sender, Follower(1));
        lookup.Stop().Unblock();
        ExpectResolveError(waiting, TDuration::Seconds(5));
        ExpectResolveError(Sender, TDuration::Seconds(5));

        ResumeFollowerWatch(follower, subscribe);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
    }

    Y_UNIT_TEST_F(OverflowedUnreachableHistoryWaitsForDirectFollowerConfirmation, TFollowerDiscovery) {
        TVector<TActorId> actors;
        for (ui32 i = 0; i < 65; ++i) {
            actors.push_back(Runtime.AllocateEdgeActor());
        }
        auto registrations = Runtime.AddObserver<TEvStateStorage::TEvInfo>([&](auto& ev) {
            if (IsResolverInfo(ev)) {
                for (ui32 i = 0; i < actors.size(); ++i) {
                    ev->Get()->Followers.emplace_back(actors[i], actors[i], TEvStateStorage::TEvInfo::TFollowerIdHolder(i + 2));
                }
            }
        });
        auto subscribe = BlockFollowerSubscriptions({actors.begin(), actors.end()});
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(MissingFollowerId))->Get()->Status, NKikimrProto::OK);
        Runtime.WaitFor("subscriptions to all reported followers", [&]{ return subscribe.size() == actors.size(); },
            TDuration::Seconds(5));
        for (size_t i = 0; i < actors.size(); ++i) {
            DisconnectFollowerWatch(subscribe);
        }
        registrations.Remove();
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(MissingFollowerId))->Get()->Status, NKikimrProto::OK);

        subscribe.Stop();
        const auto follower = LaunchFollower(1);
        auto followerWatch = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
        ResumeFollowerWatch(follower, followerWatch);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
    }

    Y_UNIT_TEST_F(IdleUnreachableFollowerStopsRetryingAfterDiscoveryExpires, TFollowerDiscovery) {
        const auto laggingReplica = Runtime.GetLocalServiceId(MakeStateStorageReplicaID(Runtime.GetNodeId(0), 0));
        auto registration = BlockFollowerRegistrations(laggingReplica);
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        CheckRegisteredFollower(follower);
        DisconnectFollowerWatch(subscribe);
        Runtime.WaitFor("follower subscription retry", [&]{ return !subscribe.empty(); }, TDuration::Seconds(5));

        Runtime.AdvanceCurrentTime(TDuration::Minutes(6));
        DisconnectFollowerWatch(subscribe);
        Runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(subscribe.empty());
        auto refresh = BlockResolverLookups();
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        UNIT_ASSERT(refresh.empty());

        refresh.Stop();
        ExpectLookupTimeout(Follower(1));
        ExpectLookupTimeout(Follower(1), laggingReplica);
        ExpectPartialLookup(Follower(1), NKikimrProto::RACE, Leader);
        auto retry = BlockResolverLookups();
        SendResolve(Sender, Follower(1));
        Runtime.WaitFor("lookup on follower demand", [&]{ return !retry.empty(); }, TDuration::Seconds(5));
        retry.Stop().Unblock();
        ExpectResolveError(Sender, TDuration::Seconds(5));
        Runtime.WaitFor("rediscovered follower subscription", [&]{ return !subscribe.empty(); }, TDuration::Seconds(5));
        TFlags prefer;
        prefer.SetAllowFollower(true);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(prefer)->Get()->Tablet, Leader);

        ResumeFollowerWatch(follower, subscribe);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
    }

    Y_UNIT_TEST_F(EvictedLookupWatchesFollowersUntilItCompletes, TFollowerDiscovery) {
        UseSingleEntryCache();
        auto lookup = BlockResolverInfo();
        const auto waiting = Runtime.AllocateEdgeActor();
        SendResolve(waiting, Follower(MissingFollowerId));
        Runtime.WaitFor("in-flight lookup", [&]{ return !lookup.empty(); }, TDuration::Seconds(5));
        EvictTablet();

        const auto follower = StartWatchedFollower(1);
        StopTabletAndWaitForResolver(follower);
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        lookup.Stop().Unblock();
        ExpectResolveError(waiting, TDuration::Seconds(5));
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(ReadyFollowerSurvivesLookupTimeout, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        const auto restored = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvRestored>(Sender);
        ExpectLookupTimeout(Follower(2));

        auto refresh = BlockResolverLookups();
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1), TDuration::Seconds(1))->Get()->Tablet, follower);
        ReattachFollower(follower, restored->Get()->Generation);
        UNIT_ASSERT(refresh.empty());
    }

    Y_UNIT_TEST_F(FollowerDeathRefreshesOnlyOnFollowerDemand, TFollowerDiscovery) {
        const auto follower = StartWatchedFollower(1);
        auto refresh = BlockResolverLookups();
        StopTabletAndWaitForResolver(follower);
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        UNIT_ASSERT(refresh.empty());

        TFlags preferFollower;
        preferFollower.SetAllowFollower(true);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(preferFollower)->Get()->Tablet, Leader);
        Runtime.WaitFor("follower refresh", [&]{ return !refresh.empty(); }, TDuration::Seconds(1));
    }

    Y_UNIT_TEST_F(StateStorageRestoresFollowerWatchAfterPipeFailure, TFollowerDiscovery) {
        const auto follower = StartWatchedFollower(1);
        CheckRegisteredFollower(follower);

        auto renewed = ObserveActiveUpdate(follower);
        Runtime.Send(IEventHandle::Create(Resolver, Sender,
            NActors::NewEvent<TEvTabletResolver::TEvTabletProblem>(TabletId, follower)), 0, true);
        CheckRegisteredFollower(follower);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);

        renewed.Wait(TDuration::Seconds(5));
        StopTabletAndWaitForResolver(follower);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(DeadFollowerReplacedBeforeAnnouncementExpires, TFollowerDiscovery) {
        const auto old = StartWatchedFollower(1);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, old);
        auto staleLookup = HideRegisteredFollowers();
        StopTabletAndWaitForResolver(old);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
        staleLookup.Remove();

        const auto replacement = StartFollower(1);
        CheckRegisteredFollower(replacement);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, replacement);
    }

    Y_UNIT_TEST_F(DeadFollowerIsIgnoredInDelayedLookup, TFollowerDiscovery) {
        const auto follower = StartWatchedFollower(1);
        auto lookup = BlockResolverInfo();
        const auto waiting = RequestLookupContaining(lookup, follower);

        StopTabletAndWaitForResolver(follower);
        lookup.Stop().Unblock();
        ExpectResolveError(waiting, TDuration::Seconds(5));
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(BootstrapperFollowerHasResolvableId, TFollowerDiscovery) {
        auto staleLookup = HideRegisteredFollowers();
        const ui32 nodeId = Runtime.GetNodeId(0);
        TActorId follower;
        TWaitForFirstEvent<TUpdate> ready(Runtime, [&](const auto& ev) {
            if (ev->Sender == Leader && ev->GetRecipientRewrite() == Resolver) {
                for (const auto& f : ev->Get()->Record.GetReadyFollowers()) {
                    if (f.GetFollowerId() == nodeId) {
                        follower = ActorIdFromProto(f.GetActorId());
                        return true;
                    }
                }
            }
            return false;
        });
        auto setup = MakeIntrusive<TTabletSetupInfo>(CreateUserTablet, TMailboxType::Simple, 0u, TMailboxType::Simple, 0u);
        auto boot = MakeIntrusive<TBootstrapperInfo>(setup.Get());
        boot->Nodes.push_back(nodeId);
        boot->StartFollowers = true;
        auto bootstrapper = Runtime.Register(CreateBootstrapper(
            CreateTestTabletInfo(TabletId, TTabletTypes::Dummy), boot.Get()));
        Runtime.EnableScheduleForActor(bootstrapper);
        ready.Wait(TDuration::Seconds(30));
        UNIT_ASSERT(follower && follower != Leader);
        TFlags flags;
        flags.SetForceFollower(true);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(flags)->Get()->Tablet, follower);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(nodeId))->Get()->Tablet, follower);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(0))->Get()->Tablet, Leader);
    }

    Y_UNIT_TEST_F(PromotionRetiresFollowerInWhiteboard, TFollowerDiscovery) {
        using namespace NNodeWhiteboard;
        using TState = NKikimrWhiteboard::TTabletStateInfo;
        const ui32 nodeId = Runtime.GetNodeId(0);
        const auto board = MakeNodeWhiteboardServiceId(nodeId);
        auto checkFollowerState = [&](TState::ETabletState expected) {
            auto request = MakeHolder<TEvWhiteboard::TEvTabletStateRequest>();
            request->Record.AddFilterTabletId(TabletId);
            Runtime.Send(IEventHandle::Create(board, Sender, request.Release()), 0, true);
            const auto response = Runtime.GrabEdgeEventRethrow<TEvWhiteboard::TEvTabletStateResponse>(
                Sender, TDuration::Seconds(5));
            UNIT_ASSERT(response);
            const auto& tablets = response->Get()->Record.GetTabletStateInfo();
            const auto* follower = FindIfPtr(tablets, [&](const auto& row) { return row.GetFollowerId() == nodeId; });
            UNIT_ASSERT(follower);
            UNIT_ASSERT_VALUES_EQUAL(TState::ETabletState_Name(follower->GetState()), TState::ETabletState_Name(expected));
        };

        const auto follower = StartFollower(nodeId);
        checkFollowerState(TState::Active);
        PromoteFollower(follower);
        checkFollowerState(TState::Dead);
    }

    Y_UNIT_TEST_F(DisconnectedFollowerIsAbsentFromLeaderSnapshot, TFollowerDiscovery) {
        ui64 deliveryCookie = 0;
        auto updates = Runtime.AddObserver<TEvTablet::TEvFollowerUpdate>([&](const auto& ev) {
            if (ev->Sender == Leader) {
                deliveryCookie = ev->Cookie;
            }
        });
        const auto follower = StartFollower(1);
        UNIT_ASSERT(deliveryCookie);
        Runtime.Send(IEventHandle::Create(Leader, follower, new TEvents::TEvUndelivered(
            TEvTablet::TEvFollowerUpdate::EventType, TEvents::TEvUndelivered::Disconnected), 0, deliveryCookie), 0, true);
        const auto subscriber = Runtime.AllocateEdgeActor();
        auto subscribe = MakeHolder<TEvTablet::TEvTabletStateSubscribe>(TabletId, 1);
        subscribe->Record.SetWatchFollowers(true);
        Runtime.Send(IEventHandle::Create(Leader, subscriber, subscribe.Release()), 0, true);
        const auto snapshot = Runtime.GrabEdgeEventRethrow<TUpdate>(subscriber, TDuration::Seconds(1));
        UNIT_ASSERT(snapshot);
        UNIT_ASSERT_VALUES_EQUAL(snapshot->Get()->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
        UNIT_ASSERT_VALUES_EQUAL(snapshot->Get()->Record.ReadyFollowersSize(), 0u);
    }

    Y_UNIT_TEST_F(ReattachedFollowerAnnouncedToExistingSubscriber, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        const auto restored = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvRestored>(Sender);
        auto staleLookup = HideRegisteredFollowers();
        Runtime.Send(IEventHandle::Create(Resolver, Sender, NActors::NewEvent<TEvTabletResolver::TEvTabletProblem>(TabletId, follower)), 0, true);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);

        ReattachFollower(follower, restored->Get()->Generation);
        TFlags preferFollower;
        preferFollower.SetAllowFollower(true);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(preferFollower)->Get()->Tablet, follower);
    }

    Y_UNIT_TEST_F(AnnouncedFollowerIdSurvivesLegacyRegistration, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        const auto restored = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvRestored>(Sender);
        auto legacy = Runtime.AddObserver<TEvStateStorage::TEvReplicaInfo>([&](auto& ev) {
            if (ev->Get()->Record.GetTabletID() == TabletId) {
                ev->Get()->Record.ClearFollowerInfo();
            }
        });
        CheckRegisteredFollower(follower);
        ReattachFollower(follower, restored->Get()->Generation);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);

        auto omitted = HideRegisteredFollowers();
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(MissingFollowerId))->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
        Runtime.AdvanceCurrentTime(TDuration::Minutes(6));
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(ConfirmedFollowerKeepsFreshReattachmentAcrossLookup, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        const auto restored = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvRestored>(Sender);
        CheckRegisteredFollower(follower);
        Runtime.AdvanceCurrentTime(TDuration::Minutes(6));

        ReattachFollower(follower, restored->Get()->Generation);
        auto staleLookup = HideRegisteredFollowers();
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(2))->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, follower);
        Runtime.AdvanceCurrentTime(TDuration::Minutes(6));
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(BootingFollowerIsExcludedBeforeLookupCompletes, TFollowerDiscovery) {
        const auto healthy = StartFollower(2);
        const auto promoted = StartFollower(1);
        auto lookup = BlockResolverInfo();
        RequestLookupContaining(lookup, promoted);

        TBlockEvents<TEvStateStorage::TEvLookup> promotionLookup(Runtime, [&](const auto& ev) {
            return ev->Sender == promoted;
        });
        TWaitForFirstEvent<TUpdate> booting(Runtime, [&](const auto& ev) {
            return ev->Sender == promoted && ev->GetRecipientRewrite() == Resolver &&
                ev->Get()->Record.GetState() == NKikimrTabletBase::TEvTabletStateUpdate::StateBooting;
        });
        Runtime.Send(IEventHandle::Create(promoted, Sender, NActors::NewEvent<TEvTablet::TEvPromoteToLeader>(0,
            CreateTestTabletInfo(TabletId, TTabletTypes::Dummy))), 0, true);
        booting.Wait(TDuration::Seconds(5));
        SendResolve(Sender, Follower(1));
        UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::MilliSeconds(1)));
        TFlags flags;
        flags.SetForceFollower(true);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(flags)->Get()->Tablet, healthy);

        lookup.Stop().Unblock();
        ExpectResolveError(Sender, TDuration::Seconds(1));
    }

    Y_UNIT_TEST_F(LateFollowerSubscriptionSeesPromotion, TFollowerDiscovery) {
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        Runtime.WaitFor("follower subscription", [&]{ return !subscribe.empty(); }, TDuration::Seconds(5));
        bool firstLookup = true;
        auto stale = Runtime.AddObserver<TEvStateStorage::TEvInfo>([&](auto& ev) {
            if (IsResolverInfo(ev) && std::exchange(firstLookup, false)) {
                ev->Get()->Followers.clear();
            }
        });
        auto lookup = BlockResolverInfo();
        RequestLookupContaining(lookup, follower);

        PromoteFollower(follower);
        ResumeFollowerWatch(follower, subscribe);

        SendResolve(Sender, Follower(1));
        UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::MilliSeconds(1)));
        lookup.Stop().Unblock();
        ExpectResolveError(Sender, TDuration::Seconds(5));
    }

    Y_UNIT_TEST_F(LegacyFollowerRecoveryCannotSelectPromotedLeader, TFollowerDiscovery) {
        CheckLegacyPromotion(/*disconnect=*/true);
    }

    Y_UNIT_TEST_F(FirstLegacyFollowerSubscriptionSeesPromotion, TFollowerDiscovery) {
        CheckLegacyPromotion(/*disconnect=*/false);
    }

    Y_UNIT_TEST_F(LegacyFollowerRecoversAfterRoleHandshake, TFollowerDiscovery) {
        WithLegacyRoleHandshake(Follower(1), [&](TActorId follower, auto& lookup, auto& handshake) {
            ReleaseLookupAndExpectPending(lookup, Sender);
            handshake.Stop().Unblock();
            ExpectRoute(Sender, follower);
        });
    }

    Y_UNIT_TEST_F(LegacyFollowerRoleHandshakeBeforeLookup, TFollowerDiscovery) {
        WithLegacyRoleHandshake(Follower(1), [&](TActorId follower, auto& lookup, auto& handshake) {
            handshake.Stop().Unblock();
            ExpectRoute(Sender, follower);
            lookup.Stop().Unblock();
        });
    }

    Y_UNIT_TEST_F(LegacyFollowerSurvivesEvictionBeforeLookupReply, TFollowerDiscovery) {
        CheckEvictedRoleHandshake(/*evictBeforeLookupReply=*/true);
    }

    Y_UNIT_TEST_F(LegacyFollowerSurvivesEvictionAfterLookupReply, TFollowerDiscovery) {
        CheckEvictedRoleHandshake(/*evictBeforeLookupReply=*/false);
    }

    Y_UNIT_TEST_F(ForcedRemovalFinishesWaitingRoleChecks, TFollowerDiscovery) {
        WithLegacyRoleHandshake(Follower(1), [&](TActorId, auto& lookup, auto& handshake) {
            lookup.Unblock(1);
            UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::MilliSeconds(1)));
            const auto second = Runtime.AllocateEdgeActor();
            SendResolve(second, Follower(1));
            Runtime.WaitFor("second lookup", [&] { return !lookup.empty(); }, TDuration::Seconds(5));
            ReleaseLookupAndExpectPending(lookup, second);
            Runtime.Send(IEventHandle::Create(Resolver, Sender,
                NActors::NewEvent<TEvTabletResolver::TEvTabletProblem>(TabletId, TActorId())), 0, true);
            ExpectResolveError(Sender, TDuration::Seconds(1));
            ExpectResolveError(second, TDuration::Seconds(1));
            handshake.Stop().Unblock();
        });
        UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
    }

    Y_UNIT_TEST_F(LegacyFollowerRoleHandshakeTimesOut, TFollowerDiscovery) {
        WithLegacyRoleHandshake(Follower(1), [&](TActorId, auto& lookup, auto& handshake) {
            ReleaseLookupAndExpectPending(lookup, Sender);
            ExpectResolveError(Sender, TDuration::Seconds(35));
            handshake.Stop().Unblock();
        });
    }

    Y_UNIT_TEST_F(ReadyFollowerServesRequestWaitingForAnotherRoleCheck, TFollowerDiscovery) {
        TFlags flags;
        flags.SetForceFollower(true);
        WithLegacyRoleHandshake(flags, [&](TActorId, auto& lookup, auto& handshake) {
            ReleaseLookupAndExpectPending(lookup, Sender);
            const auto ready = StartFollower(2);
            ExpectRoute(Sender, ready);
            handshake.Stop().Unblock();
        });
    }

    Y_UNIT_TEST_F(RegisteredFollowerServesRequestWaitingForAnotherRoleCheck, TFollowerDiscovery) {
        TFlags flags;
        flags.SetForceFollower(true);
        WithLegacyRoleHandshake(flags, [&](TActorId, auto& lookup, auto& handshake) {
            ReleaseLookupAndExpectPending(lookup, Sender);
            auto announcements = BlockReadyAnnouncements();
            const auto registered = LaunchFollower(2);
            CheckRegisteredFollower(registered);
            ExpectRoute(Sender, registered);
            handshake.Stop().Unblock();
        });
    }

    Y_UNIT_TEST_F(FormerLeaderIsIgnoredInStaleFollowerRegistration, TFollowerDiscovery) {
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        CheckRegisteredFollower(follower);
        TBlockEvents<TEvStateStorage::TEvReplicaUnregFollower> unreg(Runtime, [&](const auto& ev) {
            return ActorIdFromProto(ev->Get()->Record.GetFollower()) == follower;
        });
        PromoteFollower(follower);
        CheckRegisteredFollower(follower);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(0))->Get()->Tablet, follower);

        auto setup = MakeIntrusive<TTabletSetupInfo>(CreateUserTablet, TMailboxType::Simple, 0u, TMailboxType::Simple, 0u);
        const auto next = Runtime.Register(CreateTablet(Sender,
            CreateTestTabletInfo(TabletId, TTabletTypes::Dummy), setup.Get(), 0));
        const auto ready = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvReady>(Sender, TDuration::Seconds(30));
        UNIT_ASSERT(ready);
        UNIT_ASSERT_VALUES_EQUAL(ready->Sender, next);
        CheckRegisteredFollower(follower);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(0))->Get()->Tablet, next);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(PromotedPipeRejectsDelayedFollowerRegistration, TFollowerDiscovery) {
        // Only the pipe observes the new role while the follower subscription is delayed.
        const auto follower = LaunchFollower(1);
        auto subscribe = BlockFollowerSubscriptions({follower});
        WaitForReadyFollower(follower);
        auto lookup = BlockResolverInfo();
        const auto waiting = RequestLookupContaining(lookup, follower);
        PromoteFollower(follower);

        const auto client = Runtime.ConnectToPipe(TabletId, Sender, 0, {.FollowerId = 1});
        TWaitForFirstEvent<TEvTabletResolver::TEvTabletProblem> invalidated(Runtime, [&](const auto& ev) {
            return ev->Sender == client && ev->Get()->Actor == follower;
        });
        const auto result = Runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(Sender, TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT_UNEQUAL(result->Get()->Status, NKikimrProto::OK);
        invalidated.Wait(TDuration::Seconds(1));

        lookup.Stop().Unblock();
        ExpectResolveError(waiting, TDuration::Seconds(5));
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(FollowerOnlyPipeRejectsPromotedTablet, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        TBlockEvents<TEvTabletPipe::TEvConnect> connect(Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == follower;
        });
        const auto client = Runtime.ConnectToPipe(TabletId, Sender, 0, {.FollowerId = 1});
        Runtime.SendToPipe(client, Sender, new TEvents::TEvPing());
        Runtime.WaitFor("pipe connecting to follower", [&]{ return !connect.empty(); }, TDuration::Seconds(5));

        const auto promoted = PromoteFollower(follower);
        bool delivered = false;
        auto payload = Runtime.AddObserver<TEvents::TEvPing>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == promoted->Get()->UserTabletActor) {
                delivered = true;
            }
        });

        TWaitForFirstEvent<TEvTabletResolver::TEvTabletProblem> invalidated(Runtime, [&](const auto& ev) {
            return ev->Sender == client && ev->Get()->Actor == follower;
        });
        TWaitForFirstEvent<TEvTabletPipe::TEvConnectResult> handshake(Runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return ev->GetRecipientRewrite() == client && record.GetStatus() == NKikimrProto::OK && record.GetLeader();
        });
        // A lagging replica may still report the old follower registration alongside the new leader.
        bool overlap = false;
        auto staleReplica = Runtime.AddObserver<TEvStateStorage::TEvInfo>([&](auto& ev) {
            if (IsResolverInfo(ev) && ev->Get()->CurrentLeader == follower) {
                ev->Get()->Followers.emplace_back(follower, promoted->Get()->UserTabletActor,
                    TEvStateStorage::TEvInfo::TFollowerIdHolder(1));
                overlap = true;
            }
        });
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(2))->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(overlap);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(0))->Get()->Tablet, follower);
        Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        auto refresh = BlockResolverLookups();
        connect.Stop().Unblock();
        handshake.Wait(TDuration::Seconds(5));
        const auto result = Runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(Sender, TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT_UNEQUAL(result->Get()->Status, NKikimrProto::OK);
        invalidated.Wait(TDuration::Seconds(1));
        Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(!delivered);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(0), TDuration::Seconds(1))->Get()->Tablet, follower);
        UNIT_ASSERT(refresh.empty());
    }

    Y_UNIT_TEST(NormalLifecycle) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);

        auto sender = runtime.AllocateEdgeActor();
        ui64 tabletId = TTestTxConfig::TxTablet0;

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            });

        runtime.Send(IEventHandle::Create(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);

        // We should receive a booting state immediately after subscription
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // Next we should receive an active state with the user tablet
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // Start a new tablet instance, which will cause the first instance to shutdown
        auto tablet2 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            });
        Y_UNUSED(tablet2);

        // We should receive a terminating notification (which implies new pipes will not connect)
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateTerminating);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // Eventually the tablet dies and we should receive another notification
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateDead);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }
    }

    Y_UNIT_TEST(SeqNoSubscriptionReplace) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);

        auto sender = runtime.AllocateEdgeActor();
        ui64 tabletId = TTestTxConfig::TxTablet0;

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            });

        runtime.Send(IEventHandle::Create(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);
        runtime.Send(IEventHandle::Create(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ 0, /* cookie */ 234), 0, true);

        // We should receive a booting state with SeqNo=1 immediately after subscription
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // Same for SeqNo=2 (which replaces subscription)
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // Next we should receive an active state with the user tablet for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }
    }

    Y_UNIT_TEST(SeqNoSubscribeOutOfOrder) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);

        auto sender = runtime.AllocateEdgeActor();
        ui64 tabletId = TTestTxConfig::TxTablet0;

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            });

        runtime.Send(IEventHandle::Create(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ 0, /* cookie */ 234), 0, true);
        runtime.Send(IEventHandle::Create(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);

        // We should receive a reply for SeqNo=2, an out-of-order SeqNo=1 should be ignored
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // Next we should receive an active state with the user tablet for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }
    }

    Y_UNIT_TEST(ExplicitUnsubscribe) {
        TTestBasicRuntime runtime(1);
        SetupTabletServices(runtime);

        auto sender1 = runtime.AllocateEdgeActor();
        auto sender2 = runtime.AllocateEdgeActor();
        ui64 tabletId = TTestTxConfig::TxTablet0;

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            });

        runtime.Send(IEventHandle::Create(tablet1, sender1, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);
        runtime.Send(IEventHandle::Create(tablet1, sender2, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ 0, /* cookie */ 234), 0, true);

        // We should receive a reply for SeqNo=1
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender1);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // We should receive a reply for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender2);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // Same for the active state for SeqNo=1
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender1);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // Same for the active state for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender2);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // Unsubscribe for the first actor
        runtime.Send(IEventHandle::Create(tablet1, sender1, new TEvTablet::TEvTabletStateUnsubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);

        // Start a new tablet instance, which will cause the first instance to shutdown
        auto tablet2 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            });
        Y_UNUSED(tablet2);

        // We should receive a terminating notification for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender2);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateTerminating);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // There should be no events for SeqNo=1
        {
            auto ev = runtime.GrabEdgeEvent<IEventHandle>(sender1, TDuration::Seconds(1));
            UNIT_ASSERT_C(!ev, "Unexpected event received by sender1");
        }
    }

    Y_UNIT_TEST(ImplicitUnsubscribeOnDisconnect) {
        TTestBasicRuntime runtime(2);
        SetupTabletServices(runtime);

        auto sender1 = runtime.AllocateEdgeActor(0);
        auto sender2 = runtime.AllocateEdgeActor(1);
        ui64 tabletId = TTestTxConfig::TxTablet0;

        auto tablet1 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            }, /* nodeIdx */ 1);

        runtime.Send(IEventHandle::Create(tablet1, sender1, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ IEventHandle::FlagSubscribeOnSession, /* cookie */ 123), 0, true);
        runtime.Send(IEventHandle::Create(tablet1, sender2, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ IEventHandle::FlagSubscribeOnSession, /* cookie */ 234), 1, true);

        // Connect notification for FlagSubscribeOnSession
        {
            auto ev = runtime.GrabEdgeEvent<TEvInterconnect::TEvNodeConnected>(sender1);
        }

        // We should receive a reply for SeqNo=1
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender1);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // We should receive a reply for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender2);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateBooting);
            UNIT_ASSERT_VALUES_EQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // Same for the active state for SeqNo=1
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender1);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 123u);
        }

        // Same for the active state for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender2);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateActive);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // Disconnect nodes
        runtime.Send(IEventHandle::Create(runtime.GetInterconnectProxy(0, 1), TActorId(), NActors::NewEvent<TEvInterconnect::TEvDisconnect>()), 0, true);

        // Disconnect notification for FlagSubscribeOnSession
        {
            auto ev = runtime.GrabEdgeEvent<TEvInterconnect::TEvNodeDisconnected>(sender1);
        }

        // There should be no more events in the queue
        {
            auto ev = runtime.GrabEdgeEvent<IEventHandle>(sender1, TDuration::MilliSeconds(1));
            UNIT_ASSERT_C(!ev, "Unexpected event received");
        }

        // There should be no more events in the queue
        {
            auto ev = runtime.GrabEdgeEvent<IEventHandle>(sender2, TDuration::MilliSeconds(1));
            UNIT_ASSERT_C(!ev, "Unexpected event received");
        }

        // Start a new tablet instance, which will cause the first instance to shutdown
        auto tablet2 = StartTestTablet(runtime,
            CreateTestTabletInfo(tabletId, TTabletTypes::Dummy),
            [](const TActorId& tablet, TTabletStorageInfo* info) {
                return new TSimpleTablet(tablet, info);
            }, /* nodeIdx */ 1);
        Y_UNUSED(tablet2);

        // We should receive a terminating notification for SeqNo=2
        {
            auto ev = runtime.GrabEdgeEvent<TEvTablet::TEvTabletStateUpdate>(sender2);
            auto* msg = ev->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetTabletId(), tabletId);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetSeqNo(), 2u);
            UNIT_ASSERT_VALUES_EQUAL(msg->Record.GetState(), NKikimrTabletBase::TEvTabletStateUpdate::StateTerminating);
            UNIT_ASSERT_VALUES_UNEQUAL(msg->GetUserActorId(), TActorId());
            UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, 234u);
        }

        // There should be no events for SeqNo=1
        {
            auto ev = runtime.GrabEdgeEvent<IEventHandle>(sender1, TDuration::Seconds(1));
            UNIT_ASSERT_C(!ev, "Unexpected event received by sender1");
        }
    }

} // Y_UNIT_TEST_SUITE(TabletState)

} // namespace NKikimr
