#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet_resolver.h>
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
        : public TActor<TSimpleTablet>
        , public NTabletFlatExecutor::TTabletExecutedFlat
    {
    public:
        TSimpleTablet(const TActorId& tablet, TTabletStorageInfo* info)
            : TActor(&TThis::StateInit)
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
            Runtime.Send(new IEventHandle(Leader, Sender, new TEvTablet::TEvTabletStateSubscribe(TabletId, 1)), 0, true);
            active.Wait(TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(Resolve({})->Get()->Tablet, Leader);
        }

        static TFlags Follower(ui32 id) {
            TFlags flags;
            flags.SetFollowerId(id);
            return flags;
        }

        TResult::TPtr Resolve(TFlags flags) {
            Runtime.Send(new IEventHandle(MakeTabletResolverID(), Sender,
                new TEvTabletResolver::TEvForward(TabletId, nullptr, flags)), 0, true);
            auto ev = Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::Seconds(30));
            UNIT_ASSERT(ev);
            return ev;
        }

        TActorId StartFollower(ui32 id) {
            TWaitForFirstEvent<TUpdate> ready(Runtime, [&](const auto& ev) {
                return ev->Sender == Leader && ev->GetRecipientRewrite() == Resolver &&
                    AnyOf(ev->Get()->Record.GetReadyFollowers(), [id](const auto& follower) {
                        return follower.GetFollowerId() == id;
                    });
            });
            auto setup = MakeIntrusive<TTabletSetupInfo>(CreateUserTablet, TMailboxType::Simple, 0u, TMailboxType::Simple, 0u);
            const auto actor = Runtime.Register(CreateTabletFollower(Sender,
                CreateTestTabletInfo(TabletId, TTabletTypes::Dummy), setup.Get(), id));
            ready.Wait(TDuration::Seconds(30));
            return actor;
        }

        auto HideRegisteredFollowers() {
            return Runtime.AddObserver<TEvStateStorage::TEvInfo>([&](auto& ev) {
                if (ev->GetRecipientRewrite() == Resolver && ev->Get()->TabletID == TabletId) {
                    ev->Get()->Followers.clear();
                }
            });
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

    Y_UNIT_TEST_F(ReadyFollowerWakesOnlyMatchingRequests, TFollowerDiscovery) {
        TBlockEvents<TEvStateStorage::TEvInfo> lookup(Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == Resolver && ev->Get()->TabletID == TabletId;
        });
        for (ui32 id : {2u, 1u}) {
            Runtime.Send(new IEventHandle(MakeTabletResolverID(), Sender,
                new TEvTabletResolver::TEvForward(TabletId, nullptr, Follower(id)), 0, id), 0, true);
        }
        Runtime.WaitFor("resolver lookup reply", [&]{ return !lookup.empty(); }, TDuration::Seconds(5));
        const auto follower = StartFollower(1);
        const auto first = Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::Seconds(1));
        UNIT_ASSERT(first);
        UNIT_ASSERT_VALUES_EQUAL(first->Cookie, 1u);
        UNIT_ASSERT_VALUES_EQUAL(first->Get()->Tablet, follower);
        UNIT_ASSERT(!Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::MilliSeconds(1)));

        lookup.Stop().Unblock();
        const auto missing = Runtime.GrabEdgeEventRethrow<TResult>(Sender, TDuration::Seconds(1));
        UNIT_ASSERT(missing);
        UNIT_ASSERT_VALUES_EQUAL(missing->Cookie, 2u);
        UNIT_ASSERT_UNEQUAL(missing->Get()->Status, NKikimrProto::OK);
    }

    Y_UNIT_TEST_F(DeadFollowerReplacedBeforeAnnouncementExpires, TFollowerDiscovery) {
        const auto old = StartFollower(1);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, old);
        auto staleLookup = HideRegisteredFollowers();
        Runtime.Send(new IEventHandle(old, Sender, new TEvents::TEvPoisonPill()), 0, true);
        Runtime.GrabEdgeEventRethrow<TEvTablet::TEvTabletDead>(Sender);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);
        staleLookup.Remove();

        TWaitForFirstEvent<TEvStateStorage::TEvReplicaRegFollower> registration(Runtime, [&](const auto& ev) {
            const auto& record = ev->Get()->Record;
            return record.GetTabletID() == TabletId && !record.GetCandidate() &&
                ActorIdFromProto(record.GetFollower()) != old;
        });
        const auto replacement = StartFollower(1);
        registration.Wait(TDuration::Seconds(10));
        bool registered = false;
        auto observe = Runtime.AddObserver<TEvStateStorage::TEvInfo>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == Resolver && ev->Get()->TabletID == TabletId) {
                registered = AnyOf(ev->Get()->Followers, [&](const auto& f) { return f.Follower == replacement; });
            }
        });
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(2))->Get()->Status, NKikimrProto::OK);
        UNIT_ASSERT(registered);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(Follower(1))->Get()->Tablet, replacement);
    }

    Y_UNIT_TEST_F(ReattachedFollowerAnnouncedToExistingSubscriber, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        const auto restored = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvRestored>(Sender);
        auto staleLookup = HideRegisteredFollowers();
        Runtime.Send(new IEventHandle(Resolver, Sender, new TEvTabletResolver::TEvTabletProblem(TabletId, follower)), 0, true);
        UNIT_ASSERT_UNEQUAL(Resolve(Follower(1))->Get()->Status, NKikimrProto::OK);

        // A leader probes the same live actor after losing its interconnect session.
        TWaitForFirstEvent<TUpdate> ready(Runtime, [&](const auto& ev) {
            return ev->Sender == Leader && ev->GetRecipientRewrite() == Resolver &&
                AnyOf(ev->Get()->Record.GetReadyFollowers(), [&](const auto& f) {
                    return ActorIdFromProto(f.GetActorId()) == follower;
                });
        });
        Runtime.Send(new IEventHandle(follower, Leader,
            new TEvTablet::TEvFollowerRefresh(TabletId, restored->Get()->Generation)), 0, true);
        ready.Wait(TDuration::Seconds(10));
        TFlags preferFollower;
        preferFollower.SetAllowFollower(true);
        UNIT_ASSERT_VALUES_EQUAL(Resolve(preferFollower)->Get()->Tablet, follower);
    }

    Y_UNIT_TEST_F(FollowerOnlyPipeRejectsPromotedTablet, TFollowerDiscovery) {
        const auto follower = StartFollower(1);
        TBlockEvents<TEvTabletPipe::TEvConnect> connect(Runtime, [&](const auto& ev) {
            return ev->GetRecipientRewrite() == follower;
        });
        const auto client = Runtime.ConnectToPipe(TabletId, Sender, 0, {.FollowerId = 1});
        Runtime.SendToPipe(client, Sender, new TEvents::TEvPing());
        Runtime.WaitFor("pipe connecting to follower", [&]{ return !connect.empty(); }, TDuration::Seconds(5));

        Runtime.Send(new IEventHandle(follower, Sender, new TEvTablet::TEvPromoteToLeader(0,
            CreateTestTabletInfo(TabletId, TTabletTypes::Dummy))), 0, true);
        const auto promoted = Runtime.GrabEdgeEventRethrow<TEvTablet::TEvReady>(Sender, TDuration::Seconds(30));
        UNIT_ASSERT(promoted);
        UNIT_ASSERT_VALUES_EQUAL(promoted->Sender, follower);
        bool delivered = false;
        auto payload = Runtime.AddObserver<TEvents::TEvPing>([&](const auto& ev) {
            if (ev->GetRecipientRewrite() == promoted->Get()->UserTabletActor) {
                delivered = true;
            }
        });

        TWaitForFirstEvent<TEvTabletResolver::TEvTabletProblem> invalidated(Runtime, [&](const auto& ev) {
            return ev->Sender == client && ev->Get()->Actor == follower;
        });
        connect.Stop().Unblock();
        const auto result = Runtime.GrabEdgeEventRethrow<TEvTabletPipe::TEvClientConnected>(Sender, TDuration::Seconds(5));
        UNIT_ASSERT(result);
        UNIT_ASSERT(result->Get()->Leader);
        UNIT_ASSERT_UNEQUAL(result->Get()->Status, NKikimrProto::OK);
        invalidated.Wait(TDuration::Seconds(1));
        Runtime.SimulateSleep(TDuration::MilliSeconds(1));
        UNIT_ASSERT(!delivered);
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

        runtime.Send(new IEventHandle(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);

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

        runtime.Send(new IEventHandle(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);
        runtime.Send(new IEventHandle(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ 0, /* cookie */ 234), 0, true);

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

        runtime.Send(new IEventHandle(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ 0, /* cookie */ 234), 0, true);
        runtime.Send(new IEventHandle(tablet1, sender, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);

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

        runtime.Send(new IEventHandle(tablet1, sender1, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);
        runtime.Send(new IEventHandle(tablet1, sender2, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ 0, /* cookie */ 234), 0, true);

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
        runtime.Send(new IEventHandle(tablet1, sender1, new TEvTablet::TEvTabletStateUnsubscribe(tabletId, /* seqNo */ 1), /* flags */ 0, /* cookie */ 123), 0, true);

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

        runtime.Send(new IEventHandle(tablet1, sender1, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 1), /* flags */ IEventHandle::FlagSubscribeOnSession, /* cookie */ 123), 0, true);
        runtime.Send(new IEventHandle(tablet1, sender2, new TEvTablet::TEvTabletStateSubscribe(tabletId, /* seqNo */ 2), /* flags */ IEventHandle::FlagSubscribeOnSession, /* cookie */ 234), 1, true);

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
        runtime.Send(new IEventHandle(runtime.GetInterconnectProxy(0, 1), TActorId(), new TEvInterconnect::TEvDisconnect()), 0, true);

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
