#include "pqrb_ut_common.h"

#include <ydb/core/persqueue/pqrb/read_balancer__session_cleanup.h>

namespace NKikimr::NPQ {
namespace {

// Hold a real continuation, rather than relying on wall-clock timing to catch
// the tablet between batches. All other events continue to be dispatched.
class TCleanupGate {
public:
    explicit TCleanupGate(TTestContext& tc)
        : Tc(tc)
    {
        Previous = Tc.Runtime->SetObserverFunc([this](TAutoPtr<IEventHandle>& ev) {
            if (ev->GetTypeRewrite() == TEvPQ::TEvContinueReadSessionCleanup::EventType) {
                TabletActor = ev->GetRecipientRewrite();
                ++Continuations;
                if (Holding && !AllowedBatches) {
                    UNIT_ASSERT(!Held);
                    Held.Reset(ev.Release());
                    return TTestActorRuntimeBase::EEventAction::DROP;
                }
                if (AllowedBatches) {
                    --AllowedBatches;
                }
            }
            if (OnEvent) {
                OnEvent(ev);
            }
            return Previous ? Previous(ev) : TTestActorRuntimeBase::EEventAction::PROCESS;
        });
    }

    ~TCleanupGate() {
        Tc.Runtime->SetObserverFunc(std::move(Previous));
    }

    void Step() {
        UNIT_ASSERT(Held);
        AllowedBatches = 1;
        Tc.Runtime->Send(Held.Release());
        DispatchFor(Tc);
    }

    void Release() {
        Holding = false;
        if (Held) {
            Tc.Runtime->Send(Held.Release());
        }
    }

    void AssertServing(ui32 partitionCount, const TString& disconnectedSession) {
        UNIT_ASSERT(Held);
        Tc.Runtime->Send(new IEventHandle(TabletActor, Tc.Edge, new TEvPersQueue::TEvStatus()));
        auto stats = Tc.Runtime->GrabEdgeEvent<TEvPersQueue::TEvPeriodicTopicStats>(TDuration::Seconds(5));
        UNIT_ASSERT_C(stats, "topic statistics must be served while cleanup is suspended");

        Tc.Runtime->Send(new IEventHandle(TabletActor, Tc.Edge, new TEvPersQueue::TEvGetPartitionsLocation()));
        auto locations = Tc.Runtime->GrabEdgeEvent<TEvPersQueue::TEvGetPartitionsLocationResponse>(TDuration::Seconds(5));
        UNIT_ASSERT_C(locations, "Describe location request must not wait for cleanup");
        UNIT_ASSERT(locations->Record.GetStatus());
        UNIT_ASSERT_VALUES_EQUAL(locations->Record.LocationsSize(), partitionCount);

        auto request = MakeHolder<TEvPersQueue::TEvGetReadSessionsInfo>();
        request->Record.SetClientId("user");
        Tc.Runtime->Send(new IEventHandle(TabletActor, Tc.Edge, request.Release()));
        auto sessions = Tc.Runtime->GrabEdgeEvent<TEvPersQueue::TEvReadSessionsInfoResponse>(TDuration::Seconds(5));
        UNIT_ASSERT_C(sessions, "Describe consumer must not wait for cleanup");
        for (const auto& session : sessions->Record.GetReadSessions()) {
            UNIT_ASSERT_UNEQUAL(session.GetSession(), disconnectedSession);
        }
        for (const auto& partition : sessions->Record.GetPartitionInfo()) {
            UNIT_ASSERT_UNEQUAL(partition.GetSession(), disconnectedSession);
        }
        UNIT_ASSERT_C(Held, "requests must complete without releasing the continuation");
    }

public:
    THolder<IEventHandle> Held;
    TActorId TabletActor;
    size_t Continuations = 0;
    std::function<void(TAutoPtr<IEventHandle>&)> OnEvent;

private:
    TTestContext& Tc;
    TTestActorRuntimeBase::TEventObserver Previous;
    bool Holding = true;
    size_t AllowedBatches = 0;
};

void ReRegister(TScaleEnv& env, const TActorId& pipe, const TString& session, const TString& consumer,
        const TVector<ui32>& groups = {}) {
    auto request = MakeHolder<TEvPersQueue::TEvRegisterReadSession>();
    request->Record.SetSession(session);
    request->Record.SetClientId(consumer);
    ActorIdToProto(pipe, request->Record.MutablePipeClient());
    for (auto g : groups) {
        request->Record.AddGroups(g);
    }
    env.tc.Runtime->SendToPipe(env.tc.BalancerTabletId, env.tc.Edge, request.Release(), 0,
        GetPipeConfigWithRetries(), pipe);
}

} // namespace

Y_UNIT_TEST_SUITE(TPqrbSessionCleanup) {

Y_UNIT_TEST(ServesDescriptionsAndStatsBetweenCleanupBatches) {
    constexpr ui32 partitions = 2 * NBalancing::TSessionCleanup::BatchSize + 7;
    TScaleEnv env(NKikimrPQ::TPQTabletConfig::DISABLED);
    env.CreateParents(partitions);
    env.RegisterSession("departing");
    env.RegisterSession("survivor", {partitions});
    WaitBalancerReady(env.tc);

    TCleanupGate gate(env.tc);
    env.DisconnectSession("departing");
    gate.AssertServing(partitions, "departing");
    gate.Step();
    // One batch cannot clear more than BatchSize owned partition/family entries.
    UNIT_ASSERT_C(gate.Held, "large disconnect must yield before completing");
    gate.AssertServing(partitions, "departing");

    env.RegisterSession("replacement", {}, /*pump=*/false);
    auto info = env.SessionsInfo();
    for (const auto& session : info->Record.GetReadSessions()) {
        UNIT_ASSERT_UNEQUAL(session.GetSession(), TString("replacement"));
    }

    gate.Release();
    env.Pump();
    UNIT_ASSERT_GT(gate.Continuations, 2u);
    info = env.SessionsInfo();
    UNIT_ASSERT_VALUES_EQUAL(info->Record.PartitionInfoSize(), partitions);
    for (const auto& partition : info->Record.GetPartitionInfo()) {
        UNIT_ASSERT_VALUES_EQUAL(partition.GetSession(),
            partition.GetPartition() == partitions - 1 ? TString("survivor") : TString("replacement"));
    }
}

Y_UNIT_TEST(LastSessionTeardownYieldsAndReconnectStartsFresh) {
    constexpr ui32 partitions = 2 * NBalancing::TSessionCleanup::BatchSize + 7;
    TScaleEnv env;
    env.CreateParents(partitions);
    env.RegisterSession("departing");
    auto [left, right] = env.Split(0);
    env.Finish("departing", 0);
    env.Commit(0);
    WaitBalancerReady(env.tc);
    const auto oldPipe = env.Pipes.at("departing");

    TCleanupGate gate(env.tc);
    env.DisconnectSession("departing");
    gate.Step();
    gate.AssertServing(partitions + 2, "departing");
    env.RegisterSession("replacement", {}, /*pump=*/false);

    // Late notifications from the old pipe must not finish the fresh consumer's
    // parent, even when registration is already queued behind cleanup.
    env.tc.Runtime->Send(new IEventHandle(gate.TabletActor, env.tc.Edge,
        new TEvPersQueue::TEvReadingPartitionFinishedRequest(oldPipe, "user", 0, true, true)));
    gate.Release();
    env.Pump();
    env.AssertLocked(0, "replacement");
    env.AssertNotLocked(left);
    env.AssertNotLocked(right);
    env.Finish("replacement", 0);
    env.AssertSameSession({0, left, right});
}

Y_UNIT_TEST(SparseExplicitSubscriptionsSurviveUnownedCandidateDisconnect) {
    constexpr ui32 partitions = 4096;
    TScaleEnv env(NKikimrPQ::TPQTabletConfig::DISABLED);
    env.CreateParents(partitions);
    env.RegisterSession("owner", {1});
    env.RegisterSession("candidate", {1});
    env.RegisterSession("unrelated", {partitions});
    env.AssertLocked(0, "owner");
    env.AssertLocked(partitions - 1, "unrelated");

    // candidate owns no family, but is in its eligibility set. Disconnecting it
    // must unlink the reverse eligibility index, not just the ownership index.
    env.DisconnectSession("candidate");
    env.DisconnectSession("owner");
    env.AssertNotLocked(0);
    env.AssertLocked(partitions - 1, "unrelated");
    env.RegisterSession("new-owner", {1});
    env.AssertLocked(0, "new-owner");

    auto info = env.SessionsInfo();
    for (const auto& partition : info->Record.GetPartitionInfo()) {
        if (partition.GetPartition() != 0 && partition.GetPartition() != partitions - 1) {
            UNIT_ASSERT_C(partition.GetSession().empty(), "explicit subscription must not claim unrelated partitions");
        }
    }
}

Y_UNIT_TEST(OverlappingSubscriptionsAndQueuedDisconnectsKeepIndexesConsistent) {
    constexpr ui32 partitions = 2 * NBalancing::TSessionCleanup::BatchSize + 7;
    TScaleEnv env(NKikimrPQ::TPQTabletConfig::DISABLED);
    env.CreateParents(partitions);
    TVector<ui32> groups;
    for (ui32 group = 1; group <= partitions; ++group) {
        groups.push_back(group);
    }
    env.RegisterSession("first", groups);
    env.RegisterSession("second", groups);
    WaitBalancerReady(env.tc);

    TCleanupGate gate(env.tc);
    env.DisconnectSession("first");
    gate.Step();
    gate.AssertServing(partitions, "first");
    // A second disconnect must retain its session until the first cursor has
    // finished, then remove its own membership from every overlapping bucket.
    env.DisconnectSession("second");
    env.RegisterSession("third", groups, /*pump=*/false);
    gate.Release();
    env.Pump();

    auto info = env.SessionsInfo();
    UNIT_ASSERT_VALUES_EQUAL(info->Record.ReadSessionsSize(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(info->Record.GetReadSessions(0).GetSession(), TString("third"));
    for (const auto& partition : info->Record.GetPartitionInfo()) {
        UNIT_ASSERT_VALUES_EQUAL(partition.GetSession(), TString("third"));
    }
    env.DisconnectSession("third");
    env.RegisterSession("fourth");
    env.AssertEvenDistribution(partitions, 1);
}

Y_UNIT_TEST(SplitMergeStateAndConfigChangeWaitForCleanup) {
    TScaleEnv env;
    env.CreateParents(2);
    env.RegisterSession("departing");
    const auto child = env.Merge(0, 1);
    env.Finish("departing", 0);
    env.Finish("departing", 1);
    env.AssertSameSession({0, 1, child});
    // Keep another session alive without moving the merged family.
    env.RegisterSession("survivor", {1});
    env.Pump();
    const TString owner = env.SessionOf(1);
    UNIT_ASSERT_VALUES_EQUAL(owner, TString("departing"));

    TCleanupGate gate(env.tc);
    env.DisconnectSession("departing");
    UNIT_ASSERT(gate.Held);
    bool configArrivedDuringCleanup = false;
    gate.OnEvent = [&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvPersQueue::TEvUpdateBalancerConfig::EventType && gate.Held) {
            configArrivedDuringCleanup = true;
            // This config event is delivered before the released continuation;
            // the production barrier must defer it until graph cursors are gone.
            gate.Release();
        }
    };
    ++env.NextPartitionId;
    env.Publish();
    UNIT_ASSERT(configArrivedDuringCleanup);
    env.RegisterSession("replacement");
    env.AssertLocked(0, "survivor");
    env.AssertLocked(1, "replacement");
    env.AssertNotLocked(child);
    env.Finish("survivor", 0);
    env.Finish("replacement", 1);
    env.AssertLocked(child);
}

Y_UNIT_TEST(CommitQueuedDuringCleanupKeepsChildrenReadable) {
    TScaleEnv env;
    env.CreateParents(1);
    env.RegisterSession("departing");
    auto [left, right] = env.Split(0);
    env.Finish("departing", 0);
    env.RegisterSession("other");
    const TString owner = env.SessionOf(0);
    const TString survivor = owner == "departing" ? "other" : "departing";

    TCleanupGate gate(env.tc);
    env.DisconnectSession(owner);
    UNIT_ASSERT(gate.Held);
    env.Commit(0);
    gate.Release();
    env.Pump();
    env.AssertLocked(0, survivor);
    env.AssertLocked(left, survivor);
    env.AssertLocked(right, survivor);
}

Y_UNIT_TEST(StatisticsKeepUpdatingWhileCommitApplicationWaitsForCleanup) {
    TScaleEnv env;
    env.CreateParents(1);
    env.RegisterSession("departing");
    auto [left, right] = env.Split(0);
    env.Finish("departing", 0);
    env.RegisterSession("other");
    const TString owner = env.SessionOf(0);
    const TString survivor = owner == "departing" ? "other" : "departing";
    WaitBalancerReady(env.tc);

    TCleanupGate gate(env.tc);
    env.DisconnectSession(owner);
    UNIT_ASSERT(gate.Held);
    bool injected = false;
    gate.OnEvent = [&](TAutoPtr<IEventHandle>& ev) {
        if (gate.Held && ev->GetTypeRewrite() == TEvPersQueue::TEvStatusResponse::EventType
                && ev->GetRecipientRewrite() == gate.TabletActor) {
            // Keep the real response's tablet id and request cookie so the stats
            // round completes normally. Only its partition payload is synthetic.
            auto& record = ev->Get<TEvPersQueue::TEvStatusResponse>()->Record;
            record.ClearPartResult();
            auto* partition = record.AddPartResult();
            partition->SetPartition(0);
            partition->SetStatus(NKikimrPQ::TStatusResponse::STATUS_OK);
            partition->SetPartitionSize(1234);
            partition->SetGeneration(100);
            partition->SetCookie(100);
            auto* consumer = partition->AddConsumerResult();
            consumer->SetConsumer("user");
            consumer->SetReadingFinished(true);
            injected = true;
        }
    };
    env.tc.Runtime->Send(new IEventHandle(gate.TabletActor, env.tc.Edge, new TEvents::TEvWakeup()));
    DispatchFor(env.tc);
    UNIT_ASSERT(injected);
    UNIT_ASSERT(gate.Held);

    env.tc.Runtime->Send(new IEventHandle(gate.TabletActor, env.tc.Edge, new TEvPersQueue::TEvStatus()));
    auto stats = env.tc.Runtime->GrabEdgeEvent<TEvPersQueue::TEvPeriodicTopicStats>(TDuration::Seconds(5));
    UNIT_ASSERT(stats);
    UNIT_ASSERT_VALUES_EQUAL(stats->Record.GetDataSize(), 1234u);
    UNIT_ASSERT_C(gate.Held, "fresh stats must be visible before cleanup resumes");

    gate.Release();
    env.Pump();
    // The balancing portion of the same response must be replayed, not dropped.
    env.AssertLocked(0, survivor);
    env.AssertLocked(left, survivor);
    env.AssertLocked(right, survivor);
}

Y_UNIT_TEST(RebootWithPendingContinuationDoesNotReuseCleanupState) {
    constexpr ui32 partitions = 2 * NBalancing::TSessionCleanup::BatchSize + 7;
    TScaleEnv env(NKikimrPQ::TPQTabletConfig::DISABLED);
    env.CreateParents(partitions);
    env.RegisterSession("departing");
    TCleanupGate gate(env.tc);
    env.DisconnectSession("departing");
    gate.Step();
    UNIT_ASSERT(gate.Held);

    RebootTablet(*env.tc.Runtime, env.tc.BalancerTabletId, env.tc.Edge);
    gate.Release(); // addressed to the old actor, never to the new tablet actor
    env.RegisterSession("replacement");
    env.AssertEvenDistribution(partitions, 1);
    auto info = env.SessionsInfo();
    UNIT_ASSERT_VALUES_EQUAL(info->Record.ReadSessionsSize(), 1u);
    UNIT_ASSERT_VALUES_EQUAL(info->Record.GetReadSessions(0).GetSession(), TString("replacement"));
}

Y_UNIT_TEST(ReRegisterOnSamePipeKeepsCommonSessionOrderConsistent) {
    constexpr ui32 partitions = 8;
    TScaleEnv env(NKikimrPQ::TPQTabletConfig::DISABLED);
    env.CreateParents(partitions);
    const auto pipe = env.RegisterSession("first");
    env.RegisterSession("second");
    WaitBalancerReady(env.tc);

    // Renaming and then switching to groups must neither corrupt the ordered set
    // nor leave the session counted as common after it is gone.
    ReRegister(env, pipe, "renamed", "user");
    env.Pump();
    ReRegister(env, pipe, "renamed", "user", {1});
    env.Pump();
    env.DisconnectSession("first");
    env.Pump();

    env.RegisterSession("third");
    env.DisconnectSession("second");
    env.Pump();
    for (ui32 partition = 0; partition < partitions; ++partition) {
        env.AssertLocked(partition, "third");
    }
}

Y_UNIT_TEST(ReRegisterOnSamePipeForAnotherConsumerIsRejected) {
    TScaleEnv env(NKikimrPQ::TPQTabletConfig::DISABLED);
    env.CreateParents(2);
    const auto pipe = env.RegisterSession("first");
    WaitBalancerReady(env.tc);

    ReRegister(env, pipe, "first", "another");
    auto error = env.tc.Runtime->GrabEdgeEvent<TEvPersQueue::TEvError>(TDuration::Seconds(5));
    UNIT_ASSERT(error);
    UNIT_ASSERT_EQUAL(error->Record.GetCode(), NPersQueue::NErrorCode::BAD_REQUEST);

    env.DisconnectSession("first");
    env.Pump();
    env.RegisterSession("second");
    env.AssertLocked(0, "second");
    env.AssertLocked(1, "second");
}

} // Y_UNIT_TEST_SUITE(TPqrbSessionCleanup)
} // namespace NKikimr::NPQ
