#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/statestorage_impl.h>

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/helpers.h>

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/library/actors/interconnect/interconnect_impl.h>
#include <library/cpp/testing/unittest/registar.h>

#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/testlib/actors/block_events.h>

#include <util/generic/vector.h>
#include <util/generic/xrange.h>

namespace NKikimr {

class TBoardSubscriberTestBase : public NUnitTest::TTestBase {

    TActorId CreateSubscriber(const TString& path, const TActorId& owner, ui32 nodeIdx) {
        const TActorId subscriber = Context->Register(
            CreateBoardLookupActor(path, owner, EBoardLookupMode::Subscription), nodeIdx
        );
        Context->EnableScheduleForActor(subscriber);
        return subscriber;
    }

    TActorId CreateLookup(const TString& path, const TActorId& owner, EBoardLookupMode mode, ui32 nodeIdx) {
        const TActorId lookup = Context->Register(CreateBoardLookupActor(path, owner, mode), nodeIdx);
        Context->EnableScheduleForActor(lookup);
        return lookup;
    }

    TActorId CreatePublisher(
            const TString& path, const TString& payload, const TActorId& owner, ui32 nodeIdx) {
        const TActorId publisher = Context->Register(
            CreateBoardPublishActor(path, payload, owner, 0, true), nodeIdx
        );
        Context->EnableScheduleForActor(publisher);
        return publisher;
    }

    void Send(
            const TActorId& recipient,
            const TActorId& sender,
            IEventBase* ev,
            ui32 nodeIdx,
            bool viaActorSystem = false) {
        Context->Send(new IEventHandle(recipient, sender, ev, 0, 0), nodeIdx, viaActorSystem);
    }

    void KillPublisher(const TActorId& owner, const TActorId& publisher, ui32 nodeIdx) {
        Send(publisher, owner, new TEvents::TEvPoisonPill(), nodeIdx);
    }

    void Disconnect(ui32 nodeIndexFrom, ui32 nodeIndexTo) {
        const TActorId proxy = Context->GetInterconnectProxy(nodeIndexFrom, nodeIndexTo);

        Send(proxy, TActorId(), new TEvInterconnect::TEvDisconnect(), nodeIndexFrom, true);

        //Wait for event TEvInterconnect::EvNodeDisconnected
        TDispatchOptions options;
        options.FinalEvents.emplace_back(TEvInterconnect::EvNodeDisconnected);
        Context->DispatchEvents(options);
    }

    TVector<TActorId> ResolveReplicas() {
        const TActorId proxy = MakeStateStorageProxyID();
        const TActorId edge = Context->AllocateEdgeActor();

        Context->Send(proxy, edge, new TEvStateStorage::TEvResolveBoard("path"));
        auto ev = Context->GrabEdgeEvent<TEvStateStorage::TEvResolveReplicasList>(edge);

        auto allReplicas = ev->Get()->GetPlainReplicas();
        return TVector<TActorId>(allReplicas.begin(), allReplicas.end());
    }


public:
    void SetUp() override {
        Context = MakeHolder<TTestBasicRuntime>(3);

        SetupCustomStateStorage(*Context, 3, 3, 1);

        Context->Initialize(TAppPrepare().Unwrap());
    }

    void TearDown() override {
        Context.Reset();
    }

    void SimpleSubscriber();
    void EmptyPayloadAddition();
    void ManySubscribersManyPublisher();
    void NotAvailableByShutdown();
    void ReconnectReplica();
    void RepublishAfterReplicaShutdown();
    void RepublishAfterInitialUndelivery();
    void DropByDisconnect();
    void KeepInfoFromOtherRingGroup();
    void IgnoreWriteOnlyRingGroupOnLookup();
    void ReturnNotAvailableWithoutReadableRingGroup();
    void ResetWatchIsolationAndConfigChange();
    void LookupCollectsDelayedReplica();
    void LookupWithUnavailableReplica();
    void LookupWithSilentReplica();
    void LookupWithoutQuorum();
    void LookupWaitsForLateQuorum();
    void LookupLosesQuorumWhileCollecting();
    void CheckLookupWithMissingReplica(bool silent, bool quorum);
    void ResubscribeAfterReplicaShutdown();
    void ResubscribeAfterUndeliveredReconnect();

protected:
    THolder<TTestBasicRuntime> Context;
};

class TBoardSubscriberTest : public TBoardSubscriberTestBase {
    UNIT_TEST_SUITE(TBoardSubscriberTest);
    UNIT_TEST(SimpleSubscriber);
    UNIT_TEST(EmptyPayloadAddition);
    UNIT_TEST(ManySubscribersManyPublisher);
    UNIT_TEST(NotAvailableByShutdown);
    UNIT_TEST(ReconnectReplica);
    UNIT_TEST(RepublishAfterReplicaShutdown);
    UNIT_TEST(RepublishAfterInitialUndelivery);
    UNIT_TEST(ResetWatchIsolationAndConfigChange);
    UNIT_TEST(LookupCollectsDelayedReplica);
    UNIT_TEST(LookupWithUnavailableReplica);
    UNIT_TEST(LookupWithSilentReplica);
    UNIT_TEST(LookupWithoutQuorum);
    UNIT_TEST(LookupWaitsForLateQuorum);
    UNIT_TEST(LookupLosesQuorumWhileCollecting);
    UNIT_TEST(DropByDisconnect);
    UNIT_TEST(ResubscribeAfterReplicaShutdown);
    UNIT_TEST(ResubscribeAfterUndeliveredReconnect);
    UNIT_TEST_SUITE_END();
};

class TBoardSubscriber2DCTest : public TBoardSubscriberTest {
public:
    void SetUp() override {
        Context = MakeHolder<TTestBasicRuntime>(6);

        SetupCustomStateStorage(*Context, 3, 3, 1, 2);

        Context->Initialize(TAppPrepare().Unwrap());
    }

    UNIT_TEST_SUITE(TBoardSubscriber2DCTest);
    UNIT_TEST(SimpleSubscriber);
    UNIT_TEST(ManySubscribersManyPublisher);
    UNIT_TEST(NotAvailableByShutdown);
    UNIT_TEST(ReconnectReplica);
    UNIT_TEST(DropByDisconnect);
    UNIT_TEST(KeepInfoFromOtherRingGroup);
    UNIT_TEST_SUITE_END();
};

class TBoardLookupWriteOnlyTest : public TBoardSubscriberTestBase {
public:
    void SetUp() override {
        Context = MakeHolder<TTestBasicRuntime>(1);
        auto setup = CreateCustomStateStorageSetupper({
            {.State = PRIMARY},
            {.State = PRIMARY, .WriteOnly = true},
        }, 3);
        setup(*Context, 0);
        Context->Initialize(TAppPrepare().Unwrap());
    }

    UNIT_TEST_SUITE(TBoardLookupWriteOnlyTest);
    UNIT_TEST(IgnoreWriteOnlyRingGroupOnLookup);
    UNIT_TEST_SUITE_END();
};

class TBoardLookupAllWriteOnlyTest : public TBoardSubscriberTestBase {
public:
    void SetUp() override {
        Context = MakeHolder<TTestBasicRuntime>(1);
        auto setup = CreateCustomStateStorageSetupper({
            {.State = PRIMARY, .WriteOnly = true},
        }, 3);
        setup(*Context, 0);
        Context->Initialize(TAppPrepare().Unwrap());
    }

    UNIT_TEST_SUITE(TBoardLookupAllWriteOnlyTest);
    UNIT_TEST(ReturnNotAvailableWithoutReadableRingGroup);
    UNIT_TEST_SUITE_END();
};

UNIT_TEST_SUITE_REGISTRATION(TBoardSubscriber2DCTest);

UNIT_TEST_SUITE_REGISTRATION(TBoardSubscriberTest);
UNIT_TEST_SUITE_REGISTRATION(TBoardLookupWriteOnlyTest);
UNIT_TEST_SUITE_REGISTRATION(TBoardLookupAllWriteOnlyTest);

void TBoardSubscriberTestBase::ResetWatchIsolationAndConfigChange() {
    using TEv = TEvStateStorage;
    const auto caller = Context->AllocateEdgeActor(0);
    const auto watcher = Context->AllocateEdgeActor(1);
    const auto sibling = Context->AllocateEdgeActor(1);
    const auto ordinary = Context->AllocateEdgeActor(1);
    Context->Send(MakeStateStorageProxyID(), caller, new TEv::TEvListBoard());
    auto config = Context->GrabEdgeEvent<TEv::TEvListBoardResult>(caller)->Get()->Info;
    const auto generation = config->ClusterStateGeneration;
    const auto guid = config->ClusterStateGuid;
    const auto target = ResolveReplicas().front();
    auto requestGeneration = generation;

    auto expectAck = [&](TActorId recipient, ui64 cookie, bool applied) {
        auto ack = Context->GrabEdgeEvent<TEv::TEvReplicaBoardResetAck>(recipient);
        UNIT_ASSERT_VALUES_EQUAL(ack->Cookie, cookie);
        UNIT_ASSERT_VALUES_EQUAL(bool(ack->InterconnectSession), recipient != caller);
        UNIT_ASSERT_VALUES_EQUAL(ActorIdFromProto(ack->Get()->Record.GetReplica()), target);
        UNIT_ASSERT_VALUES_EQUAL(ack->Get()->Record.GetApplied(), applied);
    };
    auto watch = [&](TActorId client, const TString& path, ui64 cookie, bool accepted) {
        auto request = MakeHolder<TEv::TEvReplicaBoardLookup>(path, false, requestGeneration, guid);
        request->Record.SetResetWatch(true);
        Context->Send(new IEventHandle(target, client, request.Release(), 0, cookie), 1);
        expectAck(client, cookie, accepted);
    };
    auto reset = [&](bool applied) {
        Context->Send(target, caller, new TEv::TEvReplicaBoardReset("path", requestGeneration, guid));
        expectAck(caller, 0, applied);
    };

    auto cancel = [&](TActorId client, ui64 cookie) {
        auto unsubscribe = MakeHolder<TEv::TEvReplicaBoardUnsubscribe>(generation, guid);
        unsubscribe->Record.SetResetWatch(true);
        Context->Send(new IEventHandle(target, client, unsubscribe.Release(), 0, cookie), 1);
    };
    watch(watcher, "path", 2, true);
    NActors::TBlockEvents<TEv::TEvReplicaBoardUnsubscribe> stale(*Context, [](const auto& ev) { return bool(ev->InterconnectSession); });
    cancel(watcher, 2);
    Context->WaitFor("unsubscribe on old session", [&] { return !stale.empty(); });
    Disconnect(0, 1);
    watch(watcher, "path", 2, true);
    stale.Stop().Unblock();
    watch(watcher, "path", 2, true);
    watch(watcher, "sibling", 3, false);
    watch(sibling, "sibling", 3, true);
    watch(ordinary, "path", 4, true);
    cancel(ordinary, 4);
    Context->Send(new IEventHandle(target, ordinary,
        new TEv::TEvReplicaBoardLookup("path", true, generation, guid), 0, 5), 1);
    auto subscribed = Context->GrabEdgeEvent<TEv::TEvReplicaBoardInfo>(ordinary);
    UNIT_ASSERT_VALUES_EQUAL(subscribed->Cookie, 5);

    NActors::TBlockEvents<TEv::TEvReplicaShutdown> revoked(*Context);
    ++requestGeneration;
    watch(ordinary, "path", 1, false);
    reset(false);
    requestGeneration = generation;
    watch(ordinary, "path", 5, false);
    Context->SimulateSleep(TDuration::MilliSeconds(1));
    UNIT_ASSERT(revoked.empty());
    reset(true);
    Context->WaitFor("one watch revoked", [&] { return revoked.size() == 1; }, TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(revoked.front()->Cookie, 2);
    UNIT_ASSERT_VALUES_EQUAL(revoked.front()->InterconnectSession, subscribed->InterconnectSession);
    reset(true);
    Context->Send(target, caller, new TEv::TEvReplicaBoardPublish("path", "endpoint", 0, true, caller, generation, guid));
    auto update = Context->GrabEdgeEvent<TEv::TEvReplicaBoardInfoUpdate>(ordinary);
    UNIT_ASSERT_VALUES_EQUAL(update->Cookie, 5);
    UNIT_ASSERT_VALUES_EQUAL(update->Get()->Record.GetInfo().GetPayload(), "endpoint");

    // WriteOnly changes eligibility without changing the generation, GUID or content hash.
    auto next = MakeIntrusive<TStateStorageInfo>();
    next->ClusterStateGeneration = generation;
    next->ClusterStateGuid = guid;
    next->RingGroups = config->RingGroups;
    next->RingGroups.front().WriteOnly = true;
    UNIT_ASSERT_VALUES_EQUAL(next->ContentHash(), config->ContentHash());
    Context->Send(target, caller, new TEv::TEvUpdateGroupConfig(nullptr, next, nullptr));
    Context->WaitFor("remaining watch revoked", [&] { return revoked.size() == 2; }, TDuration::Seconds(2));
    UNIT_ASSERT_VALUES_EQUAL(revoked.back()->Cookie, 3);
    watch(watcher, "path", 6, false);
    reset(true);
}

void TBoardSubscriberTestBase::SimpleSubscriber() {
    const auto edgeSubscriber = Context->AllocateEdgeActor(0);
    CreateSubscriber("path", edgeSubscriber, 0);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        UNIT_ASSERT(event->Get()->InfoEntries.empty());
    }

    const auto edgePublisher = Context->AllocateEdgeActor(1);
    const TActorId publisher = CreatePublisher("path", "test", edgePublisher, 1);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        const auto &updates = event->Get()->Updates;
        UNIT_ASSERT(updates.size() == 1);

        auto updatesIt = updates.find(publisher);
        UNIT_ASSERT(updatesIt != updates.end());

        UNIT_ASSERT(!updatesIt->second.Dropped);
        UNIT_ASSERT_EQUAL(updatesIt->second.Payload, "test");
    }

    KillPublisher(edgePublisher, publisher, 1);

    {
        auto event = Context->GrabEdgeEventIf<TEvStateStorage::TEvBoardInfoUpdate>(
            {edgeSubscriber}, [edgeSubscriber, publisher](const TEvStateStorage::TEvBoardInfoUpdate::TPtr& ev){
            const auto &updates = ev->Get()->Updates;
            UNIT_ASSERT(updates.size() == 1);
            auto updatesIt = updates.find(publisher);
            UNIT_ASSERT(updatesIt != updates.end());
            if (ev->Recipient == edgeSubscriber && updatesIt->second.Dropped) {
                return true;
            }
            return false;
        });
        UNIT_ASSERT(event);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        const auto &updates = event->Get()->Updates;

        auto updatesIt = updates.find(publisher);
        UNIT_ASSERT(updatesIt != updates.end());
        UNIT_ASSERT(updatesIt->second.Dropped);
    }
}

void TBoardSubscriberTestBase::EmptyPayloadAddition() {
    const auto replicas = ResolveReplicas();
    const auto edgeSubscriber = Context->AllocateEdgeActor(1);
    CreateSubscriber("path", edgeSubscriber, 1);

    auto initial = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeSubscriber);
    UNIT_ASSERT_EQUAL(initial->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
    UNIT_ASSERT(initial->Get()->InfoEntries.empty());

    Context->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvStateStorage::TEvReplicaBoardPublish::EventType
                && ev->Recipient != replicas[0]) {
            return TTestActorRuntime::EEventAction::DROP;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });

    const auto edgePublisher = Context->AllocateEdgeActor(0);
    const TActorId publisher = CreatePublisher("path", "", edgePublisher, 0);

    auto added = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edgeSubscriber);
    UNIT_ASSERT_VALUES_EQUAL(added->Get()->Updates.size(), 1);
    const auto& entry = added->Get()->Updates.at(publisher);
    UNIT_ASSERT(!entry.Dropped);
    UNIT_ASSERT(entry.Payload.empty());

    Disconnect(1, 0);
    auto dropped = Context->GrabEdgeEventIf<TEvStateStorage::TEvBoardInfoUpdate>(
        {edgeSubscriber}, [publisher](const TEvStateStorage::TEvBoardInfoUpdate::TPtr& ev) {
            const auto it = ev->Get()->Updates.find(publisher);
            return it != ev->Get()->Updates.end() && it->second.Dropped;
        });
    UNIT_ASSERT(dropped);

    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvStateStorage::EvReplicaBoardInfo);
    Context->DispatchEvents(options);

    auto readded = Context->GrabEdgeEventIf<TEvStateStorage::TEvBoardInfoUpdate>(
        {edgeSubscriber}, [publisher](const TEvStateStorage::TEvBoardInfoUpdate::TPtr& ev) {
            const auto it = ev->Get()->Updates.find(publisher);
            return it != ev->Get()->Updates.end() && !it->second.Dropped;
        });
    UNIT_ASSERT(readded);
    UNIT_ASSERT(readded->Get()->Updates.at(publisher).Payload.empty());
}

void TBoardSubscriberTestBase::ManySubscribersManyPublisher() {
    size_t subscribersCount = 10;
    size_t publishersCount = 10;

    THashSet<TActorId> subscribers;

    for (size_t i = 0; i < subscribersCount; i++) {
        const auto edgeSubscriber = Context->AllocateEdgeActor(i % 3);
        CreateSubscriber("path", edgeSubscriber, i % 3);
        subscribers.insert(edgeSubscriber);
        {
            auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeSubscriber);
            UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
            UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
            UNIT_ASSERT(event->Get()->InfoEntries.empty());
        }
    }

    for (size_t i = 0; i < publishersCount; i++) {
        const auto edgePublisher = Context->AllocateEdgeActor(i % 3);
        const auto publisher = CreatePublisher("path", ToString(i), edgePublisher, i % 3);
        for (const auto& subscriber : subscribers) {
            auto event = Context->GrabEdgeEventIf<TEvStateStorage::TEvBoardInfoUpdate>(
                {subscriber}, [publisher](const TEvStateStorage::TEvBoardInfoUpdate::TPtr& ev) mutable {
                    const auto &updates = ev->Get()->Updates;
                    UNIT_ASSERT(updates.size() == 1);
                    auto updatesIt = updates.find(publisher);
                    if (updatesIt != updates.end()) {
                        return true;
                    }
                    return false;
                });
            UNIT_ASSERT_EQUAL(event->Get()->Path, "path");

            const auto &updates = event->Get()->Updates;
            UNIT_ASSERT(updates.size() == 1);

            auto updatesIt = updates.find(publisher);
            UNIT_ASSERT(updatesIt != updates.end());

            UNIT_ASSERT_EQUAL(updatesIt->second.Payload, ToString(i));
        }
    }
}

void TBoardSubscriberTestBase::NotAvailableByShutdown() {

    auto replicas = ResolveReplicas();

    const auto edgeSubscriber = Context->AllocateEdgeActor(1);
    CreateSubscriber("path", edgeSubscriber, 1);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        UNIT_ASSERT(event->Get()->InfoEntries.empty());
    }

    Send(replicas[0], TActorId(), new TEvents::TEvPoisonPill(), 0, true);
    Send(replicas[1], TActorId(), new TEvents::TEvPoisonPill(), 0, true);


    auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edgeSubscriber);
    UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::NotAvailable);
}

// One replica of a live subscription shuts down, its node staying connected; the two others keep the subscription
// alive. The subscription must try that replica again rather than leave it out for good.
void TBoardSubscriberTestBase::ResubscribeAfterReplicaShutdown() {
    const TVector<TActorId> replicas = ResolveReplicas();
    const TActorId replica = replicas[0];

    struct TLookupSent {
        TActorId Sender;
        ui64 Cookie;
    };
    TVector<TLookupSent> lookups; // sent to the replica
    TTestBasicRuntime::TEventObserverHolder observer = Context->AddObserver<TEvStateStorage::TEvReplicaBoardLookup>(
        [&](TEvStateStorage::TEvReplicaBoardLookup::TPtr& ev) {
            if (ev->Recipient == replica) {
                lookups.push_back({ev->Sender, ev->Cookie});
            }
        });

    const TActorId edgeSubscriber = Context->AllocateEdgeActor(1);
    CreateSubscriber("path", edgeSubscriber, 1);
    {
        TEvStateStorage::TEvBoardInfo::TPtr event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(
            edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
    }
    UNIT_ASSERT_VALUES_EQUAL(lookups.size(), 1);

    // the shutdown comes with the cookie of the lookup it answers
    Context->Send(new IEventHandle(lookups.front().Sender, replica, new TEvStateStorage::TEvReplicaShutdown(), 0,
        lookups.front().Cookie), 1, true);
    Context->WaitFor("another lookup of the replica", [&] { return lookups.size() > 1; }, TDuration::Seconds(30));
}

// One replica of a live subscription shuts down, and the lookup of the reconnect is undelivered, as when the replica
// actor is not registered yet; the node stays connected. The subscription must try the replica again, and the replica,
// registered by then, must answer that lookup.
void TBoardSubscriberTestBase::ResubscribeAfterUndeliveredReconnect() {
    const TVector<TActorId> replicas = ResolveReplicas();
    const TActorId replica = replicas[0];

    struct TLookupSent {
        TActorId Sender;
        ui64 Cookie;
    };
    TVector<TLookupSent> lookups; // sent to the replica
    bool undelivered = false;
    TTestBasicRuntime::TEventObserverHolder observer = Context->AddObserver<TEvStateStorage::TEvReplicaBoardLookup>(
        [&](TEvStateStorage::TEvReplicaBoardLookup::TPtr& ev) {
            if (ev->Recipient != replica) {
                return;
            }
            lookups.push_back({ev->Sender, ev->Cookie});
            if (lookups.size() == 2) {
                // the lookup of the reconnect finds no replica actor
                undelivered = true;
                Context->Send(new IEventHandle(ev->Sender, replica, new TEvents::TEvUndelivered(
                    TEvStateStorage::TEvReplicaBoardLookup::EventType, TEvents::TEvUndelivered::ReasonActorUnknown), 0,
                    ev->Cookie), 1, true);
                ev.Reset();
            }
        });
    ui32 answers = 0; // of the replica to the lookups after the undelivered one
    TTestBasicRuntime::TEventObserverHolder infos = Context->AddObserver<TEvStateStorage::TEvReplicaBoardInfo>(
        [&](TEvStateStorage::TEvReplicaBoardInfo::TPtr& ev) {
            if (undelivered && lookups.size() > 2 && ev->Recipient == lookups.back().Sender
                    && ev->Cookie == lookups.back().Cookie) {
                ++answers;
            }
        });

    const TActorId edgeSubscriber = Context->AllocateEdgeActor(1);
    CreateSubscriber("path", edgeSubscriber, 1);
    {
        TEvStateStorage::TEvBoardInfo::TPtr event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(
            edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
    }
    UNIT_ASSERT_VALUES_EQUAL(lookups.size(), 1);

    Context->Send(new IEventHandle(lookups.front().Sender, replica, new TEvStateStorage::TEvReplicaShutdown(), 0,
        lookups.front().Cookie), 1, true);
    Context->WaitFor("the lookup of the reconnect", [&] { return undelivered; }, TDuration::Seconds(30));
    Context->WaitFor("another lookup of the replica after the undelivered one", [&] { return lookups.size() > 2; },
        TDuration::Seconds(30));
    Context->WaitFor("the answer of the replica", [&] { return answers > 0; }, TDuration::Seconds(10));
}

void TBoardSubscriberTestBase::ReconnectReplica() {

    const auto edgeSubscriber = Context->AllocateEdgeActor(1);
    CreateSubscriber("path", edgeSubscriber, 1);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        UNIT_ASSERT(event->Get()->InfoEntries.empty());
    }

    Disconnect(1, 0);

    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvStateStorage::EvReplicaBoardInfo);
    Context->DispatchEvents(options);

    Disconnect(1, 2);

    const auto edgePublisher = Context->AllocateEdgeActor(0);
    const TActorId publisher = CreatePublisher("path", "test", edgePublisher, 0);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        const auto &updates = event->Get()->Updates;
        UNIT_ASSERT(updates.size() == 1);

        auto updatesIt = updates.find(publisher);
        UNIT_ASSERT(updatesIt != updates.end());

        UNIT_ASSERT_EQUAL(updatesIt->second.Payload, "test");
    }
}

void TBoardSubscriberTestBase::RepublishAfterReplicaShutdown() {
    const auto replicas = ResolveReplicas();
    UNIT_ASSERT(!replicas.empty());

    size_t publications = 0;
    TActorId replicaPublisher;
    auto prevObserverFunc = Context->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvStateStorage::TEvReplicaBoardPublish::EventType
                && ev->Recipient == replicas[0]) {
            ++publications;
            replicaPublisher = ev->Sender;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });

    const auto edgePublisher = Context->AllocateEdgeActor(0);
    CreatePublisher("path", "test", edgePublisher, 0);
    Context->WaitFor("initial publication", [&] { return publications == 1; }, TDuration::Seconds(10));
    UNIT_ASSERT(replicaPublisher);

    Send(
        replicaPublisher,
        replicas[0],
        new TEvStateStorage::TEvReplicaShutdown(),
        0
    );

    Context->WaitFor(
        "publication after replica recovery",
        [&] { return publications == 2; },
        TDuration::Seconds(10)
    );
}

void TBoardSubscriberTestBase::RepublishAfterInitialUndelivery() {
    const auto replicas = ResolveReplicas();
    UNIT_ASSERT(!replicas.empty());

    size_t publicationAttempts = 0;
    auto observer = Context->AddObserver<TEvStateStorage::TEvReplicaBoardPublish>([&](auto& ev) {
        if (ev->Recipient != replicas[0]) {
            return;
        }

        ++publicationAttempts;
        UNIT_ASSERT_C(
            ev->Flags & IEventHandle::FlagTrackDelivery,
            "initial Board publication must track delivery"
        );

        if (publicationAttempts == 1) {
            Context->EnableScheduleForActor(ev->Sender);
            Context->Send(new IEventHandle(
                ev->Sender,
                ev->Recipient,
                new TEvents::TEvUndelivered(
                    TEvStateStorage::TEvReplicaBoardPublish::EventType,
                    TEvents::TEvUndelivered::ReasonActorUnknown),
                0,
                ev->Cookie));
            ev.Reset();
        }
    });

    const auto edgePublisher = Context->AllocateEdgeActor(0);
    CreatePublisher("path", "test", edgePublisher, 0);

    Context->WaitFor(
        "publication after initial undelivery",
        [&] { return publicationAttempts == 2; },
        TDuration::Seconds(10)
    );
}

void TBoardSubscriberTestBase::DropByDisconnect() {
    auto replicas = ResolveReplicas();

    const auto edgeSubscriber = Context->AllocateEdgeActor(1);
    CreateSubscriber("path", edgeSubscriber, 1);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        UNIT_ASSERT(event->Get()->InfoEntries.empty());
    }

    auto prevObserverFunc = Context->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        switch (ev->GetTypeRewrite()) {
            case TEvStateStorage::TEvReplicaBoardPublish::EventType: {
                if (ev->Recipient != replicas[0]) {
                    return TTestActorRuntime::EEventAction::DROP;
                }
                break;
            }
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });

    const auto edgePublisher = Context->AllocateEdgeActor(0);
    const TActorId publisher = CreatePublisher("path", "test", edgePublisher, 0);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        const auto &updates = event->Get()->Updates;
        UNIT_ASSERT(updates.size() == 1);

        auto updatesIt = updates.find(publisher);
        UNIT_ASSERT(updatesIt != updates.end());

        UNIT_ASSERT_EQUAL(updatesIt->second.Payload, "test");
    }

    Disconnect(1, 0);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        const auto &updates = event->Get()->Updates;
        UNIT_ASSERT(updates.size() == 1);

        auto updatesIt = updates.find(publisher);
        UNIT_ASSERT(updatesIt != updates.end());

        UNIT_ASSERT(updatesIt->second.Dropped);
    }

    TDispatchOptions options;
    options.FinalEvents.emplace_back(TEvStateStorage::EvReplicaBoardInfo);
    Context->DispatchEvents(options);

    {
        auto event = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfoUpdate>(edgeSubscriber);
        UNIT_ASSERT_EQUAL(event->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
        UNIT_ASSERT_EQUAL(event->Get()->Path, "path");
        const auto &updates = event->Get()->Updates;
        UNIT_ASSERT(updates.size() == 1);

        auto updatesIt = updates.find(publisher);
        UNIT_ASSERT(updatesIt != updates.end());

        UNIT_ASSERT_EQUAL(updatesIt->second.Payload, "test");
    }
}

void TBoardSubscriberTestBase::KeepInfoFromOtherRingGroup() {
    const TActorId proxy = MakeStateStorageProxyID();
    const TActorId resolveEdge = Context->AllocateEdgeActor();
    Context->Send(proxy, resolveEdge, new TEvStateStorage::TEvResolveBoard("path"));
    auto resolved = Context->GrabEdgeEvent<TEvStateStorage::TEvResolveReplicasList>(resolveEdge);
    const auto& replicaGroups = resolved->Get()->ReplicaGroups;
    UNIT_ASSERT_VALUES_EQUAL(replicaGroups.size(), 2);

    const TActorId firstReplica = replicaGroups[0].Replicas[0];
    const TActorId secondReplica = replicaGroups[1].Replicas[0];
    auto prevObserverFunc = Context->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvStateStorage::TEvReplicaBoardPublish::EventType
                && ev->Recipient != firstReplica && ev->Recipient != secondReplica) {
            return TTestActorRuntime::EEventAction::DROP;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });

    size_t publishAcks = 0;
    auto ackObserver = Context->AddObserver<TEvStateStorage::TEvReplicaBoardPublishAck>(
        [&](TEvStateStorage::TEvReplicaBoardPublishAck::TPtr&) { ++publishAcks; });
    const auto edgePublisher = Context->AllocateEdgeActor(0);
    const TActorId publisher = CreatePublisher("path", "test", edgePublisher, 0);
    Context->WaitFor("publication", [&] { return publishAcks == 2; }, TDuration::Seconds(10));

    NActors::TBlockEvents<TEvStateStorage::TEvReplicaBoardInfo> responses(*Context);
    const auto edgeSubscriber = Context->AllocateEdgeActor(1);
    CreateSubscriber("path", edgeSubscriber, 1);
    Context->WaitFor("replica responses", [&] { return responses.size() == 6; }, TDuration::Seconds(10));

    size_t dataResponses = 0;
    for (const auto& response : responses) {
        if (response->Get()->Record.InfoSize()) {
            ++dataResponses;
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(dataResponses, 2);
    responses.Stop().Unblock();
    auto initial = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeSubscriber);
    UNIT_ASSERT_EQUAL(initial->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(initial->Get()->InfoEntries.at(publisher).Payload, "test");

    NActors::TBlockEvents<TEvStateStorage::TEvBoardInfoUpdate> updates(*Context);
    Send(firstReplica, TActorId(), new TEvents::TEvPoisonPill(), 0, true);
    Context->SimulateSleep(TDuration::MilliSeconds(1));
    UNIT_ASSERT(updates.empty());

    Send(secondReplica, TActorId(), new TEvents::TEvPoisonPill(), 3, true);
    Context->WaitFor("drop update", [&] { return updates.size() == 1; }, TDuration::Seconds(10));
    const auto& dropUpdates = updates.front()->Get()->Updates;
    UNIT_ASSERT_VALUES_EQUAL(dropUpdates.size(), 1);
    UNIT_ASSERT(dropUpdates.at(publisher).Dropped);
}

void TBoardSubscriberTestBase::IgnoreWriteOnlyRingGroupOnLookup() {
    const TActorId proxy = MakeStateStorageProxyID();
    const TActorId resolveEdge = Context->AllocateEdgeActor();
    Context->Send(proxy, resolveEdge, new TEvStateStorage::TEvResolveBoard("path"));
    auto resolved = Context->GrabEdgeEvent<TEvStateStorage::TEvResolveReplicasList>(resolveEdge);
    const auto& replicaGroups = resolved->Get()->ReplicaGroups;
    UNIT_ASSERT_VALUES_EQUAL(replicaGroups.size(), 2);
    UNIT_ASSERT(!replicaGroups[0].WriteOnly);
    UNIT_ASSERT(replicaGroups[1].WriteOnly);

    const TActorId dataReplica = replicaGroups[0].Replicas[1];
    auto prevObserverFunc = Context->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvStateStorage::TEvReplicaBoardPublish::EventType
                && ev->Recipient != dataReplica) {
            return TTestActorRuntime::EEventAction::DROP;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });

    size_t publishAcks = 0;
    auto ackObserver = Context->AddObserver<TEvStateStorage::TEvReplicaBoardPublishAck>(
        [&](TEvStateStorage::TEvReplicaBoardPublishAck::TPtr&) { ++publishAcks; });
    const auto edgePublisher = Context->AllocateEdgeActor(0);
    const TActorId publisher = CreatePublisher("path", "test", edgePublisher, 0);
    Context->WaitFor("publication", [&] { return publishAcks == 1; }, TDuration::Seconds(10));

    NActors::TBlockEvents<TEvStateStorage::TEvReplicaBoardInfo> dataResponse(
        *Context, [](const TEvStateStorage::TEvReplicaBoardInfo::TPtr& ev) {
            return !ev->Get()->Record.GetDropped();
        });
    const auto edgeLookup = Context->AllocateEdgeActor(0);
    size_t lookupReplies = 0;
    auto lookupObserver = Context->AddObserver<TEvStateStorage::TEvBoardInfo>(
        [&](TEvStateStorage::TEvBoardInfo::TPtr&) { ++lookupReplies; });
    CreateLookup("path", edgeLookup, EBoardLookupMode::First, 0);
    Context->WaitFor("data response", [&] { return dataResponse.size() == 1; }, TDuration::Seconds(10));
    Context->SimulateSleep(TDuration::MilliSeconds(1));
    UNIT_ASSERT_VALUES_EQUAL(lookupReplies, 0);

    dataResponse.Stop().Unblock();
    auto result = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeLookup);
    UNIT_ASSERT_EQUAL(result->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->InfoEntries.at(publisher).Payload, "test");
}

void TBoardSubscriberTestBase::ReturnNotAvailableWithoutReadableRingGroup() {
    const auto edgeLookup = Context->AllocateEdgeActor(0);
    CreateLookup("path", edgeLookup, EBoardLookupMode::First, 0);

    auto result = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edgeLookup);
    UNIT_ASSERT_EQUAL(result->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::NotAvailable);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->Path, "path");
}

void TBoardSubscriberTestBase::LookupCollectsDelayedReplica() {
    const auto replicas = ResolveReplicas();
    const auto edge = Context->AllocateEdgeActor();
    size_t publishAcks = 0;
    auto ackObserver = Context->AddObserver<TEvStateStorage::TEvReplicaBoardPublishAck>(
        [&](TEvStateStorage::TEvReplicaBoardPublishAck::TPtr&) { ++publishAcks; });
    const auto common = CreatePublisher("path", "common", edge, 0);
    Context->WaitFor("common publication", [&] { return publishAcks == 3; });

    // Two recently restarted replicas have only a subset of the publications.
    auto previousObserver = Context->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvStateStorage::TEvReplicaBoardPublish::EventType
                && ev->Recipient != replicas.back()) {
            return TTestActorRuntime::EEventAction::DROP;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });
    const auto unique = CreatePublisher("path", "unique", edge, 0);
    Context->WaitFor("unique publication", [&] { return publishAcks == 4; });
    Context->SetObserverFunc(previousObserver);

    NActors::TBlockEvents<TEvStateStorage::TEvReplicaBoardInfo> delayedReply(
        *Context, [&](const TEvStateStorage::TEvReplicaBoardInfo::TPtr& ev) {
            return ev->Sender.NodeId() == replicas.back().NodeId();
        });
    size_t replies = 0;
    auto replyObserver = Context->AddObserver<TEvStateStorage::TEvBoardInfo>(
        [&](TEvStateStorage::TEvBoardInfo::TPtr&) { ++replies; });
    CreateLookup("path", edge, EBoardLookupMode::SecondWithAllReplies, 0);
    Context->WaitFor("replica response or early completion", [&] { return delayedReply.size() == 1 || replies != 0; });
    Context->SimulateSleep(TDuration::MilliSeconds(10));
    UNIT_ASSERT_VALUES_EQUAL(replies, 0);

    delayedReply.Stop().Unblock();
    auto result = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edge);
    UNIT_ASSERT_EQUAL(result->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->InfoEntries.size(), 2);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->InfoEntries.at(common).Payload, "common");
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->InfoEntries.at(unique).Payload, "unique");
}

void TBoardSubscriberTestBase::CheckLookupWithMissingReplica(bool silent, bool quorum) {
    const auto replicas = ResolveReplicas();
    const auto edge = Context->AllocateEdgeActor();
    size_t publishAcks = 0;
    auto ackObserver = Context->AddObserver<TEvStateStorage::TEvReplicaBoardPublishAck>(
        [&](TEvStateStorage::TEvReplicaBoardPublishAck::TPtr&) { ++publishAcks; });
    const auto publisher = CreatePublisher("path", "test", edge, 0);
    Context->WaitFor("publication", [&] { return publishAcks == 3; });

    auto previousObserver = Context->SetObserverFunc([&](TAutoPtr<IEventHandle>& ev) {
        if (ev->GetTypeRewrite() == TEvStateStorage::TEvReplicaBoardLookup::EventType
                && (ev->Recipient == replicas.back() || (!quorum && ev->Recipient == replicas[1]))) {
            if (!silent) {
                Context->Send(new IEventHandle(ev->Sender, ev->Recipient,
                    new TEvents::TEvUndelivered(ev->GetTypeRewrite(), TEvents::TEvUndelivered::ReasonActorUnknown),
                    0, ev->Cookie), 0);
            }
            return TTestActorRuntime::EEventAction::DROP;
        }
        return TTestActorRuntime::EEventAction::PROCESS;
    });
    CreateLookup("path", edge, EBoardLookupMode::SecondWithAllReplies, 0);
    auto result = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edge, TDuration::Seconds(2));
    UNIT_ASSERT(result);
    UNIT_ASSERT_EQUAL(result->Get()->Status, quorum
        ? TEvStateStorage::TEvBoardInfo::EStatus::Ok
        : TEvStateStorage::TEvBoardInfo::EStatus::NotAvailable);
    if (quorum) {
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->InfoEntries.at(publisher).Payload, "test");
    }
    Context->SetObserverFunc(previousObserver);
}

void TBoardSubscriberTestBase::LookupWithUnavailableReplica() {
    CheckLookupWithMissingReplica(false, true);
}

void TBoardSubscriberTestBase::LookupWithSilentReplica() {
    CheckLookupWithMissingReplica(true, true);
}

void TBoardSubscriberTestBase::LookupWithoutQuorum() {
    CheckLookupWithMissingReplica(false, false);
}

void TBoardSubscriberTestBase::LookupWaitsForLateQuorum() {
    const auto edge = Context->AllocateEdgeActor();
    size_t publishAcks = 0;
    auto ackObserver = Context->AddObserver<TEvStateStorage::TEvReplicaBoardPublishAck>(
        [&](TEvStateStorage::TEvReplicaBoardPublishAck::TPtr&) { ++publishAcks; });
    const auto publisher = CreatePublisher("path", "test", edge, 0);
    Context->WaitFor("publication", [&] { return publishAcks == 3; });

    NActors::TBlockEvents<TEvStateStorage::TEvReplicaBoardInfo> delayedReplies(*Context);
    size_t replies = 0;
    auto replyObserver = Context->AddObserver<TEvStateStorage::TEvBoardInfo>(
        [&](TEvStateStorage::TEvBoardInfo::TPtr&) { ++replies; });
    CreateLookup("path", edge, EBoardLookupMode::SecondWithAllReplies, 0);
    Context->WaitFor("replica responses", [&] { return delayedReplies.size() == 3; });
    Context->SimulateSleep(TDuration::MilliSeconds(1500));
    UNIT_ASSERT_VALUES_EQUAL(replies, 0);

    delayedReplies.Stop().Unblock();
    auto result = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edge);
    UNIT_ASSERT_EQUAL(result->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::Ok);
    UNIT_ASSERT_VALUES_EQUAL(result->Get()->InfoEntries.at(publisher).Payload, "test");
}

void TBoardSubscriberTestBase::LookupLosesQuorumWhileCollecting() {
    const auto replicas = ResolveReplicas();
    const auto edge = Context->AllocateEdgeActor();
    size_t publishAcks = 0;
    auto ackObserver = Context->AddObserver<TEvStateStorage::TEvReplicaBoardPublishAck>(
        [&](TEvStateStorage::TEvReplicaBoardPublishAck::TPtr&) { ++publishAcks; });
    CreatePublisher("path", "test", edge, 0);
    Context->WaitFor("publication", [&] { return publishAcks == 3; });

    NActors::TBlockEvents<TEvStateStorage::TEvReplicaBoardInfo> delayedReply(
        *Context, [&](const TEvStateStorage::TEvReplicaBoardInfo::TPtr& ev) {
            return ev->Sender.NodeId() == replicas.back().NodeId();
        });
    const auto lookup = CreateLookup("path", edge, EBoardLookupMode::SecondWithAllReplies, 0);
    Context->WaitFor("delayed replica response", [&] { return delayedReply.size() == 1; });
    Context->SimulateSleep(TDuration::MilliSeconds(10));
    Send(lookup, edge, new TEvInterconnect::TEvNodeDisconnected(replicas.front().NodeId()), 0);

    auto result = Context->GrabEdgeEvent<TEvStateStorage::TEvBoardInfo>(edge, TDuration::Seconds(2));
    UNIT_ASSERT(result);
    UNIT_ASSERT_EQUAL(result->Get()->Status, TEvStateStorage::TEvBoardInfo::EStatus::NotAvailable);
}

} // NKikimr
