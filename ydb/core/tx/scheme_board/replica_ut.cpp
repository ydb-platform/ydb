#include "replica.h"
#include "helpers.h"
#include "ut_helpers.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/testlib/basics/appdata.h>

#include <ydb/library/actors/core/log.h>
#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {
namespace NSchemeBoard {

namespace {

    TActorId CreateReplica(TTestActorRuntimeBase& runtime, TIntrusivePtr<TStateStorageInfo> info = {}) {
        const auto replica = runtime.Register(CreateSchemeBoardReplica(info, 0));
        runtime.EnableScheduleForActor(replica, true);

        // wait until replica is ready
        TDispatchOptions opts;
        opts.FinalEvents.emplace_back([&replica](IEventHandle& ev) {
            return ev.Recipient == replica && ev.GetTypeRewrite() == TEvents::TSystem::Bootstrap;
        });
        runtime.DispatchEvents(opts);

        return replica;
    }

} // anonymous

class TReplicaTest: public NUnitTest::TTestBase {
public:
    void SetUp() override {
        Context = MakeHolder<TTestContext>();
        Context->Initialize(TAppPrepare().Unwrap());
        Context->SetLogPriority(NKikimrServices::SCHEME_BOARD_REPLICA, NLog::PRI_DEBUG);

        Replica = CreateReplica(*Context);
    }

    void TearDown() override {
        Context.Reset();
    }

    UNIT_TEST_SUITE(TReplicaTest);
    UNIT_TEST(Handshake);
    UNIT_TEST(HandshakeWithStaleGeneration);
    UNIT_TEST(Commit);
    UNIT_TEST(CommitWithoutHandshake);
    UNIT_TEST(CommitWithStaleGeneration);
    UNIT_TEST(Update);
    UNIT_TEST(Delete);
    UNIT_TEST(UpdateWithoutHandshake);
    UNIT_TEST(UpdateWithStaleGeneration);
    UNIT_TEST(Subscribe);
    UNIT_TEST(SubscribeUnknownPath);
    UNIT_TEST(Unsubscribe);
    UNIT_TEST(UnsubscribeUnknownPath);
    UNIT_TEST(DoubleUnsubscribe);
    UNIT_TEST(UnsubscribeWithoutSubscribe);
    UNIT_TEST(Merge);
    UNIT_TEST(DoubleDelete);
    UNIT_TEST(SyncVersion);
    UNIT_TEST(DataCenterFailoverWaitsForPublisherSnapshot);
    UNIT_TEST(DataCenterFailoverResolvesTenantPathAbsence);
    UNIT_TEST(DataCenterFailoverWaitsForTenantRootByName);
    UNIT_TEST(IdempotencyUpdatesAliveSubscriber);
    UNIT_TEST(IdempotencyUpdatesWithoutSubscribers);
    UNIT_TEST(IdempotencyUpdatesVariant2);
    UNIT_TEST(AckNotifications);
    UNIT_TEST(AckNotificationsUponPathRecreation);
    UNIT_TEST(StrongNotificationAfterCommit);
    UNIT_TEST(PathIdLessThanBadRootSchemeshardId1);
    UNIT_TEST(PathIdLessThanBadRootSchemeshardId2);
    UNIT_TEST_SUITE_END();

    void Handshake();
    void HandshakeWithStaleGeneration();
    void Commit();
    void CommitWithoutHandshake();
    void CommitWithStaleGeneration();
    void Update();
    void Delete();
    void UpdateWithoutHandshake();
    void UpdateWithStaleGeneration();
    void Subscribe();
    void SubscribeUnknownPath();
    void Unsubscribe();
    void UnsubscribeUnknownPath();
    void DoubleUnsubscribe();
    void UnsubscribeWithoutSubscribe();
    void Merge();
    void DoubleDelete();
    void SyncVersion();
    void DataCenterFailoverWaitsForPublisherSnapshot();
    void DataCenterFailoverResolvesTenantPathAbsence();
    void DataCenterFailoverWaitsForTenantRootByName();
    void IdempotencyUpdates(bool aliveSubscriber);
    void IdempotencyUpdatesAliveSubscriber();
    void IdempotencyUpdatesWithoutSubscribers();
    void IdempotencyUpdatesVariant2();
    void AckNotifications();
    void AckNotificationsUponPathRecreation();
    void StrongNotificationAfterCommit();
    void PathIdLessThanImpl(ui64 badRootSchemeshardId);
    void PathIdLessThanBadRootSchemeshardId1();
    void PathIdLessThanBadRootSchemeshardId2();

private:
    THolder<TTestContext> Context;
    TActorId Replica;

}; // TReplicaTest

UNIT_TEST_SUITE_REGISTRATION(TReplicaTest);

void TReplicaTest::Handshake() {
    auto ev = Context->HandshakeReplica(Replica, Context->AllocateEdgeActor(), 1, 1);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->Record.GetOwner());
    UNIT_ASSERT_VALUES_EQUAL(0, ev->Get()->Record.GetGeneration());
}

void TReplicaTest::HandshakeWithStaleGeneration() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 2);
    Context->HandshakeReplica(Replica, edge, 1, 1, false);

    ui64 counter = Context->CountEdgeEvents<NInternalEvents::TEvHandshakeResponse>();
    UNIT_ASSERT_VALUES_EQUAL(0, counter);
}

void TReplicaTest::Commit() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);
    Context->CommitReplica(Replica, edge, 1, 1);

    auto ev = Context->HandshakeReplica(Replica, edge, 1, 2);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->Record.GetOwner());
    UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->Record.GetGeneration());
}

void TReplicaTest::CommitWithoutHandshake() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->CommitReplica(Replica, edge, 1, 1);
    auto ev = Context->HandshakeReplica(Replica, edge, 1, 1);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->Record.GetOwner());
    UNIT_ASSERT_VALUES_EQUAL(0, ev->Get()->Record.GetGeneration());
}

void TReplicaTest::CommitWithStaleGeneration() {
    const TActorId edgeA = Context->AllocateEdgeActor();
    const TActorId edgeB = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edgeA, 1, 0);
    Context->HandshakeReplica(Replica, edgeB, 1, 1);

    Context->CommitReplica(Replica, edgeB, 1, 1);
    Context->CommitReplica(Replica, edgeA, 1, 0);

    auto ev = Context->HandshakeReplica(Replica, edgeA, 1, 2);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->Record.GetOwner());
    UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->Record.GetGeneration());
}

void TReplicaTest::Update() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);
    Context->Send(Replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1)), 1, 1));

    auto checks = [](const auto& record) {
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetPathOwnerId());
        UNIT_ASSERT_VALUES_EQUAL("path", record.GetPath());
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetLocalPathId());
        UNIT_ASSERT_VALUES_EQUAL(false, record.GetIsDeletion());
        UNIT_ASSERT_VALUES_EQUAL(1, record.GetVersion());
    };

    {
        auto ev = Context->SubscribeReplica(Replica, edge, "path");
        checks(ev->Get()->GetRecord());
        Context->UnsubscribeReplica(Replica, edge, "path");
    }

    {
        auto ev = Context->SubscribeReplica(Replica, edge, TPathId(1, 1));
        checks(ev->Get()->GetRecord());
        Context->UnsubscribeReplica(Replica, edge, TPathId(1, 1));
    }
}

void TReplicaTest::Delete() {
    auto describe = GenerateDescribe("path", TPathId(42, 1));

    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);
    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1));

    {
        auto ev = Context->SubscribeReplica(Replica, Context->AllocateEdgeActor(), "path");
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(false, ev->Get()->GetRecord().GetIsDeletion());
    }

    {
        auto ev = Context->SubscribeReplica(Replica, Context->AllocateEdgeActor(), TPathId(42, 1));
        UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->GetRecord().GetLocalPathId());
        UNIT_ASSERT_VALUES_EQUAL(false, ev->Get()->GetRecord().GetIsDeletion());
    }

    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1, true));

    {
        auto ev = Context->SubscribeReplica(Replica, Context->AllocateEdgeActor(), "path");
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT_VALUES_EQUAL(Max<ui64>(), ev->Get()->GetRecord().GetVersion());
    }

    {
        auto ev = Context->SubscribeReplica(Replica, Context->AllocateEdgeActor(), TPathId(42, 1));
        UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->GetRecord().GetLocalPathId());
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT_VALUES_EQUAL(Max<ui64>(), ev->Get()->GetRecord().GetVersion());
    }

    {
        auto ev = Context->SubscribeReplica(Replica, Context->AllocateEdgeActor(), "path");
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT_VALUES_EQUAL(Max<ui64>(), ev->Get()->GetRecord().GetVersion());
    }

}

void TReplicaTest::UpdateWithoutHandshake() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->Send(Replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1)), 1, 1));

    {
        auto ev = Context->SubscribeReplica(Replica, edge, "path");
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        Context->UnsubscribeReplica(Replica, edge, "path");
    }

    {
        auto ev = Context->SubscribeReplica(Replica, edge, TPathId(1, 1));
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        Context->UnsubscribeReplica(Replica, edge, TPathId(1, 1));
    }
}

void TReplicaTest::UpdateWithStaleGeneration() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);
    Context->Send(Replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1)), 1, 0));

    {
        auto ev = Context->SubscribeReplica(Replica, edge, "path");
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        Context->UnsubscribeReplica(Replica, edge, "path");
    }

    {
        auto ev = Context->SubscribeReplica(Replica, edge, TPathId(1, 1));
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        Context->UnsubscribeReplica(Replica, edge, TPathId(1, 1));
    }
}

void TReplicaTest::Subscribe() {
    auto describe = GenerateDescribe("path", TPathId(1, 1));

    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);
    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1));

    Context->SubscribeReplica(Replica, edge, "path", false);
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(edge);
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(false, ev->Get()->GetRecord().GetIsDeletion());
    }

    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1, true));
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(edge);
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
    }
}

void TReplicaTest::SubscribeUnknownPath() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->SubscribeReplica(Replica, edge, "path", false);
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(edge);
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
    }
}

void TReplicaTest::Unsubscribe() {
    auto describe = GenerateDescribe("path", TPathId(1, 1));

    const TActorId edge = Context->AllocateEdgeActor();

    const TActorId subscriberA = Context->AllocateEdgeActor();
    const TActorId subscriberB = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);

    Context->SubscribeReplica(Replica, subscriberA, "path");
    Context->SubscribeReplica(Replica, subscriberB, "path");

    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1));
    ui64 counter = Context->CountEdgeEvents<NInternalEvents::TEvNotify>();
    UNIT_ASSERT_VALUES_EQUAL(2, counter);

    Context->UnsubscribeReplica(Replica, subscriberA, "path");

    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1, true));
    counter = Context->CountEdgeEvents<NInternalEvents::TEvNotify>();
    UNIT_ASSERT_VALUES_EQUAL(1, counter);
}

void TReplicaTest::UnsubscribeUnknownPath() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->UnsubscribeReplica(Replica, edge, "path");
}

void TReplicaTest::DoubleUnsubscribe() {
    auto describe = GenerateDescribe("path", TPathId(1, 1));

    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);
    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1));

    auto ev = Context->SubscribeReplica(Replica, edge, "path", true);
    UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->GetRecord().GetPath());
    UNIT_ASSERT_VALUES_EQUAL(false, ev->Get()->GetRecord().GetIsDeletion());

    Context->UnsubscribeReplica(Replica, edge, "path");
    Context->UnsubscribeReplica(Replica, edge, "path");
}

void TReplicaTest::UnsubscribeWithoutSubscribe() {
    auto describe = GenerateDescribe("path", TPathId(1, 1));

    const TActorId edge = Context->AllocateEdgeActor();

    Context->HandshakeReplica(Replica, edge, 1, 1);
    Context->Send(Replica, edge, GenerateUpdate(describe, 1, 1));

    Context->UnsubscribeReplica(Replica, edge, "path");
}

void TReplicaTest::Merge() {
    auto describe = GenerateDescribe("path", TPathId(1, 1));

    const TActorId populator = Context->AllocateEdgeActor();
    const TActorId subscriberA = Context->AllocateEdgeActor();
    const TActorId subscriberB = Context->AllocateEdgeActor();

    Context->SubscribeReplica(Replica, subscriberA, "path");
    Context->SubscribeReplica(Replica, subscriberB, TPathId(1, 1));

    Context->HandshakeReplica(Replica, populator);

    Context->Send(Replica, populator, GenerateUpdate(describe));
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriberA);
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriberB);

    Context->Send(Replica, populator, GenerateUpdate(describe, 1, 1, true));
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriberA);
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriberB);
}

void TReplicaTest::DoubleDelete() {
    auto describe = GenerateDescribe("path", TPathId(1, 1));

    const TActorId populator = Context->AllocateEdgeActor();
    Context->HandshakeReplica(Replica, populator);

    const TActorId subscriberA = Context->AllocateEdgeActor();
    Context->SubscribeReplica(Replica, subscriberA, "path");

    Context->Send(Replica, populator, GenerateUpdate(describe));
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriberA);

    Context->Send(Replica, populator, GenerateUpdate(describe, 1, 1, true));
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriberA);

    const TActorId subscriberB = Context->AllocateEdgeActor();
    Context->SubscribeReplica(Replica, subscriberB, "path");

    Context->Send(Replica, populator, GenerateUpdate(describe, 1, 1, true));
}

void TReplicaTest::SyncVersion() {
    const TActorId edge = Context->AllocateEdgeActor();
    const ui64 version = 100500;

    Context->HandshakeReplica(Replica, edge);
    Context->Send(Replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1), version)));

    Context->SubscribeReplica(Replica, edge, "path");
    Context->Send(Replica, edge, new NInternalEvents::TEvSyncVersionRequest("path"), 0, 1);
    auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvSyncVersionResponse>(edge);

    UNIT_ASSERT_VALUES_EQUAL(version, ev->Get()->Record.GetVersion());
    UNIT_ASSERT_VALUES_EQUAL(false, ev->Get()->Record.GetPartial());
}

void TReplicaTest::DataCenterFailoverWaitsForPublisherSnapshot() {
    auto info = MakeIntrusive<TStateStorageInfo>();
    info->SchemeBoardReplicaGroup = 2;
    const auto replica = CreateReplica(*Context, info);
    const auto publisher = Context->AllocateEdgeActor();
    const auto reader = Context->AllocateEdgeActor();
    const TPathId pathId(1, 123);
    constexpr ui64 owner = 42;
    const auto timeout = TDuration::Seconds(10);
    auto checkSync = [&](const TActorId& subscriber, ui64 cookie, bool partial, ui64 version) {
        Context->Send(replica, subscriber, new NInternalEvents::TEvSyncVersionRequest(pathId), 0, cookie);
        auto response = Context->GrabEdgeEvent<NInternalEvents::TEvSyncVersionResponse>(subscriber, timeout);
        UNIT_ASSERT(response && response->Cookie == cookie);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetPartial(), partial);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetVersion(), version);
    };

    Context->HandshakeReplica(replica, publisher, owner, 1);
    Context->Send(replica, publisher, GenerateUpdate(GenerateDescribe("path", pathId, 17), owner, 1));

    Context->SubscribeReplica(replica, reader, pathId, false);
    UNIT_ASSERT(Context->GrabEdgeEvent<TEvStateStorage::TEvReplicaShutdown>(reader, timeout));
    checkSync(reader, 1, true, 0);

    Context->CommitReplica(replica, publisher, owner, 1);
    UNIT_ASSERT(Context->GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(publisher, timeout));
    Context->HandshakeReplica(replica, publisher, owner, 1);
    auto notify = Context->SubscribeReplica(replica, reader, pathId);
    UNIT_ASSERT_VALUES_EQUAL(notify->Get()->GetRecord().GetVersion(), 17);
    checkSync(reader, 2, false, 17);

    const auto nextPublisher = Context->AllocateEdgeActor();
    const auto nextReader = Context->AllocateEdgeActor();
    const auto handshake = Context->HandshakeReplica(replica, nextPublisher, owner, 2);
    UNIT_ASSERT_VALUES_EQUAL(handshake->Get()->Record.GetGeneration(), 1);
    checkSync(reader, 3, true, 0);
    Context->Send(replica, nextPublisher, GenerateUpdate(GenerateDescribe("path", pathId, 18), owner, 2));
    UNIT_ASSERT(Context->GrabEdgeEvent<TEvStateStorage::TEvReplicaShutdown>(reader, timeout));
    Context->UnsubscribeReplica(replica, reader, pathId);
    Context->SubscribeReplica(replica, nextReader, pathId, false);
    UNIT_ASSERT(Context->GrabEdgeEvent<TEvStateStorage::TEvReplicaShutdown>(nextReader, timeout));

    Context->CommitReplica(replica, nextPublisher, owner, 2);
    UNIT_ASSERT(Context->GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(nextPublisher, timeout));
    notify = Context->SubscribeReplica(replica, nextReader, pathId);
    UNIT_ASSERT_VALUES_EQUAL(notify->Get()->GetRecord().GetVersion(), 18);
    checkSync(nextReader, 4, false, 18);
}

void TReplicaTest::DataCenterFailoverResolvesTenantPathAbsence() {
    namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
    constexpr ui64 root = 1;
    constexpr ui64 tenant = 42;
    constexpr ui64 otherTenant = 99;
    const TString existing = "/Root/Tenant/Table";
    const TString missing = "/Root/Tenant/Missing";
    const TPathId pathId(tenant, 123);
    const auto timeout = TDuration::Seconds(10);
    const TVector<ui64> tablets;
    const auto domain = TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds("Root", 0, root, 500, tablets, tablets, tablets);
    Context->GetAppData().DomainsInfo->AddDomain(domain.Get());
    auto info = MakeIntrusive<TStateStorageInfo>();
    info->SchemeBoardReplicaGroup = 2;
    const auto replica = CreateReplica(*Context, info);
    const auto reader = Context->AllocateEdgeActor();
    const auto rootPublisher = Context->AllocateEdgeActor();
    const auto tenantPublisher = Context->AllocateEdgeActor();
    const auto pipe = Context->AllocateEdgeActor();
    Context->RegisterService(MakePipePerNodeCacheID(false), pipe);
    Context->HandshakeReplica(replica, rootPublisher, root, 1);
    Context->CommitReplica(replica, rootPublisher, root, 1);
    UNIT_ASSERT(Context->GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(rootPublisher, timeout));
    Context->HandshakeReplica(replica, tenantPublisher, tenant, 1);

    auto checkSync = [&](const TActorId& subscriber, const auto& path, ui64 cookie, bool partial) {
        Context->Send(replica, subscriber, new NInternalEvents::TEvSyncVersionRequest(path), 0, cookie);
        auto response = Context->GrabEdgeEvent<NInternalEvents::TEvSyncVersionResponse>(subscriber, timeout);
        UNIT_ASSERT(response);
        UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetPartial(), partial);
    };
    auto expectDescribe = [&](const TString& path, ui64 tabletId) {
        auto forward = Context->GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe, timeout);
        UNIT_ASSERT(forward);
        UNIT_ASSERT_VALUES_EQUAL(forward->Get()->TabletId, tabletId);
        UNIT_ASSERT_VALUES_EQUAL(forward->Get()->Ev->Type(), TEvSchemeShard::TEvDescribeScheme::EventType);
        const auto& request = static_cast<const TEvSchemeShard::TEvDescribeScheme&>(*forward->Get()->Ev);
        UNIT_ASSERT_VALUES_EQUAL(request.Record.GetPath(), path);
        UNIT_ASSERT(request.Record.GetOptions().GetShowPrivateTable());
        return forward;
    };
    auto redirectToTenant = [&](const TString& path) {
        auto request = expectDescribe(path, root);
        auto redirect = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        redirect->Record.SetPath(path);
        redirect->Record.SetStatus(NKikimrScheme::StatusRedirectDomain);
        redirect->Record.MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetSchemeShard(tenant);
        Context->Send(request->Sender, pipe, redirect.Release(), 0, request->Cookie);
        return expectDescribe(path, tenant);
    };

    Context->SubscribeReplica(replica, reader, existing, false, otherTenant);
    auto lookup = redirectToTenant(existing);
    checkSync(reader, existing, 1, true);
    auto found = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
    found->Record = GenerateDescribe(existing, pathId, 17);
    found->Record.SetStatus(NKikimrScheme::StatusSuccess);
    Context->Send(lookup->Sender, pipe, found.Release(), 0, lookup->Cookie);
    UNIT_ASSERT(Context->GrabEdgeEvent<TEvStateStorage::TEvReplicaShutdown>(reader, timeout));
    Context->UnsubscribeReplica(replica, reader, existing);

    Context->Send(replica, tenantPublisher, GenerateUpdate(GenerateDescribe(existing, pathId, 17), tenant, 1));
    Context->CommitReplica(replica, tenantPublisher, tenant, 1);
    UNIT_ASSERT(Context->GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(tenantPublisher, timeout));
    Context->SubscribeReplica(replica, reader, existing, false, root);
    const auto update = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(reader, timeout);
    UNIT_ASSERT(update);
    UNIT_ASSERT(!update->Get()->GetRecord().GetIsDeletion());
    UNIT_ASSERT_VALUES_EQUAL(update->Get()->GetRecord().GetVersion(), 17);
    checkSync(reader, existing, 2, false);
    Context->UnsubscribeReplica(replica, reader, existing);

    Context->SubscribeReplica(replica, reader, missing, false, otherTenant);
    lookup = redirectToTenant(missing);
    const auto secondReader = Context->AllocateEdgeActor();
    const auto thirdReader = Context->AllocateEdgeActor();
    const auto leavingReader = Context->AllocateEdgeActor();
    Context->SubscribeReplica(replica, secondReader, missing, false, root);
    Context->SubscribeReplica(replica, thirdReader, missing, false, root);
    Context->SubscribeReplica(replica, leavingReader, missing, false, root);
    Context->UnsubscribeReplica(replica, leavingReader, missing);
    checkSync(reader, missing, 3, true);
    auto confirmAbsence = [&] {
        auto absent = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        absent->Record.SetPath(missing);
        absent->Record.SetStatus(NKikimrScheme::StatusPathDoesNotExist);
        Context->Send(lookup->Sender, pipe, absent.Release(), 0, lookup->Cookie);
    };
    auto expectAbsence = [&](const TActorId& subscriber) {
        const auto deletion = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber, timeout);
        UNIT_ASSERT(deletion);
        UNIT_ASSERT_VALUES_EQUAL(deletion->Get()->GetRecord().GetPath(), missing);
        UNIT_ASSERT(deletion->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT(deletion->Get()->GetRecord().GetStrong());
    };
    confirmAbsence();
    expectAbsence(reader);
    lookup = redirectToTenant(missing);
    checkSync(secondReader, missing, 1, true);
    confirmAbsence();
    expectAbsence(secondReader);
    expectAbsence(thirdReader);
    checkSync(reader, missing, 4, false);
    Context->UnsubscribeReplica(replica, reader, missing);
    Context->UnsubscribeReplica(replica, secondReader, missing);
    Context->UnsubscribeReplica(replica, thirdReader, missing);

    const TPathId tenantId(tenant, 124);
    Context->SubscribeReplica(replica, reader, tenantId, false, root);
    const auto byId = Context->GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe, timeout);
    UNIT_ASSERT(byId);
    UNIT_ASSERT_VALUES_EQUAL(byId->Get()->TabletId, tenant);
    UNIT_ASSERT_VALUES_EQUAL(byId->Get()->Ev->Type(), TEvSchemeShard::TEvDescribeScheme::EventType);
    const auto& idRequest = static_cast<const TEvSchemeShard::TEvDescribeScheme&>(*byId->Get()->Ev).Record;
    UNIT_ASSERT_VALUES_EQUAL(idRequest.GetSchemeshardId(), tenantId.OwnerId);
    UNIT_ASSERT_VALUES_EQUAL(idRequest.GetPathId(), tenantId.LocalPathId);
    checkSync(reader, tenantId, 5, true);

    Context->UnsubscribeReplica(replica, reader, tenantId);
    Context->SubscribeReplica(replica, reader, tenantId, false, root);
    const auto retry = Context->GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe, timeout);
    UNIT_ASSERT(retry && retry->Cookie != byId->Cookie);
    auto missingId = [] {
        auto result = MakeHolder<TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        result->Record.SetStatus(NKikimrScheme::StatusPathDoesNotExist);
        return result;
    };
    Context->Send(byId->Sender, pipe, missingId().Release(), 0, byId->Cookie);
    checkSync(reader, tenantId, 6, true);
    Context->Send(retry->Sender, pipe, missingId().Release(), 0, retry->Cookie);
    const auto deletedId = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(reader, timeout);
    UNIT_ASSERT(deletedId && deletedId->Get()->GetRecord().GetStrong() && deletedId->Get()->GetRecord().GetIsDeletion());
}

void TReplicaTest::DataCenterFailoverWaitsForTenantRootByName() {
    auto info = MakeIntrusive<TStateStorageInfo>();
    info->SchemeBoardReplicaGroup = 2;
    const auto replica = CreateReplica(*Context, info);
    const auto rootPublisher = Context->AllocateEdgeActor();
    const auto tenantPublisher = Context->AllocateEdgeActor();
    const auto reader = Context->AllocateEdgeActor();
    const TPathId globalId(1, 2);
    const TPathId tenantId(42, 1);
    const TString path = "/Root/Tenant";
    const auto timeout = TDuration::Seconds(10);

    auto read = [&](const auto& key, const TPathId& expectedId, ui64 version) {
        Context->SubscribeReplica(replica, reader, key, false, globalId.OwnerId);
        const auto notify = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(reader, timeout);
        UNIT_ASSERT(notify);
        const auto& record = notify->Get()->GetRecord();
        UNIT_ASSERT(!record.GetIsDeletion());
        UNIT_ASSERT_VALUES_EQUAL(TPathId(record.GetPathOwnerId(), record.GetLocalPathId()), expectedId);
        UNIT_ASSERT_VALUES_EQUAL(record.GetVersion(), version);
        Context->UnsubscribeReplica(replica, reader, key);
    };

    Context->HandshakeReplica(replica, rootPublisher, globalId.OwnerId, 1);
    auto stub = GenerateDescribe(path, globalId, 1, globalId);
    stub.SetStatus(NKikimrScheme::StatusSuccess);
    stub.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeExtSubDomain);
    Context->Send(replica, rootPublisher, GenerateUpdate(stub, globalId.OwnerId, 1));
    Context->CommitReplica(replica, rootPublisher, globalId.OwnerId, 1);
    UNIT_ASSERT(Context->GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(rootPublisher, timeout));
    read(path, globalId, 1);

    stub.MutablePathDescription()->MutableSelf()->SetPathVersion(2);
    stub.MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetSchemeShard(tenantId.OwnerId);
    Context->Send(replica, rootPublisher, GenerateUpdate(stub, globalId.OwnerId, 1));
    read(globalId, globalId, 2);
    Context->SubscribeReplica(replica, reader, path, false, globalId.OwnerId);
    UNIT_ASSERT(Context->GrabEdgeEvent<TEvStateStorage::TEvReplicaShutdown>(reader, timeout));
    Context->Send(replica, reader, new NInternalEvents::TEvSyncVersionRequest(path), 0, 1);
    const auto pending = Context->GrabEdgeEvent<NInternalEvents::TEvSyncVersionResponse>(reader, timeout);
    UNIT_ASSERT(pending);
    UNIT_ASSERT(pending->Get()->Record.GetPartial());

    Context->HandshakeReplica(replica, tenantPublisher, tenantId.OwnerId, 1);
    auto tenant = GenerateDescribe(path, tenantId, 17, globalId);
    tenant.SetStatus(NKikimrScheme::StatusSuccess);
    tenant.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeSubDomain);
    Context->Send(replica, tenantPublisher, GenerateUpdate(tenant, tenantId.OwnerId, 1));
    Context->CommitReplica(replica, tenantPublisher, tenantId.OwnerId, 1);
    UNIT_ASSERT(Context->GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(tenantPublisher, timeout));
    read(path, tenantId, 17);
}

void TReplicaTest::IdempotencyUpdates(bool aliveSubscriber) {
    auto describeA = GenerateDescribe("path", TPathId(1, 1));
    auto describeB = GenerateDescribe("path", TPathId(1, 2)); // same path but another path id

    const TActorId populator = Context->AllocateEdgeActor();
    Context->HandshakeReplica(Replica, populator);

    const TActorId subscriberA = Context->AllocateEdgeActor();
    Context->SubscribeReplica(Replica, subscriberA, TPathId(1, 1));

    Context->Send(Replica, populator, GenerateUpdate(describeA));
    Context->Send(Replica, populator, GenerateUpdate(describeA, 1, 1, true));

    if (!aliveSubscriber) {
        Context->UnsubscribeReplica(Replica, subscriberA, TPathId(1, 1));
    }

    Context->Send(Replica, populator, GenerateUpdate(describeA));
    Context->Send(Replica, populator, GenerateUpdate(describeB));

    const TActorId subscriberB = Context->AllocateEdgeActor();
    Context->SubscribeReplica(Replica, subscriberB, TPathId(1, 2));
}

void TReplicaTest::IdempotencyUpdatesAliveSubscriber() {
    IdempotencyUpdates(true);
}

void TReplicaTest::IdempotencyUpdatesWithoutSubscribers() {
    IdempotencyUpdates(false);
}

void TReplicaTest::IdempotencyUpdatesVariant2() {
    auto describeA = GenerateDescribe("path", TPathId(1, 1));
    auto describeB = GenerateDescribe("path", TPathId(1, 2)); // same path but another path id

    const TActorId populator = Context->AllocateEdgeActor();
    Context->HandshakeReplica(Replica, populator);

    Context->Send(Replica, populator, GenerateUpdate(describeA));
    Context->Send(Replica, populator, GenerateUpdate(describeB));
    Context->Send(Replica, populator, GenerateUpdate(describeB, 1, 1, true));
    Context->Send(Replica, populator, GenerateUpdate(describeA));
    Context->Send(Replica, populator, GenerateUpdate(describeB));
}

void TReplicaTest::AckNotifications() {
    auto describe = GenerateDescribe("path", TPathId(1, 1));

    const TActorId populator = Context->AllocateEdgeActor();
    const TActorId subscriber = Context->AllocateEdgeActor();

    NKikimrSchemeBoard::TEvSubscribe::TCapabilities capabilities;
    capabilities.SetAckNotifications(true);
    Context->SubscribeReplica(Replica, subscriber, "path", true, 0, capabilities);

    Context->HandshakeReplica(Replica, populator);

    Context->Send(Replica, populator, GenerateUpdate(describe));
    Context->Send(Replica, subscriber, new NInternalEvents::TEvNotifyAck(0));
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber);

    Context->Send(Replica, populator, GenerateUpdate(describe, 1, 1, true));
    Context->Send(Replica, subscriber, new NInternalEvents::TEvNotifyAck(1));
    Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber);
}

void TReplicaTest::AckNotificationsUponPathRecreation() {
    const TActorId populator = Context->AllocateEdgeActor();
    Context->HandshakeReplica(Replica, populator);

    // initial path version is 2
    Context->Send(Replica, populator, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1), 2)));

    const TActorId subscriber = Context->AllocateEdgeActor();
    NKikimrSchemeBoard::TEvSubscribe::TCapabilities capabilities;
    capabilities.SetAckNotifications(true);
    Context->SubscribeReplica(Replica, subscriber, "path", true, 0, capabilities);

    // update to version 3 & omit ack
    Context->Send(Replica, populator, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1), 3)));
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber);
        UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->GetRecord().GetLocalPathId());
        UNIT_ASSERT_VALUES_EQUAL(3, ev->Get()->GetRecord().GetVersion());
    }

    Context->Send(Replica, subscriber, new NInternalEvents::TEvSyncVersionRequest("path"), 0, 7);
    // recreate path with version 1
    Context->Send(Replica, populator, GenerateUpdate(GenerateDescribe("path", TPathId(1, 2), 1)));
    auto sync = Context->GrabEdgeEvent<NInternalEvents::TEvSyncVersionResponse>(subscriber, TDuration::Seconds(10));
    UNIT_ASSERT(sync && sync->Cookie == 7);
    UNIT_ASSERT(sync->Get()->Record.GetPartial());
    // ack previous version
    Context->Send(Replica, subscriber, new NInternalEvents::TEvNotifyAck(3));
    // should receive notification about recreated path
    while (true) {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber);

        if (ev->Get()->GetRecord().GetIsDeletion()) {
            // deletion of previous version
            UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->GetRecord().GetLocalPathId());
        } else {
            UNIT_ASSERT_VALUES_EQUAL(2, ev->Get()->GetRecord().GetLocalPathId());
            UNIT_ASSERT_VALUES_EQUAL(1, ev->Get()->GetRecord().GetVersion());
            break;
        }

        Context->Send(Replica, subscriber, new NInternalEvents::TEvNotifyAck(ev->Get()->GetRecord().GetVersion()));
    }
}

void TReplicaTest::StrongNotificationAfterCommit() {
    const TActorId populator = Context->AllocateEdgeActor();
    const TActorId subscriber = Context->AllocateEdgeActor();

    Context->SubscribeReplica(Replica, subscriber, "path", false, 1);
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber);
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT_VALUES_EQUAL(false, ev->Get()->GetRecord().GetStrong());
    }

    Context->HandshakeReplica(Replica, populator);
    Context->CommitReplica(Replica, populator, 1, 1);
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(subscriber);
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetIsDeletion());
        UNIT_ASSERT_VALUES_EQUAL(true, ev->Get()->GetRecord().GetStrong());
    }
}

class TReplicaCombinationTest: public NUnitTest::TTestBase {
public:
    void SetUp() override {
        Context = MakeHolder<TTestContext>();
        Context->Initialize(TAppPrepare().Unwrap());
        Context->SetLogPriority(NKikimrServices::SCHEME_BOARD_REPLICA, NLog::PRI_DEBUG);
        Context->SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);
    }

    TActorId GetReplica() {
        return CreateReplica(*Context);
    }

    void TearDown() override {
        Context.Reset();
    }

    UNIT_TEST_SUITE(TReplicaCombinationTest);
    UNIT_TEST(UpdatesCombinationsDomainRoot);
    UNIT_TEST(UpdatesCombinationsMigratedPath);
    UNIT_TEST(MigratedPathRecreation);
    UNIT_TEST_SUITE_END();

    void UpdatesCombinationsDomainRoot();
    void MigratedPathRecreation();
    void UpdatesCombinationsMigratedPath();


private:
    THolder<TTestContext> Context;
}; // TReplicaCombinationTest

UNIT_TEST_SUITE_REGISTRATION(TReplicaCombinationTest);

void TReplicaCombinationTest::UpdatesCombinationsDomainRoot() {
    ui64 gssOwnerID = 800;
    TVector<TCombinationsArgs> combinations = GenerateCombinationsDomainRoot("/Root/Tenant", gssOwnerID);

    //make all the variants
    for (const auto& argsLeft: combinations) {
        for (const auto& argsRight: combinations) {
            const TActorId replica = GetReplica();

            const TActorId populatorLeft = Context->AllocateEdgeActor();
            Context->HandshakeReplica(replica, populatorLeft, argsLeft.OwnerId, argsLeft.Generation);
            Context->CommitReplica(replica, populatorLeft, argsLeft.OwnerId, argsLeft.Generation);

            const TActorId populatorRight = Context->AllocateEdgeActor();
            Context->HandshakeReplica(replica, populatorRight, argsRight.OwnerId, argsRight.Generation);
            Context->CommitReplica(replica, populatorRight, argsRight.OwnerId, argsRight.Generation);

            Context->Send(replica, populatorLeft, argsLeft.GenerateUpdate());

            Context->Send(replica, populatorRight, argsRight.GenerateUpdate());

            TCombinationsArgs::TSuperId winId = Max(argsLeft.GetSuperId(), argsRight.GetSuperId());

            auto finalSubscriber = Context->AllocateEdgeActor();
            auto ev = Context->SubscribeReplica(replica, finalSubscriber, "/Root/Tenant");

            Cerr << "=========== " << argsLeft.GenerateDescribe().ShortDebugString()
                 << "\n=========== " << argsRight.GenerateDescribe().ShortDebugString() << Endl;

            // KIKIMR-9236#5e70e0b141a0f221ddada730
            if (argsLeft.PathId == TPathId(800, 2) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 2)
                && argsRight.PathId == TPathId(800, 3) && argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 3))
            {
                // 1 this is bug, skip it
                continue;
            }

            if (argsLeft.PathId == TPathId(900, 1) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 2)
                && argsRight.PathId == TPathId(800, 2) && argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 2))
            {
                // 2 this is bug, skip it
                continue;
            }

            if (argsLeft.PathId == TPathId(900, 1) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 2)
                && argsRight.PathId == TPathId(800, 3) && argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 3))
            {
                // 3 this is bug, skip it
                continue;
            }

            if (argsLeft.PathId == TPathId(800, 2) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 2)
                && argsRight.PathId == TPathId(900, 1) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 2))
            {
                // 4 this is bug, skip it
                continue;
            }

            if (argsLeft.PathId == TPathId(910, 1) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 3)
                && argsRight.PathId == TPathId(gssOwnerID, 3) && argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 3))
            {
                // 5 this is bug, skip it
                continue;
            }

            if (argsLeft.PathId == TPathId(800, 3) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 3)
                && argsRight.PathId == TPathId(800, 2) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 2))
            {
                // 6 this is bug, skip it
                continue;
            }

            if (argsLeft.PathId == TPathId(800, 3) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 3)
                && argsRight.PathId == TPathId(900, 1) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 2))
            {
                // 7 this is bug, skip it
                continue;
            }

            if (argsLeft.PathId == TPathId(800, 3) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(800, 3)
                && argsRight.PathId == TPathId(910, 1) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(800, 3))
            {
                // 8 this is bug, skip it
                continue;
            }



            UNIT_ASSERT_VALUES_EQUAL("/Root/Tenant", ev->Get()->GetRecord().GetPath());
            UNIT_ASSERT_VALUES_EQUAL(std::get<1>(winId), ev->Get()->GetRecord().GetIsDeletion());

            if (!ev->Get()->GetRecord().GetIsDeletion()) {
                UNIT_ASSERT_VALUES_EQUAL(std::get<2>(winId), TPathId(ev->Get()->GetRecord().GetPathOwnerId(), ev->Get()->GetRecord().GetLocalPathId()));
                UNIT_ASSERT_VALUES_EQUAL(std::get<3>(winId), ev->Get()->GetRecord().GetVersion());

                UNIT_ASSERT(ev->Get()->GetRecord().HasDescribeSchemeResultSerialized());
                UNIT_ASSERT(ev->Get()->GetRecord().HasPathSubdomainPathId());

                UNIT_ASSERT_VALUES_EQUAL(std::get<0>(winId), TPathId::FromProto(ev->Get()->GetRecord().GetPathSubdomainPathId()));
            }
        }
    }
}

void TReplicaCombinationTest::MigratedPathRecreation() {
    ui64 gssOwnerID = 800;
    ui64 tssOwnerID = 900;

    auto domainId = TPathId(gssOwnerID, 1);
    auto migratedPathId = TPathId(gssOwnerID, 1111);

    auto recreatedPathId = TPathId(tssOwnerID, 11);

    auto argsLeft = TCombinationsArgs{
            "/root/db/dir_inside", migratedPathId, 1, domainId,
            gssOwnerID, 1, false};
    auto argsRight = TCombinationsArgs{
            "/root/db/dir_inside", recreatedPathId, 1, domainId,
            tssOwnerID, 1, false};


    const TActorId replica = GetReplica();

    const TActorId populatorLeft = Context->AllocateEdgeActor();
    Context->HandshakeReplica(replica, populatorLeft, argsLeft.OwnerId, argsLeft.Generation);
    Context->CommitReplica(replica, populatorLeft, argsLeft.OwnerId, argsLeft.Generation);

    const TActorId populatorRight = Context->AllocateEdgeActor();
    Context->HandshakeReplica(replica, populatorRight, argsRight.OwnerId, argsRight.Generation);
    Context->CommitReplica(replica, populatorRight, argsRight.OwnerId, argsRight.Generation);

    Context->Send(replica, populatorLeft, argsLeft.GenerateUpdate());

    Context->Send(replica, populatorRight, argsRight.GenerateUpdate());

    TCombinationsArgs::TSuperId winId = Max(argsLeft.GetSuperId(), argsRight.GetSuperId());

    auto finalSubscriber = Context->AllocateEdgeActor();
    auto ev = Context->SubscribeReplica(replica, finalSubscriber, "/root/db/dir_inside");

    Cerr << "=========== " << argsLeft.GenerateDescribe().ShortDebugString()
         << "\n=========== " << argsRight.GenerateDescribe().ShortDebugString()
         << "\n==========="
         << " DomainId: " << std::get<0>(winId)
         << " IsDeletion: " << std::get<1>(winId)
         << " PathId: " << std::get<2>(winId)
         << " Versions: " << std::get<3>(winId)
         << Endl;

    UNIT_ASSERT_VALUES_EQUAL("/root/db/dir_inside", ev->Get()->GetRecord().GetPath());
    UNIT_ASSERT_VALUES_EQUAL(std::get<1>(winId), ev->Get()->GetRecord().GetIsDeletion());

    UNIT_ASSERT_VALUES_EQUAL(std::get<2>(winId), TPathId(ev->Get()->GetRecord().GetPathOwnerId(), ev->Get()->GetRecord().GetLocalPathId()));
    UNIT_ASSERT_VALUES_EQUAL(std::get<3>(winId), ev->Get()->GetRecord().GetVersion());

    UNIT_ASSERT(ev->Get()->GetRecord().HasDescribeSchemeResultSerialized());
    UNIT_ASSERT(ev->Get()->GetRecord().HasPathSubdomainPathId());

    UNIT_ASSERT_VALUES_EQUAL(std::get<0>(winId), TPathId::FromProto(ev->Get()->GetRecord().GetPathSubdomainPathId()));
}

void TReplicaCombinationTest::UpdatesCombinationsMigratedPath() {
    ui64 gssID = 800;
    ui64 tssID = 900;
    ui64 tssIDrecreated = 910;
    ui64 gssLocalId = 5;
    ui64 tssLocalId = 9;
    TVector<TCombinationsArgs> combinations = GenerateCombinationsMigratedPath("/Root/Tenant/table_inside", gssID, {tssID, tssIDrecreated}, gssLocalId, tssLocalId);

    //make all the variants
    for (const auto& argsLeft: combinations) {
        for (const auto& argsRight: combinations) {
            const TActorId replica = GetReplica();

            const TActorId populatorLeft = Context->AllocateEdgeActor();
            Context->HandshakeReplica(replica, populatorLeft, argsLeft.OwnerId, argsLeft.Generation);
            Context->CommitReplica(replica, populatorLeft, argsLeft.OwnerId, argsLeft.Generation);

            const TActorId populatorRight = Context->AllocateEdgeActor();
            Context->HandshakeReplica(replica, populatorRight, argsRight.OwnerId, argsRight.Generation);
            Context->CommitReplica(replica, populatorRight, argsRight.OwnerId, argsRight.Generation);

            Context->Send(replica, populatorLeft, argsLeft.GenerateUpdate());

            Context->Send(replica, populatorRight, argsRight.GenerateUpdate());

            TCombinationsArgs::TSuperId winId = Max(argsLeft.GetSuperId(), argsRight.GetSuperId());

            auto finalSubscriber = Context->AllocateEdgeActor();
            auto ev = Context->SubscribeReplica(replica, finalSubscriber, "/Root/Tenant/table_inside");

            Cerr << "=========== Left ==" << argsLeft.GenerateDescribe().ShortDebugString()
                 << "\n=========== Right ==" << argsRight.GenerateDescribe().ShortDebugString()
                 << "\n=========== super id =="
                 << " DomainId: " << std::get<0>(winId)
                 << " IsDeletion: " << std::get<1>(winId)
                 << " PathId: " << std::get<2>(winId)
                 << " Versions: " << std::get<3>(winId)
                 << Endl;
            Cerr << "=========== WIN =="
                 << ev->Get()->GetRecord().GetPath()
                 << " PathID: " <<  TPathId(ev->Get()->GetRecord().GetPathOwnerId(), ev->Get()->GetRecord().GetLocalPathId())
                 << " deleted: " <<  ev->Get()->GetRecord().GetIsDeletion()
                 << " version: " << ev->Get()->GetRecord().GetVersion()
                 << " domainId: " << TPathId::FromProto(ev->Get()->GetRecord().GetPathSubdomainPathId())
                 << Endl;

            if (argsLeft.PathId == TPathId(gssID, gssLocalId) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 2)
                && argsRight.PathId == TPathId(tssID, tssLocalId) && argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 2))
            {
                // 1 this is bug
                continue;
            }

            if (argsLeft.PathId == TPathId(gssID, gssLocalId) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 2)
              && argsRight.PathId == TPathId(tssID, tssLocalId) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 2))
            {
                // 2 this is NOT bug, this is super id violation

                UNIT_ASSERT_VALUES_EQUAL("/Root/Tenant/table_inside", ev->Get()->GetRecord().GetPath());
                UNIT_ASSERT_VALUES_EQUAL(std::get<1>(argsRight.GetSuperId()), ev->Get()->GetRecord().GetIsDeletion());

                UNIT_ASSERT_VALUES_EQUAL(std::get<2>(argsRight.GetSuperId()), TPathId(ev->Get()->GetRecord().GetPathOwnerId(), ev->Get()->GetRecord().GetLocalPathId()));
                UNIT_ASSERT_VALUES_EQUAL(std::get<3>(argsRight.GetSuperId()), ev->Get()->GetRecord().GetVersion());

                UNIT_ASSERT(ev->Get()->GetRecord().HasDescribeSchemeResultSerialized());
                UNIT_ASSERT(ev->Get()->GetRecord().HasPathSubdomainPathId());

                UNIT_ASSERT_VALUES_EQUAL(std::get<0>(argsRight.GetSuperId()), TPathId::FromProto(ev->Get()->GetRecord().GetPathSubdomainPathId()));

                continue;
            }

            if (argsLeft.PathId == TPathId(tssID, tssLocalId) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 2)
                && argsRight.PathId == TPathId(gssID, gssLocalId) && argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 2))
            {
                // 3 this is NOT bug, this is super id violation

                UNIT_ASSERT_VALUES_EQUAL("/Root/Tenant/table_inside", ev->Get()->GetRecord().GetPath());
                UNIT_ASSERT_VALUES_EQUAL(std::get<1>(argsLeft.GetSuperId()), ev->Get()->GetRecord().GetIsDeletion());

                UNIT_ASSERT_VALUES_EQUAL(std::get<2>(argsLeft.GetSuperId()), TPathId(ev->Get()->GetRecord().GetPathOwnerId(), ev->Get()->GetRecord().GetLocalPathId()));
                UNIT_ASSERT_VALUES_EQUAL(std::get<3>(argsLeft.GetSuperId()), ev->Get()->GetRecord().GetVersion());

                UNIT_ASSERT(ev->Get()->GetRecord().HasDescribeSchemeResultSerialized());
                UNIT_ASSERT(ev->Get()->GetRecord().HasPathSubdomainPathId());

                UNIT_ASSERT_VALUES_EQUAL(std::get<0>(argsLeft.GetSuperId()), TPathId::FromProto(ev->Get()->GetRecord().GetPathSubdomainPathId()));

                continue;
            }

            if (argsLeft.PathId == TPathId(tssID, tssLocalId) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 2)
                && argsRight.PathId == TPathId(gssID, gssLocalId) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 2))
            {
                // 4 this is bug
                continue;
            }

            if (argsLeft.PathId == TPathId(gssID, gssLocalId) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 2)
                && argsRight.PathId == TPathId(tssIDrecreated, tssLocalId) && argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 333))
            {
                // 5 this is bug
                continue;
            }

            if (argsLeft.PathId == TPathId(tssID, tssLocalId) && !argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 2)
                && argsRight.PathId == TPathId(tssIDrecreated, tssLocalId) && argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 333))
            {
                // 6 this is bug
                continue;
            }

            if (argsLeft.PathId == TPathId(tssIDrecreated, tssLocalId) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 333)
                && argsRight.PathId == TPathId(gssID, gssLocalId) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 2))
            {
                // 7 this is bug
                continue;
            }

            if (argsLeft.PathId == TPathId(tssIDrecreated, tssLocalId) && argsLeft.IsDeletion && argsLeft.DomainId == TPathId(gssID, 333)
              && argsRight.PathId == TPathId(tssID, tssLocalId) && !argsRight.IsDeletion && argsRight.DomainId == TPathId(gssID, 2))
            {
                // 8 this is bug
                continue;
            }

            UNIT_ASSERT_VALUES_EQUAL("/Root/Tenant/table_inside", ev->Get()->GetRecord().GetPath());
            UNIT_ASSERT_VALUES_EQUAL(std::get<1>(winId), ev->Get()->GetRecord().GetIsDeletion());

            if (!ev->Get()->GetRecord().GetIsDeletion()) {
                UNIT_ASSERT_VALUES_EQUAL(std::get<2>(winId), TPathId(ev->Get()->GetRecord().GetPathOwnerId(), ev->Get()->GetRecord().GetLocalPathId()));
                UNIT_ASSERT_VALUES_EQUAL(std::get<3>(winId), ev->Get()->GetRecord().GetVersion());

                UNIT_ASSERT(ev->Get()->GetRecord().HasDescribeSchemeResultSerialized());
                UNIT_ASSERT(ev->Get()->GetRecord().HasPathSubdomainPathId());

                UNIT_ASSERT_VALUES_EQUAL(std::get<0>(winId), TPathId::FromProto(ev->Get()->GetRecord().GetPathSubdomainPathId()));
            }
        }
    }
}

void TReplicaTest::PathIdLessThanImpl(ui64 badRootSchemeshardId) {
    // Verify PathIdLessThan(curSubdomainId, subdomainId) branch in replica.cpp:
    // on a misconfigured cluster the bad root schemeshard owner-id is numerically higher than
    // the tenant schemeshard owner-id, so without the fix the TSS update would be dropped.

    constexpr ui64 tenantSchemeshardId = 100ULL;
    constexpr auto path = "/Root/Tenant/table";

    // Subdomain roots have local-path-id 1; inner paths have local-path-id > 1.
    const TPathId gssSubdomainId{badRootSchemeshardId, 2};
    const TPathId gssPathId{badRootSchemeshardId, 5};
    const TPathId tssSubdomainId{tenantSchemeshardId, 1};
    const TPathId tssPathId{tenantSchemeshardId, 5};

    const TActorId edge = Context->AllocateEdgeActor();

    const TActorId gssPopulator = Context->AllocateEdgeActor();
    Context->HandshakeReplica(Replica, gssPopulator, badRootSchemeshardId, 1);

    Context->SubscribeReplica(Replica, edge, path);

    // GSS update: after this curPathId = gssPathId, curSubdomainId = gssSubdomainId.
    auto describeGSS = GenerateDescribe(path, gssPathId, 1, gssSubdomainId);
    Context->Send(Replica, gssPopulator, GenerateUpdate(describeGSS, badRootSchemeshardId, 1));
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(edge);
        UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(badRootSchemeshardId, ev->Get()->GetRecord().GetPathOwnerId());
    }

    const TActorId tssPopulator = Context->AllocateEdgeActor();
    Context->HandshakeReplica(Replica, tssPopulator, tenantSchemeshardId, 1);

    // TSS update reaches PathIdLessThan(curSubdomainId, tssSubdomainId) because:
    // curPathId.OwnerId != tssPathId.OwnerId, curPathId != tssSubdomainId,
    // curSubdomainId != tssPathId, curSubdomainId != tssSubdomainId.
    // PathIdLessThan returns true (bad ID treated as lower) -> TSS wins.
    auto describeTSS = GenerateDescribe(path, tssPathId, 1, tssSubdomainId);
    Context->Send(Replica, tssPopulator, GenerateUpdate(describeTSS, tenantSchemeshardId, 1));
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvNotify>(edge);
        UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->GetRecord().GetPath());
        UNIT_ASSERT_VALUES_EQUAL(tenantSchemeshardId, ev->Get()->GetRecord().GetPathOwnerId());
    }
}

void TReplicaTest::PathIdLessThanBadRootSchemeshardId1() {
    PathIdLessThanImpl(BAD_ROOT_SCHEMESHARD_ID_1);
}

void TReplicaTest::PathIdLessThanBadRootSchemeshardId2() {
    PathIdLessThanImpl(BAD_ROOT_SCHEMESHARD_ID_2);
}

} // NSchemeBoard
} // NKikimr
