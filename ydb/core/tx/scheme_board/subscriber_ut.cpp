#include "events_schemeshard.h"
#include "helpers.h"
#include "ut_helpers.h"

#include <ydb/core/scheme/scheme_pathid.h>
#include <ydb/core/base/statestorage_impl.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/helpers.h>

#include <ydb/library/actors/core/log.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/vector.h>
#include <util/generic/xrange.h>

namespace NKikimr {
namespace NSchemeBoard {

class TSubscriberTest: public NUnitTest::TTestBase {
    TVector<TActorId> ResolveReplicas() {
        auto allReplicas = GetStateStorageInfo(*Context)->SelectAllReplicas();
        return TVector<TActorId>(allReplicas.begin(), allReplicas.end());
    }

public:
    void SetUp() override {
        Context = MakeHolder<TTestContext>(2);

        for (ui32 i : xrange(Context->GetNodeCount())) {
            SetupStateStorage(*Context, i, 0);
        }

        Context->Initialize(TAppPrepare().Unwrap());
        Context->SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);
    }

    void TearDown() override {
        Context.Reset();
    }

    UNIT_TEST_SUITE(TSubscriberTest);
    UNIT_TEST(Boot);
    UNIT_TEST(NotifyUpdate);
    UNIT_TEST(NotifyDelete);
    UNIT_TEST(StrongNotificationAfterCommit);
    UNIT_TEST(InvalidNotification);
    UNIT_TEST(ReconnectOnFailure);
    UNIT_TEST(Sync);
    UNIT_TEST(SyncPartial);
    UNIT_TEST(SyncWithOutdatedReplica);
    UNIT_TEST_SUITE_END();

    void Boot();
    void NotifyUpdate();
    void NotifyDelete();
    void StrongNotificationAfterCommit();
    void InvalidNotification();
    void ReconnectOnFailure();
    void Sync();
    void SyncPartial();
    void SyncWithOutdatedReplica();

private:
    THolder<TTestContext> Context;

}; // TSubscriberTest

UNIT_TEST_SUITE_REGISTRATION(TSubscriberTest);

void TSubscriberTest::Boot() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->CreateSubscriber(edge, "path");
    auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyDelete>(edge);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
}

void TSubscriberTest::NotifyUpdate() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, "path");

    auto replicas = ResolveReplicas();

    Context->HandshakeReplica(replicas[0], edge);
    Context->Send(replicas[0], edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1))));
    auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
}

void TSubscriberTest::NotifyDelete() {
    const TActorId edge = Context->AllocateEdgeActor();

    auto replicas = ResolveReplicas();
    Y_ABORT_UNLESS(replicas.size() > 2);

    for (const auto& replica : replicas) {
        Context->HandshakeReplica(replica, edge);
        Context->Send(replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1))));
    }

    Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyUpdate>(edge, "path");

    for (size_t i = 0; i < replicas.size() / 2 + 1; ++i) {
        Context->Send(replicas[i], edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1)), 1, 1, true));
    }

    auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyDelete>(edge);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
}

void TSubscriberTest::StrongNotificationAfterCommit() {
    const TActorId edge = Context->AllocateEdgeActor();

    Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, "path", 1, false);
    {
        auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyDelete>(edge);
        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT(!ev->Get()->Strong);
    }

    for (const auto& replica : ResolveReplicas()) {
        Context->HandshakeReplica(replica, edge);
        Context->CommitReplica(replica, edge);
    }

    {
        auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyDelete>(edge);
        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT(ev->Get()->Strong);
    }
}

void TSubscriberTest::InvalidNotification() {
    const TActorId edge = Context->AllocateEdgeActor();

    const TActorId subscriber = Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, "path");

    // send notification directly to subscriber
    auto* notify = new NInternalEvents::TEvNotifyBuilder(TPathId(1, 1));
    notify->SetPathDescription(MakeOpaquePathDescription("", GenerateDescribe("another/path", TPathId(1, 1))));
    Context->Send(subscriber, edge, notify);

    size_t counter = Context->CountEdgeEvents<TSchemeBoardEvents::TEvNotifyUpdate>();
    UNIT_ASSERT_VALUES_EQUAL(0, counter);
}

void TSubscriberTest::ReconnectOnFailure() {
    const TActorId edge = Context->AllocateEdgeActor(1);

    Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, "path", 1, true, 1);

    Context->Disconnect(0, 1);
    Context->Connect(0, 1);

    auto replicas = ResolveReplicas();

    Context->HandshakeReplica(replicas[0], edge);
    Context->Send(replicas[0], edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1))));
    auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
}

void TSubscriberTest::Sync() {
    const TActorId edge = Context->AllocateEdgeActor();

    auto replicas = ResolveReplicas();
    for (const auto& replica : replicas) {
        Context->HandshakeReplica(replica, edge);
        Context->Send(replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 1))));
    }

    const TActorId subscriber = Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyUpdate>(edge, "path");
    Context->Send(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, 1);
    auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge);

    UNIT_ASSERT(ev->Get());
    UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
    UNIT_ASSERT_VALUES_EQUAL(false, ev->Get()->Partial);
}

void TSubscriberTest::SyncPartial() {
    const TActorId edge = Context->AllocateEdgeActor();
    const TActorId subscriber = Context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, "path");

    ui64 syncCookie = 0;
    auto replicas = ResolveReplicas();
    for (ui32 i : xrange(replicas.size())) {
        Context->Send(replicas[i], edge, new TEvents::TEvPoisonPill());

        Context->Send(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, ++syncCookie);
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge);

        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL((i + 1) > (replicas.size() / 2), ev->Get()->Partial);
    }
}

void TSubscriberTest::SyncWithOutdatedReplica() {
    const TActorId edge = Context->AllocateEdgeActor();

    auto replicas = ResolveReplicas();
    UNIT_ASSERT(replicas.size() > 2);

    for (ui32 i = 0; i < replicas.size(); ++i) {
        const auto& replica = replicas.at(i);
        Context->HandshakeReplica(replica, edge);

        if (i == 0) {
            // outdated, but greater version
            Context->Send(replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(1, 2), 2, TDomainId(1, 1))));
        } else {
            // up to date
            Context->Send(replica, edge, GenerateUpdate(GenerateDescribe("path", TPathId(2, 2), 1, TDomainId(2, 1))));
        }
    }

    const TActorId subscriber = Context->CreateSubscriber(edge, "path");
    {
        auto ev = Context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);
        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(TPathId(2, 2), ev->Get()->PathId);
    }

    Context->Send(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, 1);
    {
        auto ev = Context->GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge);
        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL("path", ev->Get()->Path);
        UNIT_ASSERT(!ev->Get()->Partial);
    }
}

class TSubscriberCombinationsTest: public NUnitTest::TTestBase {
    TVector<TActorId> ResolveReplicas(TTestContext& context) {
        const TActorId proxy = MakeStateStorageProxyID();
        const TActorId edge = context.AllocateEdgeActor();

        context.Send(proxy, edge, new TEvStateStorage::TEvListSchemeBoard(false));
        auto ev = context.GrabEdgeEvent<TEvStateStorage::TEvListSchemeBoardResult>(edge);

        Y_ABORT_UNLESS(ev->Get()->Info);
        auto allReplicas = ev->Get()->Info->SelectAllReplicas();
        return TVector<TActorId>(allReplicas.begin(), allReplicas.end());
    }

    THolder<TTestContext> CreateContext() {
        auto context = MakeHolder<TTestContext>(2);

        for (ui32 i : xrange(context->GetNodeCount())) {
            SetupStateStorage(*context, i, 0);
        }

        context->Initialize(TAppPrepare().Unwrap());
        context->SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);
        context->SetLogPriority(NKikimrServices::SCHEME_BOARD_REPLICA, NLog::PRI_DEBUG);

        return context;
    }

    UNIT_TEST_SUITE(TSubscriberCombinationsTest);
    UNIT_TEST(CombinationsRootDomain);
    UNIT_TEST(MigratedPathRecreation);
    UNIT_TEST(CombinationsMigratedPath);
    UNIT_TEST(PathIdLessThanBadRootSchemeshardId1);
    UNIT_TEST(PathIdLessThanBadRootSchemeshardId2);
    UNIT_TEST_SUITE_END();

    void CombinationsRootDomain();
    void MigratedPathRecreation();
    void CombinationsMigratedPath();
    void PathIdLessThanImpl(ui64 badRootSchemeshardId);
    void PathIdLessThanBadRootSchemeshardId1();
    void PathIdLessThanBadRootSchemeshardId2();
}; // TSubscriberCombinationsTest

UNIT_TEST_SUITE_REGISTRATION(TSubscriberCombinationsTest);


void TSubscriberCombinationsTest::CombinationsRootDomain() {
    TString path = "/root/tenant";
    ui64 gssOwnerID = 800;
    TVector<TCombinationsArgs> combinations = GenerateCombinationsDomainRoot(path, gssOwnerID);

    //make all the variants
    for (const auto& argsLeft: combinations) {
        for (const auto& argsRight: combinations) {
            Cerr << "=========== " << argsLeft.GenerateDescribe().ShortDebugString()
                 << "\n=========== " << argsRight.GenerateDescribe().ShortDebugString() << Endl;

            auto context = CreateContext();

            TVector<TActorId> replicas = ResolveReplicas(*context);
            Y_ASSERT(replicas.size() >= 2);

            const TActorId populatorLeft = context->AllocateEdgeActor();
            context->HandshakeReplica(replicas[0], populatorLeft, argsLeft.OwnerId, argsLeft.Generation);
            context->CommitReplica(replicas[0], populatorLeft, argsLeft.OwnerId, argsLeft.Generation);

            const TActorId populatorRight = context->AllocateEdgeActor();
            context->HandshakeReplica(replicas[1], populatorRight, argsRight.OwnerId, argsRight.Generation);
            context->CommitReplica(replicas[1], populatorRight, argsRight.OwnerId, argsRight.Generation);

            const TActorId edge = context->AllocateEdgeActor();
            context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, path);

            context->Send(replicas[0], populatorLeft, argsLeft.GenerateUpdate());

            if (!argsLeft.IsDeletion) {
                Cerr << "=========== !argsLeft.IsDeletion" << Endl;
                auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);
                Y_ASSERT(ev);
                UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
                UNIT_ASSERT_VALUES_EQUAL(argsLeft.PathId, ev->Get()->PathId);
                const NKikimrScheme::TEvDescribeSchemeResult& descr = ev->Get()->DescribeSchemeResult;
                const auto& domainKey = descr.GetPathDescription().GetDomainDescription().GetDomainKey();
                UNIT_ASSERT_VALUES_EQUAL(argsLeft.DomainId, TDomainId::FromDomainKey(domainKey));
            }

            context->Send(replicas[1], populatorRight, argsRight.GenerateUpdate());

            if (argsLeft.GetSuperId() >= argsRight.GetSuperId()) {
                Cerr << "=========== argsLeft.GetSuperId() >= argsRight.GetSuperId()" << Endl;

                // there is no update comming
                continue;
            }

            Cerr << "=========== argsLeft.GetSuperId() < argsRight.GetSuperId()" << Endl;

            if (!argsRight.IsDeletion) {
                Cerr << "=========== !argsRight.IsDeletion" << Endl;

                auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);

                Y_ASSERT(ev);
                UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
                UNIT_ASSERT_VALUES_EQUAL(argsRight.PathId, ev->Get()->PathId);
                const NKikimrScheme::TEvDescribeSchemeResult& descr = ev->Get()->DescribeSchemeResult;
                const auto& domainKey = descr.GetPathDescription().GetDomainDescription().GetDomainKey();
                UNIT_ASSERT_VALUES_EQUAL(argsRight.DomainId, TDomainId::FromDomainKey(domainKey));

                continue;
            }
        }
    }
}

void TSubscriberCombinationsTest::MigratedPathRecreation() {
    ui64 gssOwnerID = 800;
    ui64 tssOwnerID = 900;

    TString path = "/root/db/dir_inside";

    auto domainId = TPathId(gssOwnerID, 1);
    auto migratedPathId = TPathId(gssOwnerID, 1111);

    auto recreatedPathId = TPathId(tssOwnerID, 11);

    auto argsLeft = TCombinationsArgs{
        path, migratedPathId, 1, domainId,
        gssOwnerID, 1, false};
    auto argsRight = TCombinationsArgs{
        path, recreatedPathId, 1, domainId,
        tssOwnerID, 1, false};


    auto context = CreateContext();

    TVector<TActorId> replicas = ResolveReplicas(*context);
    Y_ASSERT(replicas.size() >= 2);

    const TActorId populatorLeft = context->AllocateEdgeActor();
    context->HandshakeReplica(replicas[0], populatorLeft, argsLeft.OwnerId, argsLeft.Generation);
    context->CommitReplica(replicas[0], populatorLeft, argsLeft.OwnerId, argsLeft.Generation);

    const TActorId populatorRight = context->AllocateEdgeActor();
    context->HandshakeReplica(replicas[1], populatorRight, argsRight.OwnerId, argsRight.Generation);
    context->CommitReplica(replicas[1], populatorRight, argsRight.OwnerId, argsRight.Generation);

    const TActorId edge = context->AllocateEdgeActor();
    context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, path);

    context->Send(replicas[0], populatorLeft, argsLeft.GenerateUpdate());

    if (!argsLeft.IsDeletion) {
        Cerr << "=========== !argsLeft.IsDeletion" << Endl;
        auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);
        Y_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(argsLeft.PathId, ev->Get()->PathId);
        const NKikimrScheme::TEvDescribeSchemeResult& descr = ev->Get()->DescribeSchemeResult;
        const auto& domainKey = descr.GetPathDescription().GetDomainDescription().GetDomainKey();
        UNIT_ASSERT_VALUES_EQUAL(argsLeft.DomainId, TDomainId::FromDomainKey(domainKey));
    }

    context->Send(replicas[1], populatorRight, argsRight.GenerateUpdate());

    if (argsLeft.GetSuperId() >= argsRight.GetSuperId()) {
        Cerr << "=========== argsLeft.GetSuperId() >= argsRight.GetSuperId()" << Endl;

        // there is no update comming
        return;
    }

    Cerr << "=========== argsLeft.GetSuperId() < argsRight.GetSuperId()" << Endl;

    if (!argsRight.IsDeletion) {
        Cerr << "=========== !argsRight.IsDeletion" << Endl;

        auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);

        Y_ASSERT(ev);
        UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(argsRight.PathId, ev->Get()->PathId);
        const NKikimrScheme::TEvDescribeSchemeResult& descr = ev->Get()->DescribeSchemeResult;
        const auto& domainKey = descr.GetPathDescription().GetDomainDescription().GetDomainKey();
        UNIT_ASSERT_VALUES_EQUAL(argsRight.DomainId, TDomainId::FromDomainKey(domainKey));

        return;
    }
}

void TSubscriberCombinationsTest::CombinationsMigratedPath() {
    TString path = "/Root/Tenant/table_inside";
    ui64 gssID = 800;
    ui64 tssID = 900;
    ui64 tssIDrecreated = 910;
    ui64 gssLocalId = 5;
    ui64 tssLocalId = 9;
    TVector<TCombinationsArgs> combinations = GenerateCombinationsMigratedPath(path, gssID, {tssID, tssIDrecreated}, gssLocalId, tssLocalId);

    //make all the variants
    for (const auto& argsLeft: combinations) {
        for (const auto& argsRight: combinations) {
            Cerr << "=========== " << argsLeft.GenerateDescribe().ShortDebugString()
                 << "\n=========== " << argsRight.GenerateDescribe().ShortDebugString() << Endl;

            auto context = CreateContext();

            TVector<TActorId> replicas = ResolveReplicas(*context);
            Y_ASSERT(replicas.size() >= 2);

            const TActorId populatorLeft = context->AllocateEdgeActor();
            context->HandshakeReplica(replicas[0], populatorLeft, argsLeft.OwnerId, argsLeft.Generation);
            context->CommitReplica(replicas[0], populatorLeft, argsLeft.OwnerId, argsLeft.Generation);

            const TActorId populatorRight = context->AllocateEdgeActor();
            context->HandshakeReplica(replicas[1], populatorRight, argsRight.OwnerId, argsRight.Generation);
            context->CommitReplica(replicas[1], populatorRight, argsRight.OwnerId, argsRight.Generation);

            const TActorId edge = context->AllocateEdgeActor();
            context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, path);

            context->Send(replicas[0], populatorLeft, argsLeft.GenerateUpdate());

            if (!argsLeft.IsDeletion) {
                Cerr << "=========== !argsLeft.IsDeletion" << Endl;
                auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);
                Y_ASSERT(ev);
                UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
                UNIT_ASSERT_VALUES_EQUAL(argsLeft.PathId, ev->Get()->PathId);
                const NKikimrScheme::TEvDescribeSchemeResult& descr = ev->Get()->DescribeSchemeResult;
                const auto& domainKey = descr.GetPathDescription().GetDomainDescription().GetDomainKey();
                UNIT_ASSERT_VALUES_EQUAL(argsLeft.DomainId, TDomainId::FromDomainKey(domainKey));
            }

            context->Send(replicas[1], populatorRight, argsRight.GenerateUpdate());

            if (argsLeft.GetSuperId() >= argsRight.GetSuperId()) {
                Cerr << "=========== argsLeft.GetSuperId() >= argsRight.GetSuperId()" << Endl;

                // there is no update comming
                continue;
            }

            Cerr << "=========== argsLeft.GetSuperId() < argsRight.GetSuperId()" << Endl;

            if (!argsRight.IsDeletion) {
                Cerr << "=========== !argsRight.IsDeletion" << Endl;

                auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);

                Y_ASSERT(ev);
                UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
                UNIT_ASSERT_VALUES_EQUAL(argsRight.PathId, ev->Get()->PathId);
                const NKikimrScheme::TEvDescribeSchemeResult& descr = ev->Get()->DescribeSchemeResult;
                const auto& domainKey = descr.GetPathDescription().GetDomainDescription().GetDomainKey();
                UNIT_ASSERT_VALUES_EQUAL(argsRight.DomainId, TDomainId::FromDomainKey(domainKey));

                continue;
            }
        }
    }
}

namespace {

using TEvNotifyUpdate = TSchemeBoardEvents::TEvNotifyUpdate;
using TEvNotifyDelete = TSchemeBoardEvents::TEvNotifyDelete;

constexpr int ReplicasInRingGroup = 3;

NInternalEvents::TEvHandshakeResponse::TPtr HandshakeReplica(
    TTestActorRuntime& runtime,
    const TActorId& replica,
    const TActorId& sender,
    ui64 owner = 1,
    ui64 generation = 1,
    bool grabResponse = true
) {
    runtime.Send(replica, sender, new NInternalEvents::TEvHandshakeRequest(owner, generation));

    if (grabResponse) {
        return runtime.GrabEdgeEvent<NInternalEvents::TEvHandshakeResponse>(sender);
    }

    return nullptr;
}

bool ShouldIgnore(const TStateStorageInfo::TRingGroup& ringGroup) {
    return ringGroup.WriteOnly || ringGroup.State == ERingGroupState::DISCONNECTED;
}

ui32 CountReplicas(const TStateStorageInfo::TRingGroup& ringGroup) {
    ui32 replicas = 0;
    for (const auto& ring : ringGroup.Rings) {
        replicas += ring.Replicas.size();
    }
    return replicas;
}

ui32 CountParticipatingReplicas(const TStateStorageInfo& info) {
    ui32 participatingReplicas = 0;
    for (const auto& ringGroup : info.RingGroups) {
        if (ShouldIgnore(ringGroup)) {
            continue;
        }
        participatingReplicas += CountReplicas(ringGroup);
    }
    return participatingReplicas;
}

TVector<TActorId> GetReplicasRequiredForQuorum(const TVector<TStateStorageInfo::TRingGroup>& ringGroups) {
    TVector<TActorId> requiredReplicas;
    TVector<ui32> updatesByGroup(ringGroups.size(), 0);

    for (size_t i = 0; i < ringGroups.size(); ++i) {
        const auto& ringGroup = ringGroups[i];
        if (ShouldIgnore(ringGroup)) {
            // not participating in the quorum
            continue;
        }
        const auto majority = CountReplicas(ringGroup) / 2 + 1;
        for (const auto& ring : ringGroup.Rings) {
            for (const auto& replica : ring.Replicas) {
                if (updatesByGroup[i] < majority) {
                    requiredReplicas.emplace_back(replica);
                    ++updatesByGroup[i];
                }
            }
        }
    }

    return requiredReplicas;
}

TStateStorageInfo::TRingGroup GetReplicaRingGroup(TActorId target, const TVector<TStateStorageInfo::TRingGroup>& ringGroups) {
    for (const auto& ringGroup : ringGroups) {
        for (const auto& ring : ringGroup.Rings) {
            for (const auto& replica : ring.Replicas) {
                if (replica == target) {
                    return ringGroup;
                }
            }
        }
    }
    UNIT_FAIL("Replica: " << target << " is not a part of any ring group.");
    return {};
}

TActorId GetFirstParticipatingReplica(const TVector<TStateStorageInfo::TRingGroup>& ringGroups) {
    for (const auto& ringGroup : ringGroups) {
        if (ShouldIgnore(ringGroup)) {
            continue;
        }
        for (const auto& ring : ringGroup.Rings) {
            for (const auto& replica : ring.Replicas) {
                return replica;
            }
        }
    }
    UNIT_FAIL("All the replicas are ignored.");
    return {};
}

}

Y_UNIT_TEST_SUITE(TSubscriberSinglePathUpdateTest) {

    void TestSinglePathUpdate(TVector<TStateStorageInfo::TRingGroup>&& ringGroupsConfiguration) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper(ringGroupsConfiguration, ReplicasInRingGroup));

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);

        const auto stateStorageInfo = GetStateStorageInfo(runtime);
        const auto participatingReplicas = CountParticipatingReplicas(*stateStorageInfo);

        constexpr int DomainId = 1;
        constexpr TPathId PathId = TPathId(DomainId, 1);
        constexpr const char* Path = "TestPath";
        const TActorId edge = runtime.AllocateEdgeActor();

        const TActorId subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, Path, DomainId));
        TBlockEvents<NInternalEvents::TEvNotify> notificationBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == subscriber;
        });
        runtime.WaitFor("initial path lookups", [&]() {
            return notificationBlocker.size() == participatingReplicas;
        }, TDuration::Seconds(10));
        notificationBlocker.Stop().Unblock();

        int pathVersion = 0;
        for (const auto& ringGroup : stateStorageInfo->RingGroups) {
            const bool shouldIgnore = ShouldIgnore(ringGroup);
            for (const auto& ring : ringGroup.Rings) {
                for (const auto& replica : ring.Replicas) {
                    HandshakeReplica(runtime, replica, edge);
                    Cerr << "Sending path update to replica: " << replica << '\n';
                    runtime.Send(replica, edge, GenerateUpdate(GenerateDescribe(Path, PathId, ++pathVersion)));
                    if (shouldIgnore) {
                        UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);
                    } else {
                        const auto ev = runtime.GrabEdgeEvent<TEvNotifyUpdate>(edge, TDuration::Seconds(10));
                        UNIT_ASSERT_VALUES_EQUAL_C(ev->Sender, subscriber, ev->ToString());
                        UNIT_ASSERT_VALUES_EQUAL(Path, ev->Get()->Path);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(OneRingGroup) {
        TestSinglePathUpdate({ {} });
    }

    Y_UNIT_TEST(TwoRingGroups) {
        TestSinglePathUpdate({ {.State = PRIMARY}, {.State = SYNCHRONIZED} });
    }

    Y_UNIT_TEST(OneDisconnectedRingGroup) {
        TestSinglePathUpdate({ {.State = PRIMARY}, {.State = DISCONNECTED} });
    }

    Y_UNIT_TEST(OneWriteOnlyRingGroup) {
        TestSinglePathUpdate({ {.State = PRIMARY}, {.State = PRIMARY, .WriteOnly = true} });
    }

    Y_UNIT_TEST(ReplicaConfigMismatch) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime);

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_REPLICA, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);

        const auto stateStorageInfo = GetStateStorageInfo(runtime);
        const auto participatingReplicas = CountParticipatingReplicas(*stateStorageInfo);

        constexpr int DomainId = 1;
        constexpr TPathId PathId = TPathId(DomainId, 1);
        constexpr const char* Path = "TestPath";
        const TActorId edge = runtime.AllocateEdgeActor();

        const TActorId subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, Path, DomainId));
        TBlockEvents<NInternalEvents::TEvNotify> notificationBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == subscriber;
        });
        runtime.WaitFor("initial path lookups", [&]() {
            return notificationBlocker.size() == participatingReplicas;
        }, TDuration::Seconds(10));
        notificationBlocker.Stop().Unblock();

        const TActorId replica = GetFirstParticipatingReplica(stateStorageInfo->RingGroups);
        HandshakeReplica(runtime, replica, edge);
        ui64 pathVersion = 1;
        runtime.Send(replica, edge, GenerateUpdate(GenerateDescribe(Path, PathId, pathVersion)));
        {
            const auto ev = runtime.GrabEdgeEvent<TEvNotifyUpdate>(edge, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL_C(ev->Sender, subscriber, ev->ToString());
            UNIT_ASSERT_VALUES_EQUAL(Path, ev->Get()->Path);
        }

        auto newConfig = MakeIntrusive<TStateStorageInfo>(*stateStorageInfo);
        newConfig->ClusterStateGeneration++;
        runtime.Send(replica, edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, newConfig));

        ++pathVersion;
        runtime.Send(replica, edge, GenerateUpdate(GenerateDescribe(Path, PathId, pathVersion)));
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);
    }
}

Y_UNIT_TEST_SUITE(TSubscriberSyncQuorumTest) {

    auto SetupRotatedGroup(TTestBasicRuntime& runtime, const TActorId& edge, size_t replicaCount = 3) {
        auto info = MakeIntrusive<TStateStorageInfo>(*GetStateStorageInfo(runtime));
        info->SchemeBoardReplicaGroup = 2;
        const auto allReplicas = info->SelectAllReplicas();
        TVector<TActorId> replicas(allReplicas.begin(), allReplicas.end());
        UNIT_ASSERT_VALUES_EQUAL(replicas.size(), replicaCount);
        for (const auto& replica : replicas) {
            runtime.Send(replica, edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, info));
        }
        runtime.Send(MakeStateStorageProxyID(), edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, info));
        return std::pair{std::move(info), std::move(replicas)};
    }

    void ExpectSync(TTestBasicRuntime& runtime, const TActorId& subscriber, const TActorId& edge, ui64 cookie, bool partial) {
        runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
        const auto synced = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT(synced && synced->Cookie == cookie);
        UNIT_ASSERT_VALUES_EQUAL(synced->Get()->Partial, partial);
    }

    Y_UNIT_TEST(RotatedGroupWaitsForAuthoritativeNotificationQuorum) {
        for (const bool exists : {false, true}) {
            TTestBasicRuntime runtime;
            SetupMinimalRuntime(runtime);
            const auto edge = runtime.AllocateEdgeActor();
            const auto timeout = TDuration::Seconds(10);
            const TPathId pathId(1, 100);
            const auto [info, replicas] = SetupRotatedGroup(runtime, edge);

            auto populate = [&](size_t index, ui64 version, bool deleted = false) {
                HandshakeReplica(runtime, replicas[index], edge);
                runtime.Send(replicas[index], edge, GenerateUpdate(GenerateDescribe("/Root/table", pathId, version), 1, 1, deleted));
                runtime.Send(replicas[index], edge, new NInternalEvents::TEvCommitRequest(1, 1));
                UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(edge, timeout));
            };
            populate(0, 3, !exists);
            const auto subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, pathId, 1));
            runtime.EnableScheduleForActor(subscriber, true);
            TBlockEvents<NInternalEvents::TEvNotify> notifications(runtime, [&](const auto& ev) {
                return exists && ev->Recipient == subscriber;
            });
            runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, 1), 0, /*viaActorSystem=*/true);

            const auto weak = runtime.GrabEdgeEvent<TEvNotifyDelete>(edge, timeout);
            UNIT_ASSERT(weak && !weak->Get()->Strong);
            const auto partial = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, timeout);
            UNIT_ASSERT(partial && partial->Get()->Partial);
            UNIT_ASSERT_VALUES_EQUAL(partial->Cookie, 1);
            notifications.Stop().Unblock();
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);

            populate(1, 2);
            auto expectLatest = [&] {
                if (exists) {
                    const auto update = runtime.GrabEdgeEvent<TEvNotifyUpdate>(edge, timeout);
                    UNIT_ASSERT(update && update->Sender == subscriber);
                    UNIT_ASSERT_VALUES_EQUAL(update->Get()->DescribeSchemeResult.GetPathDescription().GetSelf().GetPathVersion(), 3);
                } else {
                    const auto deleted = runtime.GrabEdgeEvent<TEvNotifyDelete>(edge, timeout);
                    UNIT_ASSERT(deleted && deleted->Sender == subscriber && deleted->Get()->Strong);
                }
            };
            expectLatest();
            ExpectSync(runtime, subscriber, edge, 2, false);

            auto joinStaleReplicas = [&](bool resolveAgain) {
                TBlockEvents<NInternalEvents::TEvNotify> stale(runtime, [&](const auto& ev) {
                    return ev->Recipient == subscriber && ev->Get()->GetRecord().GetStrong() && ev->Get()->GetRecord().GetVersion() == 2;
                });
                if (resolveAgain) {
                    runtime.Send(MakeStateStorageProxyID(), edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, info));
                }
                populate(2, 2);
                runtime.WaitFor("stale replicas to rejoin", [&] { return stale.size() >= (resolveAgain ? 2u : 1u); }, timeout);
                stale.Stop().Unblock();
                UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);
            };
            if (exists) {
                joinStaleReplicas(false);
            }
            runtime.Send(replicas[0], edge, new TEvents::TEvPoisonPill());
            const auto lost = runtime.GrabEdgeEvent<TEvNotifyDelete>(edge, timeout);
            UNIT_ASSERT(lost && !lost->Get()->Strong);

            if (!exists) {
                joinStaleReplicas(true);
            }
            ExpectSync(runtime, subscriber, edge, 3, true);

            runtime.Send(replicas[1], edge, GenerateUpdate(GenerateDescribe("/Root/table", pathId, 3), 1, 1, !exists));
            expectLatest();
            ExpectSync(runtime, subscriber, edge, 4, false);
        }
    }

    Y_UNIT_TEST(RotatedGroupHonorsGlobalDeletionOfTenantRoot) {
        for (const bool subscribeBeforeDelete : {false, true}) {
            TTestBasicRuntime runtime;
            SetupMinimalRuntime(runtime);
            const auto edge = runtime.AllocateEdgeActor();
            const auto timeout = TDuration::Seconds(10);
            const auto [info, replicas] = SetupRotatedGroup(runtime, edge);
            const TString path = "/Root/Tenant";
            const TPathId domainId(1, 2);
            const TPathId tenantId(42, 1);
            const auto global = GenerateDescribe(path, domainId, 1, domainId);
            const auto tenant = GenerateDescribe(path, tenantId, 17, domainId);
            for (const auto& replica : replicas) {
                auto publish = [&](ui64 owner, const auto& description) {
                    HandshakeReplica(runtime, replica, edge, owner);
                    runtime.Send(replica, edge, GenerateUpdate(description, owner, 1));
                    runtime.Send(replica, edge, new NInternalEvents::TEvCommitRequest(owner, 1));
                    UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(edge, timeout));
                };
                publish(domainId.OwnerId, global);
                publish(tenantId.OwnerId, tenant);
            }

            auto subscribe = [&] { return runtime.Register(CreateSchemeBoardSubscriber(edge, path, domainId.OwnerId)); };
            TActorId subscriber;
            if (subscribeBeforeDelete) {
                subscriber = subscribe();
                const auto update = runtime.GrabEdgeEvent<TEvNotifyUpdate>(edge, timeout);
                UNIT_ASSERT(update && update->Get()->PathId == tenantId);
            }
            // One replica still serves the tenant's old root after the global deletion reached quorum.
            for (size_t i : {1u, 2u}) {
                runtime.Send(replicas[i], edge, GenerateUpdate(global, domainId.OwnerId, 1, true));
            }
            if (!subscribeBeforeDelete) {
                subscriber = subscribe();
            }
            const auto deletion = runtime.GrabEdgeEvent<TEvNotifyDelete>(edge, timeout);
            UNIT_ASSERT(deletion && deletion->Get()->Strong && deletion->Get()->PathId == domainId);
            ExpectSync(runtime, subscriber, edge, 1, false);
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);

            const TPathId nextDomain(1, 3);
            const TPathId nextTenant(43, 1);
            for (size_t i : {0u, 1u}) {
                HandshakeReplica(runtime, replicas[i], edge, nextTenant.OwnerId);
                runtime.Send(replicas[i], edge, new NInternalEvents::TEvCommitRequest(nextTenant.OwnerId, 1));
                UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(edge, timeout));
                runtime.Send(replicas[i], edge, GenerateUpdate(GenerateDescribe(path, nextTenant, 1, nextDomain), nextTenant.OwnerId, 1));
            }
            const auto update = runtime.GrabEdgeEvent<TEvNotifyUpdate>(edge, timeout);
            UNIT_ASSERT(update && update->Get()->PathId == nextTenant);
            ExpectSync(runtime, subscriber, edge, 2, false);
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyDelete>(runtime, false, edge), 0);
        }
    }

    void ConfirmAbsence(TTestBasicRuntime& runtime, const TActorId& pipe, const TString& path, ui64 owner) {
        const auto request = runtime.GrabEdgeEvent<TEvPipeCache::TEvForward>(pipe, TDuration::Seconds(10));
        UNIT_ASSERT(request);
        UNIT_ASSERT_VALUES_EQUAL(request->Get()->TabletId, owner);
        auto result = MakeHolder<NSchemeShard::TEvSchemeShard::TEvDescribeSchemeResultBuilder>();
        result->Record.SetPath(path);
        result->Record.SetStatus(NKikimrScheme::StatusPathDoesNotExist);
        runtime.Send(new IEventHandle(request->Sender, pipe, result.Release(), 0, request->Cookie));
    }

    Y_UNIT_TEST(RotatedGroupSyncWaitsForRecreatedPathQuorum) {
        auto check = [](int replicaCount, bool waitForTimeout) {
            TTestBasicRuntime runtime;
            SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{}}, replicaCount));
            const auto edge = runtime.AllocateEdgeActor();
            const auto pipe = runtime.AllocateEdgeActor();
            runtime.RegisterService(MakePipePerNodeCacheID(false), pipe);
            const auto timeout = TDuration::Seconds(10);
            const TString path = "/Root/table";
            const TPathId first(1, 100), recreated(1, 101);
            const auto [info, replicas] = SetupRotatedGroup(runtime, edge, replicaCount);
            size_t quorum = info->RingGroups.front().Quorum();
            size_t delayedIndex = quorum - 1;
            for (size_t i = 0; i < replicas.size(); ++i) {
                HandshakeReplica(runtime, replicas[i], edge);
                if (i != delayedIndex) {
                    runtime.Send(replicas[i], edge, GenerateUpdate(GenerateDescribe(path, first, 3)));
                    runtime.Send(replicas[i], edge, GenerateUpdate(GenerateDescribe(path, first, 3), 1, 1, true));
                }
                runtime.Send(replicas[i], edge, new NInternalEvents::TEvCommitRequest(1, 1));
                UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(edge, timeout));
            }

            const auto subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, path, 1));
            runtime.EnableScheduleForActor(subscriber, true);
            const auto deletion = runtime.GrabEdgeEvent<TEvNotifyDelete>(edge, timeout);
            UNIT_ASSERT(deletion && deletion->Get()->Strong && deletion->Get()->PathId == first);
            bool confirmed = false;
            size_t recreatedSeen = 0;
            auto observer = runtime.AddObserver<NInternalEvents::TEvNotify>([&](auto& ev) {
                if (ev->Recipient == subscriber) {
                    const auto& record = ev->Get()->GetRecord();
                    confirmed |= record.GetStrong() && record.GetIsDeletion() && !record.GetVersion();
                    if (!record.GetIsDeletion() && record.GetLocalPathId() == recreated.LocalPathId) {
                        ++recreatedSeen;
                    }
                }
            });
            ConfirmAbsence(runtime, pipe, path, first.OwnerId);
            runtime.WaitFor("absence confirmed by name", [&] { return confirmed; }, timeout);

            const auto delayedReplica = runtime.GetLocalServiceId(replicas[delayedIndex]);
            TBlockEvents<NInternalEvents::TEvNotify> delayed(runtime, [&](const auto& ev) {
                return ev->Sender == delayedReplica && ev->Get()->GetRecord().GetLocalPathId() == recreated.LocalPathId;
            });
            for (size_t i = 0; i < quorum; ++i) {
                auto* update = GenerateUpdate(GenerateDescribe(path, recreated, 1));
                update->MutableRecord()->SetNeedAck(true);
                runtime.Send(replicas[i], edge, update);
                const auto ack = runtime.GrabEdgeEvent<NSchemeshardEvents::TEvUpdateAck>(edge, timeout);
                UNIT_ASSERT(ack && ack->Get()->GetPathId() == recreated);
            }
            runtime.WaitFor("one delayed recreation notification", [&] { return recreatedSeen == quorum - 1 && delayed.size() == 1; }, timeout);
            observer.Remove();

            TBlockEvents<NInternalEvents::TEvSyncVersionResponse> replies(runtime, [&](const auto& ev) {
                return ev->Recipient == subscriber && ev->Cookie == 1;
            });
            runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, 1));
            runtime.WaitFor("all but one sync reply", [&] { return replies.size() == replicas.size() - 1; }, timeout);
            for (auto& reply : replies) {
                UNIT_ASSERT(!reply->Get()->Record.GetPartial());
            }
            replies.Unblock();
            if (waitForTimeout) {
                const auto partial = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, timeout);
                UNIT_ASSERT(partial && partial->Cookie == 1 && partial->Get()->Partial);
            } else {
                UNIT_ASSERT_VALUES_EQUAL(CountEvents<NInternalEvents::TEvSyncResponse>(runtime, false, edge), 0);
            }

            delayed.Stop().Unblock();
            const auto update = runtime.GrabEdgeEvent<TEvNotifyUpdate>(edge, timeout);
            UNIT_ASSERT(update && update->Get()->PathId == recreated);
            runtime.WaitFor("sync reply for recreated path", [&] { return replies.size() == 1; }, timeout);
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<NInternalEvents::TEvSyncResponse>(runtime, false, edge), 0);
            replies.Stop().Unblock();
            if (!waitForTimeout) {
                const auto synced = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, timeout);
                UNIT_ASSERT(synced && synced->Cookie == 1 && !synced->Get()->Partial);
            }
            ExpectSync(runtime, subscriber, edge, 2, false);
        };
        for (int replicaCount : {3, 9}) {
            check(replicaCount, false);
            check(replicaCount, true);
        }
    }

    enum class EFirstRead { Existing, ExistingWithStaleReplica, PositiveFirst, AbsenceFirst };

    void CheckRotatedGroupPathRecreation(EFirstRead order, bool byPathId = false) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime);
        const auto edge = runtime.AllocateEdgeActor();
        const auto pipe = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakePipePerNodeCacheID(false), pipe);
        const auto timeout = TDuration::Seconds(10);
        const TString path = "/Root/table";
        const TPathId first(1, 100), recreated(1, 101);
        const auto [info, replicas] = SetupRotatedGroup(runtime, edge);
        for (const auto& replica : replicas) {
            HandshakeReplica(runtime, replica, edge);
            runtime.Send(replica, edge, new NInternalEvents::TEvCommitRequest(1, 1));
            UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(edge, timeout));
        }
        runtime.Send(replicas[0], edge, GenerateUpdate(GenerateDescribe(path, first, 3)));
        const bool keepStaleReplica = order == EFirstRead::ExistingWithStaleReplica;
        const bool existing = order == EFirstRead::Existing || keepStaleReplica;
        if (existing) {
            runtime.Send(replicas[1], edge, GenerateUpdate(GenerateDescribe(path, first, 3)));
        }
        const auto subscriber = runtime.Register(byPathId
                                                 ? CreateSchemeBoardSubscriber(edge, first, 1)
                                                 : CreateSchemeBoardSubscriber(edge, path, 1));
        runtime.EnableScheduleForActor(subscriber, true);
        TBlockEvents<NInternalEvents::TEvNotify> delayed(runtime, [&](const auto& ev) {
            return ev->Recipient == subscriber && !ev->Get()->GetRecord().GetIsDeletion();
        });

        auto confirmAbsence = [&](size_t count) {
            for (size_t i = 0; i < count; ++i) {
                ConfirmAbsence(runtime, pipe, path, first.OwnerId);
            }
        };
        auto expectDeletion = [&](bool strong) {
            const auto deletion = runtime.GrabEdgeEvent<TEvNotifyDelete>(edge, timeout);
            UNIT_ASSERT(deletion);
            UNIT_ASSERT_VALUES_EQUAL(deletion->Get()->Strong, strong);
        };
        auto expectUpdate = [&](TPathId id, ui64 version) {
            const auto update = runtime.GrabEdgeEvent<TEvNotifyUpdate>(edge, timeout);
            UNIT_ASSERT(update);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->PathId, id);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->DescribeSchemeResult.GetPathDescription().GetSelf().GetPathVersion(), version);
        };
        runtime.WaitFor("replica with the old incarnation", [&] { return !delayed.empty(); }, timeout);
        if (!existing) {
            if (order == EFirstRead::AbsenceFirst) {
                confirmAbsence(2);
                expectDeletion(true);
                delayed.Stop().Unblock();
                expectDeletion(false);
                confirmAbsence(2);
            } else {
                delayed.Stop().Unblock();
                runtime.SimulateSleep(TDuration::MilliSeconds(1));
                confirmAbsence(2);
                expectDeletion(false);
            }
            expectDeletion(true);
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);
            if (byPathId) {
                return;
            }
            runtime.Send(replicas[1], edge, GenerateUpdate(GenerateDescribe(path, recreated, 1)));
            if (order == EFirstRead::PositiveFirst) {
                confirmAbsence(1);
            }
            UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);
            runtime.Send(replicas[2], edge, GenerateUpdate(GenerateDescribe(path, recreated, 1)));
            expectUpdate(recreated, 1);
            return;
        }
        delayed.Stop().Unblock();
        expectUpdate(first, 3);
        confirmAbsence(1);
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyDelete>(runtime, false, edge), 0);
        ExpectSync(runtime, subscriber, edge, 1, false);

        runtime.Send(replicas[keepStaleReplica ? 2 : 0], edge, new TEvents::TEvPoisonPill());
        runtime.Send(replicas[1], edge, new TEvents::TEvPoisonPill());
        expectDeletion(false);
        const size_t replacements = keepStaleReplica ? 2 : 1;
        for (size_t i = 1; i <= replacements; ++i) {
            const auto replacement = runtime.Register(CreateSchemeBoardReplica(info, 0));
            runtime.RegisterService(replicas[i], replacement);
            runtime.Send(replicas[i], edge, new NInternalEvents::TEvHandshakeRequest(1, 1), 0, /*viaActorSystem=*/true);
            UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvHandshakeResponse>(edge, timeout));
            runtime.Send(replicas[i], edge, new NInternalEvents::TEvCommitRequest(1, 1));
            UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(edge, timeout));
        }
        confirmAbsence(replacements);
        runtime.SimulateSleep(TDuration::MilliSeconds(1));
        ExpectSync(runtime, subscriber, edge, 2, true);
        confirmAbsence(2);
        expectDeletion(true);
        ExpectSync(runtime, subscriber, edge, 3, false);
        runtime.Send(replicas[1], edge, GenerateUpdate(GenerateDescribe(path, first, 2)));
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<TEvNotifyUpdate>(runtime, false, edge), 0);
        runtime.Send(replicas[2], edge, GenerateUpdate(GenerateDescribe(path, recreated, 1)));
        expectUpdate(recreated, 1);
    }

    Y_UNIT_TEST(RotatedGroupRetainsPathIdAfterConfirmedAbsence) {
        CheckRotatedGroupPathRecreation(EFirstRead::Existing);
    }

    Y_UNIT_TEST(RotatedGroupRejectsStaleReplicaAfterQuorumRestart) {
        CheckRotatedGroupPathRecreation(EFirstRead::ExistingWithStaleReplica);
    }

    Y_UNIT_TEST(RotatedGroupRejectsDelayedIncarnationAfterInitialAbsence) {
        for (const bool byPathId : {false, true}) {
            CheckRotatedGroupPathRecreation(EFirstRead::AbsenceFirst, byPathId);
            CheckRotatedGroupPathRecreation(EFirstRead::PositiveFirst, byPathId);
        }
    }

    Y_UNIT_TEST(TwoFailuresPreventFiveOfSixQuorum) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper({{.MinQuorum = 5}}, 6));
        const auto edge = runtime.AllocateEdgeActor();
        const auto subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, "TestPath", 1));
        runtime.GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyDelete>(edge);

        constexpr ui64 cookie = 12345;
        TBlockEvents<NInternalEvents::TEvSyncVersionResponse> replies(runtime, [&](const auto& ev) {
            return ev->Recipient == subscriber && ev->Cookie == cookie;
        });
        runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
        runtime.WaitFor("six sync responses", [&] { return replies.size() == 6; }, TDuration::Seconds(10));
        replies[0]->Get()->Record.SetPartial(true);
        replies[1]->Get()->Record.SetPartial(true);
        replies.Unblock(2);
        const auto partial = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(partial->Cookie, cookie);
        UNIT_ASSERT(partial->Get()->Partial);
    }

    void TestSyncQuorum(TVector<TStateStorageInfo::TRingGroup>&& ringGroupsConfiguration) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime, CreateCustomStateStorageSetupper(ringGroupsConfiguration, ReplicasInRingGroup));

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);

        const auto stateStorageInfo = GetStateStorageInfo(runtime);
        const auto participatingReplicas = CountParticipatingReplicas(*stateStorageInfo);

        constexpr int DomainId = 1;
        constexpr const char* Path = "TestPath";
        const TActorId edge = runtime.AllocateEdgeActor();

        const TActorId subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, Path, DomainId));
        TBlockEvents<NInternalEvents::TEvNotify> notificationBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == subscriber;
        });
        runtime.WaitFor("initial path lookups", [&]() {
            return notificationBlocker.size() == participatingReplicas;
        }, TDuration::Seconds(10));
        notificationBlocker.Stop().Unblock();

        const auto requiredReplicas = GetReplicasRequiredForQuorum(stateStorageInfo->RingGroups);
        for (const auto& replica : stateStorageInfo->SelectAllReplicas()) {
            if (!FindPtr(requiredReplicas, replica)) {
                Cerr << "Poisoning replica: " << replica << '\n';
                runtime.Send(replica, edge, new TEvents::TEvPoisonPill());
            }
        }

        ui64 cookie = 12345;
        {
            runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
            const auto syncResponse = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge);

            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Path, Path, syncResponse->ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Partial, false, syncResponse->ToString());
        }

        {
            const auto replicaToKill = requiredReplicas[RandomNumber(requiredReplicas.size())];
            const auto& ringGroup = GetReplicaRingGroup(replicaToKill, stateStorageInfo->RingGroups);
            Cerr << "Poisoning replica: " << replicaToKill << " whose ring group state is: " << static_cast<int>(ringGroup.State) << '\n';
            runtime.Send(replicaToKill, edge, new TEvents::TEvPoisonPill());

            ++cookie;
            runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
            const auto syncResponse = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge);

            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Path, Path, syncResponse->ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Partial, true, syncResponse->ToString());
        }
    }

    Y_UNIT_TEST(OneRingGroup) {
        TestSyncQuorum({ {} });
    }

    Y_UNIT_TEST(TwoRingGroups) {
        TestSyncQuorum({ {.State = PRIMARY}, {.State = SYNCHRONIZED} });
    }

    Y_UNIT_TEST(OneDisconnectedRingGroup) {
        TestSyncQuorum({ {.State = PRIMARY}, {.State = DISCONNECTED} });
    }

    Y_UNIT_TEST(OneSynchronizedRingGroup) {
        TestSyncQuorum({ {.State = PRIMARY}, {.State = SYNCHRONIZED} });
    }

    Y_UNIT_TEST(OneWriteOnlyRingGroup) {
        TestSyncQuorum({ {.State = PRIMARY}, {.State = PRIMARY, .WriteOnly = true} });
    }

    Y_UNIT_TEST(ReplicaConfigMismatch) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime);

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_REPLICA, NLog::PRI_DEBUG);
        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);

        const auto stateStorageInfo = GetStateStorageInfo(runtime);
        const auto participatingReplicas = CountParticipatingReplicas(*stateStorageInfo);

        constexpr int DomainId = 1;
        constexpr const char* Path = "TestPath";
        const TActorId edge = runtime.AllocateEdgeActor();

        const TActorId subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, Path, DomainId));
        TBlockEvents<NInternalEvents::TEvNotify> notificationBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == subscriber;
        });
        runtime.WaitFor("initial path lookups", [&]() {
            return notificationBlocker.size() == participatingReplicas;
        }, TDuration::Seconds(10));
        notificationBlocker.Stop().Unblock();

        const auto requiredReplicas = GetReplicasRequiredForQuorum(stateStorageInfo->RingGroups);
        for (const auto& replica : stateStorageInfo->SelectAllReplicas()) {
            if (!FindPtr(requiredReplicas, replica)) {
                Cerr << "Poisoning replica: " << replica << '\n';
                runtime.Send(replica, edge, new TEvents::TEvPoisonPill());
            }
        }

        ui64 cookie = 12345;
        {
            runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
            const auto syncResponse = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge);

            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Path, Path, syncResponse->ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Partial, false, syncResponse->ToString());
        }

        {
            const auto replica = requiredReplicas[RandomNumber(requiredReplicas.size())];

            auto newConfig = MakeIntrusive<TStateStorageInfo>(*stateStorageInfo);
            newConfig->ClusterStateGeneration++;
            Cerr << "Updating cluster state generation on replica: " << replica << '\n';
            runtime.Send(replica, edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, newConfig));

            ++cookie;
            runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
            const auto syncResponse = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge);

            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Path, Path, syncResponse->ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Partial, true, syncResponse->ToString());
        }
    }

    Y_UNIT_TEST(ReplicaConfigMismatchWithCurrentSyncRequest) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime);

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);

        const auto stateStorageInfo = GetStateStorageInfo(runtime);
        const auto participatingReplicas = CountParticipatingReplicas(*stateStorageInfo);

        constexpr int DomainId = 1;
        constexpr const char* Path = "TestPath";
        const TActorId edge = runtime.AllocateEdgeActor();

        const TActorId subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, Path, DomainId));
        TBlockEvents<NInternalEvents::TEvNotify> notificationBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == subscriber;
        });
        runtime.WaitFor("initial path lookups", [&]() {
            return notificationBlocker.size() == participatingReplicas;
        }, TDuration::Seconds(10));
        notificationBlocker.Stop().Unblock();

        const auto requiredReplicas = GetReplicasRequiredForQuorum(stateStorageInfo->RingGroups);
        for (const auto& replica : stateStorageInfo->SelectAllReplicas()) {
            if (!FindPtr(requiredReplicas, replica)) {
                runtime.Send(replica, edge, new TEvents::TEvPoisonPill());
            }
        }

        const auto replica = requiredReplicas.front();
        const auto replicaActor = runtime.GetLocalServiceId(replica);
        HandshakeReplica(runtime, replica, edge);

        constexpr ui64 cookie = 12345;
        TBlockEvents<NInternalEvents::TEvSyncVersionRequest> syncRequestBlocker(runtime, [&](const NInternalEvents::TEvSyncVersionRequest::TPtr& ev) {
            return ev->GetRecipientRewrite() == replicaActor && ev->Cookie == cookie;
        });
        runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
        runtime.WaitFor("sync request at replica", [&]() {
            return syncRequestBlocker.size() == 1;
        }, TDuration::Seconds(10));

        const auto replicaSubscriber = syncRequestBlocker.front()->Sender;
        TBlockEvents<NInternalEvents::TEvNotify> mismatchBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == replicaSubscriber;
        });
        auto newConfig = MakeIntrusive<TStateStorageInfo>(*stateStorageInfo);
        newConfig->ClusterStateGeneration++;
        runtime.Send(replica, edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, newConfig));
        runtime.Send(replica, edge, GenerateUpdate(GenerateDescribe(Path, TPathId(DomainId, 1), 1)));
        runtime.WaitFor("notification with mismatched cluster state", [&]() {
            return mismatchBlocker.size() == 1;
        }, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(mismatchBlocker.front()->Get()->GetRecord().GetClusterState().GetGeneration(), newConfig->ClusterStateGeneration);
        mismatchBlocker.Stop().Unblock();
        syncRequestBlocker.Stop().Unblock();

        const auto syncResponse = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT(syncResponse);
        UNIT_ASSERT_VALUES_EQUAL(syncResponse->Sender, subscriber);
        UNIT_ASSERT_VALUES_EQUAL(syncResponse->Cookie, cookie);
        UNIT_ASSERT_VALUES_EQUAL(syncResponse->Get()->Path, Path);
        UNIT_ASSERT(syncResponse->Get()->Partial);
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<NInternalEvents::TEvSyncResponse>(runtime, false, edge), 0);
    }

    Y_UNIT_TEST(ReconfigurationWithDelayedSyncRequest) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime);

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);

        const auto stateStorageInfo = GetStateStorageInfo(runtime);
        const auto participatingReplicas = CountParticipatingReplicas(*stateStorageInfo);

        constexpr int DomainId = 1;
        constexpr const char* Path = "TestPath";
        const TActorId edge = runtime.AllocateEdgeActor();

        const TActorId subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, Path, DomainId));
        TBlockEvents<NInternalEvents::TEvNotify> notificationBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == subscriber;
        });
        runtime.WaitFor("initial path lookups", [&]() {
            return notificationBlocker.size() == participatingReplicas;
        }, TDuration::Seconds(10));

        // Send sync request: subscriber will queue it in DelayedSyncRequest since it cannot process syncs before finishing its initialization.
        constexpr ui64 cookie = 12345;
        runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));

        auto replicas = ResolveReplicas(runtime, Path);
        runtime.Send(subscriber, edge, replicas->Release().Release());

        // Now allow all notifications through so that initialization completes.
        notificationBlocker.Stop().Unblock();

        auto syncResponse = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Path, Path, syncResponse->ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Cookie, cookie, syncResponse->ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Partial, false, syncResponse->ToString());

        // No additional sync responses.
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<NInternalEvents::TEvSyncResponse>(runtime, false, edge), 0);
    }

    Y_UNIT_TEST(ReconfigurationWithCurrentSyncRequest) {
        TTestBasicRuntime runtime;
        SetupMinimalRuntime(runtime);

        runtime.SetLogPriority(NKikimrServices::SCHEME_BOARD_SUBSCRIBER, NLog::PRI_DEBUG);

        const auto stateStorageInfo = GetStateStorageInfo(runtime);
        const auto participatingReplicas = CountParticipatingReplicas(*stateStorageInfo);

        constexpr int DomainId = 1;
        constexpr const char* Path = "TestPath";
        const TActorId edge = runtime.AllocateEdgeActor();

        const TActorId subscriber = runtime.Register(CreateSchemeBoardSubscriber(edge, Path, DomainId));
        TBlockEvents<NInternalEvents::TEvNotify> notificationBlocker(runtime, [&](const NInternalEvents::TEvNotify::TPtr& ev) {
            return ev->Recipient == subscriber;
        });
        runtime.WaitFor("initial path lookups", [&]() {
            return notificationBlocker.size() == participatingReplicas;
        }, TDuration::Seconds(10));
        notificationBlocker.Stop().Unblock();

        constexpr ui64 cookie = 12345;
        TBlockEvents<NInternalEvents::TEvSyncVersionResponse> syncResponseBlocker(runtime, [&](const NInternalEvents::TEvSyncVersionResponse::TPtr& ev) {
            return ev->Recipient == subscriber && ev->Cookie == cookie;
        });
        runtime.Send(new IEventHandle(subscriber, edge, new NInternalEvents::TEvSyncRequest(), 0, cookie));
        runtime.WaitFor("some sync responses", [&]() {
            return !syncResponseBlocker.empty();
        }, TDuration::Seconds(10));
        syncResponseBlocker.Unblock(1);

        auto replicas = ResolveReplicas(runtime, Path);
        runtime.Send(subscriber, edge, replicas->Release().Release());
        syncResponseBlocker.Stop().Unblock();

        auto syncResponse = runtime.GrabEdgeEvent<NInternalEvents::TEvSyncResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Path, Path, syncResponse->ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Cookie, cookie, syncResponse->ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(syncResponse->Get()->Partial, false, syncResponse->ToString());

        // No additional sync responses.
        UNIT_ASSERT_VALUES_EQUAL(CountEvents<NInternalEvents::TEvSyncResponse>(runtime, false, edge), 0);
    }
}

void TSubscriberCombinationsTest::PathIdLessThanImpl(ui64 badRootSchemeshardId) {
    // Verify PathIdLessThan(DomainId, other.DomainId) branch in subscriber.cpp:
    // on a misconfigured cluster the bad root schemeshard owner-id is numerically higher than
    // the tenant schemeshard owner-id, so without the fix the TSS update would be dropped.

    constexpr ui64 tenantSchemeshardId = 100ULL;
    constexpr auto path = "/Root/Tenant/table";

    // Subdomain roots have local-path-id 1; inner paths have local-path-id > 1.
    const TPathId gssSubdomainId{badRootSchemeshardId, 2};
    const TPathId gssPathId{badRootSchemeshardId, 5};
    const TPathId tssSubdomainId{tenantSchemeshardId, 1};
    const TPathId tssPathId{tenantSchemeshardId, 5};

    auto context = CreateContext();
    TVector<TActorId> replicas = ResolveReplicas(*context);
    Y_ASSERT(replicas.size() >= 2);

    // GSS populator on replica[0]
    const TActorId gssPopulator = context->AllocateEdgeActor();
    context->HandshakeReplica(replicas[0], gssPopulator, badRootSchemeshardId, 1);
    context->CommitReplica(replicas[0], gssPopulator, badRootSchemeshardId, 1);

    // TSS populator on replica[1]
    const TActorId tssPopulator = context->AllocateEdgeActor();
    context->HandshakeReplica(replicas[1], tssPopulator, tenantSchemeshardId, 1);
    context->CommitReplica(replicas[1], tssPopulator, tenantSchemeshardId, 1);

    const TActorId edge = context->AllocateEdgeActor();
    context->CreateSubscriber<TSchemeBoardEvents::TEvNotifyDelete>(edge, path);

    // GSS update: inner path with bad subdomain ID.
    context->Send(replicas[0], gssPopulator,
        GenerateUpdate(GenerateDescribe(path, gssPathId, 1, gssSubdomainId), badRootSchemeshardId, 1));
    {
        auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);
        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(gssPathId, ev->Get()->PathId);
    }

    // TSS update: inner path with tenant subdomain ID.
    // PathIdLessThan(gssSubdomainId, tssSubdomainId) returns true (bad ID treated as lower)
    // -> subscriber picks TSS update.
    context->Send(replicas[1], tssPopulator,
        GenerateUpdate(GenerateDescribe(path, tssPathId, 1, tssSubdomainId), tenantSchemeshardId, 1));
    {
        auto ev = context->GrabEdgeEvent<TSchemeBoardEvents::TEvNotifyUpdate>(edge);
        UNIT_ASSERT(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL(path, ev->Get()->Path);
        UNIT_ASSERT_VALUES_EQUAL(tssPathId, ev->Get()->PathId);
    }
}

void TSubscriberCombinationsTest::PathIdLessThanBadRootSchemeshardId1() {
    PathIdLessThanImpl(BAD_ROOT_SCHEMESHARD_ID_1);
}

void TSubscriberCombinationsTest::PathIdLessThanBadRootSchemeshardId2() {
    PathIdLessThanImpl(BAD_ROOT_SCHEMESHARD_ID_2);
}

} // NSchemeBoard
} // NKikimr
