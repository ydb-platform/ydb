#include "backup.h"
#include "mon_events.h"
#include "monitoring.h"
#include "ut_helpers.h"

#include <ydb/core/testlib/basics/appdata.h>

#include <ydb/library/actors/core/mon.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/file.h>
#include <util/string/printf.h>
#include <util/system/tempfile.h>

namespace NKikimr {
namespace NSchemeBoard {

Y_UNIT_TEST_SUITE(TMonitoringTests) {
    static constexpr char HTTPUNAVAILABLE[] = "HTTP/1.1 503 Service Unavailable\r\nConnection: Close\r\n\r\nService Unavailable\r\n";

    Y_UNIT_TEST(BackupRequiresPublishedTenantRoot) {
        TTestContext runtime;
        SetupMinimalRuntime(runtime);
        const TVector<ui64> tablets;
        const auto domain = TDomainsInfo::TDomain::ConstructDomainWithExplicitTabletIds("Root", 0, 1, 500, tablets, tablets, tablets);
        runtime.GetAppData().DomainsInfo->AddDomain(domain.Get());
        const auto info = MakeIntrusive<TStateStorageInfo>(*GetStateStorageInfo(runtime));
        info->SchemeBoardReplicaGroup = 2;
        const auto allReplicas = info->SelectAllReplicas();
        const TVector<TActorId> replicas(allReplicas.begin(), allReplicas.end());
        UNIT_ASSERT_VALUES_EQUAL(replicas.size(), 3);
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(MakeStateStorageProxyID(), edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, info));

        const TPathId databaseId(1, 2);
        const TPathId tenantRootId(42, 1);
        const TString database = "/Root/Tenant";
        const TString tablePath = database + "/Table";
        auto root = GenerateDescribe("/Root", TPathId(1, 1), 1);
        root.MutablePathDescription()->AddChildren()->SetName("Tenant");
        auto stub = GenerateDescribe(database, databaseId, 10, databaseId);
        stub.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeExtSubDomain);
        stub.MutablePathDescription()->MutableDomainDescription()->MutableProcessingParams()->SetSchemeShard(tenantRootId.OwnerId);
        auto tenant = GenerateDescribe(database, tenantRootId, 1, databaseId);
        tenant.MutablePathDescription()->MutableSelf()->SetPathType(NKikimrSchemeOp::EPathTypeSubDomain);
        tenant.MutablePathDescription()->AddChildren()->SetName("Table");
        auto table = GenerateDescribe(tablePath, TPathId(tenantRootId.OwnerId, 2), 1, databaseId);
        for (auto* description : {&root, &stub, &tenant, &table}) {
            description->SetStatus(NKikimrScheme::StatusSuccess);
        }

        auto commit = [&](const TActorId& replica, ui64 owner) {
            runtime.CommitReplica(replica, edge, owner, 1);
            UNIT_ASSERT(runtime.GrabEdgeEvent<NInternalEvents::TEvCommitResponse>(edge, TDuration::Seconds(10)));
        };
        for (const auto& replica : replicas) {
            runtime.Send(replica, edge, new TEvStateStorage::TEvUpdateGroupConfig(nullptr, nullptr, info));
            runtime.HandshakeReplica(replica, edge, databaseId.OwnerId, 1);
            runtime.Send(replica, edge, GenerateUpdate(root, databaseId.OwnerId, 1));
            runtime.Send(replica, edge, GenerateUpdate(stub, databaseId.OwnerId, 1));
            commit(replica, databaseId.OwnerId);
        }
        runtime.Send(replicas.front(), edge, new TSchemeBoardMonEvents::TEvDescribeRequest(database));
        const auto raw = runtime.GrabEdgeEvent<TSchemeBoardMonEvents::TEvDescribeResponse>(edge, TDuration::Seconds(10));
        UNIT_ASSERT(raw && raw->Get()->Record.GetJson().Contains(database));

        TTempFile file(MakeTempName());
        auto backup = [&](bool requireMajority) {
            const auto actor = runtime.Register(CreateSchemeBoardBackuper(file.Name(), 1, requireMajority, edge));
            runtime.EnableScheduleForActor(actor, true);
            const auto result = runtime.GrabEdgeEvent<TSchemeBoardMonEvents::TEvBackupResult>(edge, TDuration::Seconds(30));
            UNIT_ASSERT(result && !result->Get()->Error);
            return result->Get()->Warning;
        };
        auto expectMissingTenant = [&] {
            for (const bool requireMajority : {false, true}) {
                const auto warning = backup(requireMajority);
                UNIT_ASSERT(warning && warning->Contains(database));
            }
        };
        expectMissingTenant();

        for (const auto& replica : replicas) {
            runtime.HandshakeReplica(replica, edge, tenantRootId.OwnerId, 1);
            runtime.Send(replica, edge, GenerateUpdate(tenant, tenantRootId.OwnerId, 1));
            runtime.Send(replica, edge, GenerateUpdate(table, tenantRootId.OwnerId, 1));
        }
        expectMissingTenant();
        commit(replicas[0], tenantRootId.OwnerId);
        commit(replicas[1], tenantRootId.OwnerId);
        UNIT_ASSERT(!backup(true));
        UNIT_ASSERT_STRING_CONTAINS(TFileInput(file.Name()).ReadAll(), tablePath);
        commit(replicas[2], tenantRootId.OwnerId);
        UNIT_ASSERT(!backup(false));
        UNIT_ASSERT_STRING_CONTAINS(TFileInput(file.Name()).ReadAll(), tablePath);
    }

    struct TMockMonRequest: public NMonitoring::IMonHttpRequest {
        explicit TMockMonRequest(const TString& pathInfo = {}, const TCgiParameters& params = {})
            : PathInfo(pathInfo)
            , Params(params)
        {
        }

        TStringBuf GetPathInfo() const override {
            return PathInfo;
        }

        const TCgiParameters& GetParams() const override {
            return Params;
        }

        IOutputStream& Output() override { Y_ABORT("Not implemented"); }
        HTTP_METHOD GetMethod() const override { Y_ABORT("Not implemented"); }
        TStringBuf GetPath() const override { Y_ABORT("Not implemented"); }
        TStringBuf GetUri() const override { Y_ABORT("Not implemented"); }
        const TCgiParameters& GetPostParams() const override { Y_ABORT("Not implemented"); }
        TStringBuf GetPostContent() const override { Y_ABORT("Not implemented"); }
        const THttpHeaders& GetHeaders() const override { Y_ABORT("Not implemented"); }
        TStringBuf GetHeader(TStringBuf) const override { Y_ABORT("Not implemented"); }
        TStringBuf GetCookie(TStringBuf) const override { Y_ABORT("Not implemented"); }
        TString GetRemoteAddr() const override { Y_ABORT("Not implemented"); }
        TString GetServiceTitle() const override { Y_ABORT("Not implemented"); }
        NMonitoring::IMonPage* GetPage() const override { Y_ABORT("Not implemented"); }
        NMonitoring::IMonHttpRequest* MakeChild(NMonitoring::IMonPage*, const TString&) const override { Y_ABORT("Not implemented"); }

    private:
        const TString PathInfo;
        const TCgiParameters Params;
    };

    TActorId CreateMonitoring(TTestActorRuntimeBase& runtime) {
        const auto actorId = runtime.Register(CreateSchemeBoardMonitoring());

        // wait until actor is ready
        TDispatchOptions opts;
        opts.FinalEvents.emplace_back([&actorId](IEventHandle& ev) {
            return ev.Recipient == actorId && ev.GetTypeRewrite() == TEvents::TSystem::Bootstrap;
        });
        runtime.DispatchEvents(opts);

        return actorId;
    }

    void TestActorId(TTestContext& ctx, const TActorId& monitoring, const TActorId& sender,
            const TString& path, const TCgiParameters& params, const TString& expectedAnswer)
    {
        auto request = MakeHolder<TMockMonRequest>(path, params);
        ctx.Send(monitoring, sender, new NMon::TEvHttpInfo(*request.Get()));

        auto ev = ctx.GrabEdgeEvent<NMon::TEvHttpInfoRes>(sender);
        UNIT_ASSERT(ev->Get());

        auto response = static_cast<NMon::TEvHttpInfoRes*>(ev->Get());
        UNIT_ASSERT_VALUES_EQUAL(response->Answer, expectedAnswer);
    }

    void TestValidActorId(TTestContext& ctx, const TActorId& monitoring, const TActorId& sender,
            const TString& path, const TCgiParameters& params = {})
    {
        TestActorId(ctx, monitoring, sender, path, params, HTTPUNAVAILABLE);
    }

    Y_UNIT_TEST(ValidActorId) {
        auto context = MakeHolder<TTestContext>();
        context->Initialize(TAppPrepare().Unwrap());

        const auto monitoring = CreateMonitoring(*context);
        const auto sender = context->AllocateEdgeActor();

        for (const TString& actorId : {"7007306538023635091:201863463214"}) {
            TestValidActorId(*context, monitoring, sender, Sprintf("/populator/%s", actorId.data()));
            TestValidActorId(*context, monitoring, sender, Sprintf("/replica_populator/%s", actorId.data()));
            TestValidActorId(*context, monitoring, sender, Sprintf("/replica/%s", actorId.data()));
            TestValidActorId(*context, monitoring, sender, Sprintf("/subscriber/%s", actorId.data()));
            TestValidActorId(*context, monitoring, sender, Sprintf("/subscriber_proxy/%s", actorId.data()));
            TestValidActorId(*context, monitoring, sender, Sprintf("/replica_subscriber/%s", actorId.data()));
            TestValidActorId(*context, monitoring, sender, Sprintf("/cache/%s", actorId.data()));
            TestActorId(*context, monitoring, sender, "/describe", {{"actorId", actorId}}, NMonitoring::HTTPNOTFOUND);
        }
    }

    void TestInvalidActorId(TTestContext& ctx, const TActorId& monitoring, const TActorId& sender,
            const TString& path, const TCgiParameters& params = {})
    {
        TestActorId(ctx, monitoring, sender, path, params, NMonitoring::HTTPNOTFOUND);
    }

    Y_UNIT_TEST(InvalidActorId) {
        auto context = MakeHolder<TTestContext>();
        context->Initialize(TAppPrepare().Unwrap());

        const auto monitoring = CreateMonitoring(*context);
        const auto sender = context->AllocateEdgeActor();

        for (const TString& actorId : {"Invalid", "Invalid:1", "1:Invalid"}) {
            TestInvalidActorId(*context, monitoring, sender, Sprintf("/populator/%s", actorId.data()));
            TestInvalidActorId(*context, monitoring, sender, Sprintf("/replica_populator/%s", actorId.data()));
            TestInvalidActorId(*context, monitoring, sender, Sprintf("/replica/%s", actorId.data()));
            TestInvalidActorId(*context, monitoring, sender, Sprintf("/subscriber/%s", actorId.data()));
            TestInvalidActorId(*context, monitoring, sender, Sprintf("/subscriber_proxy/%s", actorId.data()));
            TestInvalidActorId(*context, monitoring, sender, Sprintf("/replica_subscriber/%s", actorId.data()));
            TestInvalidActorId(*context, monitoring, sender, Sprintf("/cache/%s", actorId.data()));
            TestInvalidActorId(*context, monitoring, sender, "/describe", {{"actorId", actorId}});
        }
    }
}

} // NSchemeBoard
} // NKikimr
