#include <ydb/core/cms/cms.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/public/api/grpc/ydb_cms_v1.grpc.pb.h>
#include <ydb/public/api/grpc/draft/ydb_maintenance_v1.grpc.pb.h>
#include <ydb/public/api/grpc/ydb_scripting_v1.grpc.pb.h>
#include <library/cpp/testing/unittest/registar.h>
#include <library/cpp/threading/future/async.h>

#include "ut_common.h"

#include <util/generic/set.h>
#include <util/string/join.h>

#include <random>
#include <vector>

using namespace NKikimr;

Y_UNIT_TEST_SUITE(THiveTestWithTenants) {
    Y_UNIT_TEST(TestDrain) {
        TPortManager pm;
        Tests::TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetNodeCount(1)
            .SetDynamicNodeCount(5)
            .SetUseRealThreads(true)
            .AddStoragePoolType("ssd");

        Tests::TServer::TPtr server = new Tests::TServer(serverSettings);

        auto& runtime = *server->GetRuntime();
        if (ENABLE_DETAILED_HIVE_LOG) {
            runtime.SetLogPriority(NKikimrServices::HIVE, NActors::NLog::PRI_TRACE);
        }
        const auto sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = Tests::ChangeStateStorage(Tests::Hive, serverSettings.Domain);

        Tests::TTenants tenants(server);

        Cerr << "1.Create tenant" << Endl;
        {
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path("/Root/db1");
            auto* resources = request.mutable_resources();
            auto* storage = resources->add_storage_units();
            storage->set_unit_kind("ssd");
            storage->set_count(1);
            tenants.CreateTenant(request, 5, TDuration::Minutes(1));
        }

        Cerr << "2.Create table" << Endl;

        {
            using TEvExecuteYqlRequest = NGRpcService::TGrpcRequestOperationCall<
                Ydb::Scripting::ExecuteYqlRequest,
                Ydb::Scripting::ExecuteYqlResponse>;

            const TString createTable = R"(
                CREATE TABLE `Root/db1/table` (
                    Key Uint64,
                    Value Uint64,
                    PRIMARY KEY (Key)
                ) WITH (
                    UNIFORM_PARTITIONS = 10,
                    AUTO_PARTITIONING_BY_SIZE = DISABLED
                );
            )";

            Ydb::Scripting::ExecuteYqlRequest request;
            request.set_script(createTable);

            auto future = NRpcService::DoLocalRpc<TEvExecuteYqlRequest>(
                std::move(request), "", "", runtime.GetActorSystem(0));
            auto result = runtime.WaitFuture(std::move(future));
            Cerr << "Result: " << result.operation().ShortDebugString() << Endl;
        }

        Cerr << "3.Drain" << Endl;

        const auto nodeId = runtime.GetNodeId(tenants.List("/Root/db1").front());

        {
            runtime.SendToPipe(hiveTablet, sender, new TEvHive::TEvDrainNode(nodeId));
            TAutoPtr<IEventHandle> handle;
            auto drainResponse = runtime.GrabEdgeEventRethrow<TEvHive::TEvDrainNodeResult>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(drainResponse->Record.GetStatus(), NKikimrProto::EReplyStatus::OK);
        }

        Cerr << "4.Check whiteboard" << Endl;

        {
            TAutoPtr<IEventHandle> handle;
            TActorId whiteboard = NNodeWhiteboard::MakeNodeWhiteboardServiceId(nodeId);
            runtime.Send(new IEventHandle(whiteboard, sender, new NNodeWhiteboard::TEvWhiteboard::TEvTabletStateRequest()));
            NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse* wbResponse = runtime.GrabEdgeEventRethrow<NNodeWhiteboard::TEvWhiteboard::TEvTabletStateResponse>(handle);
            ui64 aliveTablets = 0;
            for (const NKikimrWhiteboard::TTabletStateInfo& tabletInfo : wbResponse->Record.GetTabletStateInfo()) {
                if (tabletInfo.GetType() != NKikimrTabletBase::TTabletTypes::DataShard) {
                    continue;
                }
                if (tabletInfo.GetState() != NKikimrWhiteboard::TTabletStateInfo::Dead) {
                    Cerr << "Tablet " << tabletInfo.GetTabletId() << "." << tabletInfo.GetFollowerId()
                        << " is not dead yet (" << NKikimrWhiteboard::TTabletStateInfo::ETabletState_Name(tabletInfo.GetState()) << ")" << Endl;
                    ++aliveTablets;
                }
            }
            UNIT_ASSERT_VALUES_EQUAL(aliveTablets, 0);
        }
    }

    Y_UNIT_TEST(TestSetDown) {
        TPortManager pm;
        Tests::TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetNodeCount(1)
            .SetDynamicNodeCount(2)
            .SetUseRealThreads(true)
            .AddStoragePoolType("ssd");

        Tests::TServer::TPtr server = new Tests::TServer(serverSettings);

        auto& runtime = *server->GetRuntime();
        auto cms = CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeCmsID(), TTabletTypes::Cms), &NCms::CreateCms);
        runtime.EnableScheduleForActor(cms);
        if (ENABLE_DETAILED_HIVE_LOG) {
            runtime.SetLogPriority(NKikimrServices::HIVE, NActors::NLog::PRI_TRACE);
            runtime.SetLogPriority(NKikimrServices::CMS, NActors::NLog::PRI_TRACE);
        }
        const auto sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = Tests::ChangeStateStorage(Tests::Hive, serverSettings.Domain);

        Tests::TTenants tenants(server);

        Cerr << "1.Create tenant" << Endl;
        {
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path("/Root/db1");
            auto* resources = request.mutable_resources();
            auto* storage = resources->add_storage_units();
            storage->set_unit_kind("ssd");
            storage->set_count(1);
            tenants.CreateTenant(request, 2, TDuration::Minutes(1));
        }

        ui64 tenantHiveTablet;
        {
            auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
            auto& entry = request->ResultSet.emplace_back();
            entry.Path = SplitPath("/Root/db1");
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpPath;
            runtime.Send(new IEventHandle(
                MakeSchemeCacheID(),
                sender,
                new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release())),
                0);

            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(handle);
            auto& resultEntry = reply->Request->ResultSet.front();
            UNIT_ASSERT_C(resultEntry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok,
                    "SchemeCache navigate for /Root/db1 failed with status " << static_cast<int>(resultEntry.Status));
            UNIT_ASSERT(resultEntry.DomainInfo);
            tenantHiveTablet = resultEntry.DomainInfo->Params.GetHive();
            UNIT_ASSERT(tenantHiveTablet != 0);

        }

        auto checkCounter = [&](ui64 value) {
            static constexpr int MAX_RETRIES = 10;
            int i = 0;
            while (true) {
                auto rootCounter = GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_NODES_DOWN);
                auto tenantCounter = GetSimpleCounter(runtime, tenantHiveTablet, NHive::COUNTER_NODES_DOWN);
                if (rootCounter == value && tenantCounter == value) {
                    return;
                }
                if (++i == MAX_RETRIES) {
                    UNIT_ASSERT_VALUES_EQUAL(rootCounter, value);
                    UNIT_ASSERT_VALUES_EQUAL(tenantCounter, value);
                    return;
                }
                Sleep(TDuration::MilliSeconds(100));
            }
        };

        const auto nodeId = runtime.GetNodeId(tenants.List("/Root/db1").back());

        {
            Ydb::Maintenance::CreateMaintenanceTaskRequest request;
            request.mutable_task_options()->set_availability_mode(Ydb::Maintenance::AVAILABILITY_MODE_WEAK);
            request.mutable_task_options()->set_task_uid("cordon-task");
            auto* cordon = request.add_action_groups()->add_actions()->mutable_cordon_action();
            cordon->mutable_scope()->set_node_id(nodeId);

            auto ev = std::make_unique<NCms::TEvCms::TEvCreateMaintenanceTaskRequest>();
            ev->Record.SetUserSID("test-user");
            *ev->Record.MutableRequest() = std::move(request);
            runtime.SendToPipe(MakeCmsID(), sender, ev.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NCms::TEvCms::TEvMaintenanceTaskResponse>(handle);
            Cerr << "Cordon result: " << reply->Record.ShortDebugString() << Endl;
        }

        checkCounter(1);
        tenants.Free("/Root/db1", 1);
        Sleep(TDuration::MilliSeconds(100));

        {
            Ydb::Maintenance::DropMaintenanceTaskRequest request;
            request.set_task_uid("cordon-task");

            auto ev = std::make_unique<NCms::TEvCms::TEvDropMaintenanceTaskRequest>();
            *ev->Record.MutableRequest() = std::move(request);
            runtime.SendToPipe(MakeCmsID(), sender, ev.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NCms::TEvCms::TEvManageMaintenanceTaskResponse>(handle);
            Cerr << "Uncordon result: " << reply->Record.ShortDebugString() << Endl;
        }

        tenants.Add("/Root/db1", 1);
        checkCounter(0);
    }

    Y_UNIT_TEST(TestCordonMultipleNodes) {
        TPortManager pm;
        Tests::TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetNodeCount(1)
            .SetDynamicNodeCount(2)
            .SetUseRealThreads(true)
            .AddStoragePoolType("ssd");

        Tests::TServer::TPtr server = new Tests::TServer(serverSettings);

        auto& runtime = *server->GetRuntime();
        auto cms = CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeCmsID(), TTabletTypes::Cms), &NCms::CreateCms);
        runtime.EnableScheduleForActor(cms);
        if (ENABLE_DETAILED_HIVE_LOG) {
            runtime.SetLogPriority(NKikimrServices::HIVE, NActors::NLog::PRI_TRACE);
            runtime.SetLogPriority(NKikimrServices::CMS, NActors::NLog::PRI_TRACE);
        }
        const auto sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = Tests::ChangeStateStorage(Tests::Hive, serverSettings.Domain);

        Tests::TTenants tenants(server);

        {
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path("/Root/db1");
            auto* resources = request.mutable_resources();
            auto* storage = resources->add_storage_units();
            storage->set_unit_kind("ssd");
            storage->set_count(1);
            tenants.CreateTenant(request, 2, TDuration::Minutes(1));
        }

        ui64 tenantHiveTablet;
        TPathId tenantDomain;
        {
            auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
            auto& entry = request->ResultSet.emplace_back();
            entry.Path = SplitPath("/Root/db1");
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpPath;
            runtime.Send(new IEventHandle(
                MakeSchemeCacheID(),
                sender,
                new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release())),
                0);

            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(handle);
            auto& resultEntry = reply->Request->ResultSet.front();
            UNIT_ASSERT_C(resultEntry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok,
                    "SchemeCache navigate for /Root/db1 failed with status " << static_cast<int>(resultEntry.Status));
            UNIT_ASSERT(resultEntry.DomainInfo);
            tenantDomain = resultEntry.DomainInfo->DomainKey;
            tenantHiveTablet = resultEntry.DomainInfo->Params.GetHive();
            UNIT_ASSERT(tenantHiveTablet != 0);
        }

        auto checkCounter = [&](ui64 value) {
            static constexpr int MAX_RETRIES = 10;
            int i = 0;
            while (true) {
                auto rootCounter = GetSimpleCounter(runtime, hiveTablet, NHive::COUNTER_NODES_DOWN);
                auto tenantCounter = GetSimpleCounter(runtime, tenantHiveTablet, NHive::COUNTER_NODES_DOWN);
                if (rootCounter == value && tenantCounter == value) {
                    return;
                }
                if (++i == MAX_RETRIES) {
                    UNIT_ASSERT_VALUES_EQUAL(rootCounter, value);
                    UNIT_ASSERT_VALUES_EQUAL(tenantCounter, value);
                    return;
                }
                Sleep(TDuration::MilliSeconds(100));
            }
        };

        TSet<ui32> nodeIds;
        for (const auto nodeIdx : tenants.List("/Root/db1")) {
            nodeIds.insert(runtime.GetNodeId(nodeIdx));
        }
        UNIT_ASSERT_VALUES_EQUAL(nodeIds.size(), 2);

        // Tenant creation can finish before both nodes have registered with both Hives.
        for (const auto hive : {hiveTablet, tenantHiveTablet}) {
            const auto deadline = TInstant::Now() + TDuration::Seconds(30);
            while (true) {
                runtime.SendToPipe(hive, sender, new TEvHive::TEvRequestHiveNodeStats(), 0, GetPipeConfigWithRetries());
                TAutoPtr<IEventHandle> handle;
                auto reply = runtime.GrabEdgeEventRethrow<TEvHive::TEvResponseHiveNodeStats>(handle, TDuration::Seconds(30));
                UNIT_ASSERT_C(reply, "No node stats from Hive " << hive);
                auto missing = nodeIds;
                for (const auto& node : reply->Record.GetNodeStats()) {
                    const auto& domain = node.GetNodeDomain();
                    if (!node.HasLastAliveTimestamp() && TPathId(domain.GetSchemeShard(), domain.GetPathId()) == tenantDomain) {
                        missing.erase(node.GetNodeId());
                    }
                }
                if (missing.empty()) {
                    break;
                }
                UNIT_ASSERT_C(TInstant::Now() < deadline, "Hive " << hive << " still waiting for nodes " << JoinSeq(", ", missing));
                Sleep(TDuration::MilliSeconds(100));
            }
        }

        // Each Hive reply is matched to its action by cookie, so all of them must carry it through the tenant hive
        {
            Ydb::Maintenance::CreateMaintenanceTaskRequest request;
            request.mutable_task_options()->set_availability_mode(Ydb::Maintenance::AVAILABILITY_MODE_WEAK);
            request.mutable_task_options()->set_task_uid("cordon-task");
            for (const auto nodeId : nodeIds) {
                auto* cordon = request.add_action_groups()->add_actions()->mutable_cordon_action();
                cordon->mutable_scope()->set_node_id(nodeId);
            }

            auto ev = std::make_unique<NCms::TEvCms::TEvCreateMaintenanceTaskRequest>();
            ev->Record.SetUserSID("test-user");
            *ev->Record.MutableRequest() = std::move(request);
            runtime.SendToPipe(MakeCmsID(), sender, ev.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NCms::TEvCms::TEvMaintenanceTaskResponse>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_C(reply, "No reply to CreateMaintenanceTask");
            Cerr << "Cordon result: " << reply->Record.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }

        checkCounter(2);

        {
            Ydb::Maintenance::DropMaintenanceTaskRequest request;
            request.set_task_uid("cordon-task");

            auto ev = std::make_unique<NCms::TEvCms::TEvDropMaintenanceTaskRequest>();
            *ev->Record.MutableRequest() = std::move(request);
            runtime.SendToPipe(MakeCmsID(), sender, ev.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NCms::TEvCms::TEvManageMaintenanceTaskResponse>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_C(reply, "No reply to DropMaintenanceTask");
            Cerr << "Uncordon result: " << reply->Record.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }

        checkCounter(0);
    }

    Y_UNIT_TEST(TestDrainViaMaintenanceApi) {
        TPortManager pm;
        Tests::TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetNodeCount(1)
            .SetDynamicNodeCount(2)
            .SetUseRealThreads(true)
            .AddStoragePoolType("ssd");

        Tests::TServer::TPtr server = new Tests::TServer(serverSettings);

        auto& runtime = *server->GetRuntime();
        auto cms = CreateTestBootstrapper(runtime, CreateTestTabletInfo(MakeCmsID(), TTabletTypes::Cms), &NCms::CreateCms);
        runtime.EnableScheduleForActor(cms);
        if (ENABLE_DETAILED_HIVE_LOG) {
            runtime.SetLogPriority(NKikimrServices::HIVE, NActors::NLog::PRI_TRACE);
            runtime.SetLogPriority(NKikimrServices::CMS, NActors::NLog::PRI_TRACE);
        }
        const auto sender = runtime.AllocateEdgeActor();

        Tests::TTenants tenants(server);

        {
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path("/Root/db1");
            auto* resources = request.mutable_resources();
            auto* storage = resources->add_storage_units();
            storage->set_unit_kind("ssd");
            storage->set_count(1);
            tenants.CreateTenant(request, 2, TDuration::Minutes(1));
        }

        // The node is served by the tenant hive, so the root hive forwards drain info requests there
        const auto nodeId = runtime.GetNodeId(tenants.List("/Root/db1").back());

        {
            Ydb::Maintenance::CreateMaintenanceTaskRequest request;
            request.mutable_task_options()->set_availability_mode(Ydb::Maintenance::AVAILABILITY_MODE_WEAK);
            request.mutable_task_options()->set_task_uid("drain-task");
            auto* drain = request.add_action_groups()->add_actions()->mutable_drain_action();
            drain->mutable_scope()->set_node_id(nodeId);

            auto ev = std::make_unique<NCms::TEvCms::TEvCreateMaintenanceTaskRequest>();
            ev->Record.SetUserSID("test-user");
            *ev->Record.MutableRequest() = std::move(request);
            runtime.SendToPipe(MakeCmsID(), sender, ev.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NCms::TEvCms::TEvMaintenanceTaskResponse>(handle, TDuration::Seconds(30));
            UNIT_ASSERT(reply);
            Cerr << "Drain result: " << reply->Record.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL(reply->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }

        auto getActionStatus = [&] {
            auto ev = std::make_unique<NCms::TEvCms::TEvGetMaintenanceTaskRequest>();
            ev->Record.MutableRequest()->set_task_uid("drain-task");
            runtime.SendToPipe(MakeCmsID(), sender, ev.release(), 0, GetPipeConfigWithRetries());
            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NCms::TEvCms::TEvGetMaintenanceTaskResponse>(handle, TDuration::Seconds(30));
            UNIT_ASSERT_C(reply, "No reply to GetMaintenanceTask");
            Cerr << "Get result: " << reply->Record.ShortDebugString() << Endl;
            UNIT_ASSERT_VALUES_EQUAL_C(reply->Record.GetStatus(), Ydb::StatusIds::SUCCESS, reply->Record.ShortDebugString());
            const auto& result = reply->Record.GetResult();
            UNIT_ASSERT_VALUES_EQUAL(result.action_group_states_size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(result.action_group_states(0).action_states_size(), 1);
            return result.action_group_states(0).action_states(0).status();
        };

        static constexpr int MAX_RETRIES = 100;
        bool drainStarted = false;
        for (int i = 0;; ++i) {
            const auto status = getActionStatus();
            if (status == Ydb::Maintenance::ActionState::ACTION_STATUS_PERFORMED) {
                break;
            }
            // CMS may acknowledge the task before the tenant Hive sees the drain.
            if (status == Ydb::Maintenance::ActionState::ACTION_STATUS_IN_PROGRESS) {
                drainStarted = true;
            } else {
                UNIT_ASSERT_C(!drainStarted && status == Ydb::Maintenance::ActionState::ACTION_STATUS_UNSPECIFIED,
                    "Unexpected action status " << Ydb::Maintenance::ActionState::ActionStatus_Name(status));
            }
            UNIT_ASSERT_C(i < MAX_RETRIES, "Drain did not finish");
            Sleep(TDuration::MilliSeconds(100));
        }
    }

    Y_UNIT_TEST(TestShrinkStoragePool) {
        TPortManager pm;
        Tests::TServerSettings serverSettings(pm.GetPort(2134));
        serverSettings.SetDomainName("Root")
            .SetNodeCount(8)
            .SetDynamicNodeCount(1)
            .SetUseRealThreads(true)
            .AddStoragePoolType("ssd");

        Tests::TServer::TPtr server = new Tests::TServer(serverSettings);

        auto& runtime = *server->GetRuntime();
        if (ENABLE_DETAILED_HIVE_LOG) {
            runtime.SetLogPriority(NKikimrServices::HIVE, NActors::NLog::PRI_TRACE);
            runtime.SetLogPriority(NKikimrServices::CMS_TENANTS, NActors::NLog::PRI_TRACE);
        }
        const auto sender = runtime.AllocateEdgeActor();
        const ui64 hiveTablet = Tests::ChangeStateStorage(Tests::Hive, serverSettings.Domain);

        Tests::TTenants tenants(server);

        Cerr << "--Create tenant" << Endl;
        {
            Ydb::Cms::CreateDatabaseRequest request;
            request.set_path("/Root/db1");
            auto* resources = request.mutable_resources();
            auto* storage = resources->add_storage_units();
            storage->set_unit_kind("ssd");
            storage->set_count(1);
            tenants.CreateTenant(request, 1, TDuration::Minutes(1));
        }

        ui64 tenantHiveTablet;
        {
            auto request = std::make_unique<NSchemeCache::TSchemeCacheNavigate>();
            auto& entry = request->ResultSet.emplace_back();
            entry.Path = SplitPath("/Root/db1");
            entry.Operation = NSchemeCache::TSchemeCacheNavigate::EOp::OpPath;
            runtime.Send(new IEventHandle(
                MakeSchemeCacheID(),
                sender,
                new TEvTxProxySchemeCache::TEvNavigateKeySet(request.release())),
                0);

            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<TEvTxProxySchemeCache::TEvNavigateKeySetResult>(handle);
            auto& resultEntry = reply->Request->ResultSet.front();
            UNIT_ASSERT_C(resultEntry.Status == NSchemeCache::TSchemeCacheNavigate::EStatus::Ok,
                    "SchemeCache navigate for /Root/db1 failed with status " << static_cast<int>(resultEntry.Status));
            UNIT_ASSERT(resultEntry.DomainInfo);
            tenantHiveTablet = resultEntry.DomainInfo->Params.GetHive();
            UNIT_ASSERT(tenantHiveTablet != 0);

        }

        Cerr << "--Add Groups" << Endl;
        {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_path("/Root/db1");
            auto* storage = request.add_storage_units_to_add();
            storage->set_unit_kind("ssd");
            storage->set_count(3);

            auto ev = std::make_unique<NConsole::TEvConsole::TEvAlterTenantRequest>();
            *ev->Record.MutableRequest() = std::move(request);
            runtime.SendToPipe(MakeConsoleID(), sender, ev.release(), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvAlterTenantResponse>(handle);
            Cerr << "Alter response: " << reply->Record.ShortDebugString() << Endl;
            UNIT_ASSERT(reply->Record.GetResponse().operation().status() == Ydb::StatusIds::SUCCESS);
        }

        static constexpr int MAX_ITERS = 20;
        for (int i = 0; i <= MAX_ITERS; ++i) {
            UNIT_ASSERT(i < MAX_ITERS);
            Cerr << "--Waiting for groups to be added, iteration " << i << Endl;
            auto *req = new NConsole::TEvConsole::TEvGetTenantStatusRequest;
            req->Record.MutableRequest()->set_path("/Root/db1");
            runtime.SendToPipe(MakeConsoleID(), sender, req, 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvGetTenantStatusResponse>(handle);
            auto &operation = ev->Record.GetResponse().operation();
            UNIT_ASSERT(operation.status() == Ydb::StatusIds::SUCCESS);

            Ydb::Cms::GetDatabaseStatusResult result;
            UNIT_ASSERT(operation.result().UnpackTo(&result));

            if (result.allocated_resources().storage_units(0).count() == 4) {
                break;
            }

            Sleep(TDuration::MilliSeconds(100));
        }

        Cerr << "--Remove Groups" << Endl;
        {
            Ydb::Cms::AlterDatabaseRequest request;
            request.set_path("/Root/db1");
            auto* storage = request.add_storage_units_to_remove();
            storage->set_unit_kind("ssd");
            storage->set_count(2);

            auto ev = std::make_unique<NConsole::TEvConsole::TEvAlterTenantRequest>();
            *ev->Record.MutableRequest() = std::move(request);
            runtime.SendToPipe(MakeConsoleID(), sender, ev.release(), 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto reply = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvAlterTenantResponse>(handle);
            Cerr << "Alter response: " << reply->Record.ShortDebugString() << Endl;
            UNIT_ASSERT(reply->Record.GetResponse().operation().status() == Ydb::StatusIds::SUCCESS);
        }

        // RunTestWithReboots does not work with real threads, so we'll do a pale imitation
        const std::vector tablets = {hiveTablet, tenantHiveTablet, MakeConsoleID()};
        std::mt19937 engine(1337);
        std::uniform_int_distribution<size_t> pickTablet(0, tablets.size() - 1);

        for (int i = 0; i <= MAX_ITERS; ++i) {
            UNIT_ASSERT(i < MAX_ITERS);
            Cerr << "--Iteration " << i << Endl;
            runtime.Register(CreateTabletKiller(tablets[pickTablet(engine)]));

            auto *req = new NConsole::TEvConsole::TEvGetTenantStatusRequest;
            req->Record.MutableRequest()->set_path("/Root/db1");
            runtime.SendToPipe(MakeConsoleID(), sender, req, 0, GetPipeConfigWithRetries());

            TAutoPtr<IEventHandle> handle;
            auto ev = runtime.GrabEdgeEventRethrow<NConsole::TEvConsole::TEvGetTenantStatusResponse>(handle);
            auto &operation = ev->Record.GetResponse().operation();
            UNIT_ASSERT(operation.status() == Ydb::StatusIds::SUCCESS);

            Ydb::Cms::GetDatabaseStatusResult result;
            UNIT_ASSERT(operation.result().UnpackTo(&result));

            if (result.state() == Ydb::Cms::GetDatabaseStatusResult::RUNNING) {
                break;
            }

            Sleep(TDuration::MilliSeconds(30));
        }
    }
}
