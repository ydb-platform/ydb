#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/scheme_board/events.h>

#include <ydb/public/api/grpc/ydb_scripting_v1.grpc.pb.h>
#include <ydb/services/workload_manager/actors/actors.h>
#include <ydb/services/workload_manager/registry/resource_pool_registry_actor.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

namespace NKikimr::NWorkloadManager {
namespace {

class TSchedulerProbe: public TActor<TSchedulerProbe> {
public:
    TSchedulerProbe(TActorId scheduler, TActorId edge, TActorId registry)
        : TActor(&TThis::StateWork)
        , Scheduler(scheduler)
        , Edge(edge)
        , Registry(registry)
    {
    }

private:
    STFUNC(StateWork) {
        if (ev->Sender == Registry && ev->GetTypeRewrite() == NKqp::NScheduler::TEvAddPool::EventType) {
            const auto* msg = ev->Get<NKqp::NScheduler::TEvAddPool>();
            Send(Edge, new NKqp::NScheduler::TEvAddPool(msg->DatabaseId, msg->PoolId, msg->Params));
        }
        Send(ev->Forward(Scheduler));
    }

    const TActorId Scheduler;
    const TActorId Edge;
    const TActorId Registry;
};

class TRegistryServer {
public:
    TRegistryServer() {
        Tests::TServerSettings settings(Ports.GetPort());
        settings.SetDomainName("Root").SetUseRealThreads(false);
        settings.FeatureFlags.SetEnableResourcePools(true);
        *settings.AppConfig->MutableFeatureFlags() = settings.FeatureFlags;
        Server = new Tests::TServer(settings);
        NKqp::InitRoot(Server, Runtime().AllocateEdgeActor());
    }

    TTestActorRuntime& Runtime() {
        return *Server->GetRuntime();
    }

    void SetEnabled(bool enabled) {
        auto& runtime = Runtime();
        const auto edge = runtime.AllocateEdgeActor();
        auto request = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        request->Record.MutableConfig()->MutableFeatureFlags()->SetEnableResourcePools(enabled);
        runtime.Send(MakeServiceId(runtime.GetNodeId()), edge, request.release());
        UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge, FUTURE_WAIT_TIMEOUT));
    }

    void Ddl(const TString& sql) {
        using TScript = NGRpcService::TGrpcRequestOperationCall<Ydb::Scripting::ExecuteYqlRequest, Ydb::Scripting::ExecuteYqlResponse>;
        Ydb::Scripting::ExecuteYqlRequest request;
        request.set_script(sql);
        auto response =
            Runtime().WaitFuture(NRpcService::DoLocalRpc<TScript>(std::move(request), "/Root", Nothing(), Runtime().GetActorSystem(0)));
        UNIT_ASSERT_VALUES_EQUAL_C(response.operation().status(), Ydb::StatusIds::SUCCESS, response.operation().DebugString());
    }

private:
    TPortManager Ports;
    Tests::TServer::TPtr Server;
};

class TTenantRegistry {
public:
    explicit TTenantRegistry(bool serverless)
        : Ydb(TYdbSetupSettings().CreateSampleTenants(true).CreateSamplePool(false).EnableResourcePoolsOnServerless(true).Create())
        , Runtime(*Ydb->GetRuntime())
        , Database(serverless ? Ydb->GetSettings().GetServerlessTenantName() : Ydb->GetSettings().GetDedicatedTenantName())
        , DatabaseId(Ydb->FetchDatabase(Database)->Get()->DatabaseId)
        , NodeIndex(serverless ? Ydb->GetServerlessTenantInfo().NodeIdx : Ydb->GetDedicatedTenantInfo().NodeIdx)
        , Registry(Runtime.Register(CreateResourcePoolRegistryActor()))
        , Edge(Runtime.AllocateEdgeActor())
        , Scheduler(NKqp::MakeKqpSchedulerServiceId(Runtime.GetNodeId(0)))
        , Original(Runtime.GetLocalServiceId(Scheduler))
    {
        UNIT_ASSERT(Original);
        Runtime.RegisterService(Scheduler, Runtime.Register(new TSchedulerProbe(Original, Edge, Registry)));
    }

    ~TTenantRegistry() {
        Runtime.RegisterService(Scheduler, Original);
        Runtime.Send(Registry, Edge, new TEvents::TEvPoison);
    }

    void Track() {
        Runtime.Send(Registry, Edge, new TEvTrackDatabase(DatabaseId));
    }

    void CreatePool(const TString& name, int limit) {
        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = limit;
        Ydb->CreateResourcePool(DatabaseId, name, settings);
    }

    void Ddl(const TString& sql) {
        const auto result = Ydb->ExecuteQuery(sql, TQueryRunnerSettings().PoolId("").Database(Database).NodeIndex(NodeIndex));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToOneLineString());
    }

    void ExpectStatus(const TString& name, EPoolStatus expected) {
        IYdbSetup::WaitFor(FUTURE_WAIT_TIMEOUT, "pool existence", [&](TString& error) {
            Runtime.Send(Registry, Edge, new TEvCheckPoolExists(DatabaseId, name, TMonotonic::Now() + FUTURE_WAIT_TIMEOUT));
            auto reply = Runtime.GrabEdgeEvent<TEvCheckPoolExistsResponse>(Edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(reply);
            UNIT_ASSERT(reply->Get()->Status != EPoolStatus::Unavailable);
            error = TStringBuilder() << "Unexpected status for " << name << ": " << static_cast<int>(reply->Get()->Status);
            return reply->Get()->Status == expected;
        });
    }

    void ExpectMissingDirectory() {
        auto result = NKqp::Navigate(Runtime, Edge, Database + "/.metadata/workload_manager/pools", NSchemeCache::TSchemeCacheNavigate::OpPath);
        UNIT_ASSERT(result && result->ResultSet.size() == 1);
        UNIT_ASSERT(result->ResultSet.front().Status == NSchemeCache::TSchemeCacheNavigate::EStatus::PathErrorUnknown);
    }

    void ExpectRegistrations(THashMap<TString, double> expected) {
        while (!expected.empty()) {
            auto added = Runtime.GrabEdgeEvent<NKqp::NScheduler::TEvAddPool>(Edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(added);
            const auto& msg = *added->Get();
            UNIT_ASSERT_VALUES_EQUAL(msg.DatabaseId, DatabaseId);
            const auto* limit = expected.FindPtr(msg.PoolId);
            UNIT_ASSERT_C(limit, "Unexpected registration for " << msg.PoolId);
            UNIT_ASSERT_VALUES_EQUAL(msg.Params.TotalCpuLimitPercentPerNode, *limit);
            expected.erase(msg.PoolId);
        }
    }

private:
    TIntrusivePtr<IYdbSetup> Ydb;
    TTestActorRuntime& Runtime;
    const TString Database;
    const TString DatabaseId;
    const ui32 NodeIndex;
    const TActorId Registry;
    const TActorId Edge;
    const TActorId Scheduler;
    const TActorId Original;
};

}   // anonymous namespace

Y_UNIT_TEST_SUITE(ResourcePoolRegistry) {
    Y_UNIT_TEST(ShouldCheckPoolExistsWithIndependentDeadlines) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        server.Ddl("CREATE RESOURCE POOL check_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20);");
        const auto registry = runtime.Register(CreateResourcePoolRegistryActor());
        runtime.EnableScheduleForActor(registry);
        const auto edge = runtime.AllocateEdgeActor();
        NActors::TBlockEvents<TSchemeBoardEvents::TEvNotifyUpdate> updates(runtime, [&](const auto& ev) {
            return ev->Recipient == registry && ev->Get()->Path == "/Root/.metadata/workload_manager/pools";
        });
        auto check = [&](const TString& poolId, ui64 cookie, TDuration timeout) {
            auto* request = new TEvCheckPoolExists("/Root", poolId, runtime.GetCurrentMonotonicTime() + timeout);
            runtime.Send(new IEventHandle(registry, edge, request, 0, cookie), 0, /*viaActorSystem=*/true);
        };
        auto expect = [&](ui64 cookie, EPoolStatus status) {
            auto reply = runtime.GrabEdgeEvent<TEvCheckPoolExistsResponse>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(reply);
            UNIT_ASSERT_VALUES_EQUAL(reply->Cookie, cookie);
            UNIT_ASSERT(reply->Get()->Status == status);
        };
        check("check_pool", 1, TDuration::Seconds(1));
        check("check_pool", 2, TDuration::Seconds(10));
        runtime.WaitFor("blocked listing", [&] {
            return !updates.empty();
        }, FUTURE_WAIT_TIMEOUT);
        expect(1, EPoolStatus::Unavailable);
        updates.Stop().Unblock();
        expect(2, EPoolStatus::Ready);
        // The request expires in transit even though the directory is already loaded.
        const auto deadline = runtime.GetCurrentMonotonicTime() + TDuration::Seconds(1);
        auto expired = MakeHolder<TEvCheckPoolExists>("/Root", "check_pool", deadline);
        runtime.SimulateSleep(TDuration::Seconds(10));
        runtime.Send(new IEventHandle(registry, edge, expired.Release(), 0, 3), 0, /*viaActorSystem=*/true);
        expect(3, EPoolStatus::Unavailable);
        check("missing", 4, TDuration::Seconds(1));
        expect(4, EPoolStatus::NonExists);
        runtime.Send(registry, edge, new TEvents::TEvPoison);
    }

    Y_UNIT_TEST(ShouldRegisterCreatedAndRecreatedPool) {
        auto ydb = TYdbSetupSettings().NodeCount(1).CreateSamplePool(false).Create();
        auto& runtime = *ydb->GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        const auto node = runtime.GetNodeId(0);
        const auto scheduler = NKqp::MakeKqpSchedulerServiceId(node);
        // Observe AddPool at the scheduler boundary. DDL uses the normal query path.
        const auto original = runtime.GetLocalServiceId(scheduler);
        const auto registry = runtime.GetLocalServiceId(MakeResourcePoolRegistryId(node));
        UNIT_ASSERT(registry);
        const auto computeScheduler = runtime.GetAppData(0).KqpComputeScheduler;
        UNIT_ASSERT(computeScheduler);
        runtime.RegisterService(scheduler, runtime.Register(new TSchedulerProbe(original, edge, registry)));
        const TString databaseId = "/Root";
        const TString poolId = "registry_test";
        runtime.Send(registry, edge, new TEvTrackDatabase(databaseId));
        runtime.Send(registry, edge, new TEvTrackDatabase(databaseId));

        auto expectReadLimit = [&](std::optional<TDuration> expected) {
            ydb->WaitFor(FUTURE_WAIT_TIMEOUT, "scheduler pool update", [&](TString& error) {
                const auto tree = computeScheduler->GetStaticTree();
                const auto* db = tree->GetDatabase(databaseId);
                const auto* pool = db ? db->GetPool(poolId) : nullptr;
                if (!expected) {
                    error = "Pool still registered";
                    return !pool;
                }
                if (!pool) {
                    error = "Pool not registered";
                    return false;
                }
                error = TStringBuilder() << "Expected read limit " << *expected << ", got " << pool->GetReadLimit();
                return pool->GetReadLimit() == *expected;
            });
        };

        for (const int cpuLimit : { 50, 30 }) {
            NResourcePool::TPoolSettings settings;
            settings.TotalCpuLimitPercentPerNode = cpuLimit;
            ydb->CreateResourcePool(databaseId, poolId, settings);
            auto event = runtime.GrabEdgeEvent<NKqp::NScheduler::TEvAddPool>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->DatabaseId, databaseId);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->PoolId, poolId);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Params.TotalCpuLimitPercentPerNode, cpuLimit);
            expectReadLimit(TDuration::MilliSeconds(cpuLimit * 10));
            ydb->ExecuteSchemeQuery("ALTER RESOURCE POOL registry_test SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=25);");
            expectReadLimit(TDuration::MilliSeconds(250));
            ydb->ExecuteSchemeQuery("DROP RESOURCE POOL registry_test;");
            expectReadLimit(std::nullopt);
        }
        runtime.RegisterService(scheduler, original);
    }

    Y_UNIT_TEST_TWIN(ShouldReportPoolExistence, Serverless) {
        TTenantRegistry tenant(Serverless);
        tenant.ExpectStatus("test_pool", EPoolStatus::NonExists);
        tenant.CreatePool("test_pool", 20);
        tenant.ExpectStatus("test_pool", EPoolStatus::Ready);
        tenant.Ddl("ALTER RESOURCE POOL test_pool SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=25);");
        tenant.ExpectStatus("test_pool", EPoolStatus::Ready);
        tenant.Ddl("DROP RESOURCE POOL test_pool;");
        tenant.ExpectStatus("test_pool", EPoolStatus::NonExists);
        tenant.CreatePool("test_pool", 30);
        tenant.ExpectStatus("test_pool", EPoolStatus::Ready);
    }

    Y_UNIT_TEST_TWIN(ShouldRegisterPoolWhenDirectoryAppears, Serverless) {
        TTenantRegistry tenant(Serverless);
        tenant.ExpectMissingDirectory();
        tenant.Track();
        tenant.ExpectStatus("first_pool", EPoolStatus::NonExists);
        tenant.CreatePool("first_pool", 20);
        tenant.ExpectRegistrations({ { "first_pool", 20 } });
    }

    Y_UNIT_TEST_TWIN(ShouldRegisterPoolsOnceOnRepeatedRequests, Serverless) {
        TTenantRegistry tenant(Serverless);
        tenant.CreatePool("first_pool", 20);
        tenant.CreatePool("second_pool", 30);
        tenant.Track();
        tenant.Track();

        tenant.ExpectRegistrations({ { "first_pool", 20 }, { "second_pool", 30 } });

        // A later CREATE marks the end of the initial registrations without a timed sleep.
        tenant.Track();
        tenant.CreatePool("last_pool", 40);
        tenant.ExpectRegistrations({ { "last_pool", 40 } });
    }

    Y_UNIT_TEST(ShouldObserveFirstCreateAfterMissingDirectory) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        const auto registry = runtime.GetLocalServiceId(MakeResourcePoolRegistryId(runtime.GetNodeId()));
        const auto edge = runtime.AllocateEdgeActor();
        NActors::TBlockEvents<TSchemeBoardEvents::TEvNotifyDelete> missing(runtime, [&](const auto& ev) {
            return ev->Recipient == registry && ev->Get()->Strong && ev->Get()->Path == "/Root/.metadata/workload_manager/pools";
        });
        runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
        runtime.WaitFor("missing directory", [&] {
            return !missing.empty();
        }, FUTURE_WAIT_TIMEOUT);
        missing.Stop().Unblock();

        NActors::TBlockEvents<NKqp::NScheduler::TEvAddPool> registrations(runtime, [&](const auto& ev) {
            return ev->Sender == registry && ev->Get()->PoolId == "first_pool";
        });
        server.Ddl("CREATE RESOURCE POOL first_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20);");
        runtime.WaitFor("first pool registration", [&] {
            return !registrations.empty();
        }, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(registrations.front()->Get()->Params.TotalCpuLimitPercentPerNode, 20);
    }

    Y_UNIT_TEST(ShouldDiscoverAllExistingPoolsOnDemand) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        server.Ddl("CREATE RESOURCE POOL first_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20);");
        server.Ddl("CREATE RESOURCE POOL second_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=30);");
        const auto registry = runtime.GetLocalServiceId(MakeResourcePoolRegistryId(runtime.GetNodeId()));
        const auto edge = runtime.AllocateEdgeActor();
        NActors::TBlockEvents<NKqp::NScheduler::TEvAddPool> registrations(runtime, [&](const auto& ev) {
            return ev->Sender == registry && (ev->Get()->PoolId == "first_pool" || ev->Get()->PoolId == "second_pool");
        });
        runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
        runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
        runtime.WaitFor("both pool registrations", [&] {
            return registrations.size() >= 2;
        }, FUTURE_WAIT_TIMEOUT);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_VALUES_EQUAL(registrations.size(), 2);
        UNIT_ASSERT(registrations.front()->Get()->PoolId != registrations.back()->Get()->PoolId);
    }

    Y_UNIT_TEST(ShouldDeferTrackingWhenResourcePoolsAreDisabled) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        server.Ddl("CREATE RESOURCE POOL deferred_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=25);");
        const auto registry = runtime.GetLocalServiceId(MakeResourcePoolRegistryId(runtime.GetNodeId()));
        const auto edge = runtime.AllocateEdgeActor();
        server.SetEnabled(false);
        NActors::TBlockEvents<NKqp::NScheduler::TEvAddPool> registrations(runtime, [&](const auto& ev) {
            return ev->Sender == registry && ev->Get()->PoolId == "deferred_pool";
        });
        runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
        runtime.Send(registry, edge, new TEvSubscribeOnPoolChanges("/Root", "deferred_pool"));
        auto update = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(update && !update->Get()->Config);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(registrations.empty());

        server.SetEnabled(true);
        runtime.WaitFor("deferred pool registration", [&] {
            return !registrations.empty();
        }, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(registrations.front()->Get()->Params.TotalCpuLimitPercentPerNode, 25);
    }

    Y_UNIT_TEST(ShouldRestoreSchedulerQuotaWhenPoolUpdateArrivesWhileDisabled) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        const auto registry = runtime.GetLocalServiceId(MakeResourcePoolRegistryId(runtime.GetNodeId()));
        const auto scheduler = runtime.GetAppData().KqpComputeScheduler;
        UNIT_ASSERT(scheduler);
        const auto edge = runtime.AllocateEdgeActor();
        const TString poolId = "restore_pool";
        server.Ddl("CREATE RESOURCE POOL restore_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=25);");
        NActors::TBlockEvents<TSchemeBoardEvents::TEvNotifyUpdate> updates(runtime, [&](const auto& ev) {
            return ev->Recipient == registry && ev->Get()->Path == "/Root/.metadata/workload_manager/pools/restore_pool";
        });
        runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
        runtime.WaitFor("initial pool update", [&] {
            return !updates.empty();
        }, FUTURE_WAIT_TIMEOUT);

        server.SetEnabled(false);
        updates.Stop().Unblock();
        auto readLimit = [&]() -> std::optional<TDuration> {
            const auto tree = scheduler->GetStaticTree();
            const auto* db = tree->GetDatabase("/Root");
            if (const auto* pool = db ? db->GetPool(poolId) : nullptr) {
                return pool->GetReadLimit();
            }
            return std::nullopt;
        };
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(!readLimit());

        // Re-enable without another TrackDatabase, including after a fully registered pool was removed.
        for (size_t i = 0; i < 2; ++i) {
            server.SetEnabled(true);
            runtime.WaitFor("restored read quota", [&] {
                return readLimit() == TDuration::MilliSeconds(250);
            }, FUTURE_WAIT_TIMEOUT);
            server.SetEnabled(false);
            runtime.WaitFor("removed pool", [&] {
                return !readLimit();
            }, FUTURE_WAIT_TIMEOUT);
        }
    }

    Y_UNIT_TEST(ShouldTrackDatabaseOnPoolSubscription) {
        auto ydb = TYdbSetupSettings().Create();
        auto& runtime = *ydb->GetRuntime();
        const auto registry = MakeResourcePoolRegistryId(runtime.GetNodeId(0));
        const auto edge = runtime.AllocateEdgeActor();
        auto subscribe = [&] {
            runtime.Send(registry, edge, new TEvSubscribeOnPoolChanges("/Root", "ordinary_pool"));
            return runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        };
        auto missing = subscribe();
        UNIT_ASSERT(missing && !missing->Get()->Config);
        ydb->ExecuteSchemeQuery("CREATE RESOURCE POOL ordinary_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20);");
        auto created = subscribe();
        UNIT_ASSERT(created && created->Get()->Config);
        UNIT_ASSERT_VALUES_EQUAL(created->Get()->Config->TotalCpuLimitPercentPerNode, 20);
        ydb->ExecuteSchemeQuery("DROP RESOURCE POOL ordinary_pool;");
        auto removed = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(removed && !removed->Get()->Config);
    }

    Y_UNIT_TEST(ShouldRetryRegistrationUntilSchedulerStarts) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        const auto registry = runtime.GetLocalServiceId(MakeResourcePoolRegistryId(runtime.GetNodeId()));
        const auto scheduler = NKqp::MakeKqpSchedulerServiceId(runtime.GetNodeId());
        const auto edge = runtime.AllocateEdgeActor();
        runtime.EnableScheduleForActor(registry);
        server.Ddl("CREATE RESOURCE POOL retry_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20);");
        server.Ddl("CREATE RESOURCE POOL removed_pool WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=10);");

        NActors::TBlockEvents<TEvents::TEvWakeup> retries(runtime, [&](const auto& ev) {
            return ev->Recipient == registry;
        });
        auto* system = runtime.GetActorSystem(0);
        const auto original = system->RegisterLocalService(scheduler, {});
        UNIT_ASSERT(original);
        for (const auto* poolId : { "retry_pool", "removed_pool" }) {
            runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
            runtime.Send(registry, edge, new TEvSubscribeOnPoolChanges("/Root", poolId));
            auto info = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(info && info->Get()->Config);
        }
        runtime.WaitFor("registry retry", [&] {
            return !retries.empty();
        }, FUTURE_WAIT_TIMEOUT);
        retries.Unblock();
        runtime.WaitFor("second retry", [&] {
            return !retries.empty();
        }, FUTURE_WAIT_TIMEOUT);
        system->RegisterLocalService(scheduler, original);

        server.Ddl("ALTER RESOURCE POOL retry_pool SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=30);");
        auto altered = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(altered && altered->Get()->Config);
        server.Ddl("DROP RESOURCE POOL removed_pool;");
        auto removed = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(removed && !removed->Get()->Config);

        NActors::TBlockEvents<NKqp::NScheduler::TEvAddPool> registrations(runtime, [&](const auto& ev) {
            return ev->Sender == registry;
        });
        UNIT_ASSERT_VALUES_EQUAL(retries.size(), 1);
        retries.Unblock();
        runtime.WaitFor("pool registration", [&] {
            return !registrations.empty();
        }, FUTURE_WAIT_TIMEOUT);
        runtime.SimulateSleep(TDuration::Seconds(6));
        UNIT_ASSERT(retries.empty());
        UNIT_ASSERT_VALUES_EQUAL(registrations.size(), 1);
        const auto& pool = *registrations.front()->Get();
        UNIT_ASSERT_VALUES_EQUAL(pool.PoolId, "retry_pool");
        UNIT_ASSERT_VALUES_EQUAL(pool.Params.TotalCpuLimitPercentPerNode, 30);
    }

    Y_UNIT_TEST_TWIN(ShouldHandleDeletionAfterPoolRecreation, MissedGeneration) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        const auto registry = runtime.GetLocalServiceId(MakeResourcePoolRegistryId(runtime.GetNodeId()));
        const auto edge = runtime.AllocateEdgeActor();
        auto expectLimit = [&](double limit) {
            auto update = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(update && update->Get()->Config);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->Config->TotalCpuLimitPercentPerNode, limit);
        };
        server.Ddl("CREATE RESOURCE POOL generations WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20);");
        runtime.Send(registry, edge, new TEvSubscribeOnPoolChanges("/Root", "generations"));
        expectLimit(20);

        const TString path = "/Root/.metadata/workload_manager/pools/generations";
        auto forPool = [&](const auto& ev) {
            return ev->Recipient == registry && ev->Get()->Path == path;
        };
        NActors::TBlockEvents<TSchemeBoardEvents::TEvNotifyDelete> deletes(runtime, forPool);
        NActors::TBlockEvents<TSchemeBoardEvents::TEvNotifyUpdate> updates(runtime, forPool);
        server.Ddl("DROP RESOURCE POOL generations;");
        runtime.WaitFor("first deletion", [&] {
            return !deletes.empty();
        }, FUTURE_WAIT_TIMEOUT);
        server.Ddl("CREATE RESOURCE POOL generations WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=30);");
        runtime.WaitFor("new generation", [&] {
            return !updates.empty();
        }, FUTURE_WAIT_TIMEOUT);
        const auto watcher = updates.front()->Sender;
        const auto pathId = updates.front()->Get()->PathId;
        UNIT_ASSERT(pathId);
        UNIT_ASSERT(deletes.front()->Get()->PathId.LocalPathId < pathId.LocalPathId);

        if (MissedGeneration) {
            // Simulate reconnecting after DROP, CREATE and DROP. Only the final deletion arrives.
            deletes.clear();
        } else {
            updates.Stop().Unblock();
            expectLimit(30);
            // The old deletion must be ignored. A different owner must trigger a fresh lookup
            // without notifying the subscriber that the pool has been removed.
            deletes.Stop().Unblock();
            const TPathId foreignId(pathId.OwnerId + 1, pathId.LocalPathId);
            runtime.Send(registry, watcher, new TSchemeBoardEvents::TEvNotifyDelete(path, foreignId, true));
            expectLimit(30);
        }
        server.Ddl("DROP RESOURCE POOL generations;");
        if (MissedGeneration) {
            runtime.WaitFor("final deletion", [&] {
                return !deletes.empty();
            }, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT_VALUES_EQUAL(deletes.front()->Get()->PathId, pathId);
            deletes.Stop().Unblock();
        }
        auto removed = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(removed && !removed->Get()->Config);
    }

    Y_UNIT_TEST(ShouldHandleDatabaseRecreationWithoutDeleteNotification) {
        TRegistryServer server;
        auto& runtime = server.Runtime();
        const auto registry = runtime.Register(CreateResourcePoolRegistryActor());
        const auto edge = runtime.AllocateEdgeActor();
        server.Ddl("CREATE RESOURCE POOL generations WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=20);");

        using TUpdate = TSchemeBoardEvents::TEvNotifyUpdate;
        NActors::TBlockEvents<TUpdate> updates(runtime, [&](const auto& ev) {
            return ev->Recipient == registry && ev->Get()->Path != "/Root/.metadata/workload_manager/pools";
        });
        NActors::TBlockEvents<NKqp::NScheduler::TEvAddPool> registrations(runtime, [&](const auto& ev) {
            return ev->Sender == registry;
        });
        runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
        runtime.Send(registry, edge, new TEvSubscribeOnPoolChanges("/Root", "generations"));
        runtime.WaitFor("database description", [&] {
            return !updates.empty();
        }, FUTURE_WAIT_TIMEOUT);
        const auto watcher = updates.front()->Sender;
        auto current = updates.front()->Get()->DescribeSchemeResult;
        // First expose a different database at the same path. Its pool watcher
        // must reject the current database's pool even if that update arrives first.
        auto* domain = updates.front()->Get()->DescribeSchemeResult.MutablePathDescription()->MutableDomainDescription();
        domain->MutableDomainKey()->SetPathId(42);
        domain->MutableResourcesDomainKey()->SetPathId(42);
        updates.Unblock(1);
        runtime.WaitFor("pool description", [&] {
            return !updates.empty();
        }, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(updates.front()->Get()->DescribeSchemeResult.GetPathDescription().HasResourcePoolDescription());
        updates.Stop().Unblock();

        runtime.Send(registry, watcher, new TUpdate("/Root", std::move(current)));
        auto dropped = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(dropped && !dropped->Get()->Config);
        UNIT_ASSERT(registrations.empty());
        runtime.Send(registry, edge, new TEvTrackDatabase("/Root"));
        runtime.WaitFor("registration after generation change", [&] {
            return !registrations.empty();
        }, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL(registrations.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(registrations.front()->Get()->PoolId, "generations");
    }

    Y_UNIT_TEST(ShouldIgnorePoolsFromAnotherServerlessGeneration) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).Create();
        auto& runtime = *ydb->GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        const auto registry = MakeResourcePoolRegistryId(runtime.GetNodeId(0));
        const auto database = ydb->GetSettings().GetServerlessTenantName();
        runtime.Register(CreateDatabaseFetcherActor(edge, database));
        auto info = runtime.GrabEdgeEvent<TEvFetchDatabaseResponse>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(info && info->Get()->Serverless);
        const auto& id = info->Get()->PathId;
        const TString oldId = TStringBuilder() << id.OwnerId << ":" << (id.LocalPathId - 1) << ":" << database;
        ydb->CreateResourcePool(info->Get()->DatabaseId, "serverless_pool", {});

        auto subscribe = [&](const TString& databaseId) {
            runtime.Send(registry, edge, new TEvSubscribeOnPoolChanges(databaseId, "serverless_pool"));
            return runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edge, FUTURE_WAIT_TIMEOUT);
        };
        runtime.Send(registry, edge, new TEvTrackDatabase(oldId));
        auto stale = subscribe(oldId);
        UNIT_ASSERT(stale && !stale->Get()->Config);
        const auto scheduler = NKqp::MakeKqpSchedulerServiceId(runtime.GetNodeId(0));
        const auto original = runtime.GetLocalServiceId(scheduler);
        runtime.RegisterService(scheduler, runtime.Register(new TSchedulerProbe(original, edge, runtime.GetLocalServiceId(registry))));
        runtime.Send(registry, edge, new TEvTrackDatabase(info->Get()->DatabaseId));
        auto added = runtime.GrabEdgeEvent<NKqp::NScheduler::TEvAddPool>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(added);
        UNIT_ASSERT_VALUES_EQUAL(added->Get()->DatabaseId, info->Get()->DatabaseId);
        UNIT_ASSERT_VALUES_EQUAL(added->Get()->PoolId, "serverless_pool");
        runtime.RegisterService(scheduler, original);
        auto current = subscribe(info->Get()->DatabaseId);
        UNIT_ASSERT(current && current->Get()->Config);
    }

    Y_UNIT_TEST(ShouldRegisterRecreatedTenantOnNextRequest) {
        const TString unitKind = "test-recreated-db";
        const TString database = "/Root/test-recreated-db";
        auto ydb = TYdbSetupSettings()
                       .NodeCount(1)
                       .CreateSampleTenants(false)
                       .EnableResourcePools(true)
                       .EnableStreamingQueries(false)
                       .CreateSamplePool(false)
                       .Create([&](Tests::TServerSettings& settings) {
                           settings.SetDynamicNodeCount(1).AddStoragePool(unitKind, TStringBuilder() << database << ":" << unitKind);
                       });
        auto& runtime = *ydb->GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        // Keep the registry on the static node across tenant deletion and recreation.
        const auto registry = runtime.Register(CreateResourcePoolRegistryActor());
        const auto scheduler = NKqp::MakeKqpSchedulerServiceId(runtime.GetNodeId(0));
        const auto original = runtime.GetLocalServiceId(scheduler);
        runtime.RegisterService(scheduler, runtime.Register(new TSchedulerProbe(original, edge, registry)));
        auto expectRegistration = [&](double limit) {
            auto added = runtime.GrabEdgeEvent<NKqp::NScheduler::TEvAddPool>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(added);
            UNIT_ASSERT_VALUES_EQUAL(added->Get()->DatabaseId, database);
            UNIT_ASSERT_VALUES_EQUAL(added->Get()->PoolId, "my_pool");
            UNIT_ASSERT_VALUES_EQUAL(added->Get()->Params.TotalCpuLimitPercentPerNode, limit);
        };

        ydb->CreateDedicatedTenant(database, unitKind);
        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = 20;
        ydb->CreateResourcePool(database, "my_pool", settings);
        runtime.Send(registry, edge, new TEvTrackDatabase(database));
        expectRegistration(20);

        const auto subscriber = runtime.AllocateEdgeActor();
        runtime.Send(registry, subscriber, new TEvSubscribeOnPoolChanges(database, "my_pool"));
        auto created = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(created && created->Get()->Config);
        ydb->DropDedicatedTenant(database);
        auto dropped = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(dropped && !dropped->Get()->Config);
        runtime.Send(registry, subscriber, new TEvSubscribeOnPoolChanges(database, "my_pool"));
        auto confirmed = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(confirmed && !confirmed->Get()->Config);

        ydb->CreateDedicatedTenant(database, unitKind);
        settings.TotalCpuLimitPercentPerNode = 35;
        ydb->CreateResourcePool(database, "my_pool", settings);
        runtime.Send(registry, edge, new TEvTrackDatabase(database));
        expectRegistration(35);

        runtime.RegisterService(scheduler, original);
        runtime.Send(registry, edge, new TEvents::TEvPoison);
    }
}

}   // namespace NKikimr::NWorkloadManager
