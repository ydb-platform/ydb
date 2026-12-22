#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/grpc_services/local_rpc/local_rpc.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/scheme_board/events.h>

#include <ydb/public/api/grpc/ydb_scripting_v1.grpc.pb.h>
#include <ydb/services/workload_manager/actors/actors.h>
#include <ydb/services/workload_manager/actors/resource_pool_registry.h>
#include <ydb/services/workload_manager/service/service.h>
#include <ydb/services/workload_manager/service/workload_service_impl.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NWorkloadManager;

TEvPrivate::TEvFetchPoolResponse::TPtr FetchPool(
    TIntrusivePtr<IYdbSetup> ydb, const TString& poolId = "", const TString& userSID = "user@" BUILTIN_SYSTEM_DOMAIN) {
    const auto& settings = ydb->GetSettings();
    auto runtime = ydb->GetRuntime();
    const auto& edgeActor = runtime->AllocateEdgeActor();

    auto userToken = MakeIntrusive<NACLib::TUserToken>(userSID, TVector<NACLib::TSID>{});
    userToken->SaveSerializationInfo();
    runtime->Register(CreatePoolFetcherActor(
        edgeActor, settings.DomainName_, poolId ? poolId : settings.PoolId_, userToken, NKikimrConfig::TWorkloadManagerConfig{}));
    return runtime->GrabEdgeEvent<TEvPrivate::TEvFetchPoolResponse>(edgeActor, FUTURE_WAIT_TIMEOUT);
}

TEvPrivate::TEvCpuLoadResponse::TPtr FetchCpuInfo(TIntrusivePtr<IYdbSetup> ydb) {
    auto runtime = ydb->GetRuntime();
    const auto& edgeActor = runtime->AllocateEdgeActor();

    runtime->Register(CreateCpuLoadFetcherActor(edgeActor));
    return runtime->GrabEdgeEvent<TEvPrivate::TEvCpuLoadResponse>(edgeActor, FUTURE_WAIT_TIMEOUT);
}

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

class TDatabaseWatchProbe: public TActor<TDatabaseWatchProbe> {
public:
    TDatabaseWatchProbe(TActorId cache, TActorId registry, TActorId edge)
        : TActor(&TThis::StateWork)
        , Cache(cache)
        , Registry(registry)
        , Edge(edge)
    {
    }

private:
    STFUNC(StateWork) {
        if (ev->Sender == Registry) {
            switch (ev->GetTypeRewrite()) {
                case TEvTxProxySchemeCache::EvWatchPathId: {
                    const auto* msg = ev->Get<TEvTxProxySchemeCache::TEvWatchPathId>();
                    Send(Edge, new TEvTxProxySchemeCache::TEvWatchPathId(msg->PathId, msg->Key));
                    break;
                }
                case TEvTxProxySchemeCache::EvWatchRemove:
                    Send(Edge, new TEvTxProxySchemeCache::TEvWatchRemove(ev->Get<TEvTxProxySchemeCache::TEvWatchRemove>()->Key));
                    break;
            }
        }
        Send(ev->Forward(Cache));
    }

    const TActorId Cache;
    const TActorId Registry;
    const TActorId Edge;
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

}   // anonymous namespace

Y_UNIT_TEST_SUITE(KqpWorkloadServiceActors) {
    Y_UNIT_TEST(TrackPoolRegistersCreatedAndRecreatedPool) {
        auto ydb = TYdbSetupSettings().NodeCount(1).Create();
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
        runtime.Send(registry, edge, new TEvTrackPool(databaseId, poolId));
        runtime.Send(registry, edge, new TEvTrackPool(databaseId, poolId));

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
            TSampleQueries::CheckSuccess(ydb->ExecuteQuery(
                TStringBuilder() << "CREATE RESOURCE POOL registry_test WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=" << cpuLimit << ");"));
            auto event = runtime.GrabEdgeEvent<NKqp::NScheduler::TEvAddPool>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(event);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->DatabaseId, databaseId);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->PoolId, poolId);
            UNIT_ASSERT_VALUES_EQUAL(event->Get()->Params.TotalCpuLimitPercentPerNode, cpuLimit);
            expectReadLimit(TDuration::MilliSeconds(cpuLimit * 10));
            ydb->ExecuteSchemeQuery("ALTER RESOURCE POOL registry_test SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=25);");
            expectReadLimit(TDuration::MilliSeconds(250));
            TSampleQueries::CheckSuccess(ydb->ExecuteQuery("DROP RESOURCE POOL registry_test;"));
            expectReadLimit(std::nullopt);
        }
        runtime.RegisterService(scheduler, original);
    }

    Y_UNIT_TEST(RegistrySubscriptionWithoutTracking) {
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

    Y_UNIT_TEST(RegistryRetriesUntilSchedulerStarts) {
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
            runtime.Send(registry, edge, new TEvTrackPool("/Root", poolId));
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

    Y_UNIT_TEST_TWIN(RegistryDeletionAfterRecreation, MissedGeneration) {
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

    Y_UNIT_TEST(TrackPoolAfterTenantRecreation) {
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
        const auto registry = runtime.Register(CreateResourcePoolRegistry());
        const auto cache = runtime.GetLocalServiceId(MakeSchemeCacheID());
        runtime.RegisterService(MakeSchemeCacheID(), runtime.Register(new TDatabaseWatchProbe(cache, registry, edge)));

        ydb->CreateDedicatedTenant(database, unitKind);
        ydb->CreateResourcePool(database, "my_pool", {});
        runtime.Send(registry, edge, new TEvTrackPool(database, "my_pool"));
        auto first = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvWatchPathId>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(first);

        const auto subscriber = runtime.AllocateEdgeActor();
        runtime.Send(registry, subscriber, new TEvSubscribeOnPoolChanges(database, "my_pool"));
        auto created = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(created && created->Get()->Config);
        ydb->DropDedicatedTenant(database);
        auto removed = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvWatchRemove>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(removed);
        UNIT_ASSERT_VALUES_EQUAL(removed->Get()->Key, first->Get()->Key);
        auto dropped = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(dropped && !dropped->Get()->Config);
        runtime.Send(registry, subscriber, new TEvSubscribeOnPoolChanges(database, "my_pool"));
        auto confirmed = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(confirmed && !confirmed->Get()->Config);

        ydb->CreateDedicatedTenant(database, unitKind);
        runtime.Send(registry, edge, new TEvTrackPool(database, "my_pool"));
        auto second = runtime.GrabEdgeEvent<TEvTxProxySchemeCache::TEvWatchPathId>(edge, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(second);
        UNIT_ASSERT_UNEQUAL(second->Get()->PathId, first->Get()->PathId);
        UNIT_ASSERT_UNEQUAL(second->Get()->Key, first->Get()->Key);

        runtime.RegisterService(MakeSchemeCacheID(), cache);
        runtime.Send(registry, edge, new TEvents::TEvPoison);
    }

    Y_UNIT_TEST(TestPoolFetcher) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).QueueSize(2).QueryCancelAfter(TDuration::Seconds(10)).Create();

        const auto& response = FetchPool(ydb);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());

        const auto& poolConfig = response->Get()->PoolConfig;
        const auto& settings = ydb->GetSettings();
        UNIT_ASSERT_VALUES_EQUAL(poolConfig.ConcurrentQueryLimit, settings.ConcurrentQueryLimit_);
        UNIT_ASSERT_VALUES_EQUAL(poolConfig.QueueSize, settings.QueueSize_);
        UNIT_ASSERT_VALUES_EQUAL(poolConfig.QueryCancelAfter, settings.QueryCancelAfter_);
    }

    Y_UNIT_TEST(TestPoolFetcherAclValidation) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& userSID = "user@test";
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(TStringBuilder() << R"(
            GRANT DESCRIBE SCHEMA ON `/Root/.metadata/workload_manager/pools/)"
                                                                        << ydb->GetSettings().PoolId_ << "` TO `" << userSID << "`;"));
        ydb->WaitPoolAccess(userSID, NACLib::EAccessRights::DescribeSchema);

        auto failedResponse = FetchPool(ydb, ydb->GetSettings().PoolId_, userSID);
        UNIT_ASSERT_VALUES_EQUAL_C(failedResponse->Get()->Status, Ydb::StatusIds::UNAUTHORIZED, failedResponse->Get()->Issues.ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(failedResponse->Get()->Issues.ToString(),
            TStringBuilder() << "You do not have permission to use resource pool \"" << ydb->GetSettings().PoolId_ << "\".");

        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(TStringBuilder() << R"(
            GRANT SELECT ROW ON `/Root/.metadata/workload_manager/pools/)"
                                                                        << ydb->GetSettings().PoolId_ << "` TO `" << userSID << "`;"));
        ydb->WaitPoolAccess(userSID, NACLib::EAccessRights::SelectRow);

        auto successResponse = FetchPool(ydb, ydb->GetSettings().PoolId_, userSID);
        UNIT_ASSERT_VALUES_EQUAL_C(successResponse->Get()->Status, Ydb::StatusIds::SUCCESS, successResponse->Get()->Issues.ToOneLineString());
    }

    Y_UNIT_TEST(TestPoolFetcherNotExistingPool) {
        auto ydb = TYdbSetupSettings().Create();

        auto response = FetchPool(ydb, "another_pool_id");
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::NOT_FOUND, response->Get()->Issues.ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(),
            R"(Resource pool "another_pool_id" does not exist or you do not have permission to describe it.)");
    }

    Y_UNIT_TEST(TestCreateDefaultPool) {
        auto ydb = TYdbSetupSettings().Create();

        const TString path = TStringBuilder() << ".metadata/workload_manager/pools/" << NResourcePool::DEFAULT_POOL_ID;
        auto response = ydb->Navigate(path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        UNIT_ASSERT_VALUES_EQUAL(response->ErrorCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(response->ResultSet.at(0).Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown);

        // Create default pool
        TSampleQueries::TSelect42::CheckResult(
            ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID)));

        // Check that default pool created
        response = ydb->Navigate(path, NSchemeCache::TSchemeCacheNavigate::EOp::OpUnknown);
        UNIT_ASSERT_VALUES_EQUAL(response->ResultSet.at(0).Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindResourcePool);
    }

    Y_UNIT_TEST(TestDefaultPoolUsePermissions) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& userSID = "user@test";
        ydb->GetRuntime()->GetAppData().DefaultUserSIDs.emplace_back(userSID);

        // Create default pool
        auto settings = TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID);
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings));

        // Check default pool access
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings.UserSID(userSID)));
        TSampleQueries::TSelect42::CheckResult(
            ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings.UserSID(ydb->GetRuntime()->GetAppData().AllAuthenticatedUsers)));
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings.UserSID(BUILTIN_ACL_ROOT)));
    }

    Y_UNIT_TEST(TestDefaultPoolAdminPermissions) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& userSID = "user@test";
        ydb->GetRuntime()->GetAppData().AdministrationAllowedSIDs.emplace_back(userSID);

        // Create default pool
        auto settings = TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID);
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings));

        // Check default pool access
        settings.UserSID(userSID);
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings));

        // Check alter access
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL )" << NResourcePool::DEFAULT_POOL_ID << R"( SET (
                TOTAL_CPU_LIMIT_PERCENT_PER_NODE=10
            );
        )", settings));

        // Check drop access
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL )" << NResourcePool::DEFAULT_POOL_ID << ";", settings));
    }

    Y_UNIT_TEST(TestCpuLoadActor) {
        const ui32 nodeCount = 5;
        auto ydb = TYdbSetupSettings().NodeCount(nodeCount).Create();

        auto response = FetchCpuInfo(ydb);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::NOT_FOUND, response->Get()->Issues.ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(response->Get()->Issues.ToString(), "Cpu info not found");

        const double usage = 0.25;
        const ui32 threads = 2;
        for (size_t nodeIndex = 0; nodeIndex < nodeCount; ++nodeIndex) {
            ydb->UpdateNodeCpuInfo(usage, threads, nodeIndex);
        }

        response = FetchCpuInfo(ydb);
        UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->CpuNumber, threads * nodeCount);
        UNIT_ASSERT_DOUBLES_EQUAL(response->Get()->InstantLoad, usage, 0.01);
    }
}

Y_UNIT_TEST_SUITE(KqpWorkloadServiceSubscriptions) {
    struct TSubscriptionFixture {
        TTestBasicRuntime Runtime;
        bool EnabledResourcePoolsOnServerless = false;
        NKikimrConfig::TWorkloadManagerConfig WorkloadManagerConfig;
        TDatabaseState Database{
            .SelfId = {},
            .EnabledResourcePoolsOnServerless = EnabledResourcePoolsOnServerless,
            .WorkloadManagerConfig = WorkloadManagerConfig,
        };
        const TString DatabaseId = "/Root";
        const TString PoolId = "test_pool";
        TActorId PoolHandler;

        TSubscriptionFixture() {
            Runtime.Initialize(TAppPrepare().Unwrap());
            Database.SelfId = Runtime.AllocateEdgeActor();
            Runtime.EnableScheduleForActor(Database.SelfId);
            Runtime.RegisterService(MakeSchemeCacheID(), Runtime.AllocateEdgeActor());
            PoolHandler = Runtime.AllocateEdgeActor();
        }

        TActorId Subscribe() {
            const auto subscriber = Runtime.AllocateEdgeActor();
            Runtime.Send(Database.SelfId, subscriber, new TEvSubscribeOnPoolChanges(DatabaseId, PoolId));
            auto ev = Runtime.GrabEdgeEvent<TEvSubscribeOnPoolChanges>(Database.SelfId, FUTURE_WAIT_TIMEOUT);
            Runtime.RunCall([&] {
                Database.DoSubscribeRequest(std::move(ev));
                return true;
            });
            return subscriber;
        }

        TActorId Fetcher() const {
            return Database.PendingSubscriptions.at(PoolId).Fetcher;
        }

        void Reply(Ydb::StatusIds::StatusCode status, TActorId fetcher = {}) {
            Runtime.Send(Database.SelfId, fetcher ? fetcher : Fetcher(),
                new TEvPrivate::TEvFetchPoolResponse(status, DatabaseId, PoolId, {}, TPathId(1, 42), {}));
            auto ev = Runtime.GrabEdgeEvent<TEvPrivate::TEvFetchPoolResponse>(Database.SelfId, FUTURE_WAIT_TIMEOUT);
            Runtime.RunCall([&] {
                Database.UpdatePoolInfo(ev, status == Ydb::StatusIds::SUCCESS ? PoolHandler : TActorId{});
                return true;
            });
        }

        TEvPrivate::TEvRetryPoolSubscription::TPtr Retry() {
            auto ev = Runtime.GrabEdgeEvent<TEvPrivate::TEvRetryPoolSubscription>(Database.SelfId, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(ev);
            Runtime.RunCall([&] {
                Database.RetryPoolSubscription(*ev->Get());
                return true;
            });
            return ev;
        }
    };

    Y_UNIT_TEST(TestResourcePoolSubscriptionRetriesFetchErrors) {
        TSubscriptionFixture fixture;
        auto rejectRemoval = fixture.Runtime.AddObserver<TEvUpdatePoolInfo>([](auto&) {
            UNIT_FAIL("A fetch error must not notify subscribers that the pool was removed");
        });
        const auto firstSubscriber = fixture.Subscribe();
        const auto firstFetcher = fixture.Fetcher();
        fixture.Reply(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Database.PendingSubscriptions.size(), 1);

        // A subscriber arriving during backoff joins the same fetch.
        const auto secondSubscriber = fixture.Subscribe();
        UNIT_ASSERT_VALUES_EQUAL(fixture.Fetcher(), firstFetcher);
        fixture.Retry();
        UNIT_ASSERT(fixture.Fetcher() != firstFetcher);

        for (const auto status : { Ydb::StatusIds::INTERNAL_ERROR, Ydb::StatusIds::UNAUTHORIZED, Ydb::StatusIds::BAD_REQUEST }) {
            const auto fetcher = fixture.Fetcher();
            fixture.Reply(status);
            UNIT_ASSERT_VALUES_EQUAL(fixture.Database.PendingSubscriptions.size(), 1);
            fixture.Retry();
            UNIT_ASSERT(fixture.Fetcher() != fetcher);
        }

        fixture.Reply(Ydb::StatusIds::SUCCESS);
        auto update = fixture.Runtime.GrabEdgeEvent<TEvPrivate::TEvUpdatePoolSubscription>(fixture.PoolHandler, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(update);
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->PathId, TPathId(1, 42));
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->Subscribers.size(), 2);
        UNIT_ASSERT(update->Get()->Subscribers.contains(firstSubscriber));
        UNIT_ASSERT(update->Get()->Subscribers.contains(secondSubscriber));
        UNIT_ASSERT(fixture.Database.PendingSubscriptions.empty());
    }

    Y_UNIT_TEST(TestResourcePoolSubscriptionNotFoundAfterFetchError) {
        TSubscriptionFixture fixture;
        const auto subscriber = fixture.Subscribe();
        fixture.Reply(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Database.PendingSubscriptions.size(), 1);
        fixture.Retry();
        fixture.Reply(Ydb::StatusIds::NOT_FOUND);

        auto update = fixture.Runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(update);
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->DatabaseId, fixture.DatabaseId);
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->PoolId, fixture.PoolId);
        UNIT_ASSERT(!update->Get()->Config);
        UNIT_ASSERT(!update->Get()->SecurityObject);
        UNIT_ASSERT(fixture.Database.PendingSubscriptions.empty());
    }

    Y_UNIT_TEST(TestResourcePoolSubscriptionIgnoresStaleFetchAndRetry) {
        TSubscriptionFixture fixture;
        fixture.Subscribe();
        const auto oldFetcher = fixture.Fetcher();
        fixture.Reply(Ydb::StatusIds::UNAVAILABLE);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Database.PendingSubscriptions.size(), 1);
        auto retry = fixture.Retry();
        fixture.Reply(Ydb::StatusIds::NOT_FOUND);

        const auto subscriber = fixture.Subscribe();
        const auto newFetcher = fixture.Fetcher();
        fixture.Runtime.RunCall([&] {
            fixture.Database.RetryPoolSubscription(*retry->Get());
            return true;
        });
        fixture.Reply(Ydb::StatusIds::NOT_FOUND, oldFetcher);
        UNIT_ASSERT_VALUES_EQUAL(fixture.Fetcher(), newFetcher);

        fixture.Reply(Ydb::StatusIds::SUCCESS);
        auto update = fixture.Runtime.GrabEdgeEvent<TEvPrivate::TEvUpdatePoolSubscription>(fixture.PoolHandler, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT(update);
        UNIT_ASSERT_VALUES_EQUAL(update->Get()->Subscribers.size(), 1);
        UNIT_ASSERT(update->Get()->Subscribers.contains(subscriber));
    }

    TActorId SubscribeOnPool(TIntrusivePtr<IYdbSetup> ydb) {
        const auto& settings = ydb->GetSettings();
        auto& runtime = *ydb->GetRuntime();
        const auto& edgeActor = runtime.AllocateEdgeActor();

        runtime.Send(MakeServiceId(runtime.GetNodeId()), edgeActor, new TEvSubscribeOnPoolChanges(settings.DomainName_, settings.PoolId_));
        const auto& response = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edgeActor, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_C(response, "Subscription update not found");

        const auto& config = response->Get()->Config;
        UNIT_ASSERT_C(config, "Pool config not found");
        UNIT_ASSERT_C(*config == settings.GetDefaultPoolSettings(), "Unexpected pool config");

        const auto& securityObject = response->Get()->SecurityObject;
        UNIT_ASSERT_C(securityObject, "Security object not found");
        UNIT_ASSERT_VALUES_EQUAL_C(securityObject->GetOwnerSID(), BUILTIN_ACL_ROOT, "Unexpected owner user SID");

        return edgeActor;
    }

    Y_UNIT_TEST(TestResourcePoolSubscription) {
        auto ydb = TYdbSetupSettings()
                       .QueueSize(10)
                       .ConcurrentQueryLimit(5)
                       .QueryCancelAfter(TDuration::Seconds(42))
                       .DatabaseLoadCpuThreshold(30.0)
                       .Create();

        SubscribeOnPool(ydb);
    }

    Y_UNIT_TEST(TestResourcePoolSubscriptionAfterAlter) {
        auto ydb = TYdbSetupSettings().Create();

        const auto& subscriber = SubscribeOnPool(ydb);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL )" << ydb->GetSettings().PoolId_
                                                 << R"( SET (
                CONCURRENT_QUERY_LIMIT=42
            );
        )");

        const auto& response = ydb->GetRuntime()->GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_C(response, "Subscription update not found");

        const auto& config = response->Get()->Config;
        UNIT_ASSERT_C(config, "Pool config not found");
        UNIT_ASSERT_VALUES_EQUAL(config->ConcurrentQueryLimit, 42);
    }

    Y_UNIT_TEST(TestResourcePoolSubscriptionAfterAclChange) {
        auto ydb = TYdbSetupSettings().Create();

        const auto& subscriber = SubscribeOnPool(ydb);

        const TString& userSID = "test@user";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            GRANT ALL ON `/Root/.metadata/workload_manager/pools/)"
                                                 << ydb->GetSettings().PoolId_ << R"(` TO `)" << userSID << R"(`;
        )");

        const auto& response = ydb->GetRuntime()->GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_C(response, "Subscription update not found");

        const auto& securityObject = response->Get()->SecurityObject;
        UNIT_ASSERT_C(securityObject, "Security object not found");

        NACLib::TUserToken token("", userSID, {});
        UNIT_ASSERT_C(securityObject->CheckAccess(NACLib::GenericFull, token),
            TStringBuilder() << "Unexpected pool access rights: " << securityObject->ToString());
    }

    Y_UNIT_TEST(TestResourcePoolSubscriptionAfterDrop) {
        auto ydb = TYdbSetupSettings().Create();

        const auto& subscriber = SubscribeOnPool(ydb);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL )" << ydb->GetSettings().PoolId_
                                                 << R"(;
        )");

        const auto& response = ydb->GetRuntime()->GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_C(response, "Subscription update not found");
        UNIT_ASSERT_C(!response->Get()->Config, "Unexpected pool config");
        UNIT_ASSERT_C(!response->Get()->SecurityObject, "Unexpected security object");
    }

    // Subscribe on a missing pool: the workload service replies with TEvUpdatePoolInfo without config and security object.
    Y_UNIT_TEST(TestResourcePoolSubscriptionNotExistingPool) {
        auto ydb = TYdbSetupSettings().Create();
        auto& runtime = *ydb->GetRuntime();
        const auto& edgeActor = runtime.AllocateEdgeActor();

        runtime.Send(
            MakeServiceId(runtime.GetNodeId()), edgeActor, new TEvSubscribeOnPoolChanges(ydb->GetSettings().DomainName_, "another_pool_id"));

        const auto& response = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(edgeActor, FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_C(response, "Subscription update not found");
        UNIT_ASSERT_VALUES_EQUAL(response->Get()->PoolId, "another_pool_id");
        UNIT_ASSERT_C(!response->Get()->Config, "Unexpected pool config");
        UNIT_ASSERT_C(!response->Get()->SecurityObject, "Unexpected security object");
    }
}

}   // namespace NKikimr::NWorkloadManager
