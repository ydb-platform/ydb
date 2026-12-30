#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/path.h>
#include <ydb/core/blobstorage/base/blobstorage_database_space_events.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/tablet_helpers/runtime.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <ydb/public/lib/ut_helpers/ut_helpers_query.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/operation/operation.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/types/operation/operation.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NWorkloadManager;
using namespace NYdb;

TIntrusivePtr<IYdbSetup> MakeYdbWithAdvancedDisabled() {
    return TYdbSetupSettings().EnableHasPredicatesInResourcePoolClassifiers(false).Create();
}

TIntrusivePtr<IYdbSetup> MakeYdbWithRejectActionDisabled() {
    return TYdbSetupSettings().EnableRejectActionInResourcePoolClassifiers(false).Create();
}

void StartTestConcurrentQueryLimit(const ui64 activeCountLimit, const ui64 queueSize, const ui64 nodeCount = 1) {
    auto ydb = TYdbSetupSettings()
                   .NodeCount(nodeCount)
                   .ConcurrentQueryLimit(activeCountLimit)
                   .QueueSize(queueSize)
                   .QueryCancelAfter(FUTURE_WAIT_TIMEOUT * queueSize)
                   .Create();

    auto settings = TQueryRunnerSettings()
                        .InFlightCoordinatorActorId(ydb->CreateInFlightCoordinator(queueSize, activeCountLimit))
                        .HangUpDuringExecution(true);

    // Initialize queue
    std::vector<TQueryRunnerResultAsync> asyncResults;
    for (size_t i = 0; i < queueSize; ++i) {
        asyncResults.emplace_back(ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings.NodeIndex(i % nodeCount)));
    }

    for (const auto& asyncResult : asyncResults) {
        TSampleQueries::TSelect42::CheckResult(asyncResult.GetResult());
    }

    ydb->ValidateWorkloadServiceCounters();
}

}   // anonymous namespace

Y_UNIT_TEST_SUITE(KqpWorkloadService) {
    Y_UNIT_TEST(WorkloadServiceDisabledByFeatureFlag) {
        auto ydb = TYdbSetupSettings().EnableResourcePools(false).Create();

        const auto& result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId("another_pool_id"));
        const auto& resultPoolId = result.Response.GetResponse().GetEffectivePoolId();
        UNIT_ASSERT_EQUAL_C(resultPoolId, NResourcePool::DEFAULT_POOL_ID, resultPoolId);
        TSampleQueries::TSelect42::CheckResult(result);
    }

    Y_UNIT_TEST(WorkloadServiceDisabledByFeatureFlagOnServerless) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(false).Create();

        const TString& poolId = "another_pool_id";
        auto settings = TQueryRunnerSettings().PoolId(poolId);

        // Dedicated, enabled
        TSampleQueries::CheckNotFound(
            ydb->ExecuteQuery(TSampleQueries::TSelect42::Query,
                settings.Database(ydb->GetSettings().GetDedicatedTenantName()).NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx)), poolId);

        // Shared, enabled
        TSampleQueries::CheckNotFound(
            ydb->ExecuteQuery(TSampleQueries::TSelect42::Query,
                settings.Database(ydb->GetSettings().GetSharedTenantName()).NodeIndex(ydb->GetSharedTenantInfo().NodeIdx)), poolId);

        // Serverless, disabled
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query,
            settings.Database(ydb->GetSettings().GetServerlessTenantName()).NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx)));
    }

    Y_UNIT_TEST(WorkloadServiceDisabledByInvalidDatabasePath) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = "another_pool_id";
        auto settings = TQueryRunnerSettings().PoolId(poolId);

        TSampleQueries::CheckNotFound(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings), poolId);

        const TString& tableName = "sub_path";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE TABLE )" << tableName << R"( (
                Key Int32,
                PRIMARY KEY (Key)
            );
        )");

        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query,
            settings.Database(TStringBuilder() << CanonizePath(ydb->GetSettings().DomainName_) << "/" << tableName)));
    }

    TQueryRunnerResultAsync StartQueueSizeCheckRequests(TIntrusivePtr<IYdbSetup> ydb, const TQueryRunnerSettings& settings) {
        // One of these requests should be rejected by QueueSize
        auto firstRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings);
        auto secondRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings);
        WaitAny(firstRequest.GetFuture(), secondRequest.GetFuture()).GetValue(FUTURE_WAIT_TIMEOUT);

        if (secondRequest.HasValue()) {
            std::swap(firstRequest, secondRequest);
        }
        UNIT_ASSERT_C(firstRequest.HasValue(), "One of two requests should be rejected");
        UNIT_ASSERT_C(!secondRequest.HasValue(), "One of two requests should be placed in pool");

        auto result = firstRequest.GetResult();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), TStringBuilder()
                                                                       << "Request rejected for pool " << ydb->GetSettings().PoolId_
                                                                       << ". Local pending requests: 2. Global running/queued requests: 1. "
                                                                       << "Total limit: 2 (CONCURRENT_QUERY_LIMIT = 1, QUEUE_SIZE = 1).");

        return secondRequest;
    }

    Y_UNIT_TEST(TestQueueSizeSimple) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).QueueSize(1).Create();

        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);

        auto delayedRequest = StartQueueSizeCheckRequests(ydb, TQueryRunnerSettings().ExecutionExpected(false));

        ydb->ContinueQueryExecution(delayedRequest);
        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
        TSampleQueries::TSelect42::CheckResult(delayedRequest.GetResult());
    }

    Y_UNIT_TEST(TestQueueSizeManyQueries) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).QueueSize(1).Create();

        auto settings = TQueryRunnerSettings().HangUpDuringExecution(true);
        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings);
        ydb->WaitQueryExecution(hangingRequest);

        const ui64 numberRuns = 5;
        for (size_t i = 0; i < numberRuns; ++i) {
            auto delayedRequest = StartQueueSizeCheckRequests(ydb, settings);

            ydb->ContinueQueryExecution(hangingRequest);
            TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());

            hangingRequest = delayedRequest;
            ydb->WaitQueryExecution(hangingRequest);
        }

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestZeroQueueSize) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).QueueSize(0).Create();

        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);

        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), TStringBuilder()
                                                                       << "Request rejected for pool " << ydb->GetSettings().PoolId_
                                                                       << ". Local pending requests: 1. Global running/queued requests: 1. "
                                                                       << "Total limit: 1 (CONCURRENT_QUERY_LIMIT = 1, QUEUE_SIZE = 0).");

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestZeroQueueSizeManyQueries) {
        const i32 inFlight = 10;
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(inFlight).QueueSize(0).QueryCancelAfter(FUTURE_WAIT_TIMEOUT * inFlight).Create();

        auto settings = TQueryRunnerSettings().HangUpDuringExecution(true);

        std::vector<TQueryRunnerResultAsync> asyncResults;
        for (size_t i = 0; i < inFlight; ++i) {
            asyncResults.emplace_back(ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings));
        }

        for (const auto& asyncResult : asyncResults) {
            ydb->WaitQueryExecution(asyncResult);
        }

        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            TStringBuilder() << "Request rejected for pool " << ydb->GetSettings().PoolId_
                             << ". Local pending requests: 1. Global running/queued requests: " << inFlight << ". Total limit: " << inFlight
                             << " (CONCURRENT_QUERY_LIMIT = " << inFlight << ", QUEUE_SIZE = 0).");

        for (const auto& asyncResult : asyncResults) {
            ydb->ContinueQueryExecution(asyncResult);
            TSampleQueries::TSelect42::CheckResult(asyncResult.GetResult());
        }
    }

    Y_UNIT_TEST(TestQueryCancelAfterUnlimitedPool) {
        auto ydb = TYdbSetupSettings().QueryCancelAfter(TDuration::Seconds(10)).Create();

        TSampleQueries::CheckCancelled(
            ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true)).GetResult());
    }

    Y_UNIT_TEST(TestQueryCancelAfterPoolWithLimits) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).QueueSize(1).QueryCancelAfter(TDuration::Seconds(10)).Create();

        auto settings = TQueryRunnerSettings().HangUpDuringExecution(true);
        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings);
        ydb->WaitQueryExecution(hangingRequest);

        auto delayedRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings);
        TSampleQueries::CheckCancelled(hangingRequest.GetResult());

        auto result = delayedRequest.GetResult();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::CANCELLED, result.GetIssues().ToString());

        // Check that queue is free
        UNIT_ASSERT_VALUES_EQUAL(ydb->GetPoolDescription().AmountRequests(), 0);
    }

    Y_UNIT_TEST(TestStartQueryAfterCancel) {
        const TDuration cancelAfter = TDuration::Seconds(10);
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).QueryCancelAfter(cancelAfter).Create();

        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);

        Sleep(cancelAfter / 2);

        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));
        TSampleQueries::CheckCancelled(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestLargeConcurrentQueryLimit) {
        StartTestConcurrentQueryLimit(5, 100);
    }

    Y_UNIT_TEST(TestLessConcurrentQueryLimit) {
        StartTestConcurrentQueryLimit(1, 100);
    }

    Y_UNIT_TEST(TestZeroConcurrentQueryLimit) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(0).Create();

        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            TStringBuilder() << "Resource pool " << ydb->GetSettings().PoolId_ << " was disabled due to zero concurrent query limit");
    }

    Y_UNIT_TEST_TWIN(TestZeroCpuLimit, SchedulerEnabled) {
        auto ydb = TYdbSetupSettings().EnableResourcePoolsScheduler(SchedulerEnabled).Create();
        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = 0;
        ydb->CreateResourcePool("zero_cpu", settings);

        const auto result =
            ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId("zero_cpu").ExecutionExpected(false));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Resource pool zero_cpu was disabled due to zero total CPU limit");
    }

    Y_UNIT_TEST(TestCpuLoadThreshold) {
        auto ydb = TYdbSetupSettings().DatabaseLoadCpuThreshold(90).QueryCancelAfter(TDuration::Seconds(10)).Create();

        // Simulate load
        ydb->UpdateNodeCpuInfo(1.0, 1);

        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::CANCELLED, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), TStringBuilder() << "Request was delayed during");
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), TStringBuilder() << ", that is larger than delay deadline 10.000000s in pool "
                                                                                    << ydb->GetSettings().PoolId_ << ", request was canceled");
    }

    Y_UNIT_TEST(TestCpuLoadThresholdRefresh) {
        auto ydb = TYdbSetupSettings().DatabaseLoadCpuThreshold(90).Create();

        // Simulate load
        ydb->UpdateNodeCpuInfo(1.0, 1);

        // Delay request
        auto result = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false));
        ydb->WaitPoolState({ .DelayedRequests = 0, .RunningRequests = 0 });

        // Free load
        ydb->ContinueQueryExecution(result);
        ydb->UpdateNodeCpuInfo(0.0, 1);
        TSampleQueries::TSelect42::CheckResult(result.GetResult(TDuration::Seconds(5)));
    }

    Y_UNIT_TEST(TestHandlerActorCleanup) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).Create();

        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));
        TSampleQueries::TSelect42::CheckResult(
            ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID)));

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL )" << ydb->GetSettings().PoolId_
                                                 << R"(;
            DROP RESOURCE POOL )" << NResourcePool::DEFAULT_POOL_ID
                                                 << R"(;
        )");

        ydb->WaitPoolHandlersCount(0, std::nullopt, TDuration::Seconds(95));
    }

    void TestWhenDiskSpaceIsExhausted(i32 queryLimit, const TString& table) {
        auto ydb =
            TYdbSetupSettings().NodeCount(1).CreateSampleTenants(true).ConcurrentQueryLimit(queryLimit).DedicatedDiskQuota(10000).Create();

        const auto& dedicatedTenant = ydb->GetSettings().GetDedicatedTenantName();
        ydb->CreateSamplePoolOn(dedicatedTenant);

        auto settings =
            TQueryRunnerSettings().PoolId(ydb->GetSettings().PoolId_).NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx).Database(dedicatedTenant);

        auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
            CREATE TABLE big_table (
                Key Int32,
                Value String,
                PRIMARY KEY (Key)
            );
        )", settings);

        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);

        uint i = 1;
        auto data = TString(1000, 'X');

        do {
            auto insertQuery = TStringBuilder() << "insert into big_table(Key, Value) values(" << i++ << ",'" << data << "');";
            result = ydb->ExecuteQuery(insertQuery, settings);
        } while (result.GetStatus() == NYdb::EStatus::SUCCESS);

        const auto issues = result.GetIssues();
        UNIT_ASSERT_C(NKqp::HasIssue(issues, NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Database disk space quota exceeded");

        result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings);

        UNIT_ASSERT_VALUES_EQUAL(result.GetStatus(), NYdb::EStatus::SUCCESS);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            TStringBuilder() << "Error: Disk space exhausted. Table `/Root/test-dedicated/.metadata/workload_manager/" << table);

        UNIT_ASSERT_VALUES_EQUAL(result.GetIssues().begin()->GetCode(), (ui32)NYql::TIssuesIds::KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED);
    }

    Y_UNIT_TEST(TestDiskIsFullRunBelowQueryLimit) {
        TestWhenDiskSpaceIsExhausted(10, "running_requests");
    }

    Y_UNIT_TEST(TestDiskIsFullRunOverQueryLimit) {
        TestWhenDiskSpaceIsExhausted(1, "delayed_requests");
    }

    Y_UNIT_TEST(TestStorageExhaustionAllowsReadInPool) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).ConcurrentQueryLimit(10).Create();
        const auto database = ydb->GetSettings().GetDedicatedTenantName();
        ydb->CreateSamplePoolOn(database);
        const auto& pool = ydb->GetSettings().PoolId_;
        const auto settings = TQueryRunnerSettings().PoolId(pool).NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx).Database(database);
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings));

        auto& runtime = *ydb->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        const auto navigation = NKqp::Navigate(runtime, sender, database, NSchemeCache::TSchemeCacheNavigate::OpPath);
        UNIT_ASSERT(navigation && navigation->ResultSet.size() == 1 && navigation->ResultSet.front().DomainInfo);
        const auto& domain = *navigation->ResultSet.front().DomainInfo;
        ForwardToTablet(runtime, domain.ExtractSchemeShard(), sender,
            new TEvBlobStorage::TEvControllerDatabaseSpaceState(domain.DomainKey, true, /*separateStorageSpaceErrors=*/true));

        IYdbSetup::WaitFor(FUTURE_WAIT_TIMEOUT, "storage exhaustion in workload manager tables", [&](TString& diagnostic) {
            const auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings);
            TSampleQueries::TSelect42::CheckResult(result);
            const auto issues = result.GetIssues();
            diagnostic = issues.ToString();
            if (!NKqp::HasIssue(issues, NYql::TIssuesIds::KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED)) {
                return false;
            }
            UNIT_ASSERT_STRING_CONTAINS(diagnostic, "Database storage space exhausted");
            UNIT_ASSERT_STRING_CONTAINS(diagnostic, "/.metadata/workload_manager/running_requests");
            UNIT_ASSERT_VALUES_EQUAL(result.Response.GetResponse().GetEffectivePoolId(), pool);
            return true;
        });
    }

    //
    // Verifies that resource pools function correctly after tenant recreation.
    // Even if the DatabaseId (path) remains the same, a recreated tenant receives
    // a new internal PathId. The workload service uses DatabaseId as a key for
    // a cache.
    //
    // The workload service must detect this lifecycle change, invalidate any
    // cached state tied to the same DatabaseId but a different PathId,
    // and re-resolve metadata to avoid "PathId mismatch" or "Pool not found"
    // errors in the new database.
    //
    Y_UNIT_TEST(TestResourcePoolAfterTenantRecreation) {
        auto unitKind = "test-recreated-db";
        auto dbName = "/Root/test-recreated-db";
        auto tweakFnc = [&](Tests::TServerSettings& serverSettings) -> void {
            serverSettings.SetDynamicNodeCount(1).AddStoragePool(unitKind, TStringBuilder() << dbName << ":" << unitKind);
        };

        auto ydb = TYdbSetupSettings()
                       .NodeCount(1)
                       .CreateSampleTenants(false)
                       .EnableResourcePools(true)
                       // turn off to reduce "noise" in a log
                       .EnableStreamingQueries(false)
                       .CreateSamplePool(false)
                       .Create(tweakFnc);

        auto myPoolId = "my_pool";
        auto defPool = TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dbName);
        auto myPool = TQueryRunnerSettings().PoolId(myPoolId).Database(dbName);

        Cerr << "------ Creating Tenant" << Endl;
        ydb->CreateDedicatedTenant(dbName, unitKind);
        ydb->CreateResourcePool(dbName, myPoolId, NResourcePool::TPoolSettings());

        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, myPool));

        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, defPool));

        Cerr << "------ Droping Tenant" << Endl;
        ydb->DropDedicatedTenant(dbName);

        Cerr << "------ Creating Tenant" << Endl;
        ydb->CreateDedicatedTenant(dbName, unitKind);

        // The custom pool is still alive, is it a bug or feature?
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, myPool));

        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, defPool));
    }
}

Y_UNIT_TEST_SUITE(KqpWorkloadServiceDistributed) {
    Y_UNIT_TEST(TestDistributedQueue) {
        auto ydb = TYdbSetupSettings().NodeCount(2).ConcurrentQueryLimit(1).QueueSize(1).Create();

        auto hangingRequest =
            ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true).NodeIndex(0));
        ydb->WaitQueryExecution(hangingRequest);

        auto delayedRequest =
            ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false).NodeIndex(1));
        ydb->WaitPoolState({ .DelayedRequests = 1, .RunningRequests = 1 });

        // Check distributed queue size
        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().NodeIndex(0));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), TStringBuilder()
                                                                       << "Request rejected for pool " << ydb->GetSettings().PoolId_
                                                                       << ". Local pending requests: 1. Global running/queued requests: 2. "
                                                                       << "Total limit: 2 (CONCURRENT_QUERY_LIMIT = 1, QUEUE_SIZE = 1).");

        ydb->ContinueQueryExecution(delayedRequest);
        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());

        // Query should start faster than lease update time
        ydb->WaitQueryExecution(delayedRequest, TDuration::Seconds(5));
        TSampleQueries::TSelect42::CheckResult(delayedRequest.GetResult());
    }

    Y_UNIT_TEST(TestNodeDisconnect) {
        auto ydb = TYdbSetupSettings().NodeCount(2).ConcurrentQueryLimit(1).QueryCancelAfter(TDuration::Minutes(2)).Create();

        auto hangingRequest =
            ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true).NodeIndex(0));
        ydb->WaitQueryExecution(hangingRequest);

        auto delayedRequest =
            ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false).NodeIndex(0));
        ydb->WaitPoolState({ .DelayedRequests = 1, .RunningRequests = 1 });

        auto request = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false).NodeIndex(1));
        ydb->WaitPoolState({ .DelayedRequests = 2, .RunningRequests = 1 });

        ydb->ContinueQueryExecution(request);
        ydb->StopWorkloadService(0);

        // Query should start after lease expiration
        TSampleQueries::TSelect42::CheckResult(request.GetResult(TDuration::Seconds(50)));
    }

    Y_UNIT_TEST(TestDistributedLargeConcurrentQueryLimit) {
        StartTestConcurrentQueryLimit(5, 100, 3);
    }

    Y_UNIT_TEST(TestDistributedLessConcurrentQueryLimit) {
        StartTestConcurrentQueryLimit(1, 100, 5);
    }
}

Y_UNIT_TEST_SUITE(ResourcePoolsDdl) {
    Y_UNIT_TEST(TestCreateResourcePool) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = "my_pool";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
        )");

        auto hangingRequest =
            ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true).PoolId(poolId));
        ydb->WaitQueryExecution(hangingRequest);

        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(poolId));
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            TStringBuilder() << "Request rejected for pool " << poolId << ". Local pending requests: 1. Global running/queued requests: 1. "
                             << "Total limit: 1 (CONCURRENT_QUERY_LIMIT = 1, QUEUE_SIZE = 0).");

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestCreateResourcePoolOnServerless) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).Create();

        const auto& serverlessTenant = ydb->GetSettings().GetServerlessTenantName();
        auto settings = TQueryRunnerSettings().PoolId("").Database(serverlessTenant).NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);

        const TString& poolId = "my_pool";
        ydb->ExecuteQueryRetry("Wait EnableResourcePoolsOnServerless", TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
        )", settings);
        settings.PoolId(poolId);

        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings.HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);

        settings.HangUpDuringExecution(false);

        {   // Rejected result
            auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings.PoolId(poolId));
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                TStringBuilder() << "Request rejected for pool " << poolId << ". Local pending requests: 1. Global running/queued requests: 1. "
                                 << "Total limit: 1 (CONCURRENT_QUERY_LIMIT = 1, QUEUE_SIZE = 0).");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.metadata/workload_manager/running_requests`
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(ydb->GetSettings().GetSharedTenantName()));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            const auto& databaseId = resultSet.ColumnParser("database").GetOptionalUtf8();
            UNIT_ASSERT_C(databaseId, "Unexpected database response");
            UNIT_ASSERT_VALUES_EQUAL_C(*databaseId, ydb->FetchDatabase(serverlessTenant)->Get()->DatabaseId, "Unexpected database id");
        }

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestDefaultPoolRestrictions) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = NResourcePool::DEFAULT_POOL_ID;
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=0
            );
        )", EStatus::PRECONDITION_FAILED,
            "Cannot create default pool manually, pool will be created automatically during first request execution");

        // Create default pool
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(poolId)));

        const TString alter = TStringBuilder() << "ALTER RESOURCE POOL " << poolId;
        for (const auto* clause : { "SET (CONCURRENT_QUERY_LIMIT=0)", "SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=0)", "SET (QUEUE_SIZE=10)",
                 "RESET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE)" }) {
            ydb->ExecuteSchemeQuery(
                TStringBuilder() << alter << " " << clause << ";", EStatus::PRECONDITION_FAILED, "Cannot alter default resource pool");
        }
    }

    Y_UNIT_TEST(TestAlterResourcePool) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).Create();

        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);

        auto delayedRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false));
        ydb->WaitPoolState({ .DelayedRequests = 1, .RunningRequests = 1 });

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL )" << ydb->GetSettings().PoolId_
                                                 << R"( SET (
                QUEUE_SIZE=0
            );
        )");

        auto result = delayedRequest.GetResult();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            TStringBuilder() << "Request was rejected, number of local delayed requests is 1, that is larger than allowed limit 0 for pool "
                             << ydb->GetSettings().PoolId_);

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST_TWIN(TestCpuLimitAtAdmission, RestoreBeforeAdmission) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).EnableResourcePoolsScheduler(false).Create();
        const auto& poolId = ydb->GetSettings().PoolId_;
        auto running = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(running);
        auto queued = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(RestoreBeforeAdmission));
        ydb->WaitPoolState({ .DelayedRequests = 1, .RunningRequests = 1 });

        auto& runtime = *ydb->GetRuntime();
        const auto subscriber = runtime.AllocateEdgeActor();
        runtime.Send(MakeServiceId(runtime.GetNodeId()), subscriber, new TEvSubscribeOnPoolChanges("/Root", poolId));
        auto waitForLimit = [&](int limit) {
            auto update = runtime.GrabEdgeEvent<TEvUpdatePoolInfo>(subscriber, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT(update && update->Get()->Config);
            UNIT_ASSERT_VALUES_EQUAL(update->Get()->Config->TotalCpuLimitPercentPerNode, limit);
        };
        waitForLimit(-1);
        const TString alter = TStringBuilder() << "ALTER RESOURCE POOL " << poolId << " SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE = ";
        ydb->ExecuteSchemeQuery(alter + "0);");
        waitForLimit(0);
        UNIT_ASSERT(!queued.HasValue());
        if (RestoreBeforeAdmission) {
            ydb->ExecuteSchemeQuery(alter + "50);");
            waitForLimit(50);
        }

        ydb->ContinueQueryExecution(running);
        TSampleQueries::TSelect42::CheckResult(running.GetResult());
        const auto result = queued.GetResult();
        if (RestoreBeforeAdmission) {
            TSampleQueries::TSelect42::CheckResult(result);
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "zero total CPU limit");
        }
        ydb->WaitPoolState({ .DelayedRequests = 0, .RunningRequests = 0 });
    }

    Y_UNIT_TEST(TestPoolSwitchToLimitedState) {
        auto ydb = TYdbSetupSettings().Create();

        // Initialize pool
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));

        // Change pool to limited
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL )" << ydb->GetSettings().PoolId_
                                                 << R"( SET (
                CONCURRENT_QUERY_LIMIT=1
            );
        )");

        // Wait pool change
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));   // Force pool update
        ydb->WaitPoolHandlersCount(1);

        // Check that pool using tables
        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);
        UNIT_ASSERT_VALUES_EQUAL(ydb->GetPoolDescription().AmountRequests(), 1);

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestPoolSwitchToUnlimitedState) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).Create();

        // Initialize pool
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));

        // Change pool to unlimited
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL )" << ydb->GetSettings().PoolId_
                                                 << R"( RESET (
                CONCURRENT_QUERY_LIMIT
            );
        )");

        // Wait pool change
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));   // Force pool update
        ydb->WaitPoolHandlersCount(1);

        // Check that pool is not using tables
        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);
        UNIT_ASSERT_VALUES_EQUAL(ydb->GetPoolDescription().AmountRequests(), 0);

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestDropResourcePool) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = "my_pool";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=1
            );
        )");

        auto settings = TQueryRunnerSettings().PoolId(poolId);
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings));

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL )" << poolId << ";");

        IYdbSetup::WaitFor(FUTURE_WAIT_TIMEOUT, "pool drop", [ydb, poolId](TString& errorString) {
            auto kind = ydb->Navigate(TStringBuilder() << ".metadata/workload_manager/pools/" << poolId)->ResultSet.at(0).Kind;

            errorString = TStringBuilder() << "kind = " << kind;
            return kind == NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown;
        });

        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings);
        TSampleQueries::CheckNotFound(result, poolId);
    }

    Y_UNIT_TEST(TestResourcePoolAcl) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = "my_pool";
        const TString& userSID = "user@test";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=1
            );
            GRANT DESCRIBE SCHEMA ON `/Root/.metadata/workload_manager/pools/)"
                                                 << poolId << "` TO `" << userSID << "`;");
        ydb->WaitPoolAccess(userSID, NACLib::EAccessRights::DescribeSchema, poolId);

        auto settings = TQueryRunnerSettings().PoolId(poolId).UserSID(userSID);
        auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::UNAUTHORIZED, result.GetIssues().ToString());
        const auto& issues = result.GetIssues();
        UNIT_ASSERT_VALUES_EQUAL_C(issues.Size(), 1, issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(issues.begin()->GetMessage(), R"(You do not have permission to use resource pool "my_pool".)");

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            GRANT SELECT ROW ON `/Root/.metadata/workload_manager/pools/)"
                                                 << poolId << "` TO `" << userSID << "`;");
        ydb->WaitPoolAccess(userSID, NACLib::EAccessRights::SelectRow, poolId);
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings));
    }

    Y_UNIT_TEST(TestWorkloadConfigOnServerless) {
        NKikimrConfig::TWorkloadManagerConfig config;
        config.SetEnabled(true);
        config.SetConcurrentQueryLimit(1);
        config.SetQueueSize(0);
        config.SetDatabaseLoadCpuThreshold(-1);
        config.SetQueryCpuLimitPercentPerNode(-1);
        config.SetTotalMemoryLimitPercentPerNode(-1);
        config.SetTotalCpuLimitPercentPerNode(-1);
        auto ydb = TYdbSetupSettings()
                       .CreateSampleTenants(true)
                       .EnableResourcePoolsOnServerless(false)
                       .EnableResourcePools(false)
                       .WorkloadManagerConfig(config)
                       .Create();

        const auto& sharedTenant = ydb->GetSettings().GetSharedTenantName();
        const auto& serverlessTenant = ydb->GetSettings().GetServerlessTenantName();
        auto settings = TQueryRunnerSettings().PoolId("").Database(serverlessTenant).NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);

        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, settings.HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);

        settings.HangUpDuringExecution(false);

        {   // Rejected result
            auto result = ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, settings);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::OVERLOADED, result.GetIssues().ToOneLineString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                "Request rejected for pool default. Local pending requests: 1. Global running/queued requests: 1. "
                "Total limit: 1 (CONCURRENT_QUERY_LIMIT = 1, QUEUE_SIZE = 0).");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.metadata/workload_manager/running_requests`
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(ydb->GetSettings().GetSharedTenantName()));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            {
                UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

                const auto& databaseId = resultSet.ColumnParser("database").GetOptionalUtf8();
                UNIT_ASSERT_C(databaseId, "Unexpected database response");

                UNIT_ASSERT_VALUES_EQUAL_C(*databaseId, ydb->FetchDatabase(sharedTenant)->Get()->DatabaseId, "Unexpected database id");
            }
            {
                UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

                const auto& databaseId = resultSet.ColumnParser("database").GetOptionalUtf8();
                UNIT_ASSERT_C(databaseId, "Unexpected database response");

                UNIT_ASSERT_VALUES_EQUAL_C(*databaseId, ydb->FetchDatabase(serverlessTenant)->Get()->DatabaseId, "Unexpected database id");
            }
        }

        ydb->ContinueQueryExecution(hangingRequest);
        TSampleQueries::TSelect42::CheckResult(hangingRequest.GetResult());
    }

    Y_UNIT_TEST(TestDisableResourcePools) {
        auto ydb = TYdbSetupSettings().EnableResourcePools(false).Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=20,
                QUEUE_SIZE=1000
            );)", EStatus::UNSUPPORTED, "Resource pools are disabled");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (CONCURRENT_QUERY_LIMIT = 30, QUEUE_SIZE = 100),
                RESET (QUERY_MEMORY_LIMIT_PERCENT_PER_NODE);
            )", EStatus::UNSUPPORTED, "Resource pools are disabled");

        ydb->ExecuteSchemeQuery("DROP RESOURCE POOL MyResourcePool;", EStatus::SCHEME_ERROR,
            "Path `/Root/.metadata/workload_manager/pools/MyResourcePool` does not exist");
    }

    Y_UNIT_TEST(TestDisableResourcePoolsOnServerless) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(false).Create();

        auto settings = TQueryRunnerSettings().PoolId("");

        const auto& createSql = R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=20,
                QUEUE_SIZE=1000
            );)";

        const auto& alterSql = R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (CONCURRENT_QUERY_LIMIT = 30, QUEUE_SIZE = 100),
                RESET (QUERY_MEMORY_LIMIT_PERCENT_PER_NODE);
            )";

        const auto& dropSql = "DROP RESOURCE POOL MyResourcePool;";

        // Dedicated, enabled
        settings.Database(ydb->GetSettings().GetDedicatedTenantName()).NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx);
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(alterSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSql, settings));

        // Shared, enabled
        settings.Database(ydb->GetSettings().GetSharedTenantName()).NodeIndex(ydb->GetSharedTenantInfo().NodeIdx);
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(alterSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSql, settings));

        // Serverless, disabled
        settings.Database(ydb->GetSettings().GetServerlessTenantName()).NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);
        {
            auto result = ydb->ExecuteQuery(createSql, settings);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(
                result.GetIssues().ToString(), "Resource pools are disabled for serverless domains", result.GetIssues().ToString());
        }
        {
            auto result = ydb->ExecuteQuery(alterSql, settings);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "does not exist", result.GetIssues().ToString());
        }
        {
            auto result = ydb->ExecuteQuery(dropSql, settings);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SCHEME_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "does not exist", result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TestResourcePoolsValidation) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL `MyFolder/MyResourcePool` WITH (
                CONCURRENT_QUERY_LIMIT=20
            );)", EStatus::PRECONDITION_FAILED, "Resource pool name should not contain '/' symbol");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                ANOTHER_LIMIT=20
            );)", EStatus::BAD_REQUEST, "Unknown property: another_limit");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (ANOTHER_LIMIT = 5),
                RESET (SOME_LIMIT);
            )", EStatus::BAD_REQUEST, "Unknown property: another_limit, some_limit");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT="StringValue"
            );)", EStatus::BAD_REQUEST, "Failed to parse property concurrent_query_limit:");

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=)" << NResourcePool::POOL_MAX_CONCURRENT_QUERY_LIMIT + 1
                                                 << R"(
            );)", EStatus::SCHEME_ERROR,
            TStringBuilder() << "Invalid resource pool configuration, concurrent_query_limit is "
                             << NResourcePool::POOL_MAX_CONCURRENT_QUERY_LIMIT + 1);

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                QUEUE_SIZE=1
            );)", EStatus::SCHEME_ERROR,
            "Invalid resource pool configuration, queue_size unsupported without concurrent_query_limit or database_load_cpu_threshold");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50,
                TOTAL_CPU_GUARANTEE_PERCENT_PER_NODE=60
            );)", EStatus::SCHEME_ERROR,
            "Invalid resource pool configuration, total_cpu_guarantee_percent_per_node is 60, that exceeds total_cpu_limit_percent_per_node in "
            "50");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50,
                TOTAL_CPU_GUARANTEE_PERCENT_PER_NODE=30
            );)");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE = 20);
            )", EStatus::SCHEME_ERROR,
            "Invalid resource pool configuration, total_cpu_guarantee_percent_per_node is 30, that exceeds total_cpu_limit_percent_per_node in "
            "20");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL AnotherResourcePool WITH (
                TOTAL_CPU_GUARANTEE_PERCENT_PER_NODE=80
            );)", EStatus::SCHEME_ERROR, "total_cpu_guarantee_percent_per_node of all resource pools is 110, that exceeds 100");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL AnotherResourcePool WITH (
                TOTAL_CPU_GUARANTEE_PERCENT_PER_NODE=70
            );)");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (TOTAL_CPU_GUARANTEE_PERCENT_PER_NODE = 40);
            )", EStatus::SCHEME_ERROR, "total_cpu_guarantee_percent_per_node of all resource pools is 110, that exceeds 100");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (TOTAL_CPU_GUARANTEE_PERCENT_PER_NODE = 20);
            )");
    }

    Y_UNIT_TEST(TestDoubleCreateResourcePool) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=20
            );)");

        auto resourcePoolDesc = ydb->Navigate(".metadata/workload_manager/pools/MyResourcePool");
        UNIT_ASSERT_VALUES_EQUAL(resourcePoolDesc->ResultSet.at(0).Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindResourcePool);

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=20
            );)", EStatus::GENERIC_ERROR, "path exist");
    }

    Y_UNIT_TEST(TestAlterNonExistingResourcePool) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (CONCURRENT_QUERY_LIMIT = 30, QUEUE_SIZE = 100),
                RESET (QUERY_MEMORY_LIMIT_PERCENT_PER_NODE);
            )", EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(TestDropNonExistingResourcePool) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery("DROP RESOURCE POOL MyResourcePool", EStatus::SCHEME_ERROR);
    }

    Y_UNIT_TEST(TestCreateResourcePoolProperties) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=20,
                QUEUE_SIZE=1000
            );)");

        auto resourcePoolDesc = ydb->Navigate(".metadata/workload_manager/pools/MyResourcePool");
        const auto& resourcePool = resourcePoolDesc->ResultSet.at(0);
        UNIT_ASSERT_VALUES_EQUAL(resourcePool.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindResourcePool);
        UNIT_ASSERT(resourcePool.ResourcePoolInfo);
        UNIT_ASSERT_VALUES_EQUAL(resourcePool.ResourcePoolInfo->Description.GetName(), "MyResourcePool");
        const auto& properties = resourcePool.ResourcePoolInfo->Description.GetProperties().GetProperties();
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(properties.at("concurrent_query_limit"), "20");
        UNIT_ASSERT_VALUES_EQUAL(properties.at("queue_size"), "1000");
    }

    Y_UNIT_TEST(TestAlterResourcePoolProperties) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=20,
                TOTAL_CPU_LIMIT_PERCENT_PER_NODE=70
            );)");

        auto resourcePoolDesc = ydb->Navigate(".metadata/workload_manager/pools/MyResourcePool");
        const auto& properties = resourcePoolDesc->ResultSet.at(0).ResourcePoolInfo->Description.GetProperties().GetProperties();
        UNIT_ASSERT_VALUES_EQUAL(properties.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(properties.at("concurrent_query_limit"), "20");
        UNIT_ASSERT_VALUES_EQUAL(properties.at("total_cpu_limit_percent_per_node"), "70");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL MyResourcePool
                SET (CONCURRENT_QUERY_LIMIT = 30, QUEUE_SIZE = 100),
                RESET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE);
            )");

        resourcePoolDesc = ydb->Navigate(".metadata/workload_manager/pools/MyResourcePool");
        const auto& propertiesAfter = resourcePoolDesc->ResultSet.at(0).ResourcePoolInfo->Description.GetProperties().GetProperties();
        UNIT_ASSERT_VALUES_EQUAL(propertiesAfter.size(), 3);
        UNIT_ASSERT_VALUES_EQUAL(propertiesAfter.at("concurrent_query_limit"), "30");
        UNIT_ASSERT_VALUES_EQUAL(propertiesAfter.at("queue_size"), "100");
        UNIT_ASSERT_VALUES_EQUAL(propertiesAfter.at("total_cpu_limit_percent_per_node"), "-1");
    }

    Y_UNIT_TEST(TestDropResourcePoolScheme) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL MyResourcePool WITH (
                CONCURRENT_QUERY_LIMIT=20
            );)");

        ydb->ExecuteSchemeQuery("DROP RESOURCE POOL MyResourcePool");

        auto resourcePoolDesc = ydb->Navigate(".metadata/workload_manager/pools/MyResourcePool");
        const auto& resourcePool = resourcePoolDesc->ResultSet.at(0);
        UNIT_ASSERT_VALUES_EQUAL(resourcePoolDesc->ErrorCount, 1);
        UNIT_ASSERT_VALUES_EQUAL(resourcePool.Kind, NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown);
    }
}

Y_UNIT_TEST_SUITE(ResourcePoolClassifiersDdl) {
    Y_UNIT_TEST(TestResourcePoolClassifiersPermissions) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& userSID = "user@test";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            GRANT DESCRIBE SCHEMA ON `/Root` TO `)"
                                                 << userSID << R"(`;
            GRANT DESCRIBE SCHEMA, SELECT ROW ON `/Root/.metadata/workload_manager/pools/)"
                                                 << ydb->GetSettings().PoolId_ << "` TO `" << userSID << "`;");
        ydb->WaitPoolAccess(userSID, NACLib::EAccessRights::DescribeSchema | NACLib::EAccessRights::SelectRow);

        auto settings = TQueryRunnerSettings().UserSID(userSID);

        ydb->WaitFor(TDuration::Seconds(5), "Database permissions", [ydb, settings](TString& errorString) {
            auto result = ydb->ExecuteQuery("DROP RESOURCE POOL CLASSIFIER MyResourcePoolClassifier", settings);

            errorString = result.GetIssues().ToOneLineString();
            return result.GetStatus() == EStatus::GENERIC_ERROR && errorString.Contains("You don't have access permissions for database /Root");
        });

        auto createResult = ydb->ExecuteQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID
                                                               << R"(",
                RANK=20
            );
        )", settings);
        UNIT_ASSERT_VALUES_EQUAL_C(createResult.GetStatus(), EStatus::GENERIC_ERROR, createResult.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(createResult.GetIssues().ToOneLineString(), "You don't have access permissions for database /Root");

        auto alterResult = ydb->ExecuteQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER MyResourcePoolClassifier SET (
                RANK=20
            );
        )", settings);
        UNIT_ASSERT_VALUES_EQUAL_C(alterResult.GetStatus(), EStatus::GENERIC_ERROR, alterResult.GetIssues().ToOneLineString());
        UNIT_ASSERT_STRING_CONTAINS(alterResult.GetIssues().ToOneLineString(), "You don't have access permissions for database /Root");
    }

    void CreateSampleResourcePoolClassifier(
        TIntrusivePtr<IYdbSetup> ydb, const TString& classifierId, const TQueryRunnerSettings& settings, const TString& poolId) {
        ydb->ExecuteQueryRetry("Wait EnableResourcePoolsOnServerless",
            TStringBuilder() << R"(
            GRANT ALL ON `)" << CanonizePath(settings.Database_ ? settings.Database_ : ydb->GetSettings().DomainName_)
                             << R"(` TO `)" << settings.UserSID_ << R"(`;
            CREATE RESOURCE POOL )"
                             << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=0
            );
            CREATE RESOURCE POOL CLASSIFIER )"
                             << classifierId << R"( WITH (
                RESOURCE_POOL=")"
                             << poolId << R"(",
                MEMBER_NAME=")"
                             << settings.UserSID_ << R"("
            );
        )",
            TQueryRunnerSettings()
                .UserSID(BUILTIN_ACL_METADATA)
                .Database(settings.Database_)
                .NodeIndex(settings.NodeIndex_)
                .PoolId(NResourcePool::DEFAULT_POOL_ID));
    }

    TString CreateSampleResourcePoolClassifier(TIntrusivePtr<IYdbSetup> ydb, const TQueryRunnerSettings& settings, const TString& poolId) {
        const TString& classifierId = "my_pool_classifier";
        CreateSampleResourcePoolClassifier(ydb, classifierId, settings, poolId);
        return classifierId;
    }

    void WaitForFail(TIntrusivePtr<IYdbSetup> ydb, const TQueryRunnerSettings& settings, const TString& poolId) {
        NWorkloadManager::WaitForClassifierFail(ydb, settings, poolId);
    }

    void WaitForSuccess(TIntrusivePtr<IYdbSetup> ydb, const TQueryRunnerSettings& settings) {
        NWorkloadManager::WaitForClassifierSuccess(ydb, settings);
    }

    Y_UNIT_TEST(TestCreateResourcePoolClassifier) {
        auto ydb = TYdbSetupSettings().Create();

        auto settings = TQueryRunnerSettings().PoolId("").UserSID("test@user");
        const TString& poolId = "my_pool";
        CreateSampleResourcePoolClassifier(ydb, settings, poolId);

        WaitForFail(ydb, settings, poolId);
    }

    Y_UNIT_TEST(TestCreateResourcePoolClassifierOnServerless) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).Create();

        auto settings = TQueryRunnerSettings()
                            .PoolId("")
                            .UserSID("test@user")
                            .Database(ydb->GetSettings().GetServerlessTenantName())
                            .NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);

        const TString& poolId = "my_pool";
        CreateSampleResourcePoolClassifier(ydb, settings, poolId);

        WaitForFail(ydb, settings, poolId);
    }

    Y_UNIT_TEST(TestAlterResourcePoolClassifier) {
        auto ydb = TYdbSetupSettings().Create();

        auto settings = TQueryRunnerSettings().PoolId("").UserSID("test@user");
        const TString& poolId = "my_pool";
        const TString& classifierId = CreateSampleResourcePoolClassifier(ydb, settings, poolId);

        WaitForFail(ydb, settings, poolId);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( SET (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID
                                                 << R"("
            );
        )");

        WaitForSuccess(ydb, settings);
    }

    Y_UNIT_TEST(TestDropResourcePoolClassifier) {
        auto ydb = TYdbSetupSettings().Create();

        auto settings = TQueryRunnerSettings().PoolId("").UserSID("test@user");
        const TString& poolId = "my_pool";
        const TString& classifierId = CreateSampleResourcePoolClassifier(ydb, settings, poolId);

        WaitForFail(ydb, settings, poolId);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"(;
        )");

        WaitForSuccess(ydb, settings);
    }

    Y_UNIT_TEST(TestDropResourcePool) {
        auto ydb = TYdbSetupSettings().Create();

        auto settings = TQueryRunnerSettings().PoolId("").UserSID("test@user");
        const TString& poolId = "my_pool";
        const TString& classifierId = CreateSampleResourcePoolClassifier(ydb, settings, poolId);

        WaitForFail(ydb, settings, poolId);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL )" << poolId << R"(;
        )", NYdb::EStatus::PRECONDITION_FAILED, TStringBuilder() << "referenced by resource pool classifiers: " << classifierId);

        WaitForFail(ydb, settings, poolId);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"(;
        )");

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            DROP RESOURCE POOL )" << poolId << R"(;
        )");

        WaitForSuccess(ydb, settings);
    }

    Y_UNIT_TEST(TestResourcePoolClassifierRanks) {
        auto ydb = TYdbSetupSettings().Create();

        auto settings = TQueryRunnerSettings().PoolId("").UserSID("test@user");
        const TString& poolId = "my_pool";
        CreateSampleResourcePoolClassifier(ydb, settings, poolId);

        WaitForFail(ydb, settings, poolId);

        const TString& classifierId = "rank_classifier";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( WITH (
                RANK="1",
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID
                                                 << R"(",
                MEMBER_NAME=")" << settings.UserSID_
                                                 << R"("
            );
        )");

        WaitForSuccess(ydb, settings);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( RESET (
                RANK
            );
        )", NYdb::EStatus::GENERIC_ERROR, "Cannot reset property rank");
    }

    Y_UNIT_TEST(TestExplicitPoolId) {
        auto ydb = TYdbSetupSettings().Create();

        auto settings = TQueryRunnerSettings().PoolId("").UserSID("test@user");
        const TString& poolId = "my_pool";
        CreateSampleResourcePoolClassifier(ydb, settings, poolId);

        WaitForFail(ydb, settings, poolId);
        TSampleQueries::TSelect42::CheckResult(
            ydb->ExecuteQuery(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID)));
    }

    Y_UNIT_TEST(TestMultiGroupClassification) {
        auto ydb = TYdbSetupSettings().Create();

        auto settings = TQueryRunnerSettings().PoolId("").UserSID("no@user");

        const TString& poolId = "my_pool";
        const TString& firstSID = "first@group";
        const TString& secondSID = "second@group";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=0
            );
            CREATE RESOURCE POOL CLASSIFIER first_classifier WITH (
                RESOURCE_POOL=")" << poolId << R"(",
                MEMBER_NAME=")" << firstSID << R"(",
                RANK=1
            );
            CREATE RESOURCE POOL CLASSIFIER second_classifier WITH (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID
                                                 << R"(",
                MEMBER_NAME=")" << secondSID << R"(",
                RANK=2
            );
            GRANT ALL ON `/)" << ydb->GetSettings().DomainName_
                                                 << R"(` TO `)" << firstSID << R"(`, `)" << secondSID << R"(`
            ;
        )");

        WaitForFail(ydb, settings.GroupSIDs({ firstSID }), poolId);
        WaitForSuccess(ydb, settings.GroupSIDs({ secondSID }));
        WaitForFail(ydb, settings.GroupSIDs({ firstSID, secondSID }), poolId);

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL CLASSIFIER second_classifier SET (
                RANK=0
            );
        )");

        WaitForSuccess(ydb, settings.GroupSIDs({ firstSID, secondSID }));
    }

    // Helper: return how many classifiers with the given name exist in the sys view.
    ui64 CountClassifiers(TIntrusivePtr<IYdbSetup> ydb, const TString& name = {}) {
        TString query;
        if (name) {
            query = TStringBuilder() << R"(SELECT * FROM `.sys/resource_pool_classifiers` WHERE Name = ")" << name << R"(")";
        } else {
            query = TString(R"(SELECT * FROM `.sys/resource_pool_classifiers`)");
        }
        auto result = ydb->ExecuteQuery(query, TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));
        TSampleQueries::CheckSuccess(result);
        NYdb::TResultSetParser resultSet(result.GetResultSet(0));
        ui64 count = 0;
        while (resultSet.TryNextRow()) {
            ++count;
        }
        return count;
    }

    // Drops through tx proxy directly, bypassing the DDL check that forbids dropping a referenced
    // pool — reproduces the dangling state left by clusters from before YQ-5514.
    void DropResourcePoolBypassingClassifierCheck(TIntrusivePtr<IYdbSetup> ydb, const TString& poolId) {
        auto request = std::make_unique<TEvTxUserProxy::TEvProposeTransaction>();
        request->Record.SetDatabaseName(CanonizePath(ydb->GetSettings().DomainName_));
        auto& schemeTx = *request->Record.MutableTransaction()->MutableModifyScheme();
        schemeTx.SetWorkingDir(JoinPath({ CanonizePath(ydb->GetSettings().DomainName_), ".metadata/workload_manager/pools/" }));
        schemeTx.SetOperationType(NKikimrSchemeOp::ESchemeOpDropResourcePool);
        schemeTx.MutableDrop()->SetName(poolId);

        auto* runtime = ydb->GetRuntime();
        const auto edgeActor = runtime->AllocateEdgeActor();
        runtime->Send(new IEventHandle(MakeTxProxyID(), edgeActor, request.release()));
        runtime->GrabEdgeEvent<TEvTxUserProxy::TEvProposeTransactionStatus>(edgeActor, FUTURE_WAIT_TIMEOUT);

        IYdbSetup::WaitFor(FUTURE_WAIT_TIMEOUT, "pool drop", [ydb, poolId](TString& errorString) {
            auto kind = ydb->Navigate(TStringBuilder() << ".metadata/workload_manager/pools/" << poolId)->ResultSet.at(0).Kind;

            errorString = TStringBuilder() << "kind = " << kind;
            return kind == NSchemeCache::TSchemeCacheNavigate::EKind::KindUnknown;
        });
    }

    Y_UNIT_TEST(TestClassifierPointingToNonExistentPool) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER classifier_to_nowhere WITH (
                RESOURCE_POOL="non_existent_pool",
                MEMBER_NAME="test@user"
            );
        )", NYdb::EStatus::GENERIC_ERROR, "Resource pool 'non_existent_pool' not found");

        UNIT_ASSERT_VALUES_EQUAL_C(
            CountClassifiers(ydb, "classifier_to_nowhere"), 0u, "Classifier must not be created when resource pool does not exist");
    }

    Y_UNIT_TEST(TestAlterClassifierToNonExistentPool) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = "my_pool";
        const TString& classifierId = "my_classifier";

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (CONCURRENT_QUERY_LIMIT=1);
            CREATE RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( WITH (
                RESOURCE_POOL=")" << poolId << R"(",
                MEMBER_NAME="test@user"
            );
        )");

        UNIT_ASSERT_VALUES_EQUAL(CountClassifiers(ydb, classifierId), 1u);

        // Attempt to ALTER the classifier to reference a non-existent pool
        const TString& ghostPoolId = "ghost_pool";
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( SET (
                RESOURCE_POOL=")" << ghostPoolId << R"("
            );
        )", NYdb::EStatus::GENERIC_ERROR, TStringBuilder() << "Resource pool '" << ghostPoolId << "' not found");

        // Classifier must still point to the original pool
        {
            auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
                SELECT ResourcePool FROM `.sys/resource_pool_classifiers` WHERE Name = ")"
                                                             << classifierId << R"("
            )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));
            TSampleQueries::CheckSuccess(result);
            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Classifier must still exist after failed ALTER");
            UNIT_ASSERT_VALUES_EQUAL_C(
                *resultSet.ColumnParser("ResourcePool").GetOptionalUtf8(), poolId, "Classifier must still reference the original pool");
        }
    }

    Y_UNIT_TEST(TestDropClassifierWhenPoolIsDeleted) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = "drop_test_pool";
        const TString& classifierId = "drop_test_classifier";

        // Create a valid pool and classifier pointing to it
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (CONCURRENT_QUERY_LIMIT=1);
            CREATE RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( WITH (
                RESOURCE_POOL=")" << poolId << R"(",
                MEMBER_NAME="test@user"
            );
        )");

        UNIT_ASSERT_VALUES_EQUAL(CountClassifiers(ydb, classifierId), 1u);

        DropResourcePoolBypassingClassifierCheck(ydb, poolId);

        // DROP of the classifier must succeed even though the pool is gone:
        // pool existence validation is skipped for Drop operations
        ydb->ExecuteSchemeQuery(TStringBuilder() << "DROP RESOURCE POOL CLASSIFIER " << classifierId << ";");

        UNIT_ASSERT_VALUES_EQUAL_C(CountClassifiers(ydb, classifierId), 0u, "Classifier must be absent after successful DROP");
    }

    Y_UNIT_TEST(TestCreateClassifierPointingToDefaultPool) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& classifierId = "default_pool_classifier";

        // Creating a classifier pointing to the default pool must succeed.
        // The default pool is always considered valid and skips existence validation.
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( WITH (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID
                                                 << R"(",
                MEMBER_NAME="test@user"
            );
        )");

        UNIT_ASSERT_VALUES_EQUAL_C(
            CountClassifiers(ydb, classifierId), 1u, "Classifier pointing to the default pool must be created successfully");
    }

    Y_UNIT_TEST(TestAlterClassifierNonPoolAttributeWhenPoolDeleted) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& poolId = "attr_test_pool";
        const TString& classifierId = "attr_test_classifier";

        // Create a valid pool and classifier pointing to it with explicit RANK
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (CONCURRENT_QUERY_LIMIT=1);
            CREATE RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( WITH (
                RESOURCE_POOL=")" << poolId << R"(",
                MEMBER_NAME="test@user",
                RANK=10
            );
        )");

        UNIT_ASSERT_VALUES_EQUAL(CountClassifiers(ydb, classifierId), 1u);

        DropResourcePoolBypassingClassifierCheck(ydb, poolId);

        // Altering a non-pool attribute (RANK) must still fail because the
        // preparation actor validates all referenced pools for any ALTER operation.
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL CLASSIFIER )" << classifierId
                                                 << R"( SET (RANK=20);
        )", NYdb::EStatus::GENERIC_ERROR, TStringBuilder() << "Resource pool '" << poolId << "' not found");

        // Classifier must be unchanged — RANK must still be 10
        {
            auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
                SELECT Rank FROM `.sys/resource_pool_classifiers` WHERE Name = ")"
                                                             << classifierId << R"("
            )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));
            TSampleQueries::CheckSuccess(result);
            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Classifier must still exist after failed ALTER");
            UNIT_ASSERT_VALUES_EQUAL_C(*resultSet.ColumnParser("Rank").GetOptionalInt64(), (i64)10, "Rank must be unchanged after failed ALTER");
        }
    }

    Y_UNIT_TEST(TestCreateMultipleClassifiersToSameNonExistentPool) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& ghostPoolId = "ghost_pool";

        // Both classifiers reference the same non-existent pool.
        // The first CREATE fails immediately and the batch is aborted,
        // so the second CREATE never executes.
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER classifier_a WITH (
                RESOURCE_POOL=")" << ghostPoolId << R"(",
                MEMBER_NAME="alice@user"
            );
            CREATE RESOURCE POOL CLASSIFIER classifier_b WITH (
                RESOURCE_POOL=")" << ghostPoolId << R"(",
                MEMBER_NAME="bob@user"
            );
        )", NYdb::EStatus::GENERIC_ERROR, TStringBuilder() << "Resource pool '" << ghostPoolId << "' not found");

        // Neither classifier must appear in the metadata
        UNIT_ASSERT_VALUES_EQUAL_C(
            CountClassifiers(ydb, "classifier_a"), 0u, "classifier_a must not be created when the resource pool does not exist");
        UNIT_ASSERT_VALUES_EQUAL_C(
            CountClassifiers(ydb, "classifier_b"), 0u, "classifier_b must not be created when the resource pool does not exist");
    }

    Y_UNIT_TEST(TestCreateMultipleClassifiersOneWithNonExistentPool) {
        auto ydb = TYdbSetupSettings().Create();

        const TString& validPoolId = "valid_pool";
        const TString& ghostPoolId = "ghost_pool";

        // First two statements succeed and are committed.
        // The third statement fails because "ghost_pool" doesn't exist,
        // causing the overall batch to return GENERIC_ERROR.
        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << validPoolId
                                                 << R"( WITH (CONCURRENT_QUERY_LIMIT=1);
            CREATE RESOURCE POOL CLASSIFIER classifier_valid WITH (
                RESOURCE_POOL=")" << validPoolId << R"(",
                MEMBER_NAME="alice@user"
            );
            CREATE RESOURCE POOL CLASSIFIER classifier_invalid WITH (
                RESOURCE_POOL=")" << ghostPoolId << R"(",
                MEMBER_NAME="bob@user"
            );
        )", NYdb::EStatus::GENERIC_ERROR, TStringBuilder() << "Resource pool '" << ghostPoolId << "' not found");

        // The valid classifier was committed before the batch error
        UNIT_ASSERT_VALUES_EQUAL_C(
            CountClassifiers(ydb, "classifier_valid"), 1u, "classifier_valid should have been committed before the batch error");
        // The invalid classifier must not appear
        UNIT_ASSERT_VALUES_EQUAL_C(
            CountClassifiers(ydb, "classifier_invalid"), 0u, "classifier_invalid must not be created when the resource pool does not exist");
    }

    Y_UNIT_TEST(TestDisableResourcePoolClassifiers) {
        auto ydb = TYdbSetupSettings().EnableResourcePools(false).Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RANK=20,
                RESOURCE_POOL="test_pool"
            );)", EStatus::GENERIC_ERROR, "Resource pool classifiers are disabled");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER MyResourcePoolClassifier
                SET (RANK = 1, RESOURCE_POOL = "test"),
                RESET (MEMBER_NAME);
            )", EStatus::GENERIC_ERROR, "Resource pool classifiers are disabled");

        ydb->ExecuteSchemeQuery("DROP RESOURCE POOL CLASSIFIER MyResourcePoolClassifier;", EStatus::GENERIC_ERROR,
            "Classifier with name MyResourcePoolClassifier not found in database with id /Root");
    }

    Y_UNIT_TEST(TestDisableResourcePoolClassifiersOnServerless) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(false).Create();

        auto settings = TQueryRunnerSettings().PoolId("");

        const auto& createSql = R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RANK=20,
                RESOURCE_POOL="test_pool"
            );)";

        const auto& alterSql = R"(
            ALTER RESOURCE POOL CLASSIFIER MyResourcePoolClassifier
                SET (RANK = 1, RESOURCE_POOL = "test"),
                RESET (MEMBER_NAME);
            )";

        const auto& dropSql = "DROP RESOURCE POOL CLASSIFIER MyResourcePoolClassifier;";

        // Dedicated, enabled
        settings.Database(ydb->GetSettings().GetDedicatedTenantName()).NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx);
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery("CREATE RESOURCE POOL test_pool WITH (CONCURRENT_QUERY_LIMIT=10);", settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery("CREATE RESOURCE POOL test WITH (CONCURRENT_QUERY_LIMIT=10);", settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(alterSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSql, settings));

        // Shared, enabled
        settings.Database(ydb->GetSettings().GetSharedTenantName()).NodeIndex(ydb->GetSharedTenantInfo().NodeIdx);
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery("CREATE RESOURCE POOL test_pool WITH (CONCURRENT_QUERY_LIMIT=10);", settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery("CREATE RESOURCE POOL test WITH (CONCURRENT_QUERY_LIMIT=10);", settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(createSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(alterSql, settings));
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(dropSql, settings));

        // Serverless, disabled
        settings.Database(ydb->GetSettings().GetServerlessTenantName()).NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);
        {
            auto result = ydb->ExecuteQuery(createSql, settings);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(
                result.GetIssues().ToString(), "Resource pool classifiers are disabled for serverless domains", result.GetIssues().ToString());
        }
        {
            auto result = ydb->ExecuteQuery(alterSql, settings);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(
                result.GetIssues().ToString(), "Resource pool classifiers are disabled for serverless domains", result.GetIssues().ToString());
        }
        {
            auto result = ydb->ExecuteQuery(dropSql, settings);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), "Classifier with name MyResourcePoolClassifier not found in database",
                result.GetIssues().ToString());
        }
    }

    Y_UNIT_TEST(TestResourcePoolClassifiersValidation) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RESOURCE_POOL="test",
                ANOTHER_PROPERTY=20
            );)", EStatus::GENERIC_ERROR, "Unknown property: another_property");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER MyResourcePoolClassifier
                SET (ANOTHER_PROPERTY = 5),
                RESET (SOME_PROPERTY);
            )", EStatus::GENERIC_ERROR, "Unknown property: another_property, some_property");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RESOURCE_POOL="test",
                RANK="StringValue"
            );)", EStatus::GENERIC_ERROR, "Failed to parse property rank:");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RESOURCE_POOL=""
            );)", EStatus::GENERIC_ERROR, "resource pool name must not be empty");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER MyResourcePoolClassifier SET (
                RESOURCE_POOL=""
            );)", EStatus::GENERIC_ERROR, "resource pool name must not be empty");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RANK="0"
            );)", EStatus::GENERIC_ERROR, "Missing required property resource_pool");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER MyResourcePoolClassifier
                RESET (RESOURCE_POOL);
            )", EStatus::GENERIC_ERROR, "Cannot reset required property resource_pool");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER `MyResource/PoolClassifier` WITH (
                RESOURCE_POOL="test"
            );)", EStatus::GENERIC_ERROR, "Symbol '/' is not allowed in the resource pool classifier name 'MyResource/PoolClassifier'");

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RESOURCE_POOL="test",
                MEMBER_NAME=")" << BUILTIN_ACL_METADATA
                                                 << R"("
            );)", EStatus::GENERIC_ERROR,
            TStringBuilder() << "Invalid resource pool classifier configuration, cannot create classifier for system user "
                             << BUILTIN_ACL_METADATA);
    }

    Y_UNIT_TEST(TestResourcePoolClassifiersRankValidation) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery("CREATE RESOURCE POOL test_pool WITH (CONCURRENT_QUERY_LIMIT=10);");

        // Create with sample rank
        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER ClassifierRank42 WITH (
                RESOURCE_POOL="test_pool",
                RANK=42
            );)");

        // Try to create with same rank
        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER AnotherClassifierRank42 WITH (
                RESOURCE_POOL="test_pool",
                RANK=42
            );)", EStatus::GENERIC_ERROR, "Classifier with rank 42 already exists, its name ClassifierRank42");

        // Create with high rank
        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER `ClassifierRank2^63` WITH (
                RESOURCE_POOL="test_pool",
                RANK=9223372036854775807
            );)");

        // Try to create with auto rank
        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER ClassifierRankAuto WITH (
                RESOURCE_POOL="test_pool",
                MEMBER_NAME="test@user"
            );)", EStatus::GENERIC_ERROR,
            "The rank could not be set automatically, the maximum rank of the resource pool classifier is too high: 9223372036854775807");

        // Try to alter to exist rank
        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER `ClassifierRank2^63` SET (
                RANK=42
            );)", EStatus::GENERIC_ERROR, "Classifier with rank 42 already exists, its name ClassifierRank42");

        // Try to reset classifier rank
        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER ClassifierRank42 RESET (
                RANK
            );)", EStatus::GENERIC_ERROR, "Cannot reset property rank");
    }

    Y_UNIT_TEST(TestDoubleCreateResourcePoolClassifier) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery("CREATE RESOURCE POOL test_pool WITH (CONCURRENT_QUERY_LIMIT=10);");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RESOURCE_POOL="test_pool",
                RANK=20
            );)");

        ydb->ExecuteSchemeQuery(R"(
            CREATE RESOURCE POOL CLASSIFIER MyResourcePoolClassifier WITH (
                RESOURCE_POOL="test_pool",
                RANK=1
            );)", EStatus::GENERIC_ERROR, "Conflict with existing key");
    }

    Y_UNIT_TEST(TestAlterNonExistingResourcePoolClassifier) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery("CREATE RESOURCE POOL test WITH (CONCURRENT_QUERY_LIMIT=10);");

        ydb->ExecuteSchemeQuery(R"(
            ALTER RESOURCE POOL CLASSIFIER MyResourcePoolClassifier
                SET (RESOURCE_POOL = "test", RANK = 100),
                RESET (MEMBER_NAME);
            )", EStatus::GENERIC_ERROR, "Classifier with name MyResourcePoolClassifier not found in database with id /Root");
    }

    Y_UNIT_TEST(TestDropNonExistingResourcePoolClassifier) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery("DROP RESOURCE POOL CLASSIFIER MyResourcePoolClassifier;", EStatus::GENERIC_ERROR,
            "Classifier with name MyResourcePoolClassifier not found in database with id /Root");
    }
}

Y_UNIT_TEST_SUITE(ResourcePoolClassifiersSysView) {
    Y_UNIT_TEST(TestResourcePoolClassifiersSysViewOnServerless) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).Create();

        const auto& serverlessTenant = ydb->GetSettings().GetServerlessTenantName();
        const auto& sharedTenant = ydb->GetSettings().GetSharedTenantName();

        auto settings = TQueryRunnerSettings().PoolId("").NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);

        const TString& poolId = "my_pool";
        ydb->ExecuteQueryRetry("Wait TestResourcePoolClassifiersSysViewOnServerless", TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
            CREATE RESOURCE POOL CLASSIFIER a_first_classifier WITH (
                RESOURCE_POOL=")" << poolId << R"(",
                MEMBER_NAME="staff@builtin",
                RANK=1
            );
            CREATE RESOURCE POOL CLASSIFIER b_second_classifier WITH (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID << R"(",
                MEMBER_NAME="boss@builtin",
                RANK=2
            );
        )", settings.Database(serverlessTenant));

        ydb->ExecuteQueryRetry("Wait TestResourcePoolClassifiersSysViewOnServerless", TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
            CREATE RESOURCE POOL CLASSIFIER a_first_classifier_shared WITH (
                RESOURCE_POOL=")" << poolId << R"(",
                MEMBER_NAME="staff@builtin",
                RANK=1
            );
            CREATE RESOURCE POOL CLASSIFIER b_second_classifier_shared WITH (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID << R"(",
                MEMBER_NAME="boss@builtin",
                RANK=2
            );
        )", settings.Database(sharedTenant));

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pool_classifiers` ORDER BY Name ASC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(serverlessTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a_first_classifier");
            auto rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 1);
            auto memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "staff@builtin");
            auto resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "my_pool");

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b_second_classifier");
            rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 2);
            memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "boss@builtin");
            resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pool_classifiers` ORDER BY Name ASC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(sharedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a_first_classifier_shared");
            auto rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 1);
            auto memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "staff@builtin");
            auto resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "my_pool");

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b_second_classifier_shared");
            rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 2);
            memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "boss@builtin");
            resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }
    }

    Y_UNIT_TEST(TestResourcePoolClassifiersSysViewFilters) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).Create();

        const auto& dedicatedTenant = ydb->GetSettings().GetDedicatedTenantName();

        auto settings = TQueryRunnerSettings().PoolId("").NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx);

        const TString& poolId = "my_pool";
        ydb->ExecuteQueryRetry("Wait TestResourcePoolClassifiersSysViewOnServerless", TStringBuilder() << R"(
            CREATE RESOURCE POOL )" << poolId << R"( WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
            CREATE RESOURCE POOL CLASSIFIER a WITH (
                RESOURCE_POOL=")" << poolId << R"(",
                MEMBER_NAME="staff@builtin",
                RANK=1
            );
            CREATE RESOURCE POOL CLASSIFIER b WITH (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID << R"(",
                MEMBER_NAME="boss@builtin",
                RANK=2
            );
            CREATE RESOURCE POOL CLASSIFIER c WITH (
                RESOURCE_POOL=")" << NResourcePool::DEFAULT_POOL_ID << R"(",
                MEMBER_NAME="super_boss@builtin",
                RANK=3
            );
        )", settings.Database(dedicatedTenant));

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pool_classifiers` ORDER BY Name ASC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a");
            auto rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 1);
            auto memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "staff@builtin");
            auto resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "my_pool");

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b");
            rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 2);
            memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "boss@builtin");
            resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "c");
            rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 3);
            memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "super_boss@builtin");
            resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pool_classifiers` ORDER BY Name DESC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "c");
            auto rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 3);
            auto memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "super_boss@builtin");
            auto resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b");
            rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 2);
            memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "boss@builtin");
            resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a");
            rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 1);
            memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "staff@builtin");
            resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "my_pool");

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pool_classifiers` WHERE Name <= "a"
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a");
            auto rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 1);
            auto memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "staff@builtin");
            auto resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "my_pool");

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pool_classifiers` WHERE "a" < Name AND Name < "c"
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b");
            auto rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 2);
            auto memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "boss@builtin");
            auto resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pool_classifiers` WHERE Name >= "c"
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "c");
            auto rank = resultSet.ColumnParser("Rank").GetOptionalInt64();
            UNIT_ASSERT_VALUES_EQUAL(*rank, 3);
            auto memberName = resultSet.ColumnParser("MemberName").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*memberName, "super_boss@builtin");
            auto resourcePool = resultSet.ColumnParser("ResourcePool").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*resourcePool, "default");

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }
    }
}

Y_UNIT_TEST_SUITE(ResourcePoolsSysView) {
    Y_UNIT_TEST(TestResourcePoolsSysViewOnServerless) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).Create();

        const auto& serverlessTenant = ydb->GetSettings().GetServerlessTenantName();
        const auto& sharedTenant = ydb->GetSettings().GetSharedTenantName();

        auto settings = TQueryRunnerSettings().PoolId("").NodeIndex(ydb->GetServerlessTenantInfo().NodeIdx);

        ydb->ExecuteQueryRetry("Wait TestResourcePoolClassifiersSysViewOnServerless", TStringBuilder() << R"(
            CREATE RESOURCE POOL a WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
            CREATE RESOURCE POOL b WITH (
                CONCURRENT_QUERY_LIMIT=2,
                QUEUE_SIZE=0
            );
        )", settings.Database(serverlessTenant));

        ydb->ExecuteQueryRetry("Wait TestResourcePoolClassifiersSysViewOnServerless", TStringBuilder() << R"(
            CREATE RESOURCE POOL c WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
            CREATE RESOURCE POOL d WITH (
                CONCURRENT_QUERY_LIMIT=2,
                QUEUE_SIZE=0
            );
        )", settings.Database(sharedTenant));

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pools` ORDER BY Name ASC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(serverlessTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a");
            auto concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 1);
            auto queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            auto databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            auto resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            auto totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            auto queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            auto queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            auto totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 2);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "default");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, -1);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, -1);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pools` ORDER BY Name ASC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(sharedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "c");
            auto concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 1);
            auto queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            auto databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            auto resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            auto totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            auto queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            auto queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            auto totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "d");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 2);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "default");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, -1);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, -1);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);
            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }
    }

    Y_UNIT_TEST(TestResourcePoolsSysViewFilters) {
        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).Create();

        const auto& dedicatedTenant = ydb->GetSettings().GetDedicatedTenantName();

        auto settings = TQueryRunnerSettings().PoolId("").NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx);

        const TString& poolId = "my_pool";
        ydb->ExecuteQueryRetry("Wait TestResourcePoolClassifiersSysViewOnServerless", TStringBuilder() << R"(
            CREATE RESOURCE POOL a WITH (
                CONCURRENT_QUERY_LIMIT=1,
                QUEUE_SIZE=0
            );
            CREATE RESOURCE POOL b WITH (
                CONCURRENT_QUERY_LIMIT=2,
                QUEUE_SIZE=0
            );
            CREATE RESOURCE POOL c WITH (
                CONCURRENT_QUERY_LIMIT=3,
                QUEUE_SIZE=0
            );
        )", settings.Database(dedicatedTenant));

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pools` ORDER BY Name ASC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a");
            auto concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 1);
            auto queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            auto databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            auto resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            auto totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            auto queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            auto queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            auto totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 2);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "c");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 3);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "default");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, -1);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, -1);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pools` ORDER BY Name DESC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "default");
            auto concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, -1);
            auto queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, -1);
            auto databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            auto resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            auto totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            auto queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            auto queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            auto totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "c");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 3);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 2);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "a");
            concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 1);
            queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pools` WHERE "a" < Name AND Name < "c"
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "b");
            auto concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 2);
            auto queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 0);
            auto databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            auto resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            auto totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            auto queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            auto queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            auto totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pools` WHERE Name >= "default"
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "default");
            auto concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, -1);
            auto queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, -1);
            auto databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            auto resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            auto totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            auto queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            auto queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            auto totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }
    }
}

Y_UNIT_TEST_SUITE(DefaultPoolSettings) {
    Y_UNIT_TEST(TestResourcePoolsSysViewFilters) {
        NKikimrConfig::TWorkloadManagerConfig config;
        config.SetConcurrentQueryLimit(10);
        config.SetQueueSize(100);

        auto ydb = TYdbSetupSettings().CreateSampleTenants(true).EnableResourcePoolsOnServerless(true).WorkloadManagerConfig(config).Create();

        const auto& dedicatedTenant = ydb->GetSettings().GetDedicatedTenantName();

        auto settings = TQueryRunnerSettings().PoolId("").NodeIndex(ydb->GetDedicatedTenantInfo().NodeIdx);

        {   // Check tables
            auto result = ydb->ExecuteQuery(R"(
                SELECT * FROM `.sys/resource_pools` ORDER BY Name ASC
            )", settings.PoolId(NResourcePool::DEFAULT_POOL_ID).Database(dedicatedTenant));
            TSampleQueries::CheckSuccess(result);

            NYdb::TResultSetParser resultSet(result.GetResultSet(0));
            UNIT_ASSERT_C(resultSet.TryNextRow(), "Unexpected row count");

            auto name = resultSet.ColumnParser("Name").GetOptionalUtf8();
            UNIT_ASSERT_VALUES_EQUAL(*name, "default");
            auto concurrentQueryLimit = resultSet.ColumnParser("ConcurrentQueryLimit").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*concurrentQueryLimit, 10);
            auto queueSize = resultSet.ColumnParser("QueueSize").GetOptionalInt32();
            UNIT_ASSERT_VALUES_EQUAL(*queueSize, 100);
            auto databaseLoadCpuThreshold = resultSet.ColumnParser("DatabaseLoadCpuThreshold").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*databaseLoadCpuThreshold, -1);
            auto resourceWeight = resultSet.ColumnParser("ResourceWeight").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*resourceWeight, -1);
            auto totalCpuLimitPercentPerNode = resultSet.ColumnParser("TotalCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalCpuLimitPercentPerNode, -1);
            auto queryCpuLimitPercentPerNode = resultSet.ColumnParser("QueryCpuLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryCpuLimitPercentPerNode, -1);
            auto queryMemoryLimitPercentPerNode = resultSet.ColumnParser("QueryMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*queryMemoryLimitPercentPerNode, -1);
            auto totalMemoryLimitPercentPerNode = resultSet.ColumnParser("TotalMemoryLimitPercentPerNode").GetOptionalDouble();
            UNIT_ASSERT_VALUES_EQUAL(*totalMemoryLimitPercentPerNode, -1);

            UNIT_ASSERT_C(!resultSet.TryNextRow(), "Unexpected row count");
        }
    }
}

Y_UNIT_TEST_SUITE(HasPredicatesClassifierFeatureFlagDisabled) {
    Y_UNIT_TEST(CreateWithHasFullScanIsRejected) {
        auto ydb = MakeYdbWithAdvancedDisabled();

        auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_full_scan WITH (
                RESOURCE_POOL="default",
                HAS_FULL_SCAN='/Root/.*',
                RANK=100
            );
        )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));

        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Advanced resource pool classifier properties");
    }

    Y_UNIT_TEST(CreateWithHasPathIsRejected) {
        auto ydb = MakeYdbWithAdvancedDisabled();

        auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_has_path WITH (
                RESOURCE_POOL="default",
                HAS_PATH='/Root/mydb/.*',
                RANK=200
            );
        )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));

        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Advanced resource pool classifier properties");
    }

    Y_UNIT_TEST(CreateWithHasStreamIsRejected) {
        auto ydb = MakeYdbWithAdvancedDisabled();

        auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_has_stream WITH (
                RESOURCE_POOL="default",
                HAS_STREAM='true',
                RANK=300
            );
        )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));

        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Advanced resource pool classifier properties");
    }

    Y_UNIT_TEST(CreateWithHasAppNameIsRejected) {
        auto ydb = MakeYdbWithAdvancedDisabled();

        auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_has_app_name WITH (
                RESOURCE_POOL="default",
                HAS_APP_NAME='myapp',
                RANK=350
            );
        )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));

        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Advanced resource pool classifier properties");
    }

    Y_UNIT_TEST(AlterWithHasFullScanIsRejected) {
        // Create a basic classifier first (no advanced props) — should succeed.
        auto ydb = MakeYdbWithAdvancedDisabled();

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_basic WITH (
                RESOURCE_POOL="default",
                RANK=500
            );
        )");

        // ALTER to add HAS_FULL_SCAN — should fail.
        auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
            ALTER RESOURCE POOL CLASSIFIER cl_basic SET (
                HAS_FULL_SCAN='/Root/.*'
            );
        )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));

        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Advanced resource pool classifier properties");
    }

    Y_UNIT_TEST(CreateWithoutAdvancedPropsSucceeds) {
        // Plain classifier must still work even when the flag is off.
        auto ydb = MakeYdbWithAdvancedDisabled();

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_plain WITH (
                RESOURCE_POOL="default",
                RANK=600
            );
        )");
        // If we get here without an exception, the creation succeeded.
    }
}

Y_UNIT_TEST_SUITE(HasPredicatesFeatureFlagEnabled) {
    Y_UNIT_TEST(CreateWithHasFullScanSucceeds) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_full_scan_ok WITH (
                RESOURCE_POOL="default",
                HAS_FULL_SCAN='/Root/.*',
                RANK=100
            );
        )");
    }
}

Y_UNIT_TEST_SUITE(RejectActionClassifierFeatureFlagDisabled) {
    Y_UNIT_TEST(CreateWithActionRejectIsRejected) {
        auto ydb = MakeYdbWithRejectActionDisabled();

        auto result = ydb->ExecuteQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_action_reject WITH (
                ACTION="reject",
                RANK=400
            );
        )", TQueryRunnerSettings().PoolId(NResourcePool::DEFAULT_POOL_ID));

        UNIT_ASSERT_VALUES_UNEQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToOneLineString(), "Resource pool classifier action property is disabled");
    }
}

Y_UNIT_TEST_SUITE(RejectActionFeatureFlagEnabled) {
    Y_UNIT_TEST(CreateWithActionRejectSucceeds) {
        auto ydb = TYdbSetupSettings().Create();

        ydb->ExecuteSchemeQuery(TStringBuilder() << R"(
            CREATE RESOURCE POOL CLASSIFIER cl_reject_ok WITH (
                ACTION="reject",
                RANK=200
            );
        )");
    }
}

namespace {

using namespace NYdb::NQuery;

void CheckQueryResult(TExecuteQueryResult result) {
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
    NKqp::CompareYson(R"([
        [[3u];[1]];
        [[4000000003u];[1]]
    ])", FormatResultSetYson(result.GetResultSet(0)));
}

NYdb::NQuery::TScriptExecutionOperation WaitScriptExecutionOperation(
    const NYdb::TOperation::TOperationId& operationId, const NYdb::TDriver& ydbDriver, i32 tries = -1) {
    NYdb::NOperation::TOperationClient client(ydbDriver);
    while (1) {
        auto op = client.Get<NYdb::NQuery::TScriptExecutionOperation>(operationId).GetValueSync();
        if (op.Ready() || tries == 0) {
            return op;
        }
        UNIT_ASSERT_C(op.Status().IsSuccess(), op.Status().GetStatus() << ":" << op.Status().GetIssues().ToString());
        if (tries > 0) {
            --tries;
        }
        Sleep(TDuration::MilliSeconds(10));
    }
}

void CheckScriptResults(TScriptExecutionOperation scriptExecutionOperation, TScriptExecutionOperation readyOp, TQueryClient& db) {
    UNIT_ASSERT_EQUAL_C(readyOp.Metadata().ExecStatus, EExecStatus::Completed, readyOp.Status().GetIssues().ToString());
    UNIT_ASSERT_EQUAL(readyOp.Metadata().ExecMode, EExecMode::Execute);
    UNIT_ASSERT_EQUAL(readyOp.Metadata().ExecutionId, scriptExecutionOperation.Metadata().ExecutionId);
    UNIT_ASSERT_STRING_CONTAINS(readyOp.Metadata().ScriptContent.Text, "SELECT 42");
    UNIT_ASSERT_VALUES_EQUAL(readyOp.Metadata().ResultSetsMeta.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(readyOp.Metadata().ResultSetsMeta.front().Columns.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(readyOp.Metadata().ResultSetsMeta.front().Columns[0].Name, "column0");
    UNIT_ASSERT_EQUAL(
        readyOp.Metadata().ResultSetsMeta.front().Columns[0].Type.GetProto().type_id(), Ydb::Type::PrimitiveTypeId::Type_PrimitiveTypeId_INT32);

    TFetchScriptResultsResult results = db.FetchScriptResults(scriptExecutionOperation.Id(), 0).ExtractValueSync();
    UNIT_ASSERT_C(results.IsSuccess(), results.GetIssues().ToString());
    TResultSetParser resultSet(results.ExtractResultSet());
    UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnsCount(), 1);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);
    UNIT_ASSERT(resultSet.TryNextRow());
    UNIT_ASSERT_VALUES_EQUAL(resultSet.ColumnParser(0).GetInt32(), 42);
}

}   // anonymous namespace

Y_UNIT_TEST_SUITE(WorkloadManagerResourcePool) {
    Y_UNIT_TEST(ExecuteQueryWithWorkloadManager) {
        NKqp::TKikimrSettings serverSettings = NKqp::TKikimrSettings().SetEnableResourcePools(true);
        serverSettings.AppConfig.MutableFeatureFlags()->SetEnableResourcePools(true);
        auto kikimr = NKqp::TKikimrRunner(serverSettings);
        auto db = kikimr.GetQueryClient();

        TExecuteQuerySettings settings;

        {   // Existing pool
            settings.ResourcePool("default");

            const TString query = "SELECT Key, Value2 FROM TwoShard WHERE Value2 > 0 ORDER BY Key";
            auto result = db.ExecuteQuery(query, TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
            CheckQueryResult(result);
        }

        {   // Not existing pool (check workload manager enabled)
            settings.ResourcePool("another_pool_id");

            const TString query = "SELECT Key, Value2 FROM TwoShard WHERE Value2 > 0 ORDER BY Key";
            auto result = db.ExecuteQuery(query, TTxControl::BeginTx().CommitTx(), settings).ExtractValueSync();
            TSampleQueries::CheckNotFound(result, "another_pool_id");
        }
    }

    Y_UNIT_TEST(ExecuteQueryWithResourcePoolClassifier) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableResourcePools(true);

        auto kikimr = NKqp::TKikimrRunner(NKqp::TKikimrSettings(config).SetEnableResourcePools(true));
        auto db = kikimr.GetQueryClient();

        const TString userSID = TStringBuilder() << "test@" << BUILTIN_ACL_DOMAIN;
        const TString schemeSql = TStringBuilder() << R"(
            CREATE RESOURCE POOL MyPool WITH (
                CONCURRENT_QUERY_LIMIT=0
            );
            CREATE RESOURCE POOL CLASSIFIER MyPoolClassifier WITH (
                RESOURCE_POOL="MyPool",
                MEMBER_NAME=")" << userSID << R"("
            );
            GRANT ALL ON `/Root` TO `)" << userSID << R"(`;
        )";
        auto schemeResult = db.ExecuteQuery(schemeSql, TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(schemeResult.GetStatus(), EStatus::SUCCESS, schemeResult.GetIssues().ToString());

        auto testUserClient = kikimr.GetQueryClient(TClientSettings().AuthToken(userSID));
        const TDuration timeout = TDuration::Seconds(5);
        const TInstant start = TInstant::Now();
        while (TInstant::Now() - start <= timeout) {
            const TString query = "SELECT 42;";
            auto result = testUserClient.ExecuteQuery(query, TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            if (!result.IsSuccess()) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::PRECONDITION_FAILED, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(
                    result.GetIssues().ToString(), "Resource pool MyPool was disabled due to zero concurrent query limit");
                return;
            }

            Cerr << "Wait resource pool classifier " << TInstant::Now() - start << ": status = " << result.GetStatus()
                 << ", issues = " << result.GetIssues().ToOneLineString() << "\n";
            Sleep(TDuration::Seconds(1));
        }
        UNIT_ASSERT_C(false, "Waiting resource pool classifier timeout. Spent time " << TInstant::Now() - start << " exceeds limit " << timeout);
    }

    Y_UNIT_TEST(ExecuteScriptWithWorkloadManager) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableResourcePools(true);

        auto kikimr = NKqp::TKikimrRunner(NKqp::TKikimrSettings(config).SetEnableResourcePools(true).SetEnableScriptExecutionOperations(true));
        auto db = kikimr.GetQueryClient();

        TExecuteScriptSettings settings;

        {   // Existing pool
            settings.ResourcePool("default");

            auto scripOp = db.ExecuteScript("SELECT 42", settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(scripOp.Status().GetStatus(), EStatus::SUCCESS, scripOp.Status().GetIssues().ToString());
            CheckScriptResults(scripOp, WaitScriptExecutionOperation(scripOp.Id(), kikimr.GetDriver()), db);
        }

        {   // Not existing pool (check workload manager enabled)
            settings.ResourcePool("another_pool_id");

            auto scripOp = db.ExecuteScript("SELECT 42", settings).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(scripOp.Status().GetStatus(), EStatus::SUCCESS, scripOp.Status().GetIssues().ToString());

            auto readyOp = WaitScriptExecutionOperation(scripOp.Id(), kikimr.GetDriver());
            UNIT_ASSERT_EQUAL_C(readyOp.Metadata().ExecStatus, EExecStatus::Failed, readyOp.Status().GetIssues().ToOneLineString());
            TSampleQueries::CheckNotFound(readyOp.Status(), "another_pool_id");
        }
    }
}

}   // namespace NKikimr::NWorkloadManager
