#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/path.h>
#include <ydb/core/kqp/common/simple/services.h>

#include <ydb/services/workload_manager/common/events.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/service/service.h>
#include <ydb/services/workload_manager/tables/table_queries.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

namespace NKikimr::NWorkloadManager {

namespace {

using namespace NActors;
using namespace NWorkloadManager;

void CheckPoolDescription(
    TIntrusivePtr<IYdbSetup> ydb, ui64 expectedQueueSize, ui64 expectedInFlight, TDuration leaseDuration = FUTURE_WAIT_TIMEOUT) {
    const auto& description = ydb->GetPoolDescription(leaseDuration);
    UNIT_ASSERT_VALUES_EQUAL(description.DelayedRequests, expectedQueueSize);
    UNIT_ASSERT_VALUES_EQUAL(description.RunningRequests, expectedInFlight);
}

void DelayRequest(TIntrusivePtr<IYdbSetup> ydb, const TRequestKey& requestKey, TDuration leaseDuration = FUTURE_WAIT_TIMEOUT) {
    const auto& settings = ydb->GetSettings();
    auto runtime = ydb->GetRuntime();
    const auto& edgeActor = runtime->AllocateEdgeActor();

    constexpr ui64 cookie = 73;
    runtime->Register(CreateDelayRequestActor(edgeActor, CanonizePath(settings.DomainName_), settings.PoolId_, requestKey, TInstant::Now(),
        std::nullopt, leaseDuration, runtime->GetAppData().Counters, cookie));
    auto response = runtime->GrabEdgeEvent<TEvPrivate::TEvDelayRequestResponse>(edgeActor, FUTURE_WAIT_TIMEOUT);
    UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
    UNIT_ASSERT(response->Get()->RequestKey == requestKey);
}

void StartRequest(TIntrusivePtr<IYdbSetup> ydb, const TRequestKey& requestKey, TDuration leaseDuration = FUTURE_WAIT_TIMEOUT) {
    const auto& settings = ydb->GetSettings();
    auto runtime = ydb->GetRuntime();
    const auto& edgeActor = runtime->AllocateEdgeActor();

    constexpr ui64 cookie = 91;
    runtime->Register(CreateStartRequestActor(
        edgeActor, CanonizePath(settings.DomainName_), settings.PoolId_, requestKey, leaseDuration, runtime->GetAppData().Counters, cookie));
    auto response = runtime->GrabEdgeEvent<TEvPrivate::TEvStartRequestResponse>(edgeActor, FUTURE_WAIT_TIMEOUT);
    UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());
    UNIT_ASSERT_VALUES_EQUAL(response->Cookie, cookie);
    UNIT_ASSERT(response->Get()->RequestKey == requestKey);
    UNIT_ASSERT_VALUES_EQUAL(response->Get()->NodeId, runtime->GetNodeId());
}

}   // anonymous namespace

Y_UNIT_TEST_SUITE(KqpWorkloadServiceTables) {
    Y_UNIT_TEST(TestCreateWorkloadServiceTables) {
        constexpr ui32 nodesCount = 5;
        auto ydb = TYdbSetupSettings().NodeCount(nodesCount).ConcurrentQueryLimit(nodesCount).Create();

        std::vector<TQueryRunnerResultAsync> asyncResults;
        asyncResults.reserve(nodesCount);
        for (size_t i = 0; i < nodesCount; ++i) {
            asyncResults.emplace_back(ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().NodeIndex(i)));
        }

        for (const auto& result : asyncResults) {
            TSampleQueries::TSelect42::CheckResult(result.GetResult());
        }

        // Check that tables in .metadata/workload_manager created
        auto listResult = ydb->GetSchemeClient()
                              .ListDirectory(CanonizePath({ ydb->GetSettings().DomainName_, ".metadata/workload_manager" }))
                              .GetValue(FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL_C(listResult.GetStatus(), NYdb::EStatus::SUCCESS, listResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(listResult.GetChildren().size(), 3);
    }

    Y_UNIT_TEST(TestTablesIsNotCreatingForUnlimitedPool) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(-1).Create();

        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));

        // Check that there is no .metadata folder
        auto listResult = ydb->GetSchemeClient()
                              .ListDirectory(CanonizePath({ ydb->GetSettings().DomainName_, ".metadata", "workload_manager" }))
                              .GetValue(FUTURE_WAIT_TIMEOUT);
        UNIT_ASSERT_VALUES_EQUAL_C(listResult.GetStatus(), NYdb::EStatus::SUCCESS, listResult.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(listResult.GetChildren().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(listResult.GetChildren()[0].Name, "pools");
    }

    Y_UNIT_TEST(TestPoolStateFetcherActor) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).Create();

        // Create tables
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));

        CheckPoolDescription(ydb, 0, 0);

        auto request = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(request);
        CheckPoolDescription(ydb, 0, 1);

        DelayRequest(ydb, { "test_session", 1 });
        CheckPoolDescription(ydb, 1, 1);
    }

    Y_UNIT_TEST(TestCleanupChecksPlacementId) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(2).Create();
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));
        const auto& settings = ydb->GetSettings();
        auto runtime = ydb->GetRuntime();
        auto cleanup = [&](ui64 placementId) {
            const auto edge = runtime->AllocateEdgeActor();
            runtime->Register(CreateCleanupRequestsActor(edge, CanonizePath(settings.DomainName_), settings.PoolId_,
                { { "session", placementId }, { "queued", placementId } }, runtime->GetAppData().Counters));
            auto response = runtime->GrabEdgeEvent<TEvPrivate::TEvCleanupRequestsResponse>(edge, FUTURE_WAIT_TIMEOUT);
            UNIT_ASSERT_VALUES_EQUAL_C(response->Get()->Status, Ydb::StatusIds::SUCCESS, response->Get()->Issues.ToOneLineString());
        };

        StartRequest(ydb, { "session", 1 });
        StartRequest(ydb, { "session", 2 });
        DelayRequest(ydb, { "queued", 2 });
        CheckPoolDescription(ydb, 1, 1);
        cleanup(1);
        CheckPoolDescription(ydb, 1, 1);
        cleanup(2);
        CheckPoolDescription(ydb, 0, 0);
    }

    Y_UNIT_TEST(TestUpgradePlacementColumns) {
        auto ydb = TYdbSetupSettings().PoolId("upgrade").ConcurrentQueryLimit(3).Create();
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));
        ydb->ExecuteSchemeQuery("ALTER TABLE `.metadata/workload_manager/delayed_requests` DROP COLUMN placement_id");
        ydb->ExecuteSchemeQuery("ALTER TABLE `.metadata/workload_manager/running_requests` DROP COLUMN placement_id");

        // An older node can have an active request while this node upgrades the shared tables.
        TSampleQueries::CheckSuccess(ydb->ExecuteQuery(R"(
            UPSERT INTO `.metadata/workload_manager/running_requests`
                (database, pool_id, node_id, session_id, lease_deadline)
            VALUES ("/Root", "upgrade", 42u, "legacy", CurrentUtcTimestamp() + Interval("PT5M"));
        )", TQueryRunnerSettings().PoolId("default")));

        ydb->StopWorkloadService();
        auto runtime = ydb->GetRuntime();
        auto service = runtime->Register(CreateService(NWorkloadManager::GetWorkloadManagerCounters(runtime->GetAppData().Counters)));
        runtime->RegisterService(MakeServiceId(runtime->GetNodeId()), service);
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));
        StartRequest(ydb, { "session", 1 });
        DelayRequest(ydb, { "queued", 2 });
        CheckPoolDescription(ydb, 1, 2);
    }

    Y_UNIT_TEST(TestCleanupOnServiceRestart) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).Create();

        // Create tables
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));

        StartRequest(ydb, { "test_session", 1 }, 2 * FUTURE_WAIT_TIMEOUT);
        DelayRequest(ydb, { "test_session", 1 }, 2 * FUTURE_WAIT_TIMEOUT);
        CheckPoolDescription(ydb, 1, 1);

        // Restart workload service
        ydb->StopWorkloadService();
        auto runtime = ydb->GetRuntime();
        runtime->Register(CreateService(NWorkloadManager::GetWorkloadManagerCounters(runtime->GetAppData().Counters)));

        // Check that tables will be cleanuped
        ydb->WaitPoolState({ .DelayedRequests = 0, .RunningRequests = 0 });
    }

    Y_UNIT_TEST(TestLeaseExpiration) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).QueryCancelAfter(TDuration::Zero()).Create();

        // Create tables
        auto hangingRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().HangUpDuringExecution(true));
        ydb->WaitQueryExecution(hangingRequest);

        auto delayedRequest = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().ExecutionExpected(false));
        ydb->WaitPoolState({ .DelayedRequests = 1, .RunningRequests = 1 });

        ydb->StopWorkloadService();
        ydb->WaitPoolHandlersCount(0);

        // Check that lease expired
        IYdbSetup::WaitFor(TDuration::Seconds(60), "lease expiration", [ydb](TString& errorString) {
            auto description = ydb->GetPoolDescription(TDuration::Zero());

            errorString = TStringBuilder() << "delayed = " << description.DelayedRequests << ", running = " << description.RunningRequests;
            return description.AmountRequests() == 0;
        });
    }

    Y_UNIT_TEST(TestLeaseUpdates) {
        auto ydb = TYdbSetupSettings().ConcurrentQueryLimit(1).Create();

        // Create tables
        TSampleQueries::TSelect42::CheckResult(ydb->ExecuteQuery(TSampleQueries::TSelect42::Query));
        ydb->StopWorkloadService();
        ydb->WaitPoolHandlersCount(0);

        const TDuration leaseDuration = TDuration::Seconds(10);
        StartRequest(ydb, { "test_session", 1 }, leaseDuration);
        DelayRequest(ydb, { "test_session", 1 }, leaseDuration);
        CheckPoolDescription(ydb, 1, 1, leaseDuration);

        // Wait lease duration time and check state
        Sleep(2 * leaseDuration / 3);
        CheckPoolDescription(ydb, 1, 1);

        Sleep(2 * leaseDuration / 3);
        CheckPoolDescription(ydb, 1, 1);
    }
}

}   // namespace NKikimr::NWorkloadManager
