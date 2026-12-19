#include "kqp_compute_scheduler_service.h"
#include "kqp_schedulable_task.h"
#include "tree/dynamic.h"

#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/library/actors/core/mon_stats.h>
#include <ydb/services/workload_manager/events.h>
#include <ydb/services/workload_manager/service/service.h>
#include <ydb/services/workload_manager/ut/common/workload_service_ut_common.h>

#include <ydb/library/testlib/helpers.h>

namespace NKikimr::NKqp {

using namespace NWorkloadManager;

Y_UNIT_TEST_SUITE(KqpComputeSchedulerService) {

    Y_UNIT_TEST_TWIN(WakeupRescalesExistingPool, AutoscalingOnStart) {
        float potential = 4;
        ui32 potentialReads = 0;
        TTestBasicRuntime runtime;
        runtime.Initialize(TAppPrepare().Unwrap());
        if (AutoscalingOnStart) {
            runtime.GetAppData().FeatureFlags.SetEnableComputeSchedulerCpuAutoscaling(true);
        }
        const auto userPoolId = runtime.GetAppData().UserPoolId;
        runtime.StubExecutorPoolState = [&](ui32 id, NActors::TExecutorPoolState& state) {
            UNIT_ASSERT_VALUES_EQUAL(id, userPoolId);
            ++potentialReads;
            state.CurrentLimit = 1;
            state.MaxLimit = 16;
            state.PossibleMaxLimit = potential;
        };
        auto scheduler = std::make_shared<NScheduler::TComputeScheduler>(
            MakeIntrusive<TKqpCounters>(MakeIntrusive<NMonitoring::TDynamicCounters>()), NScheduler::TOptions{});
        runtime.GetAppData().KqpComputeScheduler = scheduler;
        const auto config = runtime.AllocateEdgeActor();
        runtime.RegisterService(NConsole::MakeConfigsDispatcherID(runtime.GetNodeId()), config);
        const auto workload = runtime.AllocateEdgeActor();
        runtime.RegisterService(NWorkloadManager::MakeServiceId(runtime.GetNodeId()), workload);
        const auto service = runtime.Register(CreateKqpComputeSchedulerService(TDuration::Hours(1)));
        runtime.GrabEdgeEvent<NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest>(config);

        // The test executor reports no MaxThreadCount, so the static limit is one core.
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalCpuLimit(), AutoscalingOnStart ? 4 : 1);
        scheduler->AddOrUpdateDatabase("db", {});
        NResourcePool::TPoolSettings settings;
        settings.TotalCpuLimitPercentPerNode = 50;
        settings.ResourceWeight = 1;
        runtime.Send(service, workload, new NScheduler::TEvAddPool("db", "pool", settings));
        auto query = scheduler->GetReadQuery("db", "pool").first;
        UNIT_ASSERT(query);
        auto* pool = query->GetParent();
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuLimit(), AutoscalingOnStart ? 2 : 1);

        auto configure = [&](bool enabled) {
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            request->Record.MutableConfig()->MutableFeatureFlags()->SetEnableComputeSchedulerCpuAutoscaling(enabled);
            runtime.Send(service, config, request.Release());
            runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(config);
        };
        auto tick = [&](float capacity, ui64 expected) {
            potential = capacity;
            runtime.Send(service, workload, new NActors::TEvents::TEvWakeup());
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalCpuLimit(), expected);
            UNIT_ASSERT_VALUES_EQUAL(query->GetSnapshot()->TotalLimit, expected);
        };
        if (!AutoscalingOnStart) {
            tick(4, 1);
            UNIT_ASSERT_VALUES_EQUAL(potentialReads, 0);
            configure(true);
            UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalCpuLimit(), 4);
            UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuLimit(), 2);
        }
        tick(7.25f, 8);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuLimit(), 4);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuGuarantee(), 8);
        configure(false);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalCpuLimit(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuLimit(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuGuarantee(), 1);
        const auto reads = potentialReads;
        tick(4, 1);
        UNIT_ASSERT_VALUES_EQUAL(potentialReads, reads);
        configure(true);
        UNIT_ASSERT_VALUES_EQUAL(scheduler->GetTotalCpuLimit(), 4);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuLimit(), 2);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuGuarantee(), 4);
        tick(0, 1);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuLimit(), 1);
        UNIT_ASSERT_VALUES_EQUAL(pool->GetCpuGuarantee(), 1);

        settings.TotalCpuLimitPercentPerNode = 100;
        runtime.Send(service, workload, new TEvUpdatePoolInfo("db", "pool", settings, std::nullopt));
        const auto [limitedQuery, readLimit] = scheduler->GetReadQuery("db", "pool");
        UNIT_ASSERT(limitedQuery == query);
        UNIT_ASSERT(readLimit);
        UNIT_ASSERT_VALUES_EQUAL(*readLimit, TDuration::Seconds(1));
        settings.TotalCpuLimitPercentPerNode = -1;
        runtime.Send(service, workload, new TEvUpdatePoolInfo("db", "pool", settings, std::nullopt));
        tick(3, 3);
        UNIT_ASSERT(!pool->CpuLimit);
        const auto [unlimitedQuery, clearedLimit] = scheduler->GetReadQuery("db", "pool");
        UNIT_ASSERT(unlimitedQuery == query);
        UNIT_ASSERT(!clearedLimit);

        runtime.Send(service, workload, new NScheduler::TEvAddPool("db", "sibling", settings));
        const auto a = scheduler->AddOrUpdateQuery("db", "pool", 1, {});
        const auto b = scheduler->AddOrUpdateQuery("db", "sibling", 2, {});
        const auto taskA = std::make_shared<NScheduler::TSchedulableTask>(a);
        const auto taskB = std::make_shared<NScheduler::TSchedulableTask>(b);
        tick(2, 2);
        UNIT_ASSERT_VALUES_EQUAL(a->GetSnapshot()->FairShare, 1);
        UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->FairShare, 1);
        tick(1, 1);
        const auto first = a->GetSnapshot()->FairShare;
        UNIT_ASSERT_VALUES_EQUAL(first + b->GetSnapshot()->FairShare, 1);
        tick(1, 1);
        UNIT_ASSERT_VALUES_EQUAL(a->GetSnapshot()->FairShare, 1 - first);
        UNIT_ASSERT_VALUES_EQUAL(b->GetSnapshot()->FairShare, first);

        const auto sleeper = first ? taskA : taskB;
        const auto actor = runtime.AllocateEdgeActor();
        sleeper->RegisterForResume(actor);
        sleeper->IncreaseThrottle();
        tick(2, 2);
        auto wakeup = runtime.GrabEdgeEventIf<NActors::TEvents::TEvWakeup>(
            actor, NScheduler::TSchedulableTask::IsResumeEvent, TDuration::MilliSeconds(1));
        UNIT_ASSERT(wakeup);
        sleeper->DecreaseThrottle();
    }

    /* Scenario:
        - Create resource pool with zero CPU.
        - Enable or disable Scheduler on start.
        - Run query inside this pool.
        - Query shouldn't timeout or shouldn't be cancelled by timeout.
     */
    Y_UNIT_TEST_TWIN(FeatureFlagOnStart, Enabled) {
        auto ydb = TYdbSetupSettings()
            .EnableResourcePools(true)
            .EnableResourcePoolsScheduler(Enabled)
            .Create();

        const TString& poolId = "zero_pool";
        NResourcePool::TPoolSettings poolSettings;
        poolSettings.TotalCpuLimitPercentPerNode = 0;
        poolSettings.QueryCancelAfter = TDuration::Seconds(10);
        ydb->CreateResourcePool(poolId, poolSettings);

        auto request = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(poolId));
        const auto& result = request.GetResult();
        UNIT_ASSERT_EQUAL(result.Response.GetResponse().GetEffectivePoolId(), poolId);
        if (!Enabled) {
            TSampleQueries::TSelect42::CheckResult(result);
        } else {
            TSampleQueries::CheckCancelled(result);
        }
    }

    /* Scenario:
        - Create resource pool with zero CPU.
        - Enable Scheduler on start, but disable Workload Manager.
        - Run query inside this pool - it should actually go to default pool.
        - Query shouldn't timeout.
     */
    Y_UNIT_TEST(EnabledSchedulerWithDisabledWorkloadManager) {
        auto ydb = TYdbSetupSettings()
            .EnableResourcePools(false)
            .EnableResourcePoolsScheduler(true)
            .Create();

        const TString& poolId = "zero_pool";
        NResourcePool::TPoolSettings poolSettings;
        poolSettings.TotalCpuLimitPercentPerNode = 0;
        poolSettings.QueryCancelAfter = TDuration::Seconds(10);
        ydb->CreateResourcePool(poolId, poolSettings);

        auto request = ydb->ExecuteQueryAsync(TSampleQueries::TSelect42::Query, TQueryRunnerSettings().PoolId(poolId));
        auto result = request.GetResult();
        UNIT_ASSERT_EQUAL(result.Response.GetResponse().GetEffectivePoolId(), NResourcePool::DEFAULT_POOL_ID);
        TSampleQueries::TSelect42::CheckResult(result);
    }

}

} // namespace NKikimr::NKqp
