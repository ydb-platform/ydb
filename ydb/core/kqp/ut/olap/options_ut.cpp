#include "helpers/local.h"

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_base.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/resource_pools/resource_pool_settings.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/conveyor_composite/usage/events.h>
#include <ydb/core/tx/priorities/usage/events.h>
#include <ydb/core/tx/priorities/usage/service.h>

#include <ydb/services/workload_manager/actors/workload_manager_state_actor.h>
#include <ydb/services/workload_manager/common/service_id.h>
#include <ydb/services/workload_manager/events.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpOlapOptions) {
    NKikimrSchemeOp::TColumnTableSchemeOptions DescribeStoreOptions(TKikimrRunner& kikimr, const TString& storePath) {
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        const auto describe = DescribeTable(&kikimr.GetTestServer(), runtime->AllocateEdgeActor(), storePath);
        const auto& presets = describe.GetPathDescription().GetColumnStoreDescription().GetSchemaPresets();
        UNIT_ASSERT_VALUES_EQUAL(presets.size(), 1);
        return presets[0].GetSchema().GetOptions();
    }

    void ExecuteScheme(TKikimrRunner& kikimr, const TString& query) {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
    }

    void ExecuteSchemeFail(TKikimrRunner& kikimr, const TString& query, const TString& expectedError) {
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), query);
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), expectedError);
    }

    Y_UNIT_TEST(ResetOptions) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        TLocalHelper(kikimr).CreateTestOlapTable("olapTable", "olapStore", 1, 1);
        const TString store = "/Root/olapStore";

        ExecuteScheme(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS,
            COMPACTION_RESOURCE_POOL=`default`);)");
        ExecuteSchemeFail(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS,
            COMPACTION_RESOURCE_POOL=`missing`);)", "Unknown compaction resource pool 'missing'");
        auto result = kikimr.GetQueryClient().ExecuteQuery(
            "CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50);", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        ExecuteScheme(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS,
            SCAN_READER_POLICY_NAME=`SIMPLE`, DEDUPLICATION_ENABLED=`false`, CACHE_BLOBS_AFTER_WRITE=`true`, COMPACTION_RESOURCE_POOL=`maintenance`,
            `INSERT_OPTIONS.BUILD_INDEXES_ENABLED`=`true`, `INSERT_OPTIONS.BUILD_INDEXES_MIN_BLOB_BYTES`=`1024`,
            `COMPACTION_PLANNER.CLASS_NAME`=`tiling`, `METADATA_MEMORY_MANAGER.CLASS_NAME`=`local_db`);)");
        {
            const auto options = DescribeStoreOptions(kikimr, store);
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "SIMPLE");
            UNIT_ASSERT_VALUES_EQUAL(options.GetCompactionResourcePool(), "maintenance");
            UNIT_ASSERT(options.HasDeduplicationEnabled());
            UNIT_ASSERT(!options.GetDeduplicationEnabled());
            UNIT_ASSERT(options.GetCacheBlobsAfterWrite());
            UNIT_ASSERT(options.GetInsertOptions().GetBuildIndexesEnabled());
            UNIT_ASSERT_VALUES_EQUAL(options.GetInsertOptions().GetBuildIndexesMinBlobBytes(), 1024u);
            UNIT_ASSERT(options.HasCompactionPlannerConstructor());
            UNIT_ASSERT(options.HasMetadataManagerConstructor());
        }

        // options not mentioned in UPSERT_OPTIONS keep their values
        ExecuteScheme(
            kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS, SCAN_READER_POLICY_NAME=`PLAIN`);)");
        {
            const auto options = DescribeStoreOptions(kikimr, store);
            UNIT_ASSERT(options.GetCacheBlobsAfterWrite());
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "PLAIN");
            UNIT_ASSERT_VALUES_EQUAL(options.GetCompactionResourcePool(), "maintenance");
        }

        ExecuteScheme(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=RESET_OPTIONS, NAME=`DEDUPLICATION_ENABLED`);)");
        {
            const auto options = DescribeStoreOptions(kikimr, store);
            UNIT_ASSERT(!options.HasDeduplicationEnabled());
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "PLAIN");
            UNIT_ASSERT(options.HasCompactionPlannerConstructor());
        }

        ExecuteScheme(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=RESET_OPTIONS,
            NAME=`SCAN_READER_POLICY_NAME, INSERT_OPTIONS, COMPACTION_PLANNER, COMPACTION_RESOURCE_POOL, METADATA_MEMORY_MANAGER, CACHE_BLOBS_AFTER_WRITE`);)");
        {
            const auto options = DescribeStoreOptions(kikimr, store);
            UNIT_ASSERT(!options.HasScanReaderPolicyName());
            UNIT_ASSERT(!options.HasInsertOptions());
            UNIT_ASSERT(!options.HasCompactionPlannerConstructor());
            UNIT_ASSERT(!options.HasCompactionResourcePool());
            UNIT_ASSERT(!options.HasMetadataManagerConstructor());
            UNIT_ASSERT(!options.HasCacheBlobsAfterWrite());
        }

        // the names are checked by the schemeshard
        ExecuteSchemeFail(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=RESET_OPTIONS, NAME=`UNKNOWN`);)",
            "known options: COMPACTION_PLANNER, COMPACTION_PLANNER.CLASS_NAME");
        ExecuteSchemeFail(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=RESET_OPTIONS, NAME=`, `);)",
            "NAME is empty");
        ExecuteSchemeFail(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=RESET_OPTIONS);)",
            "find alter parameter NAME");
    }

    Y_UNIT_TEST_TWIN(CompactionResourcePool, SchedulingEnabled) {
        using NYdb::NQuery::TTxControl;
        auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        controller->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false).SetColumnShardAlterObjectEnabled(true);
        settings.AppConfig.MutableFeatureFlags()->SetEnableCompositeConveyorScheduling(SchedulingEnabled);
        settings.AppConfig.MutableCompPrioritiesConfig()->SetLimit(1);
        TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        auto session = kikimr.RunCall([&] { return kikimr.GetQueryClient().GetSession().GetValueSync().GetSession(); });
        auto execute = [&](const TString& query, const TTxControl& tx) {
            auto result = kikimr.RunCall([&] { return session.ExecuteQuery(query, tx).GetValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        };
        auto showCreate = [&] {
            auto result = execute("SHOW CREATE TABLE `/Root/t`;", TTxControl::NoTx());
            NYdb::TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            auto& column = parser.ColumnParser("CreateQuery");
            column.OpenOptional();
            return TString(column.GetUtf8());
        };
        auto createTable = [&](const TString& name) {
            execute("CREATE TABLE " + name + " (k Uint64 NOT NULL, v Uint64, PRIMARY KEY (k)) WITH (STORE=COLUMN, PARTITION_COUNT=1);",
                TTxControl::NoTx());
            execute("ALTER OBJECT `/Root/" + name + R"(` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS,
                `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`, `COMPACTION_PLANNER.FEATURES`=`{"accumulator_trigger_portions":2}`);)", TTxControl::NoTx());
        };
        auto writePortions = [&](const TString& name) {
            for (ui32 value : {1, 2}) {
                execute("UPSERT INTO " + name + " (k, v) VALUES (1u, " + ToString(value) + "u);", TTxControl::BeginTx().CommitTx());
            }
        };
        createTable("t");
        createTable("unpooled");
        auto missing = kikimr.RunCall([&] {
            return session.ExecuteQuery(R"(ALTER OBJECT `/Root/t` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS,
                COMPACTION_RESOURCE_POOL=`missing`);)", TTxControl::NoTx()).GetValueSync();
        });
        UNIT_ASSERT(!missing.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(missing.GetIssues().ToString(), "Unknown compaction resource pool 'missing'");
        execute("CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=0);", TTxControl::NoTx());
        execute(R"(ALTER OBJECT `/Root/t` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, COMPACTION_RESOURCE_POOL=`maintenance`);)", TTxControl::NoTx());
        const auto ddl = showCreate();
        UNIT_ASSERT_STRING_CONTAINS(ddl, "COMPACTION_RESOURCE_POOL");
        UNIT_ASSERT_STRING_CONTAINS(ddl, "'maintenance'");

        auto scheduler = runtime.GetAppData().KqpComputeScheduler;
        auto pool = scheduler->GetOrCreateMemoryPool("/Root", "maintenance");
        ui32 pooledSteps = 0;
        ui32 defaultSteps = 0;
        auto tasks = runtime.AddObserver<NConveyorComposite::TEvExecution::TEvNewTask>([&](auto& ev) {
            if (ev->Get()->GetCategory() == NConveyorComposite::ESpecialTaskCategory::Compaction &&
                ev->Get()->GetTask()->GetTaskClassIdentifier().StartsWith("FULL_PORTIONS_FETCHING::")) {
                UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetInternalProcessId(), 0u);
                if (pool->CpuUsage.load()) {
                    ++pooledSteps;
                } else {
                    ++defaultSteps;
                }
            }
        });
        ui32 deferred = 0;
        auto admissions = runtime.AddObserver<NColumnShard::TEvPrivate::TEvStartCompaction>([&](auto& ev) {
            if (ev->Get()->Cpu && !ev->Get()->GetGuard()) {
                ++deferred;
            }
        });
        writePortions("t");
        if constexpr (SchedulingEnabled) {
            runtime.WaitFor("zero CPU defers admission", [&] { return deferred >= 2; }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(controller->GetCompactionStartedCounter().Val(), 0);
            UNIT_ASSERT_VALUES_EQUAL(pooledSteps + defaultSteps, 0u);
            writePortions("unpooled");
            runtime.WaitFor("unpooled table compacts while its neighbour is paused", [&] {
                return controller->GetCompactionFinishedCounter().Val() > 0;
            }, TDuration::Seconds(30));
            UNIT_ASSERT_GT(defaultSteps, 1u);
            UNIT_ASSERT_VALUES_EQUAL(pooledSteps, 0u);
            execute("ALTER RESOURCE POOL maintenance SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE='0.1');", TTxControl::NoTx());
            runtime.WaitFor("pooled compaction finishes and returns its CPU", [&] {
                return controller->GetCompactionFinishedCounter().Val() >= 2 && pool->CpuBurstUsage.load() > 0 && pool->CpuUsage.load() == 0;
            }, TDuration::Seconds(30));
            UNIT_ASSERT_GT(pooledSteps, 1u);

            // Occupy the one CPU in the positive-limit pool with another scheduler query.
            UNIT_ASSERT_VALUES_EQUAL(pool->GetConfiguredAttributes().GetCpuLimit(), 1u);
            const auto finished = controller->GetCompactionFinishedCounter().Val();
            const auto starts = controller->GetCompactionStartedCounter().Val();
            const auto retries = deferred;
            constexpr ui64 foregroundId = 42;
            {
                NScheduler::TSchedulableBase foreground({
                    .Query = scheduler->AddOrUpdateQuery("/Root", "maintenance", foregroundId), .IsSchedulable = true});
                runtime.WaitFor("foreground query acquires the pool CPU", [&] {
                    return foreground.IsExecuting() || !foreground.TryStartExecution(TMonotonic::Now());
                }, TDuration::Seconds(30));
                writePortions("t");
                runtime.WaitFor("compaction waits for the busy pool", [&] { return deferred > retries; }, TDuration::Seconds(30));
                UNIT_ASSERT_VALUES_EQUAL(controller->GetCompactionStartedCounter().Val(), starts);
                foreground.StopExecution();
            }
            UNIT_ASSERT(scheduler->RemoveQuery(foregroundId));
            runtime.WaitFor("compaction resumes when the pool CPU is free", [&] {
                return controller->GetCompactionFinishedCounter().Val() > finished;
            }, TDuration::Seconds(30));

            execute("ALTER RESOURCE POOL maintenance SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=0);", TTxControl::NoTx());
            runtime.WaitFor("scheduler applies the zero limit", [&] {
                return pool->GetConfiguredAttributes().GetCpuLimit() == 0;
            }, TDuration::Seconds(30));
            const auto retriesBeforeReset = deferred;
            writePortions("t");
            runtime.WaitFor("compaction is waiting when the option is reset", [&] {
                return deferred > retriesBeforeReset;
            }, TDuration::Seconds(30));
        } else {
            runtime.WaitFor("compaction uses the default process when scheduling is disabled", [&] {
                return controller->GetCompactionFinishedCounter().Val() > 0;
            }, TDuration::Seconds(30));
            UNIT_ASSERT_GT(defaultSteps, 1u);
            UNIT_ASSERT_VALUES_EQUAL(deferred, 0u);
            UNIT_ASSERT_VALUES_EQUAL(pooledSteps, 0u);
        }

        const auto finished = controller->GetCompactionFinishedCounter().Val();
        const auto cpuBeforeResetWrites = pool->CpuBurstUsage.load();
        const auto stepsBeforeResetWrites = defaultSteps;
        execute(R"(ALTER OBJECT `/Root/t` (TYPE TABLE) SET (ACTION=RESET_OPTIONS, NAME=`COMPACTION_RESOURCE_POOL`);)", TTxControl::NoTx());
        UNIT_ASSERT(!showCreate().Contains("COMPACTION_RESOURCE_POOL"));
        if constexpr (!SchedulingEnabled) {
            writePortions("t");
        }
        runtime.WaitFor("compaction finishes after reset", [&] {
            return controller->GetCompactionFinishedCounter().Val() > finished;
        }, TDuration::Seconds(30));
        UNIT_ASSERT_GT(defaultSteps, stepsBeforeResetWrites);
        UNIT_ASSERT_VALUES_EQUAL(pool->CpuBurstUsage.load(), cpuBeforeResetWrites);

        if constexpr (SchedulingEnabled) {
            // An absent default pool leaves tables without the option outside resource pools.
            runtime.GetAppData().ColumnShardConfig.SetDefaultCompactionResourcePool("absent");
            const auto finishedBeforeAbsent = controller->GetCompactionFinishedCounter().Val();
            writePortions("unpooled");
            runtime.WaitFor("absent default pool does not hold compaction", [&] {
                return controller->GetCompactionFinishedCounter().Val() > finishedBeforeAbsent;
            }, TDuration::Seconds(30));

            // An existing default pool is used by such tables; it has no CPU here.
            runtime.GetAppData().ColumnShardConfig.SetDefaultCompactionResourcePool("maintenance");
            const auto retriesBeforeDefault = deferred;
            const auto startsBeforeDefault = controller->GetCompactionStartedCounter().Val();
            const auto finishedBeforeDefault = controller->GetCompactionFinishedCounter().Val();
            const auto pooledStepsBeforeDefault = pooledSteps;
            writePortions("unpooled");
            runtime.WaitFor("default pool defers a table without the option", [&] {
                return deferred > retriesBeforeDefault;
            }, TDuration::Seconds(30));
            UNIT_ASSERT_VALUES_EQUAL(controller->GetCompactionStartedCounter().Val(), startsBeforeDefault);
            execute("ALTER RESOURCE POOL maintenance SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE='0.1');", TTxControl::NoTx());
            runtime.WaitFor("compaction runs in the default pool", [&] {
                return controller->GetCompactionFinishedCounter().Val() > finishedBeforeDefault && pooledSteps > pooledStepsBeforeDefault;
            }, TDuration::Seconds(30));
        }
    }

    // One node which schedules compaction in resource pools. Two portions written to a table make a compaction task.
    struct TCompactionPoolSetup {
        using TTxControl = NYdb::NQuery::TTxControl;

        NYDBTest::TControllers::TGuard<NYDBTest::NColumnShard::TController> Controller;
        TKikimrRunner Kikimr;
        TTestActorRuntime& Runtime;
        NYdb::NQuery::TSession Session;
        const std::shared_ptr<NScheduler::TComputeScheduler> Scheduler;
        const TString PoolId;
        // The runtime state of the pool in the scheduler, which outlives the pool.
        const NScheduler::NHdrf::NDynamic::TPoolPtr Pool;
        // The number of times a tablet asked the registry to track the pool.
        ui32 Tracked = 0;
        // The compactions which got a CPU slot of a pool, and the attempts which got none.
        ui32 Admitted = 0;
        ui32 Deferred = 0;
        TTestActorRuntime::TEventObserverHolder Tracks;
        TTestActorRuntime::TEventObserverHolder Admissions;

        explicit TCompactionPoolSetup(const TString& poolId = "maintenance")
            : Controller(MakeController())
            , Kikimr(MakeSettings())
            , Runtime(*Kikimr.GetTestServer().GetRuntime())
            , Session(Kikimr.RunCall([&] { return Kikimr.GetQueryClient().GetSession().GetValueSync().GetSession(); }))
            , Scheduler(Runtime.GetAppData().KqpComputeScheduler)
            , PoolId(poolId)
            , Pool(Scheduler->GetOrCreateMemoryPool("/Root", PoolId))
        {
            Tracks = Runtime.AddObserver<NWorkloadManager::TEvTrackPool>([this](auto& ev) {
                if (ev->Get()->PoolId == PoolId) {
                    ++Tracked;
                }
            });
            Admissions = Runtime.AddObserver<NColumnShard::TEvPrivate::TEvStartCompaction>([this](auto& ev) {
                if (ev->Get()->Cpu) {
                    ++(ev->Get()->GetGuard() ? Admitted : Deferred);
                }
            });
        }

        static NYDBTest::TControllers::TGuard<NYDBTest::NColumnShard::TController> MakeController() {
            auto controller = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
            controller->SetOverridePeriodicWakeupActivationPeriod(TDuration::Seconds(1));
            return controller;
        }

        static TKikimrSettings MakeSettings() {
            auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false).SetColumnShardAlterObjectEnabled(true);
            settings.AppConfig.MutableFeatureFlags()->SetEnableCompositeConveyorScheduling(true);
            settings.AppConfig.MutableCompPrioritiesConfig()->SetLimit(1);
            return settings;
        }

        void Execute(const TString& query, const TTxControl& tx = TTxControl::NoTx()) {
            const auto result = Kikimr.RunCall([&] { return Session.ExecuteQuery(query, tx).GetValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
        }

        void CreateTable(const TString& name, const TString& compactionPool = {}) {
            Execute("CREATE TABLE " + name + " (k Uint64 NOT NULL, v Uint64, PRIMARY KEY (k)) WITH (STORE=COLUMN, PARTITION_COUNT=1);");
            Execute("ALTER OBJECT `/Root/" + name + R"(` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS,
                `COMPACTION_PLANNER.CLASS_NAME`=`tiling++`, `COMPACTION_PLANNER.FEATURES`=`{"accumulator_trigger_portions":2}`);)");
            if (compactionPool) {
                Execute("ALTER OBJECT `/Root/" + name + "` (TYPE TABLE) SET (ACTION=UPSERT_OPTIONS, COMPACTION_RESOURCE_POOL=`" +
                        compactionPool + "`);");
            }
        }

        void WritePortions(const TString& name) {
            for (ui32 value : {1, 2}) {
                Execute("UPSERT INTO " + name + " (k, v) VALUES (1u, " + ToString(value) + "u);", TTxControl::BeginTx().CommitTx());
            }
        }

        template <class TCondition>
        void WaitFor(const TString& description, const TCondition& condition) {
            Runtime.WaitFor(description, condition, TDuration::Seconds(30));
        }

        auto Started() {
            return Controller->GetCompactionStartedCounter().Val();
        }

        auto Finished() {
            return Controller->GetCompactionFinishedCounter().Val();
        }

        // Tells whether the scheduler of the node has the policy of the pool, so its queries and compactions can run.
        bool HasPoolPolicy() const {
            using namespace NScheduler::NHdrf;
            return !!NStatic::GetPool(NStatic::GetDatabase(Scheduler->GetStaticTree(), "/Root"), PoolId);
        }

        void WaitPooledCompaction(const TString& description, const ui32 admittedBefore, const i64 finishedBefore) {
            WaitFor(description, [&] {
                return Admitted > admittedBefore && Finished() > finishedBefore && Pool->CpuUsage.load() == 0;
            });
        }

        void RebootTablets() {
            for (const ui64 tabletId : Controller->GetShardActualIds()) {
                Runtime.Send(MakePipePerNodeCacheID(false), NActors::TActorId(),
                    new TEvPipeCache::TEvForward(new TEvents::TEvPoisonPill(), tabletId, false));
            }
        }

        // The workload manager learns the feature flag from the configuration of the node.
        void SetResourcePoolsEnabled(const bool enabled) {
            const ui32 nodeId = Runtime.GetNodeId(0);
            const auto edge = Runtime.AllocateEdgeActor();
            for (const auto& recipient : {NWorkloadManager::MakeWorkloadManagerStateActorId(nodeId), NWorkloadManager::MakeServiceId(nodeId)}) {
                auto request = std::make_unique<NConsole::TEvConsole::TEvConfigNotificationRequest>();
                request->Record.MutableConfig()->MutableFeatureFlags()->SetEnableResourcePools(enabled);
                Runtime.Send(new IEventHandle(recipient, edge, request.release()));
                UNIT_ASSERT(Runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge, TDuration::Seconds(30)));
            }
        }
    };

    Y_UNIT_TEST(CompactionResourcePoolQueuedPriority) {
        TCompactionPoolSetup setup;
        auto& runtime = setup.Runtime;
        setup.Execute("CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50);");
        setup.CreateTable("t", "maintenance");

        // Take the only slot of the node queue, so that the request of the table stays in the queue.
        class TSlotHolder: public NPrioritiesQueue::IRequest {
        private:
            std::shared_ptr<NPrioritiesQueue::TAllocationGuard>& Slot;

            void DoOnAllocated(const std::shared_ptr<NPrioritiesQueue::TAllocationGuard>& guard) override {
                Slot = guard;
            }

        public:
            explicit TSlotHolder(std::shared_ptr<NPrioritiesQueue::TAllocationGuard>& slot)
                : Slot(slot)
            {
            }
        };
        using TEvQueue = NPrioritiesQueue::TEvExecution;
        const auto queue = NPrioritiesQueue::TCompServiceOperator::MakeServiceId(runtime.GetNodeId(0));
        constexpr ui64 holder = Max<ui64>();
        std::shared_ptr<NPrioritiesQueue::TAllocationGuard> slot;
        runtime.Send(new IEventHandle(queue, {}, new TEvQueue::TEvRegisterClient(holder)));
        runtime.Send(new IEventHandle(queue, {}, new TEvQueue::TEvAsk(holder, 1, std::make_shared<TSlotHolder>(slot), Max<ui64>())));
        setup.WaitFor("the node queue is full", [&] { return !!slot; });

        std::vector<ui64> priorities;
        const auto asks = runtime.AddObserver<TEvQueue::TEvAsk>([&](auto& ev) {
            if (ev->Get()->GetClientId() != holder) {
                priorities.emplace_back(ev->Get()->GetPriority());
            }
        });
        setup.WritePortions("t");
        setup.WaitFor("compaction of the table is queued", [&] { return !priorities.empty(); });
        const ui64 queued = priorities.back();

        // More portions make the compaction more urgent, and its request has to move in the queue.
        setup.WritePortions("t");
        setup.WaitFor("the queued request gets the new priority", [&] { return priorities.back() > queued; });
        UNIT_ASSERT_VALUES_EQUAL(setup.Started(), 0);
        UNIT_ASSERT_VALUES_EQUAL(setup.Admitted + setup.Deferred, 0u);

        runtime.Send(new IEventHandle(queue, {}, new TEvQueue::TEvUnregisterClient(holder)));
        setup.WaitPooledCompaction("the table compacts in its pool with the freed slot", 0, 0);
        UNIT_ASSERT_GT(setup.Pool->CpuBurstUsage.load(), 0u);
    }

    Y_UNIT_TEST(CompactionResourcePoolRecreated) {
        TCompactionPoolSetup setup;
        setup.Execute("CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50);");
        setup.CreateTable("t", "maintenance");
        setup.WritePortions("t");
        setup.WaitPooledCompaction("compaction runs in the pool", 0, 0);

        setup.Execute("DROP RESOURCE POOL maintenance;");
        setup.WaitFor("the scheduler forgets the dropped pool", [&] { return !setup.HasPoolPolicy(); });
        const auto deferred = setup.Deferred;
        const auto admitted = setup.Admitted;
        const auto started = setup.Started();
        const auto finished = setup.Finished();
        setup.WritePortions("t");
        setup.WaitFor("the table waits for its pool", [&] { return setup.Deferred >= deferred + 2; });
        UNIT_ASSERT_VALUES_EQUAL(setup.Started(), started);

        setup.Execute("CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50);");
        setup.WaitPooledCompaction("compaction runs in the new pool", admitted, finished);
    }

    Y_UNIT_TEST(CompactionResourcePoolTabletRestart) {
        TCompactionPoolSetup setup;
        setup.Execute("CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=0);");
        setup.CreateTable("t", "maintenance");
        setup.WritePortions("t");
        setup.WaitFor("compaction waits for the CPU of its pool", [&] { return setup.Deferred >= 2; });

        // The new tablet has to learn its database and to track the pool again.
        const auto tracked = setup.Tracked;
        setup.RebootTablets();
        setup.WaitFor("the restarted tablet tracks its pool", [&] { return setup.Tracked > tracked; });
        // The old tablet has left one retry at most.
        const auto deferred = setup.Deferred;
        setup.WaitFor("compaction waits for the CPU after the restart", [&] { return setup.Deferred >= deferred + 2; });
        UNIT_ASSERT_VALUES_EQUAL(setup.Started(), 0);

        setup.Execute("ALTER RESOURCE POOL maintenance SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50);");
        setup.WaitPooledCompaction("compaction runs in the pool after the restart", 0, 0);
        UNIT_ASSERT_GT(setup.Pool->CpuBurstUsage.load(), 0u);
    }

    Y_UNIT_TEST(CompactionResourcePoolsSwitchedOff) {
        TCompactionPoolSetup setup;
        setup.Execute("CREATE RESOURCE POOL maintenance WITH (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=0);");
        setup.CreateTable("t", "maintenance");
        setup.WritePortions("t");
        setup.WaitFor("compaction waits for the CPU of its pool", [&] { return setup.Deferred >= 2; });
        UNIT_ASSERT_VALUES_EQUAL(setup.Started(), 0);

        // Without resource pools the option of the table means nothing.
        setup.SetResourcePoolsEnabled(false);
        setup.WaitFor("compaction runs outside resource pools", [&] { return setup.Finished() > 0; });
        UNIT_ASSERT_VALUES_EQUAL(setup.Admitted, 0u);
        UNIT_ASSERT_VALUES_EQUAL(setup.Pool->CpuBurstUsage.load(), 0u);

        setup.SetResourcePoolsEnabled(true);
        const auto deferred = setup.Deferred;
        const auto started = setup.Started();
        const auto finished = setup.Finished();
        setup.WritePortions("t");
        setup.WaitFor("compaction waits for the CPU of its pool again", [&] { return setup.Deferred >= deferred + 2; });
        UNIT_ASSERT_VALUES_EQUAL(setup.Started(), started);

        setup.Execute("ALTER RESOURCE POOL maintenance SET (TOTAL_CPU_LIMIT_PERCENT_PER_NODE=50);");
        setup.WaitPooledCompaction("compaction runs in the pool", 0, finished);
    }

    Y_UNIT_TEST(CompactionBuiltinResourcePool) {
        TCompactionPoolSetup setup(NResourcePool::DEFAULT_POOL_ID);
        setup.CreateTable("t", setup.PoolId);
        // The queries above have run in the built-in pool.
        setup.WaitFor("the scheduler knows the built-in pool", [&] { return setup.HasPoolPolicy(); });
        setup.WritePortions("t");
        // The pool has no limit, so its CPU is only accounted.
        setup.WaitPooledCompaction("compaction runs in the built-in pool", 0, 0);
        UNIT_ASSERT_VALUES_EQUAL(setup.Deferred, 0u);
    }

    Y_UNIT_TEST(ResetOptionsClassNameAliases) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        TKikimrRunner kikimr(settings);
        TLocalHelper(kikimr).CreateTestOlapTable("olapTable", "olapStore", 1, 1);
        const TString store = "/Root/olapStore";

        ExecuteScheme(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=UPSERT_OPTIONS,
            SCAN_READER_POLICY_NAME=`SIMPLE`, `COMPACTION_PLANNER.CLASS_NAME`=`tiling`,
            `METADATA_MEMORY_MANAGER.CLASS_NAME`=`local_db`,
            `METADATA_MEMORY_MANAGER.FEATURES`=`{"memory_cache_size": 1024}`);)");
        {
            const auto options = DescribeStoreOptions(kikimr, store);
            UNIT_ASSERT(options.HasCompactionPlannerConstructor());
            UNIT_ASSERT_VALUES_EQUAL(options.GetMetadataManagerConstructor().GetLocalDB().GetMemoryCacheSize(), 1024u);
        }

        ExecuteScheme(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=RESET_OPTIONS,
            NAME=`COMPACTION_PLANNER.CLASS_NAME`);)");
        {
            const auto options = DescribeStoreOptions(kikimr, store);
            UNIT_ASSERT(!options.HasCompactionPlannerConstructor());
            UNIT_ASSERT_VALUES_EQUAL(options.GetMetadataManagerConstructor().GetLocalDB().GetMemoryCacheSize(), 1024u);
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "SIMPLE");
        }

        // An alias clears the whole constructor, including its features.
        ExecuteScheme(kikimr, R"(ALTER OBJECT `/Root/olapStore` (TYPE TABLESTORE) SET (ACTION=RESET_OPTIONS,
            NAME=`METADATA_MEMORY_MANAGER.CLASS_NAME`);)");
        {
            const auto options = DescribeStoreOptions(kikimr, store);
            UNIT_ASSERT(!options.HasMetadataManagerConstructor());
            UNIT_ASSERT_VALUES_EQUAL(options.GetScanReaderPolicyName(), "SIMPLE");
        }
    }
}

}   // namespace NKikimr::NKqp
