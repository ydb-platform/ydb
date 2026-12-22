#include "helpers/local.h"

#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_base.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/tx/columnshard/columnshard_private_events.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/conveyor_composite/usage/events.h>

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
