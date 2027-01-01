#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/query_data/kqp_prepared_query.h>
#include <ydb/core/kqp/rm_service/kqp_rm_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_compute_scheduler_service.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_memory.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_task.h>
#include <ydb/core/kqp/runtime/scheduler/tree/dynamic.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>

#include <util/datetime/base.h>
#include <util/generic/scope.h>

namespace NKikimr::NKqp {

Y_UNIT_TEST_SUITE(KqpSpecializedVectorExecution) {
    void CheckVectorCpuScheduling(TKikimrRunner& kikimr, const TString& text,
        const NYdb::TParams& params, const NYdb::TResultSet& expected)
    {
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto client = kikimr.GetQueryClient();
        auto group = GetServiceCounters(runtime->GetAppData().Counters, "kqp");
        auto started = group->GetCounter("Vector/SpecializedStarted", true);
        auto completed = group->GetCounter("Vector/SpecializedCompleted", true);
        const auto& scheduler = runtime->GetAppData().KqpComputeScheduler;
        const ui64 reservedSlots = scheduler->GetTotalCpuLimit() + 1;
        NScheduler::NHdrf::NDynamic::TQueryPtr schedulerQuery;
        std::unique_ptr<NScheduler::TSchedulableTask> cpuHold;
        bool cpuHeld = false;
        const auto holdCpu = [&] {
            for (ui64 i = 0; i < reservedSlots; ++i) {
                cpuHold->IncreaseUsage();
            }
            cpuHeld = true;
        };
        const auto releaseCpu = [&] {
            if (cpuHeld) {
                for (ui64 i = 0; i < reservedSlots; ++i) {
                    cpuHold->DecreaseUsage(TDuration::Zero(), NScheduler::TSchedulableTask::CPU_DEFAULT);
                }
                cpuHeld = false;
            }
        };
        Y_DEFER { releaseCpu(); };
        const auto capture = runtime->AddObserver<NScheduler::TEvQueryResponse>([&](auto& ev) {
            UNIT_ASSERT(!schedulerQuery);
            schedulerQuery = ev->Get()->Query;
            cpuHold = std::make_unique<NScheduler::TSchedulableTask>(schedulerQuery);
            holdCpu();
        });
        const auto throttled = [&] { return schedulerQuery && schedulerQuery->CpuThrottle > 0; };
        const auto tx = NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx();
        {
            NActors::TBlockEvents<TEvDataShard::TEvRead> blocked(*runtime, [](const auto& ev) {
                const auto& rec = ev->Get()->Record;
                return rec.HasVectorTopK() && rec.GetVectorTopK().GetReturnScores();
            });
            auto pending = kikimr.RunInThreadPool([&] {
                return client.ExecuteQuery(text, tx, params).ExtractValueSync();
            });
            const auto beforeCpu = started->Val();
            runtime->WaitFor("vector preparation waiting for CPU", throttled, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeCpu);
            UNIT_ASSERT(blocked.empty());
            releaseCpu();
            runtime->WaitFor("scored posting read", [&] { return !blocked.empty(); }, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeCpu + 1);
            UNIT_ASSERT_GT(schedulerQuery->MemoryUsage.load(), 0u);
            holdCpu();
            blocked.Stop().Unblock();
            runtime->WaitFor("vector search waiting for CPU", throttled, TDuration::Seconds(10));
            UNIT_ASSERT(!pending.HasValue());
            releaseCpu();
            const auto result = runtime->WaitFuture(pending);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(result.GetResultSet(0)),
                NYdb::FormatResultSetYson(expected));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeCpu + 1);
            UNIT_ASSERT_VALUES_EQUAL(completed->Val(), started->Val());
            UNIT_ASSERT_GT(schedulerQuery->CpuBurstUsage + schedulerQuery->CpuBurstUsageResume, 0u);
            UNIT_ASSERT_VALUES_EQUAL(schedulerQuery->CpuThrottle.load(), 0u);
            UNIT_ASSERT_VALUES_EQUAL(schedulerQuery->CpuUsage.load(), 0u);
            runtime->WaitFor("completed vector search released memory",
                [&] { return schedulerQuery->MemoryUsage == 0; }, TDuration::Seconds(10));
        }
        cpuHold.reset();
        schedulerQuery.reset();
        const auto beforeCancel = started->Val();
        auto stream = kikimr.RunCall([&] {
            return client.StreamExecuteQuery(text, tx, params,
                NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Minutes(5))).ExtractValueSync();
        });
        UNIT_ASSERT_C(stream.IsSuccess(), stream.GetIssues().ToString());
        auto pending = stream.ReadNext();
        runtime->WaitFor("cancelled vector preparation waiting for CPU", throttled, TDuration::Seconds(10));
        stream.Cancel();
        const auto result = runtime->WaitFuture(pending);
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::CLIENT_CANCELLED, result.GetIssues().ToString());
        runtime->WaitFor("cancelled vector preparation released CPU throttle",
            [&] { return schedulerQuery->CpuThrottle == 0; }, TDuration::Seconds(10));
        releaseCpu();
        UNIT_ASSERT_VALUES_EQUAL(schedulerQuery->CpuUsage.load(), 0u);
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeCancel);
    }

    void CheckMatchesGenericAndFallsBack(TStringBuf indexMetric, TStringBuf metricFunction,
        bool descending = false, bool schedulerMemory = true, bool accountDefaultPool = false) {
        constexpr ui64 initialMemoryLimit = 1_KB;
        auto settings = TKikimrSettings().SetEnableHnswIndex(true).SetNeedsStatsCollectors(true)
            .SetEnableForceFollowers(true).SetUseRealThreads(false);
        NKikimrKqp::TKqpSetting scoreTransport;
        scoreTransport.SetName("_KqpEnableHnswScoreTransport");
        scoreTransport.SetValue("true");
        settings.SetKqpSettings({scoreTransport});
        settings.FeatureFlags.SetEnableKqpRuntimeStats(true);
        settings.FeatureFlags.SetEnableResourcePoolsScheduler(true);
        settings.FeatureFlags.SetEnableComputeSchedulerMemory(schedulerMemory);
        settings.AppConfig.MutableTableServiceConfig()->MutableComputeSchedulerSettings()->SetAccountDefaultPool(accountDefaultPool);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableDiscardSelect(true);
        auto* resourceConfig = settings.AppConfig.MutableTableServiceConfig()->MutableResourceManager();
        // The level cache retains 10 MiB reservations under its own transaction.
        // Exclude it when asserting that per-query allocations return to zero.
        resourceConfig->SetKqpLevelCacheMaxSizeBytes(0);
        // Force allocator growth so the resource cleanup assertions cover both
        // the initial reservation and memory granted while a query is running.
        resourceConfig->SetMkqlLightProgramMemoryLimit(initialMemoryLimit);
        if (!schedulerMemory) {
            resourceConfig->SetEnableMemoryArena(false);
        }
        TKikimrRunner kikimr(settings);
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.RunCall([&] { return kikimr.GetTableClient(); });
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        auto scheme = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(sql).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        auto write = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteDataQuery(sql,
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE Vectors (id Uint64 NOT NULL, emb String, payload String, PRIMARY KEY(id));");
        write(R"(
            UPSERT INTO Vectors (id,emb,payload) VALUES
            (1,Untag(Knn::ToBinaryStringFloat([0.0f,0.0f]),"FloatVector"),"one"),
            (2,Untag(Knn::ToBinaryStringFloat([1.0f,0.0f]),"FloatVector"),"two"),
            (3,Untag(Knn::ToBinaryStringFloat([3.0f,0.0f]),"FloatVector"),"three"),
            (0,Untag(Knn::ToBinaryStringFloat([-2.0f,0.0f]),"FloatVector"),"zero"),
            (UNWRAP(CAST("18446744073709551615" AS Uint64)),Untag(Knn::ToBinaryStringFloat([4.0f,0.0f]),"FloatVector"),"max");
        )");
        if (indexMetric == "similarity=inner_product") {
            // Nonzero, fractional targets and signed documents keep rankings
            // distinct while exercising both signs of the similarity score.
            write(R"(UPSERT INTO Vectors (id,emb) VALUES
                (1,Untag(Knn::ToBinaryStringFloat([0.5f,0.25f]),"FloatVector"));)");
        } else if (indexMetric.EndsWith("=cosine")) {
            // Use nonzero vectors with distinct cosine ranks for each query target.
            write(R"(UPSERT INTO Vectors (id,emb) VALUES
                (1,Untag(Knn::ToBinaryStringFloat([1.0f,3.0f]),"FloatVector")),
                (2,Untag(Knn::ToBinaryStringFloat([2.0f,1.0f]),"FloatVector")),
                (3,Untag(Knn::ToBinaryStringFloat([-1.0f,3.0f]),"FloatVector")),
                (0,Untag(Knn::ToBinaryStringFloat([-2.0f,1.0f]),"FloatVector")),
                (UNWRAP(CAST("18446744073709551615" AS Uint64)),Untag(Knn::ToBinaryStringFloat([3.0f,-4.0f]),"FloatVector"));)");
        }
        scheme(R"(ALTER TABLE Vectors SET (READ_REPLICAS_SETTINGS="PER_AZ:1"))");
        scheme(TStringBuilder() << "ALTER TABLE Vectors ADD INDEX idx GLOBAL USING hnsw ON(emb) WITH ("
            << indexMetric
            << ",vector_type=\"float\",vector_dimension=2,levels=1,clusters=1,min_rows=1)");
        const TString posting = "/Root/Vectors/idx/indexImplPostingTable";
        WaitForCompaction(&kikimr.GetTestServer(), posting);
        scheme("ALTER TABLE `" + posting + "` SET (READ_REPLICAS_SETTINGS=\"PER_AZ:1\")");
        scheme(R"(ALTER TABLE `/Root/Vectors/idx/indexImplLevelTable` SET (READ_REPLICAS_SETTINGS="PER_AZ:1"))");
        auto group = GetServiceCounters(runtime->GetAppData().Counters, "kqp");
        auto started = group->GetCounter("Vector/SpecializedStarted", true);
        auto completed = group->GetCounter("Vector/SpecializedCompleted", true);
        auto fallback = group->GetCounter("Vector/SpecializedFallback", true);
        auto waitForResources = [&](i64 memoryLimit, bool allResources) {
            // gRPC cancellation and deferred destruction also run on real
            // threads, so a simulated-time timeout can expire before they run.
            const auto released = [&] {
                return group->GetCounter("RM/Memory", false)->Val() <= memoryLimit
                    && (!allResources || (group->GetCounter("IteratorReads/ReadActorCount", false)->Val() == 0
                        && group->GetCounter("RM/ComputeActors", false)->Val() == 0
                        && group->GetCounter("RM/ExternalMemory", false)->Val() == 0));
            };
            const auto deadline = TInstant::Now() + TDuration::Seconds(10);
            while (!released() && TInstant::Now() < deadline) {
                runtime->SimulateSleep(TDuration::MilliSeconds(1));
                Sleep(TDuration::MilliSeconds(1));
            }
            UNIT_ASSERT_C(released(), TStringBuilder() << "Resource cleanup timed out: reads="
                << group->GetCounter("IteratorReads/ReadActorCount", false)->Val()
                << " compute=" << group->GetCounter("RM/ComputeActors", false)->Val()
                << " external=" << group->GetCounter("RM/ExternalMemory", false)->Val()
                << " memory=" << group->GetCounter("RM/Memory", false)->Val()
                << " limit=" << memoryLimit);
        };
        auto client = kikimr.GetQueryClient();
        auto sql = [descending, metricFunction](const TString& projection, const TString& tail, bool discard = false) {
            return TStringBuilder() << "PRAGMA ydb.HNSWFuseTopSort='true'; "
                << "DECLARE $key AS Uint64; DECLARE $limit AS Uint64; "
                << "$q=(SELECT emb FROM Vectors WHERE id=$key); " << (discard ? "DISCARD SELECT " : "SELECT ") << projection
                << " FROM Vectors VIEW idx " << tail << " ORDER BY " << metricFunction << "(emb,$q)"
                << (descending ? " DESC" : " ASC") << " LIMIT $limit;";
        };
        auto query = [&](ui64 key, ui64 limit, const TString& projection = "UNWRAP(CAST(id AS String)) AS id",
                         const TString& tail = "", bool stale = true,
                         NYdb::NQuery::EStatsMode statsMode = NYdb::NQuery::EStatsMode::None, ui32 chunkSize = 0,
                         bool discard = false) {
            Cerr << "Vector execution case: statsMode=" << static_cast<int>(statsMode) << " key=" << key
                << " limit=" << limit << " projection=" << projection << " tail=" << tail << Endl;
            auto params = NYdb::TParamsBuilder().AddParam("$key").Uint64(key).Build()
                .AddParam("$limit").Uint64(limit).Build().Build();
            auto executionSettings = NYdb::NQuery::TExecuteQuerySettings().StatsMode(statsMode);
            if (chunkSize) {
                executionSettings.OutputChunkMaxSize(chunkSize);
            }
            auto result = kikimr.RunCall([&] { return client.ExecuteQuery(sql(projection, tail, discard),
                NYdb::NQuery::TTxControl::BeginTx(stale ? NYdb::NQuery::TTxSettings::StaleRO()
                    : NYdb::NQuery::TTxSettings::SerializableRW()).CommitTx(), params,
                executionSettings).ExtractValueSync(); });
            return result;
        };
        const auto queryDq = [&](ui64 key, ui64 limit, const TString& projection = "UNWRAP(CAST(id AS String)) AS id") {
            // Full query statistics require DQ execution of the same SQL.
            const auto before = started->Val();
            auto result = query(key, limit, projection, "", true, NYdb::NQuery::EStatsMode::Full);
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), before);
            return result;
        };
        UNIT_ASSERT(queryDq(1, 3).IsSuccess());
        waitForResources(0, true);
        const auto retainedMemory = group->GetCounter("RM/Memory", false)->Val();
        for (ui64 key : TVector<ui64>{1, 2, 99, 0, Max<ui64>()}) {
            for (ui64 limit : {0u, 1u, 3u, 1025u}) {
                auto allocations = group->GetCounter("Rm/OnStartAllocs", true);
                const auto genericBefore = allocations->Val();
                const auto expected = queryDq(key, limit);
                const auto genericAllocations = allocations->Val() - genericBefore;
                const auto before = started->Val();
                const auto nativeBefore = allocations->Val();
                const auto growthBefore = group->GetCounter("RM/ExtraMemAllocs", true)->Val();
                const auto memoryBefore = group->GetCounter("RM/Memory", false)->Val();
                const auto actual = query(key, limit);
                UNIT_ASSERT_C(expected.IsSuccess(), expected.GetIssues().ToString());
                UNIT_ASSERT_C(actual.IsSuccess(), actual.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(actual.GetResultSet(0)),
                    NYdb::FormatResultSetYson(expected.GetResultSet(0)));
                if (limit <= 1024) {
                    UNIT_ASSERT_VALUES_EQUAL_C(started->Val(), before + 1, "Eligible query did not use specialized execution");
                    waitForResources(memoryBefore, false);
                    if (key == 1 && limit == 3) {
                        // Generic execution can reserve several local tasks in one admission call.
                        const auto nativeAllocations = allocations->Val() - nativeBefore;
                        Cerr << "Task admissions: generic=" << genericAllocations
                            << " specialized=" << nativeAllocations << Endl;
                        UNIT_ASSERT_LE(nativeAllocations, genericAllocations);
                        UNIT_ASSERT(group->GetCounter("RM/ExtraMemAllocs", true)->Val() > growthBefore);
                    }
                } else {
                    UNIT_ASSERT_VALUES_EQUAL(started->Val(), before);
                }
            }
        }
        for (const TString projection : {"id"}) {
            const auto before = started->Val();
            auto actual = query(1, 3, projection);
            auto expected = queryDq(1, 3, projection);
            UNIT_ASSERT_C(actual.IsSuccess(), actual.GetIssues().ToString());
            UNIT_ASSERT_C(expected.IsSuccess(), expected.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(actual.GetResultSet(0)),
                NYdb::FormatResultSetYson(expected.GetResultSet(0)));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), before + 1);
        }
        // Non-total projections, filters and locking isolation still require DQ.
        for (const TString& projection : TVector<TString>{"id,emb", "id,payload", "id+1 AS id",
                TStringBuilder() << "id, " << metricFunction << "(emb,$q) AS distance"}) {
            const auto before = started->Val();
            auto actual = query(1, 3, projection);
            auto expected = queryDq(1, 3, projection);
            UNIT_ASSERT_C(actual.IsSuccess(), actual.GetIssues().ToString());
            UNIT_ASSERT_C(expected.IsSuccess(), expected.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(actual.GetResultSet(0)),
                NYdb::FormatResultSetYson(expected.GetResultSet(0)));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), before);
        }
        const auto before = started->Val();
        UNIT_ASSERT(query(1, 3, "UNWRAP(CAST(id AS String)) AS id", "WHERE id>1").IsSuccess());
        UNIT_ASSERT(query(1, 3, "UNWRAP(CAST(id AS String)) AS id", "", false).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), before);
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), completed->Val());
        UNIT_ASSERT(fallback->Val() > 0);

        const auto discarded = query(1, 3, "id", "", true, NYdb::NQuery::EStatsMode::None, 0, true);
        UNIT_ASSERT_C(discarded.IsSuccess(), discarded.GetIssues().ToString());
        UNIT_ASSERT(discarded.GetResultSets().empty());
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), before);

        {
            // Pass the target directly so the vector transaction is first to request memory.
            const TString text = TStringBuilder()
                << "PRAGMA ydb.HNSWFuseTopSort='true'; "
                << "DECLARE $q AS String; DECLARE $limit AS Uint64; "
                << "SELECT id FROM Vectors VIEW idx ORDER BY " << metricFunction << "(emb,$q)"
                << (descending ? " DESC" : " ASC") << " LIMIT $limit;";
            const auto params = NYdb::TParamsBuilder()
                .AddParam("$q").String(TString("\x00\x00\x80\x3F\x00\x00\x00\x00\x01", 9)).Build()
                .AddParam("$limit").Uint64(3).Build().Build();
            const auto search = [&] {
                return kikimr.RunCall([&] { return client.ExecuteQuery(text,
                    NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx(), params,
                    NYdb::NQuery::TExecuteQuerySettings().RetrySettings(NYdb::NQuery::TRetryOperationSettings().MaxRetries(0)))
                        .ExtractValueSync(); });
            };
            const auto admitted = search();
            UNIT_ASSERT_C(admitted.IsSuccess(), admitted.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), before + 1);
            waitForResources(retainedMemory, true);

            const auto checkFallback = [&] {
                const auto beforeFallback = fallback->Val();
                const auto rejected = search();
                const auto issues = rejected.GetIssues().ToString();
                // DQ can reject the fallback during placement on this single-node cluster
                // or during compute task admission if the placement estimate allows it.
                UNIT_ASSERT_C(rejected.GetStatus() == NYdb::EStatus::OVERLOADED
                    || (rejected.GetStatus() == NYdb::EStatus::PRECONDITION_FAILED
                        && issues.find("Not enough resources to execute query locally") != std::string::npos), issues);
                UNIT_ASSERT_VALUES_EQUAL(started->Val(), before + 1);
                UNIT_ASSERT_VALUES_EQUAL(fallback->Val(), beforeFallback + 1);
            };
            auto resourceManager = GetKqpResourceManager(runtime->GetNodeId());
            if (schedulerMemory) {
                const auto& scheduler = runtime->GetAppData().KqpComputeScheduler;
                UNIT_ASSERT(scheduler && scheduler->IsMemoryEnabled());
                NScheduler::TSchedulableMemory memory(scheduler->GetOrCreateMemoryPool("/Root", NResourcePool::DEFAULT_POOL_ID));
                // GetAvailability() excludes the mandatory reserve. Exhaust the full
                // node budget published to the resource manager, including that reserve.
                const ui64 limit = scheduler->GetTotalMemoryLimit();
                const ui64 usage = scheduler->GetTotalMemoryUsage();
                UNIT_ASSERT_GT(limit, usage);
                const ui64 available = limit - usage;
                {
                    UNIT_ASSERT(memory.TryIncreaseUsage(available, /*optional=*/false));
                    Y_DEFER { memory.DecreaseUsage(available); };
                    runtime->WaitFor("scheduler memory pressure published", [&] {
                        return resourceManager->GetLocalResources().Memory == 0;
                    }, TDuration::Seconds(10));
                    checkFallback();
                }
                runtime->WaitFor("scheduler memory recovery published", [&] {
                    return resourceManager->GetLocalResources().Memory >= available;
                }, TDuration::Seconds(10));
            } else {
                auto allocations = group->GetCounter("RM/ExtraMemAllocs", true);
                // Leave no headroom, then leave enough for admission but too little
                // for the first MiniKQL page allocated during setup.
                for (const ui64 remaining : {ui64{0}, initialMemoryLimit}) {
                    {
                        auto reservation = MakeIntrusive<NRm::TTxState>(
                            resourceManager, ui64{1}, TInstant::Now(), "", 100.0, "/Root", false);
                        const auto available = resourceManager->GetLocalResources().Memory;
                        UNIT_ASSERT_GT(available, initialMemoryLimit);
                        UNIT_ASSERT(resourceManager->AllocateResources(*reservation, 0, {.Memory = available - remaining}));
                        const auto beforeAllocations = allocations->Val();
                        checkFallback();
                        UNIT_ASSERT_VALUES_EQUAL(allocations->Val(), beforeAllocations + (remaining != 0));
                    }
                    waitForResources(retainedMemory, true);
                }
            }

            if (accountDefaultPool && schedulerMemory) {
                CheckVectorCpuScheduling(kikimr, text, params, admitted.GetResultSet(0));
            }
        }

        const auto basicBefore = started->Val();
        const auto basic = query(1, 3, "UNWRAP(CAST(id AS String)) AS id", "", true, NYdb::NQuery::EStatsMode::Basic);
        UNIT_ASSERT_C(basic.IsSuccess(), basic.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), basicBefore + 1);
        UNIT_ASSERT(basic.GetStats());
        const auto full = queryDq(1, 3);
        UNIT_ASSERT_C(full.IsSuccess(), full.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), basicBefore + 1);
        UNIT_ASSERT(full.GetStats());
        UNIT_ASSERT(full.GetStats()->GetPlan());
        UNIT_ASSERT_STRING_CONTAINS(*full.GetStats()->GetPlan(), "VectorExecutionCandidate");
        const auto chunkedBefore = started->Val();
        const auto chunked = query(1, 3, "UNWRAP(CAST(id AS String)) AS id", "", true,
            NYdb::NQuery::EStatsMode::None, 1024);
        UNIT_ASSERT_C(chunked.IsSuccess(), chunked.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), chunkedBefore);

        {
            // At LIMIT 1024, 32 projected aliases exceed the default chunk bound.
            TStringBuilder projection;
            for (ui32 i = 0; i < 32; ++i) {
                projection << (i ? ", " : "") << "UNWRAP(CAST(id AS String)) AS id" << i;
            }
            const auto beforeWide = started->Val();
            const auto wide = query(1, 1024, projection, "", true, NYdb::NQuery::EStatsMode::None, 4_MB);
            UNIT_ASSERT_C(wide.IsSuccess(), wide.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeWide + 1);
            const auto beforeDefault = fallback->Val();
            const auto defaultChunked = query(1, 1024, projection);
            UNIT_ASSERT_C(defaultChunked.IsSuccess(), defaultChunked.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(fallback->Val(), beforeDefault + 1);
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeWide + 1);
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(defaultChunked.GetResultSet(0)),
                NYdb::FormatResultSetYson(wide.GetResultSet(0)));
        }

        const TVector<ui64> concurrentKeys{1, 2, 0, Max<ui64>()};
        TVector<TString> expectedConcurrent;
        for (ui64 key : concurrentKeys) {
            auto result = queryDq(key, 1);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            expectedConcurrent.push_back(NYdb::FormatResultSetYson(result.GetResultSet(0)));
        }
        const auto concurrentBefore = started->Val();
        auto concurrent = kikimr.RunCall([&] {
            TVector<NYdb::NQuery::TAsyncExecuteQueryResult> futures;
            for (ui64 key : concurrentKeys) {
                auto params = NYdb::TParamsBuilder().AddParam("$key").Uint64(key).Build()
                    .AddParam("$limit").Uint64(1).Build().Build();
                futures.push_back(client.ExecuteQuery(sql("UNWRAP(CAST(id AS String)) AS id", ""),
                    NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx(), params));
            }
            TVector<NYdb::NQuery::TExecuteQueryResult> results;
            for (auto& future : futures) {
                results.push_back(future.ExtractValueSync());
            }
            return results;
        });
        for (ui32 i = 0; i < concurrent.size(); ++i) {
            UNIT_ASSERT_C(concurrent[i].IsSuccess(), concurrent[i].GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(concurrent[i].GetResultSet(0)), expectedConcurrent[i]);
        }
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), concurrentBefore + concurrentKeys.size());

        {
            const auto statsSession = kikimr.RunCall([&] { return client.GetSession().ExtractValueSync(); });
            UNIT_ASSERT_C(statsSession.IsSuccess(), statsSession.GetIssues().ToString());
            auto querySession = statsSession.GetSession();
            NActors::TBlockEvents<TEvDataShard::TEvRead> blocked(*runtime, [](const auto& ev) {
                return ev->Get()->Record.HasVectorTopK();
            });
            const auto beforeStats = started->Val();
            auto pending = kikimr.RunInThreadPool([&] {
                auto params = NYdb::TParamsBuilder().AddParam("$key").Uint64(1).Build()
                    .AddParam("$limit").Uint64(3).Build().Build();
                return querySession.ExecuteQuery(sql("UNWRAP(CAST(id AS String)) AS id", ""),
                    NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx(), params,
                    NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Minutes(5))).ExtractValueSync();
            });
            runtime->WaitFor("blocked vector read", [&] { return !blocked.empty(); }, TDuration::Seconds(10));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeStats + 1);

            TVector<TCurrentExecStatsReport> reports;
            const auto observeStats = runtime->AddObserver<TEvKqpExecuter::TEvCurrentExecutionStats>([&](auto& ev) {
                reports.push_back(ev->Get()->Report);
            });
            runtime->WaitFor("periodic vector resource stats", [&] { return reports.size() >= 2; },
                CurrentQueryStatsReportInterval * 2 + TDuration::Seconds(1));
            UNIT_ASSERT(!pending.HasValue());
            UNIT_ASSERT(reports[0].Stats.CpuTimeUs > 0);
            UNIT_ASSERT(reports[0].Stats.ComputeMemoryBytes > 0);
            UNIT_ASSERT(reports[1].Stats.ComputeMemoryBytes > 0);
            UNIT_ASSERT_VALUES_EQUAL(reports[1].SequenceNo, reports[0].SequenceNo + 1);

            blocked.Stop().Unblock();
            const auto result = runtime->WaitFuture(pending);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        // Hold only the posting read so cancellation happens after the native
        // coordinator starts. A following request must still work after late I/O.
        {
            NActors::TBlockEvents<TEvDataShard::TEvRead> blocked(*runtime, [](const auto& ev) {
                return ev->Get()->Record.HasVectorTopK();
            });
            auto params = NYdb::TParamsBuilder().AddParam("$key").Uint64(1).Build()
                .AddParam("$limit").Uint64(3).Build().Build();
            auto stream = kikimr.RunCall([&] { return client.StreamExecuteQuery(sql("UNWRAP(CAST(id AS String)) AS id", ""),
                NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx(), params,
                NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Minutes(5))).ExtractValueSync(); });
            UNIT_ASSERT_C(stream.IsSuccess(), stream.GetIssues().ToString());
            auto pending = stream.ReadNext();
            runtime->WaitFor("blocked vector posting read", [&] { return !blocked.empty(); }, TDuration::Seconds(10));
            stream.Cancel();
            const auto result = runtime->WaitFuture(pending);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::CLIENT_CANCELLED, result.GetIssues().ToString());
            waitForResources(retainedMemory, true);
            blocked.Stop().Unblock();
        }
        UNIT_ASSERT(query(1, 3).IsSuccess());
        waitForResources(retainedMemory, true);
        UNIT_ASSERT_VALUES_EQUAL(group->GetCounter("IteratorReads/ReadActorCount", false)->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(group->GetCounter("RM/ComputeActors", false)->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(group->GetCounter("RM/ExternalMemory", false)->Val(), 0);
        UNIT_ASSERT_VALUES_EQUAL(group->GetCounter("RM/Memory", false)->Val(), retainedMemory);
        // Recompilation after schema invalidation must retain eligibility and
        // rebuild the descriptor from the new schema rather than a stale route.
        scheme("ALTER TABLE Vectors ADD COLUMN extra Uint64;");
        const auto schemaBefore = started->Val();
        UNIT_ASSERT(query(1, 3).IsSuccess());
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), schemaBefore + 1);
    }

    Y_UNIT_TEST(MatchesGenericAndFallsBack) {
        CheckMatchesGenericAndFallsBack("distance=euclidean", "Knn::EuclideanDistance");
    }

    Y_UNIT_TEST(InnerProductMatchesGenericAndFallsBack) {
        CheckMatchesGenericAndFallsBack("similarity=inner_product", "Knn::InnerProductSimilarity", true);
    }

    Y_UNIT_TEST(ManhattanMatchesGenericAndFallsBack) {
        CheckMatchesGenericAndFallsBack("distance=manhattan", "Knn::ManhattanDistance");
    }

    Y_UNIT_TEST_QUAD(CosineMatchesGenericAndFallsBack, SimilarityIndex, SimilarityOrder) {
        CheckMatchesGenericAndFallsBack(SimilarityIndex ? "similarity=cosine" : "distance=cosine",
            SimilarityOrder ? "Knn::CosineSimilarity" : "Knn::CosineDistance", SimilarityOrder);
    }

    Y_UNIT_TEST(LegacyMemoryAdmissionFallsBack) {
        CheckMatchesGenericAndFallsBack("distance=euclidean", "Knn::EuclideanDistance", false, false);
    }

    Y_UNIT_TEST_TWIN(AccountDefaultPool, SchedulerMemory) {
        CheckMatchesGenericAndFallsBack("distance=euclidean", "Knn::EuclideanDistance", false, SchedulerMemory, true);
    }

    void CheckKMeans(TStringBuf metric, TStringBuf function, bool descending, ui32 levels,
        bool actorEnabled = true, bool scoreTransportEnabled = true, bool prefixed = false)
    {
        auto settings = TKikimrSettings().SetEnableForceFollowers(true).SetUseRealThreads(false);
        NKikimrKqp::TKqpSetting scoreTransport;
        scoreTransport.SetName("_KqpEnableHnswScoreTransport");
        scoreTransport.SetValue(scoreTransportEnabled ? "true" : "false");
        settings.SetKqpSettings({scoreTransport});
        settings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(actorEnabled);
        TKikimrRunner kikimr(settings);
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        auto db = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto scheme = [&](const TString& sql) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(sql).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE Vectors (id Uint64 NOT NULL, bucket Uint64, emb String, PRIMARY KEY(id));");
        const auto write = kikimr.RunCall([&] {
            return session.ExecuteDataQuery(R"(
                UPSERT INTO Vectors (id, bucket, emb) VALUES
                (1, 1, Untag(Knn::ToBinaryStringFloat([1.0f, 3.0f]), "FloatVector")),
                (2, 1, Untag(Knn::ToBinaryStringFloat([2.0f, 1.0f]), "FloatVector")),
                (3, 1, Untag(Knn::ToBinaryStringFloat([-1.0f, 3.0f]), "FloatVector")),
                (4, 1, Untag(Knn::ToBinaryStringFloat([-2.0f, 1.0f]), "FloatVector")),
                (5, 1, Untag(Knn::ToBinaryStringFloat([3.0f, -4.0f]), "FloatVector")),
                (6, 1, Untag(Knn::ToBinaryStringFloat([4.0f, 0.0f]), "FloatVector"));
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        scheme(TStringBuilder() << "ALTER TABLE Vectors ADD INDEX idx GLOBAL USING vector_kmeans_tree "
            << (prefixed ? "ON(bucket, emb)" : "ON(emb)") << " COVER(emb) WITH ("
            << metric << ", vector_type=\"float\", vector_dimension=2, "
            << "levels=" << levels << ", clusters=2" << (levels > 1 ? ", overlap_clusters=2" : "") << ")");
        const TString posting = "/Root/Vectors/idx/indexImplPostingTable";
        WaitForCompaction(&kikimr.GetTestServer(), posting);
        scheme("ALTER TABLE `" + posting + "` SET (READ_REPLICAS_SETTINGS=\"PER_AZ:1\")");
        scheme(R"(ALTER TABLE `/Root/Vectors/idx/indexImplLevelTable` SET (READ_REPLICAS_SETTINGS="PER_AZ:1"))");
        scheme(R"(ALTER TABLE Vectors SET (READ_REPLICAS_SETTINGS="PER_AZ:1"))");
        if (prefixed) {
            scheme(R"(ALTER TABLE `/Root/Vectors/idx/indexImplPrefixTable` SET (READ_REPLICAS_SETTINGS="PER_AZ:1"))");
        }

        auto group = GetServiceCounters(runtime->GetAppData().Counters, "kqp");
        auto started = group->GetCounter("Vector/SpecializedStarted", true);
        auto completed = group->GetCounter("Vector/SpecializedCompleted", true);
        bool legacyShard = false;
        ui64 scoredReads = 0;
        const auto postingReads = runtime->AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
            auto& record = ev->Get()->Record;
            if (!record.HasVectorTopK()) {
                return;
            }
            auto& top = *record.MutableVectorTopK();
            UNIT_ASSERT(!top.HasHnswEfSearch());
            if (actorEnabled) {
                UNIT_ASSERT(!top.HasHnswIndexId());
            }
            if (top.GetReturnScores() || top.GetReturnCosineSimilarity()) {
                ++scoredReads;
                UNIT_ASSERT(top.GetOmitVectorPayload());
                if (legacyShard) {
                    top.ClearReturnScores();
                    top.ClearReturnCosineSimilarity();
                }
            }
        });

        auto client = kikimr.GetQueryClient();
        const auto sql = [&](ui64 limit, bool fuse, bool useIndex = true, bool nullTarget = false) {
            return TStringBuilder()
                << "PRAGMA ydb.HNSWFuseTopSort='" << (fuse ? "true" : "false") << "'; "
                << "PRAGMA ydb.KMeansTreeSearchTopSize='8'; "
                << "DECLARE $q AS " << (nullTarget ? "String?" : "String")
                << "; SELECT id FROM Vectors" << (useIndex ? " VIEW idx" : "")
                << (prefixed ? " WHERE bucket=1u" : "") << " ORDER BY " << function
                << "(emb, $q)" << (descending ? " DESC" : " ASC") << " LIMIT " << limit << ";";
        };
        const std::string target("\x00\x00\x80\x3F\x00\x00\x80\x3E\x01", 9);
        const auto searchWithTarget = [&](ui64 limit, const std::optional<std::string>& queryTarget, bool useIndex = true,
                                         NYdb::NQuery::EStatsMode statsMode = NYdb::NQuery::EStatsMode::None) {
            NYdb::TParamsBuilder builder;
            if (queryTarget) {
                builder.AddParam("$q").String(*queryTarget).Build();
            } else {
                builder.AddParam("$q").OptionalString(std::nullopt).Build();
            }
            const auto params = builder.Build();
            auto result = kikimr.RunCall([&] {
                return client.ExecuteQuery(sql(limit, true, useIndex, !queryTarget),
                    NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx(), params,
                    NYdb::NQuery::TExecuteQuerySettings().StatsMode(statsMode)).ExtractValueSync();
            });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result.GetResultSet(0);
        };
        const auto search = [&](ui64 limit) { return searchWithTarget(limit, target); };
        const bool eligible = actorEnabled && scoreTransportEnabled && !prefixed;
        if (eligible && metric == "distance=euclidean") {
            const auto explain = [&](bool fuse) {
                const TString text = sql(6, fuse);
                std::shared_ptr<const TPreparedQueryHolder> prepared;
                const auto compile = runtime->AddObserver<TEvKqp::TEvCompileResponse>([&](auto& ev) {
                    const auto& result = *ev->Get()->CompileResult;
                    if (result.Query && result.Query->Text() == text && result.PreparedQuery) {
                        prepared = result.PreparedQuery;
                    }
                });
                const auto result = kikimr.RunCall([&] {
                    return client.ExecuteQuery(text, NYdb::NQuery::TTxControl::NoTx(),
                        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).ExtractValueSync();
                });
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                UNIT_ASSERT(prepared);
                const auto& physical = prepared->GetPhysicalQuery();
                UNIT_ASSERT_VALUES_EQUAL(physical.TransactionsSize(), 1);
                const auto& tx = physical.GetTransactions(0);
                if (fuse) {
                    UNIT_ASSERT_C(tx.GetStages(tx.GetResults(0).GetConnection().GetStageIndex()).GetIsSinglePartition(), tx.GetPlan());
                }
                return tx.StagesSize();
            };
            const auto fused = explain(true);
            UNIT_ASSERT_VALUES_EQUAL(fused, 2u);
            UNIT_ASSERT_VALUES_EQUAL(explain(false), fused + 1);
        }
        const auto before = started->Val();
        const auto expected = searchWithTarget(6, target, true, NYdb::NQuery::EStatsMode::Full);
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), before);
        UNIT_ASSERT_VALUES_EQUAL(expected.RowsCount(), 6u);
        TVector<ui64> ids;
        NYdb::TResultSetParser parser(expected);
        while (parser.TryNextRow()) {
            ids.push_back(parser.ColumnParser("id").GetUint64());
        }
        Sort(ids);
        UNIT_ASSERT_VALUES_EQUAL(ids, (TVector<ui64>{1, 2, 3, 4, 5, 6}));
        const auto readsBefore = scoredReads;
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(search(6)), NYdb::FormatResultSetYson(expected));
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), before + eligible);
        UNIT_ASSERT_VALUES_EQUAL(completed->Val(), started->Val());
        UNIT_ASSERT_VALUES_EQUAL(scoredReads > readsBefore, eligible);
        if (eligible) {
            legacyShard = true;
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(search(6)), NYdb::FormatResultSetYson(expected));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), before + 2);
            UNIT_ASSERT_VALUES_EQUAL(completed->Val(), started->Val());
        }
        UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(search(1025)), NYdb::FormatResultSetYson(expected));
        UNIT_ASSERT_VALUES_EQUAL(started->Val(), before + 2 * eligible);
        if (eligible && metric == "distance=euclidean") {
            legacyShard = false;
            const auto beforeEdges = started->Val();
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(searchWithTarget(6, target, false)),
                NYdb::FormatResultSetYson(expected));
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeEdges);
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(searchWithTarget(6, std::nullopt)),
                NYdb::FormatResultSetYson(searchWithTarget(6, std::nullopt, true, NYdb::NQuery::EStatsMode::Full)));
            // A zero target ties IDs 2 and 4 for the smallest distance.
            const std::string zero("\x00\x00\x00\x00\x00\x00\x00\x00\x01", 9);
            // The largest finite Float coordinate overflows the squared distance.
            const std::string largest("\xff\xff\x7f\x7f\x00\x00\x00\x00\x01", 9);
            for (const auto statsMode : {NYdb::NQuery::EStatsMode::Full, NYdb::NQuery::EStatsMode::None}) {
                auto result = searchWithTarget(1, zero, true, statsMode);
                UNIT_ASSERT_VALUES_EQUAL(result.RowsCount(), 1u);
                NYdb::TResultSetParser row(result);
                UNIT_ASSERT(row.TryNextRow());
                const auto id = row.ColumnParser("id").GetUint64();
                UNIT_ASSERT(id == 2 || id == 4);
                UNIT_ASSERT_VALUES_EQUAL(searchWithTarget(6, largest, true, statsMode).RowsCount(), 6u);
            }
            const auto beforeProjectedReads = scoredReads;
            const auto projected = kikimr.RunCall([&] {
                return client.ExecuteQuery(R"(
                    PRAGMA ydb.HNSWFuseTopSort='true';
                    PRAGMA ydb.KMeansTreeSearchTopSize='8';
                    $q = Knn::ToBinaryStringFloat([1.0f, 0.25f]);
                    $far = Untag(Knn::ToBinaryStringFloat([100.0f, 0.0f]), "FloatVector");
                    SELECT id FROM (SELECT id, IF(id = 1u, $far, emb) AS emb FROM Vectors VIEW idx)
                    ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 6;
                )", NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::StaleRO()).CommitTx()).ExtractValueSync();
            });
            UNIT_ASSERT_C(projected.IsSuccess(), projected.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(NYdb::FormatResultSetYson(projected.GetResultSet(0)), "[[2u];[6u];[4u];[3u];[5u];[1u]]");
            UNIT_ASSERT_VALUES_EQUAL(scoredReads, beforeProjectedReads);
            UNIT_ASSERT_VALUES_EQUAL(started->Val(), beforeEdges + 3);
            UNIT_ASSERT_VALUES_EQUAL(completed->Val(), started->Val());
        }
    }

    Y_UNIT_TEST(KMeansEuclidean) {
        CheckKMeans("distance=euclidean", "Knn::EuclideanDistance", false, 1);
    }

    std::pair<NYdb::TResultSet, bool> RunKMeansScoreQuery(bool scoreTransportEnabled, const TString& sql,
        const NYdb::TParams& params)
    {
        NKikimrKqp::TKqpSetting scoreTransport;
        scoreTransport.SetName("_KqpEnableHnswScoreTransport");
        scoreTransport.SetValue(scoreTransportEnabled ? "true" : "false");
        auto settings = TKikimrSettings().SetUseRealThreads(false).SetKqpSettings({scoreTransport});
        settings.AppConfig.MutableTableServiceConfig()->SetEnableVectorSearchActor(true);
        TKikimrRunner kikimr(settings);
        auto db = kikimr.GetTableClient();
        auto session = kikimr.RunCall([&] { return db.CreateSession().GetValueSync().GetSession(); });
        const auto scheme = [&](const TString& query) {
            const auto result = kikimr.RunCall([&] { return session.ExecuteSchemeQuery(query).ExtractValueSync(); });
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        scheme("CREATE TABLE Vectors (id Uint64 NOT NULL, emb String, other_emb String NOT NULL, PRIMARY KEY(id));");
        const auto write = kikimr.RunCall([&] {
            return session.ExecuteDataQuery(R"(
                $near = Untag(Knn::ToBinaryStringFloat([0.0f, 0.0f]), "FloatVector");
                $far = Untag(Knn::ToBinaryStringFloat([2.0f, 0.0f]), "FloatVector");
                UPSERT INTO Vectors (id, emb, other_emb) VALUES (1u, $near, $far), (2u, $far, $near);
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        });
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        // Both queries use LIMIT 2 and search both clusters to isolate the final SQL expression.
        scheme(R"(
            ALTER TABLE Vectors ADD INDEX idx GLOBAL USING vector_kmeans_tree ON (emb) COVER (emb, other_emb)
            WITH (distance=euclidean, vector_type="float", vector_dimension=2, levels=1, clusters=2);
        )");

        bool requestedScores = false;
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        const auto reads = runtime->AddObserver<TEvDataShard::TEvRead>([&](auto& ev) {
            requestedScores |= ev->Get()->Record.GetVectorTopK().GetReturnScores();
        });
        const auto result = kikimr.RunCall([&] {
            const TString query = TStringBuilder() << "PRAGMA ydb.KMeansTreeSearchTopSize='2'; " << sql;
            return session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx(), params).ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return {result.GetResultSet(0), requestedScores};
    }

    std::string KMeansZeroVector() {
        // Two zero Float coordinates followed by the FloatVector format byte.
        return std::string(8, '\0') + '\x01';
    }

    Y_UNIT_TEST_TWIN(KMeansSortsByProjectedEmbedding, ScoreTransport) {
        const auto params = NYdb::TParamsBuilder().AddParam("$q").String(KMeansZeroVector()).Build().Build();
        const auto [result, requestedScores] = RunKMeansScoreQuery(ScoreTransport, R"(
            DECLARE $q AS String;
            SELECT id FROM (SELECT id, other_emb AS emb FROM Vectors VIEW idx)
            ORDER BY Knn::EuclideanDistance(emb, $q) LIMIT 2;
        )", params);
        UNIT_ASSERT_VALUES_EQUAL_C(NYdb::FormatResultSetYson(result), "[[2u];[1u]]", "ReturnScores=" << requestedScores);
        UNIT_ASSERT(!requestedScores);
    }

    Y_UNIT_TEST_TWIN(KMeansPreservesDistanceBetweenParameters, ScoreTransport) {
        const auto params = NYdb::TParamsBuilder()
            .AddParam("$c").String(KMeansZeroVector()).Build()
            .AddParam("$q").String(KMeansZeroVector()).Build().Build();
        const auto [result, requestedScores] = RunKMeansScoreQuery(ScoreTransport, R"(
            DECLARE $c AS String;
            DECLARE $q AS String;
            SELECT id, YQL::FlatMap(emb, ($unused) -> {
                RETURN Knn::EuclideanDistance($c, $q);
            }) AS d
            FROM Vectors VIEW idx ORDER BY d LIMIT 2;
        )", params);
        // Equal distances allow either row order.
        TVector<ui64> ids;
        NYdb::TResultSetParser rows(result);
        while (rows.TryNextRow()) {
            ids.push_back(rows.ColumnParser("id").GetUint64());
            const auto distance = rows.ColumnParser("d").GetOptionalFloat();
            UNIT_ASSERT_C(distance.has_value(), "NULL distance for id=" << ids.back() << " ReturnScores=" << requestedScores);
            UNIT_ASSERT_VALUES_EQUAL_C(*distance, 0.0f, "id=" << ids.back() << " ReturnScores=" << requestedScores);
        }
        Sort(ids);
        UNIT_ASSERT_VALUES_EQUAL_C(ids, (TVector<ui64>{1, 2}), "ReturnScores=" << requestedScores);
        UNIT_ASSERT(!requestedScores);
    }

    Y_UNIT_TEST(KMeansManhattanWithOverlap) {
        CheckKMeans("distance=manhattan", "Knn::ManhattanDistance", false, 2);
    }

    Y_UNIT_TEST(KMeansInnerProduct) {
        CheckKMeans("similarity=inner_product", "Knn::InnerProductSimilarity", true, 1);
    }

    Y_UNIT_TEST_QUAD(KMeansCosine, SimilarityIndex, SimilarityOrder) {
        CheckKMeans(SimilarityIndex ? "similarity=cosine" : "distance=cosine",
            SimilarityOrder ? "Knn::CosineSimilarity" : "Knn::CosineDistance", SimilarityOrder, 1);
    }

    Y_UNIT_TEST_TWIN(KMeansDisabled, EnableActor) {
        CheckKMeans("distance=euclidean", "Knn::EuclideanDistance", false, 1, EnableActor, !EnableActor);
    }

    Y_UNIT_TEST(KMeansPrefixedFallsBack) {
        CheckKMeans("distance=euclidean", "Knn::EuclideanDistance", false, 1, true, true, true);
    }
}

} // namespace NKikimr::NKqp
