#include <ydb/core/statistics/ut_common/ut_common.h>
#include <ydb/library/testlib/helpers.h>

#include <ydb/core/statistics/events.h>
#include <ydb/core/statistics/database/database.h>
#include <ydb/core/kqp/common/events/events.h>
#include <ydb/core/testlib/actors/block_events.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <util/string/escape.h>

namespace NKikimr::NStat {

Y_UNIT_TEST_SUITE(StatisticsSaveLoad) {
    Y_UNIT_TEST_QUAD(SaveLoadSampledStatistics, MultiColumn, EnableNewRbo) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            auto* tableService = settings.AppConfig->MutableTableServiceConfig();
            tableService->SetEnableNewRBO(EnableNewRbo);
            tableService->SetEnableFallbackToYqlOptimizer(false);
            tableService->SetEnableFallbackOnDML(false);
        });
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto sender = runtime.AllocateEdgeActor();
        runtime.Register(CreateStatisticsTableCreator(
            std::make_unique<TEvStatistics::TEvStatTableCreationResponse>(), "/Root/Database"),
            0, 0, TMailboxType::Simple, 0, sender);
        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvStatTableCreationResponse>(sender);
        const TPathId pathId(1, 1);
        const auto type = EStatType::COUNT_MIN_SKETCH;
        const TColumnTags columns = MultiColumn ? TColumnTags(std::vector<ui32>{1, 2}) : TColumnTags(1u);
        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database", pathId, {}));
        const auto emptySave = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
        UNIT_ASSERT_C(emptySave->Get()->Success, emptySave->Get()->Issues.ToString());
        const auto save = [&](TString data, bool sampled) {
            TStatisticsItem item(1, type, std::move(data));
            item.ColumnTags = columns;
            if (sampled) {
                auto& metadata = item.Sampling.emplace();
                metadata.SetRequestedRate(0.5);
                metadata.SetEligibleUnits(4);
                metadata.SetSelectedUnits(2);
                metadata.SetSampleRows(100);
            }
            runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database", pathId, {std::move(item)}));
            const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
            UNIT_ASSERT_C(response->Get()->Success, response->Get()->Issues.ToString());
        };
        const auto read = [&](bool sampled, EStatType statType = EStatType::COUNT_MIN_SKETCH) {
            runtime.RunCall([&] {
                DispatchLoadStatisticsQuery(sender, 123, "/Root/Database", pathId, statType, columns, sampled);
                return 0;
            });
            return runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        };
        save("sample-only", true);
        auto result = read(true);
        UNIT_ASSERT(result->Get()->Success && result->Get()->Sampling);
        UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "sample-only");
        result = read(false);
        UNIT_ASSERT(!result->Get()->Success && !result->Get()->Data && !result->Get()->Sampling);

        save("full", false);
        result = read(true);
        UNIT_ASSERT(result->Get()->Success && !result->Get()->Sampling);
        UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "full");
        save("sample", true);
        result = read(true);
        UNIT_ASSERT(result->Get()->Success && result->Get()->Sampling);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Sampling->GetSampleRows(), 100);
        UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "sample");
        result = read(false);
        UNIT_ASSERT(result->Get()->Success && !result->Get()->Sampling);
        UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "full");
        save("new-sample", true);
        result = read(true);
        UNIT_ASSERT(result->Get()->Success && result->Get()->Sampling && result->Get()->Data);
        UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "new-sample");
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Sampling->GetRequestedRate(), 0.5);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Sampling->GetEligibleUnits(), 4);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Sampling->GetSelectedUnits(), 2);
        UNIT_ASSERT_VALUES_EQUAL(result->Get()->Sampling->GetSampleRows(), 100);
        UNIT_ASSERT_VALUES_EQUAL(*read(false)->Get()->Data, "full");

        TStatisticsItem anotherType(1, EStatType::SIMPLE_COLUMN, "another-type");
        anotherType.ColumnTags = columns;
        TStatisticsItem sampled(1, type, "mixed-sample");
        sampled.ColumnTags = columns;
        sampled.Sampling = result->Get()->Sampling;
        TBlockEvents<NKqp::TEvKqp::TEvQueryRequest> fullSave(runtime, [](const auto& ev) {
            const auto& sql = ev->Get()->GetQuery();
            return sql.Contains(StatisticsTablePath) && sql.Contains("NULL AS sampled_data");
        });
        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database", pathId,
            {TStatisticsItem(3, type, "another-column"), std::move(anotherType), std::move(sampled)}));
        runtime.WaitFor("full statistics save", [&] { return !fullSave.empty(); });
        // The sampled update must remain invisible until the full rows are committed too.
        UNIT_ASSERT_VALUES_EQUAL(*read(true)->Get()->Data, "new-sample");
        UNIT_ASSERT(!read(false, EStatType::SIMPLE_COLUMN)->Get()->Success);
        fullSave.Stop().Unblock();
        const auto mixedSave = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
        UNIT_ASSERT_C(mixedSave->Get()->Success, mixedSave->Get()->Issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(*read(true)->Get()->Data, "mixed-sample");
        UNIT_ASSERT_VALUES_EQUAL(*read(false)->Get()->Data, "full");
        UNIT_ASSERT_VALUES_EQUAL(*read(false, EStatType::SIMPLE_COLUMN)->Get()->Data, "another-type");

        TStatisticsItem omitted(1, type, {});
        omitted.ColumnTags = columns;
        omitted.Sampling = result->Get()->Sampling;
        TStatisticsItem replacement(1, EStatType::SIMPLE_COLUMN, "replacement");
        replacement.ColumnTags = columns;
        TBlockEvents<NKqp::TEvKqp::TEvQueryRequest> clearCommit(runtime, [](const auto& ev) {
            return ev->Get()->GetQuery().Contains("NULL AS sampled_data");
        });
        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database", pathId,
            {std::move(omitted), std::move(replacement)}));
        runtime.WaitFor("omitted sample commit", [&] { return !clearCommit.empty(); });
        UNIT_ASSERT_VALUES_EQUAL(*read(true)->Get()->Data, "mixed-sample");
        clearCommit.Stop().Unblock();
        const auto clearSave = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
        UNIT_ASSERT_C(clearSave->Get()->Success, clearSave->Get()->Issues.ToString());
        result = read(true);
        UNIT_ASSERT(result->Get()->Success && !result->Get()->Sampling);
        UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "full");
        UNIT_ASSERT_VALUES_EQUAL(*read(false, EStatType::SIMPLE_COLUMN)->Get()->Data, "replacement");

        save("new-full", false);
        result = read(true);
        UNIT_ASSERT(result->Get()->Success && !result->Get()->Sampling);
        UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "new-full");
    }

    Y_UNIT_TEST(OlderTraversalCannotOverwriteOrDeleteNewStatistics) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto sender = runtime.AllocateEdgeActor();
        runtime.Register(CreateStatisticsTableCreator(
            std::make_unique<TEvStatistics::TEvStatTableCreationResponse>(), "/Root/Database"),
            0, 0, TMailboxType::Simple, 0, sender);
        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvStatTableCreationResponse>(sender);

        const TPathId path(1, 1);
        const auto type = EStatType::SIMPLE_COLUMN;
        auto write = [&](ui64 attempt, TString data) {
            runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database", path,
                {TStatisticsItem(1, type, std::move(data))}, attempt));
        };
        auto awaitWrite = [&] {
            const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
            UNIT_ASSERT_C(response->Get()->Success, response->Get()->Issues.ToString());
        };
        auto erase = [&](ui64 attempt) {
            runtime.Register(CreateDeleteStatisticsQuery(sender, "/Root/Database", path, attempt));
            const auto response = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvDeleteStatisticsQueryResponse>(sender);
            UNIT_ASSERT_C(response->Get()->Success, response->Get()->Issues.ToString());
        };
        auto read = [&] {
            runtime.RunCall([&] {
                DispatchLoadStatisticsQuery(sender, 0, "/Root/Database", path, type, TColumnTags(1u));
                return 0;
            });
            return runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        };

        // Suspend the older transaction after it reads the fence and before it writes.
        TBlockEvents<NKqp::TEvKqp::TEvQueryRequest> hold(runtime, [](const auto& ev) {
            return ev->Get()->GetQuery().Contains("DECLARE $attempt AS String");
        });
        write(1, "old");
        runtime.WaitFor("old statistics write", [&] { return !hold.empty(); });
        hold.Stop();
        write(2, "new");
        awaitWrite();
        hold.Unblock();
        awaitWrite();
        erase(1);
        UNIT_ASSERT_VALUES_EQUAL(read()->Get()->Data.value(), "new");

        erase(3);
        write(2, "late");
        awaitWrite();
        UNIT_ASSERT(!read()->Get()->Data);
    }

    Y_UNIT_TEST_QUAD(PagedStatisticsKeyCleanup, RequiredKeys, EnableNewRbo) {
        TTestEnv env(1, 1, false, [](Tests::TServerSettings& settings) {
            settings.FeatureFlags.SetEnableColumnStatistics(false);
            auto* service = settings.AppConfig->MutableTableServiceConfig();
            service->SetEnableNewRBO(EnableNewRbo);
            service->SetEnableFallbackToYqlOptimizer(false);
            service->SetEnableFallbackOnDML(false);
        });
        CreateDatabase(env, "Database");
        const TString database = "/Root/Database";
        const TString table = "`/Root/Database/.metadata/statistics_v2`";
        const TString constraint = RequiredKeys ? " NOT NULL" : "";
        ExecuteYqlScript(env, TStringBuilder() << "CREATE TABLE " << table << " (owner_id Uint64" << constraint
            << ", local_path_id Uint64" << constraint << ", stat_type Uint32" << constraint
            << ", column_tags String" << constraint << ", data String, sampled_data String,"
            << " PRIMARY KEY (owner_id, local_path_id, stat_type, column_tags));");
        ExecuteYqlScript(env, TStringBuilder() << "UPSERT INTO " << table
            << " (owner_id, local_path_id, stat_type, column_tags, data, sampled_data) VALUES"
            << " (0ul, 1ul, 0u, '', NULL, NULL), (1ul, 0ul, 0u, '', NULL, NULL),"
            << " (1ul, 1ul, 0u, '', 'table', NULL), (1ul, 1ul, 2u, '1,2', 'full', 'sample'),"
            << " (1ul, 2ul, 4294967295u, '', '3', NULL), (2ul, 1ul, 4294967295u, '', '3', NULL),"
            << " (2ul, 1ul, 2u, '1,2', 'other', NULL);");
        if (!RequiredKeys) {
            ExecuteYqlScript(env, TStringBuilder() << "UPSERT INTO " << table
                << " (owner_id, local_path_id, stat_type, column_tags) VALUES (1ul, 1ul, NULL, NULL);");
        }
        auto& runtime = *env.GetServer().GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        const TPathId path(1, 1), retired(1, 2), other(2, 1);
        auto page = [&](IActor* query) {
            const auto actor = runtime.Register(query);
            auto reply = runtime.GrabEdgeEventRethrow<TEvReadStatisticsKeysResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(reply->Sender, actor);
            UNIT_ASSERT_VALUES_EQUAL_C(reply->Get()->Status, Ydb::StatusIds::SUCCESS, reply->Get()->Issues.ToString());
            return reply;
        };
        std::optional<TPathId> upperBound;
        auto discover = [&] {
            auto reply = page(CreateDiscoverStatisticsPathsQuery(sender, database, upperBound, 1));
            upperBound = reply->Get()->NextUpperBound;
            return std::move(reply->Get()->Paths);
        };
        UNIT_ASSERT(discover().empty() && upperBound == other);
        // Keep appending paths while the current sweep progresses toward smaller IDs.
        auto append = [&](ui64 localId) {
            ExecuteYqlScript(env, TStringBuilder() << "UPSERT INTO " << table
                << " (owner_id, local_path_id, stat_type, column_tags) VALUES (2ul, " << localId << "ul, 0u, '');");
        };
        append(2);
        UNIT_ASSERT((discover() == std::vector<TPathId>{other}));
        append(3);
        UNIT_ASSERT(discover().empty() && upperBound == retired);
        UNIT_ASSERT((discover() == std::vector<TPathId>{path}));
        UNIT_ASSERT(discover().empty() && !upperBound);
        ExecuteYqlScript(env, TStringBuilder() << "UPSERT INTO " << table
            << " (owner_id, local_path_id, stat_type, column_tags) VALUES (2ul, 2ul, 4294967295u, '');");
        UNIT_ASSERT((discover() == std::vector<TPathId>{TPathId(2, 3)}));
        UNIT_ASSERT((discover() == std::vector<TPathId>{TPathId(2, 2)}));
        if (!RequiredKeys) {
            ExecuteYqlScript(env, TStringBuilder() << "UPSERT INTO " << table
                << " (owner_id, local_path_id, stat_type, column_tags) VALUES (3ul, 1ul, 4294967295u, ''), (3ul, 1ul, NULL, '');");
            upperBound.reset();
            UNIT_ASSERT(discover().empty());
            UNIT_ASSERT((discover() == std::vector<TPathId>{TPathId(3, 1)}));
        }

        auto keys = page(CreateReadStatisticsKeysQuery(sender, database, path, {}, 1));
        UNIT_ASSERT((keys->Get()->Keys == std::vector<TStatisticsKey>{{0, ""}} && !keys->Get()->End));
        auto next = page(CreateReadStatisticsKeysQuery(sender, database, path, keys->Get()->Keys.back()));
        UNIT_ASSERT((next->Get()->Keys == std::vector<TStatisticsKey>{{2, "1,2"}} && next->Get()->End));
        auto erase = [&](ui64 attempt, std::vector<TStatisticsKey> selected) {
            runtime.Register(CreateDeleteStatisticsQuery(sender, database, path, attempt, std::move(selected)));
            auto reply = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvDeleteStatisticsQueryResponse>(sender);
            UNIT_ASSERT_C(reply->Get()->Success, reply->Get()->Issues.ToString());
        };
        erase(3, {});
        erase(2, next->Get()->Keys);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", path, EStatType::COUNT_MIN_SKETCH, "1,2"), 1);
        erase(3, next->Get()->Keys);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", path, EStatType::COUNT_MIN_SKETCH, "1,2"), 0);
        UNIT_ASSERT_VALUES_EQUAL(CountStatisticsV2Rows(env, "Database", other, EStatType::COUNT_MIN_SKETCH, "1,2"), 1);
        if (!RequiredKeys) {
            UNIT_ASSERT_VALUES_EQUAL(ExecuteYqlScriptWithResult(env, TStringBuilder() << "SELECT owner_id FROM " << table
                << " WHERE stat_type IS NULL AND column_tags IS NULL;").rows_size(), 1);
        }
    }

    Y_UNIT_TEST(MalformedSampleFallsBackToFullStatistics) {
        TTestEnv env(1, 1, false);
        auto& runtime = *env.GetServer().GetRuntime();
        CreateDatabase(env, "Database");
        const auto sender = runtime.AllocateEdgeActor();
        runtime.Register(CreateStatisticsTableCreator(
            std::make_unique<TEvStatistics::TEvStatTableCreationResponse>(), "/Root/Database"),
            0, 0, TMailboxType::Simple, 0, sender);
        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvStatTableCreationResponse>(sender);
        const TPathId pathId(1, 1);
        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database", pathId,
            {TStatisticsItem(1, EStatType::SIMPLE_COLUMN, "full")}));
        UNIT_ASSERT(runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender)->Get()->Success);
        NKikimrStat::TSampledStatistic incomplete;
        incomplete.SetData("sample");
        for (const auto& data : {TString("broken"), incomplete.SerializeAsString()}) {
            ExecuteYqlScript(env, TStringBuilder()
                << "UPSERT INTO `/Root/Database/.metadata/statistics_v2`"
                << " (owner_id, local_path_id, stat_type, column_tags, sampled_data)"
                << " VALUES (1ul, 1ul, 1u, '1', \"" << EscapeC(data) << "\");");
            runtime.RunCall([&] {
                DispatchLoadStatisticsQuery(sender, 123, "/Root/Database", pathId, EStatType::SIMPLE_COLUMN, TColumnTags(1u), true);
                return 0;
            });
            const auto result = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
            UNIT_ASSERT(result->Get()->Success && !result->Get()->Sampling);
            UNIT_ASSERT_VALUES_EQUAL(*result->Get()->Data, "full");
        }
    }

    Y_UNIT_TEST(Simple) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();

        CreateDatabase(env, "Database");

        auto sender = runtime.AllocateEdgeActor(0);
        runtime.Register(CreateStatisticsTableCreator(
            std::make_unique<TEvStatistics::TEvStatTableCreationResponse>(), "/Root/Database"),
            0, 0, TMailboxType::Simple, 0, sender);
        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvStatTableCreationResponse>(sender);

        TPathId pathId(1, 1);
        EStatType statType = EStatType::COUNT_MIN_SKETCH;
        std::vector<TStatisticsItem> statItems;
        statItems.emplace_back(1, statType, "dataA");
        statItems.emplace_back(2, statType, "dataB");

        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database",
            pathId, std::move(statItems)),
            0, 0, TMailboxType::Simple, 0, sender);
        auto saveResponse = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
        UNIT_ASSERT(saveResponse->Get()->Success);

        runtime.RunCall([&] {
            DispatchLoadStatisticsQuery(sender, 123, "/Root/Database", pathId, statType, TColumnTags(1u));
            return 0;
        });
        auto loadResponseA = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        UNIT_ASSERT(loadResponseA->Get()->Success);
        UNIT_ASSERT(loadResponseA->Get()->Data);
        UNIT_ASSERT_VALUES_EQUAL(*loadResponseA->Get()->Data, "dataA");

        runtime.RunCall([&] {
            DispatchLoadStatisticsQuery(sender, 345, "/Root/Database", pathId, statType, TColumnTags(2u));
            return 0;
        });
        auto loadResponseB = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        UNIT_ASSERT(loadResponseB->Get()->Success);
        UNIT_ASSERT(loadResponseB->Get()->Data);
        UNIT_ASSERT_VALUES_EQUAL(*loadResponseB->Get()->Data, "dataB");
    }

    Y_UNIT_TEST(Delete) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();

        CreateDatabase(env, "Database");

        auto sender = runtime.AllocateEdgeActor(0);
        runtime.Register(CreateStatisticsTableCreator(
            std::make_unique<TEvStatistics::TEvStatTableCreationResponse>(), "/Root/Database"),
            0, 0, TMailboxType::Simple, 0, sender);
        runtime.GrabEdgeEvent<TEvStatistics::TEvStatTableCreationResponse>(sender);

        TPathId pathId(1, 1);
        EStatType statType = EStatType::COUNT_MIN_SKETCH;
        std::vector<TStatisticsItem> statItems;
        statItems.emplace_back(1, statType, "dataA");
        statItems.emplace_back(2, statType, "dataB");

        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database",
            pathId, std::move(statItems)),
            0, 0, TMailboxType::Simple, 0, sender);
        auto saveResponse = runtime.GrabEdgeEvent<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
        UNIT_ASSERT(saveResponse->Get()->Success);

        runtime.Register(CreateDeleteStatisticsQuery(sender, "/Root/Database", pathId),
            0, 0, TMailboxType::Simple, 0, sender);
        auto deleteResponse = runtime.GrabEdgeEvent<TEvStatistics::TEvDeleteStatisticsQueryResponse>(sender);
        UNIT_ASSERT(deleteResponse->Get()->Success);

        runtime.RunCall([&] {
            DispatchLoadStatisticsQuery(sender, 123, "/Root/Database", pathId, statType, TColumnTags(1u));
            return 0;
        });
        auto loadResponseA = runtime.GrabEdgeEvent<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        UNIT_ASSERT(!loadResponseA->Get()->Success);
    }

    Y_UNIT_TEST(SimpleMultiColumn) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();

        CreateDatabase(env, "Database");

        auto sender = runtime.AllocateEdgeActor(0);
        runtime.Register(CreateStatisticsTableCreator(
            std::make_unique<TEvStatistics::TEvStatTableCreationResponse>(), "/Root/Database"),
            0, 0, TMailboxType::Simple, 0, sender);
        runtime.GrabEdgeEventRethrow<TEvStatistics::TEvStatTableCreationResponse>(sender);

        TPathId pathId(1, 1);
        EStatType statType = EStatType::COUNT_MIN_SKETCH;
        std::vector<TStatisticsItem> statItems;
        statItems.emplace_back(std::vector<ui32>{1, 2}, statType, "dataA");
        statItems.emplace_back(std::vector<ui32>{3, 4}, statType, "dataB");

        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database",
            pathId, std::move(statItems)),
            0, 0, TMailboxType::Simple, 0, sender);
        auto saveResponse = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
        UNIT_ASSERT(saveResponse->Get()->Success);

        runtime.RunCall([&] {
            DispatchLoadStatisticsQuery(sender, 123, "/Root/Database", pathId, statType, TColumnTags(std::vector<ui32>{1, 2}));
            return 0;
        });
        auto loadResponseA = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        UNIT_ASSERT(loadResponseA->Get()->Success);
        UNIT_ASSERT(loadResponseA->Get()->Data);
        UNIT_ASSERT_VALUES_EQUAL(*loadResponseA->Get()->Data, "dataA");

        runtime.RunCall([&] {
            DispatchLoadStatisticsQuery(sender, 345, "/Root/Database", pathId, statType, TColumnTags(std::vector<ui32>{3, 4}));
            return 0;
        });
        auto loadResponseB = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        UNIT_ASSERT(loadResponseB->Get()->Success);
        UNIT_ASSERT(loadResponseB->Get()->Data);
        UNIT_ASSERT_VALUES_EQUAL(*loadResponseB->Get()->Data, "dataB");

        runtime.RunCall([&] {
            DispatchLoadStatisticsQuery(sender, 567, "/Root/Database", pathId, statType, TColumnTags(std::vector<ui32>{2, 1}));
            return 0;
        });
        auto loadResponseC = runtime.GrabEdgeEventRethrow<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        UNIT_ASSERT(!loadResponseC->Get()->Success);
    }

    Y_UNIT_TEST(DeleteMultiColumn) {
        TTestEnv env(1, 1);
        auto& runtime = *env.GetServer().GetRuntime();

        CreateDatabase(env, "Database");

        auto sender = runtime.AllocateEdgeActor(0);
        runtime.Register(CreateStatisticsTableCreator(
            std::make_unique<TEvStatistics::TEvStatTableCreationResponse>(), "/Root/Database"),
            0, 0, TMailboxType::Simple, 0, sender);
        runtime.GrabEdgeEvent<TEvStatistics::TEvStatTableCreationResponse>(sender);

        TPathId pathId(1, 1);
        EStatType statType = EStatType::COUNT_MIN_SKETCH;
        std::vector<TStatisticsItem> statItems;
        statItems.emplace_back(std::vector<ui32>{1, 2}, statType, "dataA");
        statItems.emplace_back(std::vector<ui32>{3, 4}, statType, "dataB");

        runtime.Register(CreateSaveStatisticsQuery(sender, "/Root/Database",
            pathId, std::move(statItems)),
            0, 0, TMailboxType::Simple, 0, sender);
        auto saveResponse = runtime.GrabEdgeEvent<TEvStatistics::TEvSaveStatisticsQueryResponse>(sender);
        UNIT_ASSERT(saveResponse->Get()->Success);

        runtime.Register(CreateDeleteStatisticsQuery(sender, "/Root/Database", pathId),
            0, 0, TMailboxType::Simple, 0, sender);
        auto deleteResponse = runtime.GrabEdgeEvent<TEvStatistics::TEvDeleteStatisticsQueryResponse>(sender);
        UNIT_ASSERT(deleteResponse->Get()->Success);

        runtime.RunCall([&] {
            DispatchLoadStatisticsQuery(sender, 123, "/Root/Database", pathId, statType, TColumnTags(std::vector<ui32>{1, 2}));
            return 0;
        });
        auto loadResponseA = runtime.GrabEdgeEvent<TEvStatistics::TEvLoadStatisticsQueryResponse>(sender);
        UNIT_ASSERT(!loadResponseA->Get()->Success);
    }

    Y_UNIT_TEST(ForbidAccess) {
        TTestEnv env(1, 1);

        CreateDatabase(env, "Database", 1, true);
        PrepareUniformTable(env, "Database", "Table");

        const auto status = env.RunInThreadPool([&] {
            auto driverConfig = NYdb::TDriverConfig()
                .SetEndpoint(env.GetEndpoint())
                .SetDatabase("/Root")
                .SetAuthToken("user@builtin");
            auto driver = NYdb::TDriver(driverConfig);
            auto db = NYdb::NTable::TTableClient(driver);
            auto sessionResult = db.CreateSession().GetValueSync();
            UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
            auto session = sessionResult.GetSession();

            auto result = session.ExecuteDataQuery(R"(
                SELECT * FROM `/Root/Database/.metadata/statistics_v2`;
            )", NYdb::NTable::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
            return result.GetStatus();
        });

        UNIT_ASSERT_VALUES_EQUAL(status, NYdb::EStatus::SCHEME_ERROR);
    }

}

} // NKikimr::NStat
