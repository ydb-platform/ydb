#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kqp/common/events/scan.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_query_helpers.h>
#include <ydb/library/yql/dq/comp_nodes/dq_hash_operator_serdes.h>
#include <ydb/library/yql/dq/type_ann/dq_native_aggregation.h>

#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/minikql/mkql_node_printer.h>
#include <yql/essentials/minikql/mkql_node_serialization.h>
#include <yql/essentials/minikql/mkql_node_visitor.h>

#include <util/folder/path.h>
#include <util/generic/algorithm.h>
#include <util/stream/file.h>
#include <util/string/join.h>
#include <util/string/type.h>
#include <util/system/env.h>

// CheckCases supports YDB_KQP_AGG_PRINT_RESULTS and YDB_KQP_AGG_DUMP_DIR environment variables for test introspection
//
// Note: ya make captures stdout in per-test .out files.
// For immediate console output, run the built test binary directly with the same environment variables.

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {
    TKikimrSettings CreateSettings()
    {
        TKikimrSettings settings = TKikimrSettings().SetWithSampleTables(false);
        // These tests exercise legacy hash-combine replacement pragmas and physical layouts.
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);

        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        // Enable manual override of _KqpYqlCombinerMemoryLimit
        settings.AppConfig.MutableTableServiceConfig()->MutableResourceManager()->SetMkqlHeavyProgramMemoryLimit(0);
        NKikimrKqp::TKqpSetting combinerMemLimit;
        combinerMemLimit.SetName("_KqpYqlCombinerMemoryLimit");
        combinerMemLimit.SetValue("1000000");
        settings.KqpSettings.emplace_back(combinerMemLimit);

        return settings;
    }

    void PrefillTables(NYdb::NQuery::TQueryClient& queryClient, bool large = false)
    {
        {
            const TString partitioning = large
                ? "PARTITION BY HASH (id) WITH (STORE = COLUMN, PARTITION_COUNT = 4)"
                : "WITH (STORE = COLUMN)";
            auto status = queryClient.ExecuteQuery(
                TStringBuilder() << R"(
                    CREATE TABLE `/Root/aggregatable` (
                        id Int64 NOT NULL,
                        group_key Int64 NOT NULL,
                        data Int64 NOT NULL,
                        PRIMARY KEY (id)
                    )
                )" << partitioning << ";", NYdb::NQuery::TTxControl::NoTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
        {
            TStringBuilder insert;
            insert << "INSERT INTO `/Root/aggregatable` (id, group_key, data) VALUES\n";
            if (large) {
                constexpr size_t rows = 4096;
                constexpr size_t groups = 1024;
                for (size_t i = 0; i < rows; ++i) {
                    insert << "(" << i << ", " << i % groups << ", 1)"
                        << (i + 1 == rows ? ";\n" : ",\n");
                }
            } else {
                insert << R"(
                    (1, 0, 100),
                    (2, 0, 600),
                    (3, 1, 300),
                    (4, 1, 400)
                )";
            }
            auto status = queryClient.ExecuteQuery(
                insert, NYdb::NQuery::TTxControl::BeginTx().CommitTx()
            ).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        }
    }

    int CountDqCombines(std::string_view ast) {
        int hashCombines = 0;
        size_t pos = 0;
        const std::string_view combinerName {"DqPhyHashCombine"};
        while ((pos = ast.find(combinerName, pos)) != std::string::npos) {
            ++hashCombines;
            ++pos;
        }
        return hashCombines;
    }

    void CheckGroupByResultSet(TResultSet& resultSet)
    {
        // Check the result of sum(data) as data_sum group by group_key
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
        TResultSetParser rp(resultSet);
        while (rp.TryNextRow()) {
            ssize_t idx = rp.ColumnIndex("data_sum");
            UNIT_ASSERT(idx >= 0);
            UNIT_ASSERT(rp.GetValue(idx).GetProto().int64_value() == 700);
        }
    }

    class TTaskCountExtractor : public NJson::IScanCallback {
    public:
        THashMap<int, int> TasksCountPerStage;

        bool Do(const TString&, NJson::TJsonValue*, NJson::TJsonValue& value) override
        {
            if (value.IsMap() && value.Has("Tasks") && value.Has("PhysicalStageId")) {
                const int taskCount = value["Tasks"].GetIntegerSafe();
                const int stageId = value["PhysicalStageId"].GetIntegerSafe();
                const auto [_, inserted] = TasksCountPerStage.emplace(stageId, taskCount);
                UNIT_ASSERT_C(inserted, TStringBuilder() << "Duplicate stage " << stageId);
            }
            return true;
        }
    };
}

Y_UNIT_TEST_SUITE(KqpHashCombineReplacement) {
    Y_UNIT_TEST_QUAD(DqHashCombineTest, UseDqHashCombine, UseDqHashAggregate) {
        auto settings = CreateSettings();
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        PrefillTables(queryClient);

        {
            TString hints = R"(
                PRAGMA TablePathPrefix = "/Root";
            )";
            TString dqHashCombinePragma = Sprintf("PRAGMA ydb.UseDqHashCombine = \"%s\";\n\n", UseDqHashCombine ? "true" : "false");
            TString dqHashAggregatePragma = Sprintf("PRAGMA ydb.UseDqHashAggregate = \"%s\";\n\n", UseDqHashAggregate ? "true" : "false");
            TString select = R"(
                PRAGMA ydb.OptUseFinalizeByKey = "true";
                PRAGMA ydb.OptEnableOlapPushdown = "false"; -- need this to force intermediate/final combiner pair over the sample table

                SELECT T.group_key as group_key, SUM(T.data) as data_sum
                FROM `aggregatable` AS T
                GROUP BY group_key
            )";

            TString groupQuery = TStringBuilder() << hints << dqHashCombinePragma << dqHashAggregatePragma << select;

            auto status = queryClient.ExecuteQuery(groupQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
            auto resultSet = status.GetResultSets()[0];
            CheckGroupByResultSet(resultSet);

            auto explainResult = queryClient.ExecuteQuery(
                groupQuery,
                NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
            ).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());

            auto astOpt = explainResult.GetStats()->GetAst();
            UNIT_ASSERT(astOpt.has_value());
            Cout << TString(*astOpt) << Endl;
            TString ast = TString(*astOpt);
            Cout << "AST (HashCombine=" << (UseDqHashCombine ? "true" : "false") << ", HashAggregate=" << (UseDqHashAggregate ? "true" : "false") << "): " << ast << Endl;

            int hashCombinesExpected = (UseDqHashCombine ? 1 : 0) + (UseDqHashAggregate ? 1 : 0);
            UNIT_ASSERT_C(hashCombinesExpected == CountDqCombines(ast),
                TStringBuilder() << "AST should contain " << hashCombinesExpected << " DqPhyHashCombine instances; actual AST: " << groupQuery << Endl << ast);
        }
    }

    Y_UNIT_TEST_TWIN(DqHashCombineBlockTest, FastPath) {
        auto settings = CreateSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetBlockHashShuffleConsumerFastPath(FastPath);
        TKikimrRunner kikimr(settings);

        auto queryClient = kikimr.GetQueryClient();
        PrefillTables(queryClient, true);

        TString hints = R"(
            PRAGMA TablePathPrefix = "/Root";
            PRAGMA ydb.MaxTasksPerStage = "40";
            PRAGMA ydb.OverridePlanner = @@ [
                { "tx": 0, "stage": 0, "tasks": 40 },
                { "tx": 0, "stage": 1, "tasks": 40 }
            ] @@;
            PRAGMA ydb.UseDqHashCombine = "true";
            PRAGMA ydb.UseDqHashAggregate = "true";
            PRAGMA ydb.DqHashOperatorsUseBlocks = "true";
            PRAGMA ydb.OptUseFinalizeByKey = "true";
            PRAGMA ydb.OptEnableOlapPushdown = "false"; -- need this to force intermediate/final combiner pair over the sample table
        )";
        TString select = R"(
            SELECT T.group_key as group_key, SUM(T.data) as data_sum
            FROM `aggregatable` AS T
            GROUP BY group_key
        )";

        TString groupQuery = TStringBuilder() << hints << select;
        auto status = queryClient.ExecuteQuery(
            groupQuery,
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
            NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full)
        ).GetValueSync();
        UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        auto resultSet = status.GetResultSets()[0];
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1024);
        TResultSetParser resultParser(resultSet);
        THashSet<i64> groups;
        while (resultParser.TryNextRow()) {
            const auto group = resultParser.ColumnParser("group_key").GetInt64();
            UNIT_ASSERT(group >= 0 && group < 1024);
            UNIT_ASSERT(groups.insert(group).second);
            UNIT_ASSERT_VALUES_EQUAL(resultParser.ColumnParser("data_sum").GetInt64(), 4);
        }

        NJson::TJsonValue plan;
        UNIT_ASSERT(status.GetStats()->GetPlan().has_value());
        UNIT_ASSERT(NJson::ReadJsonTree(*status.GetStats()->GetPlan(), &plan));
        TTaskCountExtractor taskCounts;
        plan.Scan(taskCounts);
        UNIT_ASSERT(taskCounts.TasksCountPerStage.contains(0));
        UNIT_ASSERT(taskCounts.TasksCountPerStage.contains(1));
        UNIT_ASSERT_VALUES_EQUAL(taskCounts.TasksCountPerStage.at(0), 40);
        UNIT_ASSERT_VALUES_EQUAL(taskCounts.TasksCountPerStage.at(1), 40);

        TString supportedTypesQuery = TStringBuilder() << hints << R"(
            SELECT
                T.string_key AS string_key,
                T.utf8_key AS utf8_key,
                SUM(T.data) AS data_sum
            FROM (
                SELECT
                    CAST(group_key AS String) AS string_key,
                    CAST(group_key AS Utf8) AS utf8_key,
                    CAST(data AS Uint64) AS data
                FROM `aggregatable`
            ) AS T
            GROUP BY string_key, utf8_key
        )";
        auto supportedTypesStatus = queryClient.ExecuteQuery(
            supportedTypesQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(supportedTypesStatus.IsSuccess(), supportedTypesStatus.GetIssues().ToString());

        auto supportedTypesResultSet = supportedTypesStatus.GetResultSets()[0];
        UNIT_ASSERT_VALUES_EQUAL(supportedTypesResultSet.RowsCount(), 1024);
        TResultSetParser parser(supportedTypesResultSet);
        THashSet<TString> seen;
        while (parser.TryNextRow()) {
            const TString stringKey(parser.ColumnParser("string_key").GetString());
            const TString utf8Key(parser.ColumnParser("utf8_key").GetUtf8());
            UNIT_ASSERT_VALUES_EQUAL(stringKey, utf8Key);
            seen.insert(stringKey);

            const ssize_t dataSumIndex = parser.ColumnIndex("data_sum");
            UNIT_ASSERT(dataSumIndex >= 0);
            UNIT_ASSERT_VALUES_EQUAL(parser.GetValue(dataSumIndex).GetProto().uint64_value(), 4);
        }
        UNIT_ASSERT_VALUES_EQUAL(seen.size(), 1024);

        auto explainResult = queryClient.ExecuteQuery(
            groupQuery,
            NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)
        ).GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(explainResult.GetStatus(), EStatus::SUCCESS, explainResult.GetIssues().ToString());
        auto astOpt = explainResult.GetStats()->GetAst();
        UNIT_ASSERT(astOpt.has_value());

        TString ast = TString(*astOpt);
        Cout << "AST: " << ast << Endl;

        UNIT_ASSERT(CountDqCombines(ast) == 2);

        UNIT_ASSERT_C(ast.Contains("(return (DqPhyHashCombine"),
            TStringBuilder() << "AST should return the result of DqPhyHashCombine directly: " << groupQuery << Endl << ast);
    }
}

Y_UNIT_TEST_SUITE(KqpNewRboNativeAggregation) {
    using namespace NMiniKQL;

    struct TOperator {
        size_t StateCount;
        std::vector<TDqNativeAggregationDescriptor> Descriptors;
        bool EarlyCombine = false;
    };

    struct TCase {
        TStringBuf Name;
        TStringBuf Query;
        TStringBuf Expected;
        TVector<TOperator> Operators;
    };

    struct TOptions {
        bool Native;
        bool Blocks;
        bool Peephole;
        bool EarlyCombine = false;
        bool Pushdown = false;
    };

    TVector<TCase> Cases() {
        return {
            {"sum-count", "SELECT group_key, SUM(data), COUNT(*), COUNT(data) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[700];3u;2u];[1;[700];2u;2u];[2;#;2u;0u]]", {
                    {3, {{"sum", "identity", {1}, {1}, {0}},
                         {"count_present", "identity", {1}, {2}, {1}},
                         {"count_rows", "identity", {}, {3}, {2}}}},
                    {3, {{"sum", "identity", {1}, {1}, {0}},
                         {"sum", "identity", {2}, {2}, {1}},
                         {"sum", "identity", {3}, {3}, {2}}}},
                }},
            {"required-sum", "SELECT group_key, SUM(required_value) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;80];[1;70];[2;130]]", {
                    {1, {{"sum", "identity", {1}, {1}, {0}}}},
                    {1, {{"sum", "identity", {1}, {1}, {0}}}},
                }},
            {"global", "SELECT SUM(required_value), COUNT(*) FROM aggregatable",
                "[[[280];7u]]", {
                    {2, {{"sum", "identity", {0}, {0}, {0}}, {"count_rows", "identity", {}, {1}, {1}}}},
                    {2, {{"sum", "just", {0}, {0}, {0}}, {"sum", "identity", {1}, {1}, {1}}}},
                }},
            {"mixed", "SELECT group_key, SUM(data), AVG(data) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[700];[350.]];[1;[700];[350.]];[2;#;#]]", {
                    {2, {{"sum", "identity", {1}, {1}, {0}}, {"avg", "identity", {1}, {2}, {1}}}},
                    {2, {{"sum", "identity", {1}, {1}, {0}}, {"avg_merge", "avg", {2}, {2}, {1}}}},
                }},
            {"selection", "SELECT group_key, MIN(data), MAX(data), SOME(CAST(group_key AS Float)) "
                "FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[100];[600];0.];[1;[300];[400];1.];[2;#;#;2.]]", {
                    {3, {{"min", "identity", {1}, {1}, {0}},
                         {"max", "identity", {1}, {2}, {1}},
                         {"some", "identity", {2}, {3}, {2}}}},
                    {3, {{"min", "identity", {1}, {1}, {0}},
                         {"max", "identity", {2}, {2}, {1}},
                         {"some", "identity", {3}, {3}, {2}}}},
                }},
            {"avg-global", "SELECT AVG(required_value) FROM aggregatable",
                "[[[40.]]]", {
                    {1, {{"avg", "identity", {0}, {0}, {0}}}},
                    {1, {{"avg_merge", "avg_just", {0}, {0}, {0}}}},
                }},
            // Each DISTINCT branch has two key-only operators before its partial aggregate
            {"avg-distinct", "SELECT group_key, AVG(DISTINCT group_key), COUNT(DISTINCT data) "
                "FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;0.;2u];[1;1.;2u];[2;2.;0u]]", {
                    {0, {}}, {0, {}}, {0, {}}, {0, {}},
                    {1, {{"avg", "identity", {0}, {1}, {0}}}},
                    {1, {{"count_present", "identity", {1}, {1}, {0}}}},
                    {2, {{"avg_merge", "avg_unwrap", {1}, {1}, {0}}, {"sum", "unwrap", {2}, {2}, {1}}}},
                }},
            {"avg-mixed", "SELECT group_key, AVG(data), SUM(CAST(data AS Double)) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[350.];[700.]];[1;[350.];[700.]];[2;#;#]]", {
                    {2, {{"avg", "identity", {1}, {1}, {0}}}},
                    {2, {{"avg_merge", "avg", {1}, {1}, {0}}}},
                }},
            {"avg-empty", "SELECT AVG(data), MIN(data), MAX(data), SOME(data) FROM aggregatable WHERE id < 0",
                "[[#;#;#;#]]", {
                    {4, {{"avg", "identity", {0}, {0}, {0}},
                         {"min", "identity", {0}, {1}, {1}},
                         {"max", "identity", {0}, {2}, {2}},
                         {"some", "identity", {0}, {3}, {3}}}},
                    {4, {{"avg_merge", "avg", {0}, {0}, {0}},
                         {"min", "identity", {1}, {1}, {1}},
                         {"max", "identity", {2}, {2}, {2}},
                         {"some", "identity", {3}, {3}, {3}}}},
                }},
            {"decimal", "SELECT group_key, SUM(d), COUNT(d), AVG(d), MIN(d), MAX(d), SOME(CAST(group_key AS Decimal(22,2))) "
                "FROM (SELECT group_key, CAST(data AS Decimal(22,2)) AS d FROM aggregatable) GROUP BY group_key ORDER BY group_key",
                R"([[0;["700"];2u;["350"];["100"];["600"];"0"];[1;["700"];2u;["350"];["300"];["400"];"1"];[2;#;0u;#;#;#;"2"]])", {
                    {6, {{"sum", "identity", {1}, {1}, {0}},
                         {"count_present", "identity", {1}, {2}, {1}},
                         {"avg", "identity", {1}, {3}, {2}},
                         {"min", "identity", {1}, {4}, {3}},
                         {"max", "identity", {1}, {5}, {4}},
                         {"some", "identity", {2}, {6}, {5}}}},
                    {6, {{"sum", "identity", {1}, {1}, {0}},
                         {"sum", "identity", {2}, {2}, {1}},
                         {"avg_merge", "avg", {3}, {3}, {2}},
                         {"min", "identity", {4}, {4}, {3}},
                         {"max", "identity", {5}, {5}, {4}},
                         {"some", "identity", {6}, {6}, {5}}}},
                }},
            {"decimal-global", "SELECT SUM(d), AVG(d) FROM (SELECT CAST(required_value AS Decimal(12,2)) AS d FROM aggregatable)",
                R"([[["280"];["40"]]])", {
                    {2, {{"sum", "identity", {0}, {0}, {0}}, {"avg", "identity", {0}, {1}, {1}}}},
                    {2, {{"sum", "just", {0}, {0}, {0}}, {"avg_merge", "avg_just", {1}, {1}, {1}}}},
                }},
            {"decimal-direct", "SELECT group_key, SUM(d), MIN(d), MAX(d) FROM "
                "(SELECT group_key, CAST(data AS Decimal(35,3)) AS d FROM aggregatable) GROUP BY group_key ORDER BY group_key",
                R"([[0;["700"];["100"];["600"]];[1;["700"];["300"];["400"]];[2;#;#;#]])", {
                    {3, {{"sum", "identity", {1}, {1}, {0}},
                         {"min", "identity", {1}, {2}, {1}},
                         {"max", "identity", {1}, {3}, {2}}}},
                    {3, {{"sum", "identity", {1}, {1}, {0}},
                         {"min", "identity", {2}, {2}, {1}},
                         {"max", "identity", {3}, {3}, {2}}}},
                }},
            {"decimal-distinct", "SELECT group_key, AVG(DISTINCT d), COUNT(DISTINCT data) "
                "FROM (SELECT group_key, CAST(required_value AS Decimal(12,2)) AS d, data FROM aggregatable) GROUP BY group_key ORDER BY group_key",
                R"([[0;"26.67";2u];[1;"35";2u];[2;"65";0u]])", {
                    {0, {}}, {0, {}}, {0, {}}, {0, {}},
                    {1, {{"avg", "identity", {1}, {1}, {0}}}},
                    {1, {{"count_present", "identity", {1}, {1}, {0}}}},
                    {2, {{"avg_merge", "avg_unwrap", {1}, {1}, {0}}, {"sum", "unwrap", {2}, {2}, {1}}}},
                }},
            {"decimal-empty", "SELECT SUM(d), COUNT(d), AVG(d) FROM (SELECT CAST(data AS Decimal(22,2)) AS d FROM aggregatable WHERE id < 0)",
                "[[#;0u;#]]", {
                    {3, {{"sum", "identity", {0}, {0}, {0}},
                         {"count_present", "identity", {0}, {1}, {1}},
                         {"avg", "identity", {0}, {2}, {2}}}},
                    {3, {{"sum", "identity", {0}, {0}, {0}},
                         {"sum", "identity", {1}, {1}, {1}},
                         {"avg_merge", "avg", {2}, {2}, {2}}}},
                }},
            {"computed", "SELECT group_key, SUM(required_value + 1), COUNT(data) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;83;2u];[1;72;2u];[2;132;0u]]", {
                    {2, {{"sum", "identity", {1}, {1}, {0}}, {"count_present", "identity", {2}, {2}, {1}}}},
                    {2, {{"sum", "identity", {1}, {1}, {0}}, {"sum", "identity", {2}, {2}, {1}}}},
                }},
            {"distinct", "SELECT group_key, SUM(DISTINCT required_value), COUNT(DISTINCT data) "
                "FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;80;2u];[1;70;2u];[2;130;0u]]", {
                    {0, {}}, {0, {}}, {0, {}}, {0, {}},
                    {1, {{"sum", "identity", {1}, {1}, {0}}}},
                    {1, {{"count_present", "identity", {1}, {1}, {0}}}},
                    {2, {{"sum", "unwrap", {1}, {1}, {0}}, {"sum", "unwrap", {2}, {2}, {1}}}},
                }},
            {"empty", "SELECT SUM(data), COUNT(*) FROM aggregatable WHERE id < 0",
                "[[#;0u]]", {
                    {2, {{"sum", "identity", {0}, {0}, {0}}, {"count_rows", "identity", {}, {1}, {1}}}},
                    {2, {{"sum", "identity", {0}, {0}, {0}}, {"sum", "identity", {1}, {1}, {1}}}},
                }},
            {"pruned", "SELECT group_key FROM (SELECT group_key, SUM(data) AS s FROM aggregatable GROUP BY group_key) ORDER BY group_key",
                "[[0];[1];[2]]", {{0, {}}, {0, {}}}},
            {"double-sum", "SELECT group_key, SUM(CAST(data AS Double)) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[700.]];[1;[700.]];[2;#]]", {{1, {}}, {1, {}}}},
            {"residual-first", "SELECT group_key, SUM(CAST(data AS Double)), AVG(data), COUNT(data) "
                "FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[700.];[350.];2u];[1;[700.];[350.];2u];[2;#;#;0u]]", {
                    {3, {{"avg", "identity", {2}, {2}, {1}}, {"count_present", "identity", {2}, {3}, {2}}}},
                    {3, {{"avg_merge", "avg", {2}, {2}, {1}}, {"sum", "identity", {3}, {3}, {2}}}},
                }},
            {"unsigned", "SELECT group_key, SUM(u), AVG(u) FROM "
                "(SELECT group_key, CAST(data AS Uint16) AS u FROM aggregatable) GROUP BY group_key ORDER BY group_key",
                "[[0;[700u];[350.]];[1;[700u];[350.]];[2;#;#]]", {
                    {2, {{"sum", "identity", {1}, {1}, {0}}, {"avg", "identity", {1}, {2}, {1}}}},
                    {2, {{"sum", "identity", {1}, {1}, {0}}, {"avg_merge", "avg", {2}, {2}, {1}}}},
                }},
            {"signed", "SELECT group_key, SUM(CAST(-data AS Int16)) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[-700]];[1;[-700]];[2;#]]", {
                    {1, {{"sum", "identity", {1}, {1}, {0}}}},
                    {1, {{"sum", "identity", {1}, {1}, {0}}}},
                }},
            {"partial-prune", "SELECT group_key, a FROM (SELECT group_key, SUM(data) AS s, AVG(data) AS a, COUNT(*) AS n "
                "FROM aggregatable GROUP BY group_key) ORDER BY group_key",
                "[[0;[350.]];[1;[350.]];[2;#]]", {
                    {1, {{"avg", "identity", {1}, {1}, {0}}}},
                    {1, {{"avg_merge", "avg", {1}, {1}, {0}}}},
                }},
            {"nullable-some", "SELECT group_key, SOME(data) FROM aggregatable WHERE id != 1 AND id != 3 GROUP BY group_key ORDER BY group_key",
                "[[0;[600]];[1;[400]];[2;#]]", {
                    {1, {{"some", "identity", {1}, {1}, {0}}}},
                    {1, {{"some", "identity", {1}, {1}, {0}}}},
                }},
        };
    }

    TString Describe(const TVector<TOperator>& operators) {
        TVector<TString> lines;
        for (const auto& op : operators) {
            TStringBuilder line;
            line << (op.EarlyCombine ? "DqHashCombine" : "DqHashAggregate") << " states=" << op.StateCount;
            for (const auto& d : op.Descriptors) {
                line << " (" << d.Aggregation << ", " << d.Finalizer << ", [" << JoinSeq(", ", d.Inputs)
                     << "], [" << JoinSeq(", ", d.Outputs) << "], [" << JoinSeq(", ", d.States) << "])";
            }
            lines.push_back(line);
        }
        // Task dispatch order can differ from AST traversal order
        Sort(lines);
        return JoinSeq("\n", lines);
    }

    TVector<TOperator> ReadAst(const TString& ast, TStringBuf name, bool pushdown) {
        auto parsed = NYql::ParseAst(ast);
        UNIT_ASSERT_C(parsed.IsOk(), name << ": " << parsed.Issues.ToString());
        NYql::TExprContext ctx;
        NYql::TExprNode::TPtr root;
        UNIT_ASSERT_C(NYql::CompileExpr(*parsed.Root, root, ctx, nullptr, nullptr), name << ": " << ctx.IssueManager.GetIssues().ToString());

        TVector<TOperator> operators;
        size_t olapAggregates = 0;
        NYql::VisitExpr(*root, [&](const NYql::TExprNode& node) {
            if (node.IsCallable("TKqpOlapAgg")) {
                ++olapAggregates;
            }
            if (node.IsCallable("DqPhyHashCombine")) {
                UNIT_ASSERT_C(node.ChildrenSize() >= 6, name);
                TDqNativeAggregationParams native;
                TString error;
                UNIT_ASSERT_C(NYql::NDq::ParseNativeAggregationMetadata(node, native, error), name << ": " << error);
                UNIT_ASSERT_VALUES_EQUAL_C(native.Version, native.Descriptors.empty() ? 0u : 1u, name);
                const auto states = node.Child(3)->ChildrenSize() - 1;
                UNIT_ASSERT_VALUES_EQUAL_C(node.Child(4)->ChildrenSize() - 1, states, name);
                operators.push_back({states, std::move(native.Descriptors), !node.Child(1)->Content().empty()});
            }
            return true;
        });
        UNIT_ASSERT_VALUES_EQUAL_C(olapAggregates, pushdown ? 1u : 0u, name << " column-store aggregation");
        return operators;
    }

    std::vector<ui32> ReadIndices(TRuntimeNode node) {
        const auto* tuple = AS_VALUE(TTupleLiteral, node);
        std::vector<ui32> indices;
        for (ui32 i = 0; i < tuple->GetValuesCount(); ++i) {
            indices.push_back(AS_VALUE(TDataLiteral, tuple->GetValue(i))->AsValue().Get<ui32>());
        }
        return indices;
    }

    TOperator ReadOperator(const TCallable& call, bool blocks, TStringBuf name) {
        using namespace NDqHashOperatorParams;
        UNIT_ASSERT_C(call.GetInputsCount() == 11 || call.GetInputsCount() == 12, name);
        for (const auto* type : {call.GetInput(Input).GetStaticType(), call.GetType()->GetReturnType()}) {
            UNIT_ASSERT_C(blocks ? type->IsStream() : type->IsFlow(), name);
            for (const auto* component : GetWideComponents(type)) {
                UNIT_ASSERT_VALUES_EQUAL_C(component->IsBlock(), blocks, name);
            }
        }

        const auto* params = AS_VALUE(TTupleLiteral, call.GetInput(OperatorParams));
        UNIT_ASSERT_C(params->GetValuesCount() >= 1, name);
        const auto version = params->GetValuesCount() > NativeDescriptorVersion ?
            AS_VALUE(TDataLiteral, params->GetValue(NativeDescriptorVersion))->AsValue().Get<ui32>() : 0;
        const auto states = AS_VALUE(TTupleLiteral, call.GetInput(StateArgs))->GetValuesCount();
        TOperator op{states, {}, call.GetType()->GetName() == "DqHashCombine"};
        if (call.GetInputsCount() == 11) {
            UNIT_ASSERT_VALUES_EQUAL_C(version, 0, name);
            return op;
        }

        UNIT_ASSERT_VALUES_EQUAL_C(version, 1, name);
        const auto* descriptors = AS_VALUE(TTupleLiteral, call.GetInput(NativeDescriptors));
        UNIT_ASSERT_C(descriptors->GetValuesCount(), name);
        for (ui32 i = 0; i < descriptors->GetValuesCount(); ++i) {
            const auto* d = AS_VALUE(TTupleLiteral, descriptors->GetValue(i));
            UNIT_ASSERT_VALUES_EQUAL_C(d->GetValuesCount(), 5, name);
            op.Descriptors.push_back({
                TString(AS_VALUE(TDataLiteral, d->GetValue(0))->AsValue().AsStringRef()),
                TString(AS_VALUE(TDataLiteral, d->GetValue(1))->AsValue().AsStringRef()),
                ReadIndices(d->GetValue(2)), ReadIndices(d->GetValue(3)), ReadIndices(d->GetValue(4))});
        }
        return op;
    }

    TVector<TOperator> ReadPrograms(const THashMap<ui32, TString>& programs, bool blocks, TStringBuf name, const TString& dumpPrefix) {
        TVector<TOperator> operators;
        for (const auto& [stage, program] : programs) {
            TScopedAlloc alloc(__LOCATION__);
            TTypeEnvironment env(alloc);
            const auto root = DeserializeRuntimeNode(program, env);
            if (!dumpPrefix.empty()) {
                TUnbufferedFileOutput(dumpPrefix + "." + ToString(stage) + ".mkql").Write(PrintNode(root.GetNode()));
            }
            TExploringNodeVisitor visitor;
            visitor.Walk(root.GetNode(), env);
            for (auto* node : visitor.GetNodes()) {
                if (!node->GetType()->IsCallable()) {
                    continue;
                }
                const auto* call = static_cast<TCallable*>(node);
                const auto callable = call->GetType()->GetName();
                if (callable == "DqHashCombine" || callable == "DqHashAggregate") {
                    operators.push_back(ReadOperator(*call, blocks, name));
                }
            }
        }
        return operators;
    }

    void Prefill(TTableClient& db) {
        auto session = db.CreateSession().GetValueSync().GetSession();
        const auto scheme = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/aggregatable` (
                id Int64 NOT NULL,
                group_key Int64 NOT NULL,
                data Int64,
                required_value Int32 NOT NULL,
                PRIMARY KEY (id)
            ) PARTITION BY HASH(id) WITH (STORE = COLUMN, PARTITION_COUNT = 4);
        )").GetValueSync();
        UNIT_ASSERT_C(scheme.IsSuccess(), scheme.GetIssues().ToString());
        const TVector<std::tuple<i64, i64, std::optional<i64>>> data = {
            {1, 0, 100}, {2, 0, 600}, {3, 1, 300}, {4, 1, 400},
            {5, 0, {}}, {6, 2, {}}, {7, 2, {}}
        };
        TValueBuilder rows;
        rows.BeginList();
        for (const auto& [id, key, value] : data) {
            rows.AddListItem().BeginStruct().AddMember("id").Int64(id)
                .AddMember("group_key").Int64(key).AddMember("data");
            if (value) {
                rows.OptionalInt64(*value);
            } else {
                rows.EmptyOptional(EPrimitiveType::Int64);
            }
            rows.AddMember("required_value").Int32(id * 10).EndStruct();
        }
        const auto result = db.BulkUpsert("/Root/aggregatable", rows.EndList().Build()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    TKikimrSettings MakeSettings(TOptions options) {
        auto settings = TKikimrSettings().SetWithSampleTables(false).SetUseRealThreads(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableOlapSink(true);
        config->SetEnableNewRBO(true);
        DisableRowTableDmlFallbacks(*config);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableNewRBOPhysicalStagePeephole(options.Peephole);
        config->SetDqHashAggregationDescriptorVersion(options.Native ? 1 : 0);
        config->SetDqHashOperatorsUseBlocks(options.Blocks);
        if (!options.EarlyCombine) {
            config->MutableResourceManager()->SetMkqlHeavyProgramMemoryLimit(0);
        }
        return settings;
    }

    void PrepareTable(TKikimrRunner& kikimr) {
        auto db = kikimr.GetTableClient();
        kikimr.RunCall([&] {
            Prefill(db);
            return true;
        });
    }

    void CheckCases(TKikimrRunner& kikimr, TStringBuf testName, TVector<TCase> cases, TOptions options, TStringBuf pragmas = {}) {
        TFsPath dumpDir(GetEnv("YDB_KQP_AGG_DUMP_DIR"));
        if (dumpDir) {
            dumpDir /= testName;
            dumpDir.MkDirs();
        }
        const bool printResults = IsTrue(GetEnv("YDB_KQP_AGG_PRINT_RESULTS"));
        auto db = kikimr.GetTableClient();
        auto* runtime = kikimr.GetTestServer().GetRuntime();
        const auto pushdown = options.Pushdown ?
            R"(PRAGMA ydb.OptEnableOlapPushdown = "true"; PRAGMA ydb.OptEnableOlapPushdownAggregate = "true";)" :
            R"(PRAGMA ydb.OptEnableOlapPushdown = "false";)";
        for (auto& test : cases) {
            const TString query = TStringBuilder() << R"(
                PRAGMA TablePathPrefix = "/Root";
                PRAGMA ydb.OptUseFinalizeByKey = "true";
            )" << pushdown << pragmas << test.Query << ";";
            TString dumpPrefix;
            if (dumpDir) {
                dumpPrefix = (dumpDir / test.Name).GetPath();
                TUnbufferedFileOutput(dumpPrefix + ".sql").Write(query);
            }
            THashMap<ui32, TString> programs;
            const auto observer = runtime->AddObserver<TEvKqpNode::TEvStartKqpTasksRequest>([&](auto& ev) {
                for (const auto& task : ev->Get()->Record.GetTasks()) {
                    programs.try_emplace(task.GetStageId(), task.GetProgram().GetRaw());
                }
            });
            ui64 scanRows = 0;
            const auto scanObserver = runtime->AddObserver<TEvKqpCompute::TEvScanData>([&](auto& ev) {
                scanRows += ev->Get()->GetRowsCount();
            });

            const auto before = NYqlTests::GetNewRBOCompileCounters(kikimr);
            const auto result = kikimr.RunCall([&] {
                auto stream = db.StreamExecuteScanQuery(query,
                    TStreamExecScanQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).GetValueSync();
                UNIT_ASSERT_C(stream.IsSuccess(), test.Name << ": " << stream.GetIssues().ToString());
                return CollectStreamResult(stream);
            });
            const auto after = NYqlTests::GetNewRBOCompileCounters(kikimr);
            if (dumpDir) {
                TUnbufferedFileOutput(dumpPrefix + ".yson").Write(result.ResultSetYson);
                if (result.Ast) {
                    TUnbufferedFileOutput(dumpPrefix + ".ast").Write(*result.Ast);
                }
            }
            if (printResults) {
                Cout << testName << "/" << test.Name << " YSON: " << result.ResultSetYson << Endl;
            }
            const auto mkql = Describe(ReadPrograms(programs, options.Blocks, test.Name, dumpPrefix));
            UNIT_ASSERT_C(result.Ast, test.Name);
            const auto ast = Describe(ReadAst(*result.Ast, test.Name, options.Pushdown));
            if (printResults) {
                Cout << "Physical AST:\n" << ast << "\nDispatched MKQL:\n" << mkql << Endl;
            }

            UNIT_ASSERT_C(after.first > before.first, test.Name << " did not compile with NewRBO");
            UNIT_ASSERT_VALUES_EQUAL_C(after.second, before.second, test.Name);
            UNIT_ASSERT_VALUES_EQUAL_C(result.ResultSetYson, test.Expected, test.Name);
            if (options.Pushdown) {
                UNIT_ASSERT_C(scanRows > result.RowsCount, test.Name << " expected a merge, got " << scanRows
                    << " scan rows for " << result.RowsCount << " results");
            }
            if (!options.Native) {
                for (auto& op : test.Operators) {
                    op.Descriptors.clear();
                }
            }
            const auto expected = Describe(test.Operators);
            UNIT_ASSERT_VALUES_EQUAL_C(ast, expected, test.Name << " physical AST");
            UNIT_ASSERT_VALUES_EQUAL_C(mkql, expected, test.Name << " dispatched MKQL");
        }
    }

    void RunCases(TStringBuf testName, TVector<TCase> cases, TOptions options) {
        TKikimrRunner kikimr(MakeSettings(options));
        PrepareTable(kikimr);
        CheckCases(kikimr, testName, std::move(cases), options);
    }

    Y_UNIT_TEST(SharedInitFallback) {
        NYql::TExprContext ctx;
        const NYql::TPositionHandle pos{};
        const auto* type = ctx.MakeType<NYql::TDataExprType>(NUdf::EDataSlot::Uint64);
        const auto typed = [&](NYql::TExprNode::TPtr node) {
            node->SetTypeAnn(type);
            return node;
        };
        const auto arg = [&] { return typed(ctx.NewArgument(pos, "arg")); };
        const auto lambda = [&](NYql::TExprNodeList args, NYql::TExprNodeList results) {
            return ctx.NewLambda(pos, ctx.NewArguments(pos, std::move(args)), std::move(results));
        };
        const auto input = arg();
        const auto item = arg();
        const auto first = typed(ctx.NewCallable(pos, "AggrCountInit", {item}));
        const auto shared = typed(ctx.NewCallable(pos, "AggrCountInit", {first}));
        const auto one = typed(ctx.NewCallable(pos, "Uint64", {ctx.NewAtom(pos, "1")}));
        const auto keys = lambda({input}, {input});
        const auto init = lambda({arg(), item}, {first, shared, shared, one});
        const auto filter = [&](bool extraConsumer) {
            TDqNativeAggregationParams native{1, {}};
            NYql::TExprNodeList updateArgs{arg(), arg()}, finishArgs{arg()}, updates, outputs;
            for (ui32 i = 0; i < 4; ++i) {
                updateArgs.push_back(arg());
                finishArgs.push_back(arg());
                updates.push_back(typed(ctx.NewCallable(pos, "Inc", {updateArgs.back()})));
                outputs.push_back(finishArgs.back());
                native.Descriptors.push_back({"count_rows", "identity", {}, {i}, {i}});
            }
            if (extraConsumer) {
                outputs.push_back(typed(ctx.NewCallable(pos, "Inc", {outputs[2]})));
            }
            const auto node = ctx.NewCallable(pos, "DqPhyHashCombine", {ctx.NewAtom(pos, "input"), ctx.NewAtom(pos, "0"),
                keys, init, lambda(std::move(updateArgs), std::move(updates)), lambda(std::move(finishArgs), std::move(outputs))});
            return NYql::NDq::FilterNativeAggregations(*node, native);
        };
        UNIT_ASSERT_VALUES_EQUAL(filter(false).Descriptors.size(), 4);
        const auto filtered = filter(true);
        UNIT_ASSERT_VALUES_EQUAL(filtered.Descriptors.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(filtered.Descriptors.front().States.front(), 3);
    }

    Y_UNIT_TEST(DescriptorVersionDefaults) {
        NYql::TKikimrConfiguration config;
        NKikimrConfig::TTableServiceConfig service;
        service.SetDqHashAggregationDescriptorVersion(2);
        config.ApplyServiceConfig(service);
        UNIT_ASSERT_VALUES_EQUAL(config.GetDqHashAggregationDescriptorVersion(), 2u);

        service.SetDqHashAggregationDescriptorVersion(1);
        config.ApplyServiceConfig(service);
        UNIT_ASSERT_VALUES_EQUAL(config.GetDqHashAggregationDescriptorVersion(), 1u);
        TVector<NKikimrKqp::TKqpSetting> settings(1);
        settings.front().SetName("DqHashAggregationDescriptorVersion");
        settings.front().SetValue("4294967295");
        config.Dispatch(settings);
        UNIT_ASSERT_VALUES_EQUAL(config.GetDqHashAggregationDescriptorVersion(), 4294967295u);
    }

    Y_UNIT_TEST(DescriptorVersionUpdates) {
        TOptions options{.Native = false, .Blocks = true, .Peephole = true};
        auto settings = MakeSettings(options);
        TCapturedLog logs;
        settings.SetLogCapture(logs);
        auto* yqlLog = settings.AppConfig.MutableLogConfig()->AddEntry();
        yqlLog->SetComponent("KQP_YQL");
        yqlLog->SetLevel(NActors::NLog::PRI_TRACE);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_TRACE);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetDqHashAggregationDescriptorVersion(2);
        TKikimrRunner kikimr(settings);
        PrepareTable(kikimr);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        const auto update = [&](ui32 version) {
            config->SetDqHashAggregationDescriptorVersion(version);
            auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
            *request->Record.MutableConfig()->MutableTableServiceConfig() = *config;
            runtime.Send(new IEventHandle(MakeKqpCompileServiceID(runtime.GetNodeId()), edge, request.Release()));
            UNIT_ASSERT(runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(edge, TDuration::Seconds(10)));
        };
        const auto test = Cases().front();
        size_t step = 0;
        const auto check = [&](bool native, TStringBuf pragma = {}) {
            options.Native = native;
            CheckCases(kikimr, TStringBuilder() << Name_ << "-" << ++step, {test}, options, pragma);
        };
        const TString fallback = "Unsupported DqHashAggregationDescriptorVersion 2";
        UNIT_ASSERT(!logs.Snapshot().Contains(fallback));
        check(false);
        UNIT_ASSERT(logs.Snapshot().Contains(fallback));
        const auto afterFallback = logs.Snapshot().size();
        check(true, R"(PRAGMA ydb.DqHashAggregationDescriptorVersion = "1"; )");
        update(1);
        check(true);
        check(false, R"(PRAGMA ydb.DqHashAggregationDescriptorVersion = "0"; )");
        update(2);
        UNIT_ASSERT(logs.Snapshot().find(fallback, afterFallback) == TString::npos);
        check(false);
        UNIT_ASSERT(logs.Snapshot().find(fallback, afterFallback) != TString::npos);
        update(1);
        check(true);
    }

    Y_UNIT_TEST_TWIN(InvalidDescriptorVersionPragma, NewParser) {
        auto settings = MakeSettings({.Native = false, .Blocks = true, .Peephole = true});
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewYqlParser(NewParser);
        TKikimrRunner kikimr(settings);
        PrepareTable(kikimr);
        auto client = kikimr.GetQueryClient();
        for (const auto* sql : {"SELECT 1;", "SELECT group_key, SUM(data) FROM `/Root/aggregatable` GROUP BY group_key;"}) {
            const TString query = TStringBuilder() << R"(PRAGMA ydb.DqHashAggregationDescriptorVersion = "2"; )" << sql;
            const auto result = kikimr.RunCall([&] {
                return client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
            });
            const TString issues(result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::GENERIC_ERROR, issues);
            UNIT_ASSERT_C(issues.Contains("DqHashAggregationDescriptorVersion") && issues.Contains("upper bound"), issues);
        }
    }

    Y_UNIT_TEST_OCTET(Descriptors, Native, Blocks, Peephole) {
        RunCases(Name_, Cases(), {Native, Blocks, Peephole});
    }

    Y_UNIT_TEST_OCTET(EarlyCombine, Native, Blocks, Peephole) {
        const TOperator sums{2, {{"sum", "identity", {1}, {1}, {0}}, {"sum", "identity", {2}, {2}, {1}}}};
        RunCases(Name_, {
            {"widen-sums", "SELECT group_key, SUM(CAST(-required_value - 50 AS Int8)), SUM(CAST(required_value + 80 AS Uint8)) "
                "FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[-230];[320u]];[1;[-170];[230u]];[2;[-230];[290u]]]", {{2, sums.Descriptors, true}, sums}},
            {"overflow-sums", "SELECT group_key, SUM(IF(id = 1, 9223372036854775807L, 1L)), SUM(IF(id = 1, 18446744073709551615ul, 1ul)) "
                "FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;-9223372036854775807;1u];[1;2;2u];[2;2;2u]]", {{2, sums.Descriptors, true}, sums}},
            {"required-nullable-count", "SELECT group_key, COUNT(required_value), COUNT(data) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;3u;2u];[1;2u;2u];[2;2u;0u]]", {
                    {2, {{"count_rows", "identity", {}, {1}, {0}}, {"count_present", "identity", {2}, {2}, {1}}}, true},
                    sums,
                }},
            {"date-fallback", "SELECT group_key, CAST(MIN(d) AS Uint16), CAST(MAX(d) AS Uint16), COUNT(d) "
                "FROM (SELECT group_key, CAST(CAST(data AS Uint16) AS Date) AS d FROM aggregatable) GROUP BY group_key ORDER BY group_key",
                "[[0;[100u];[600u];2u];[1;[300u];[400u];2u];[2;#;#;0u]]", {
                    {3, {}, true},
                    {3, {{"sum", "identity", {3}, {3}, {2}}}},
                }},
            {"global-count", "SELECT COUNT(*) FROM aggregatable", "[[7u]]", {
                    {1, {{"count_rows", "identity", {}, {0}, {0}}}, true},
                    {1, {{"sum", "identity", {0}, {0}, {0}}}},
                }},
            {"global-count-present", "SELECT COUNT(data) FROM aggregatable", "[[4u]]", {
                    {1, {{"count_present", "identity", {0}, {0}, {0}}}, true},
                    {1, {{"sum", "identity", {0}, {0}, {0}}}},
                }},
            {"global-sum", "SELECT SUM(data) FROM aggregatable", "[[[1400]]]", {
                    {1, {{"sum", "identity", {0}, {0}, {0}}}, true},
                    {1, {{"sum", "identity", {0}, {0}, {0}}}},
                }},
            {"global-mixed", "SELECT SUM(CAST(data AS Double)), COUNT(data) FROM aggregatable", "[[[1400.];4u]]", {
                    {2, {{"count_present", "identity", {1}, {1}, {1}}}, true},
                    {2, {{"sum", "identity", {1}, {1}, {1}}}},
                }},
            {"avg-count", "SELECT group_key, AVG(data), COUNT(data) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[350.];2u];[1;[350.];2u];[2;#;0u]]", {
                    {2, {{"avg", "identity", {1}, {1}, {0}}, {"count_present", "identity", {1}, {2}, {1}}}, true},
                    {2, {{"avg_merge", "avg", {1}, {1}, {0}}, {"sum", "identity", {2}, {2}, {1}}}},
                }},
        }, {.Native = Native, .Blocks = Blocks, .Peephole = Peephole, .EarlyCombine = true});
    }

    Y_UNIT_TEST_OCTET(OlapPushdown, Native, Blocks, Peephole) {
        RunCases(Name_, {
            {"pushed-sum-count", "SELECT group_key, SUM(data), COUNT(*), COUNT(data) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[700];3u;2u];[1;[700];2u;2u];[2;#;2u;0u]]", {
                    {3, {{"sum", "identity", {1}, {1}, {0}},
                         {"sum", "identity", {2}, {2}, {1}},
                         {"sum", "identity", {3}, {3}, {2}}}},
                }},
            {"pushed-avg-min-max", "SELECT group_key, AVG(data), MIN(data), MAX(data) FROM aggregatable GROUP BY group_key ORDER BY group_key",
                "[[0;[350.];[100];[600]];[1;[350.];[300];[400]];[2;#;#;#]]", {
                    {3, {{"avg_merge", "avg", {1}, {1}, {0}},
                         {"min", "identity", {2}, {2}, {1}},
                         {"max", "identity", {3}, {3}, {2}}}},
                }},
            {"pushed-global", "SELECT SUM(data), COUNT(*), COUNT(data) FROM aggregatable",
                "[[[1400];7u;4u]]", {
                    {3, {{"sum", "identity", {0}, {0}, {0}},
                         {"sum", "identity", {1}, {1}, {1}},
                         {"sum", "identity", {2}, {2}, {2}}}},
                }},
        }, {.Native = Native, .Blocks = Blocks, .Peephole = Peephole, .EarlyCombine = true, .Pushdown = true});
    }
}

} // namespace NKqp
} // namespace NKikimr
