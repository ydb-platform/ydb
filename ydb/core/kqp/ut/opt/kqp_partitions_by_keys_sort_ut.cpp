#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/library/yql/dq/expr_nodes/dq_expr_nodes.h>

#include <yql/essentials/ast/yql_ast.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_expr_optimize.h>

#include <util/folder/dirut.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {

void CheckWindowFunctionAst(const TString& selectBody, bool useSortForPartitionsByKeys, TMaybe<bool> newRbo = Nothing()) {
    auto appConfig = newRbo ? RowTablePlanConfig(*newRbo) : NKikimrConfig::TAppConfig();
    appConfig.MutableTableServiceConfig()->SetEnableWindowFunctionsV2(useSortForPartitionsByKeys);
    TKikimrRunner kikimr(appConfig);
    auto db = kikimr.GetTableClient();
    auto session = db.CreateSession().GetValueSync().GetSession();

    TStringBuilder query;
    query << "--!syntax_v1\n"
          << "PRAGMA ydb.HashJoinMode = 'grace';\n"
          << selectBody;

    auto result = session.ExplainDataQuery(query).GetValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    const TString ast{result.GetAst()};

    Cerr << "=== Explain AST, UseSortForPartitionsByKeys="
         << (useSortForPartitionsByKeys ? "true" : "false")
         << " ===\n" << ast << Endl;

    // New RBO uses a sorted stream for supported ordered windows even with V2 disabled.
    if (useSortForPartitionsByKeys || newRbo.GetOrElse(false)) {
        UNIT_ASSERT_C(ast.Contains("WideSort"), ast);
        UNIT_ASSERT_C(ast.Contains("Chopper"), ast);
        UNIT_ASSERT_C(ast.Contains("HashShuffle"), ast);
        UNIT_ASSERT_C(!ast.Contains("SqueezeToDict"), ast);
        UNIT_ASSERT_C(!ast.Contains("SqueezeToList"), ast);
        UNIT_ASSERT_C(!ast.Contains("(Sort "), ast);
    } else {
        UNIT_ASSERT_C(ast.Contains("SqueezeToDict"), ast);
    }
}

void CheckFullFrameSumPlan(const TString& selectBody, bool windowFunctionsV2, bool newRbo, bool fromJoin = false) {
    auto appConfig = RowTablePlanConfig(newRbo);
    auto* tableServiceConfig = appConfig.MutableTableServiceConfig();
    tableServiceConfig->SetEnableWindowFunctionsV2(windowFunctionsV2);
    if (fromJoin) {
        tableServiceConfig->SetEnableQueryServiceSpilling(true);
        auto* localFileConfig = tableServiceConfig->MutableSpillingServiceConfig()->MutableLocalFileConfig();
        localFileConfig->SetEnable(true);
        localFileConfig->SetRoot("./spilling/");
        MakeDirIfNotExist("./spilling");
    }

    TKikimrRunner kikimr(appConfig);
    auto db = kikimr.GetQueryClient();
    auto session = db.GetSession().GetValueSync().GetSession();
    const TString query = TStringBuilder() << "--!syntax_v1\n"
        << "PRAGMA ydb.HashJoinMode = 'grace';\n"
        << selectBody;

    auto explain = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(explain.GetStatus(), EStatus::SUCCESS, explain.GetIssues().ToString());
    const TString ast = *explain.GetStats()->GetAst();

    Cerr << "=== Full-frame SUM AST, WindowFunctionsV2="
         << (windowFunctionsV2 ? "true" : "false")
         << ", fromJoin=" << (fromJoin ? "true" : "false")
         << " ===\n" << ast << Endl;

    if (windowFunctionsV2) {
        UNIT_ASSERT_C(!ast.Contains("WinFramesCollector"), ast);
        UNIT_ASSERT_C(!ast.Contains("SqueezeToList"), ast);
        if (newRbo) {
            // Share the input between the original rows and the per-partition SUM.
            UNIT_ASSERT_C(ast.Contains("Switch"), ast);
            UNIT_ASSERT_C(ast.Contains("DqPhyHashCombine"), ast);
            UNIT_ASSERT_C(ast.Contains("AggrAdd"), ast);
        } else {
            UNIT_ASSERT_C(ast.Contains("WideSort"), ast);
            UNIT_ASSERT_C(ast.Contains("WideCondense1") || ast.Contains("Condense1"), ast);
        }
        UNIT_ASSERT_C(ast.Contains("MapJoin") || ast.Contains("EquiJoin")
            || ast.Contains("GraceJoin") || ast.Contains("BlockHashJoin")
            || ast.Contains("ScalarHashJoin"), ast);
        if (fromJoin) {
            UNIT_ASSERT_C(ast.Contains("DqReplicate") || ast.Contains("Switch") || ast.Contains("MultiMap"), ast);
            ui32 streamLookups = 0;
            for (size_t pos = 0; (pos = ast.find("KqpCnStreamLookup", pos)) != TString::npos; ++pos) {
                ++streamLookups;
            }
            UNIT_ASSERT_VALUES_EQUAL_C(streamLookups, 1, ast);
        }
    } else if (newRbo) {
        UNIT_ASSERT_C(ast.Contains("WideSort"), ast);
        UNIT_ASSERT_C(ast.Contains("WideChopper"), ast);
        UNIT_ASSERT_C(ast.Contains("Fold1"), ast);
        UNIT_ASSERT_C(!ast.Contains("DqPhyHashCombine"), ast);
    } else {
        UNIT_ASSERT_C(ast.Contains("WinFramesCollector"), ast);
    }

    auto exec = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(exec.GetStatus(), EStatus::SUCCESS, exec.GetIssues().ToString());
    CompareYsonUnordered(R"([
        [[101u];["Value1"];[1];[15]];
        [[201u];["Value1"];[2];[15]];
        [[301u];["Value1"];[3];[15]];
        [[401u];["Value1"];[1];[15]];
        [[501u];["Value1"];[2];[15]];
        [[601u];["Value1"];[3];[15]];
        [[701u];["Value1"];[1];[15]];
        [[801u];["Value1"];[2];[15]];
        [[102u];["Value2"];[3];[16]];
        [[202u];["Value2"];[1];[16]];
        [[302u];["Value2"];[2];[16]];
        [[402u];["Value2"];[3];[16]];
        [[502u];["Value2"];[1];[16]];
        [[602u];["Value2"];[2];[16]];
        [[702u];["Value2"];[3];[16]];
        [[802u];["Value2"];[1];[16]];
        [[103u];["Value3"];[2];[17]];
        [[203u];["Value3"];[3];[17]];
        [[303u];["Value3"];[1];[17]];
        [[403u];["Value3"];[2];[17]];
        [[503u];["Value3"];[3];[17]];
        [[603u];["Value3"];[1];[17]];
        [[703u];["Value3"];[2];[17]];
        [[803u];["Value3"];[3];[17]]
    ])", FormatResultSetYson(exec.GetResultSet(0)));
}

NYql::TExprNode::TPtr FindStageProgram(const TString& ast, NYql::TExprContext& ctx, TStringBuf callable) {
    auto parsed = NYql::ParseAst(ast);
    UNIT_ASSERT_C(parsed.IsOk(), parsed.Issues.ToString());
    NYql::TExprNode::TPtr root;
    UNIT_ASSERT_C(NYql::CompileExpr(*parsed.Root, root, ctx, nullptr, nullptr), ctx.IssueManager.GetIssues().ToString());
    NYql::TExprNode::TPtr program;
    NYql::VisitExpr(root, [&](const NYql::TExprNode::TPtr& node) {
        if (!program && node->IsCallable("DqPhyStage")) {
            const auto& stageProgram = node->ChildPtr(NYql::NNodes::TDqPhyStage::idx_Program);
            if (NYql::FindNode(stageProgram, [&](const NYql::TExprNode::TPtr& child) { return child->IsCallable(callable); })) {
                program = stageProgram;
            }
        }
        return !program;
    });
    UNIT_ASSERT_C(program, ast);
    return program;
}

bool HasMember(const NYql::TExprNode::TPtr& program, TStringBuf name) {
    return bool(NYql::FindNode(program, [&](const NYql::TExprNode::TPtr& node) {
        return node->IsAtom() && node->Content() == name;
    }));
}

void CheckWindowAggregateInput(const TString& ast, bool newRbo, bool narrow, bool ordered = false) {
    UNIT_ASSERT_C(ast.Contains("unused_fat_col"), ast);
    NYql::TExprContext ctx;
    const auto program = FindStageProgram(ast, ctx, "AggrAdd");
    if (!newRbo) {
        UNIT_ASSERT_C(HasMember(program, "Data"), ast);
        if (ordered) {
            UNIT_ASSERT_C(HasMember(program, "Key"), ast);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(HasMember(program, "unused_fat_col"), !narrow, ast);
        return;
    }

    // The stage also emits the original rows. Only the projection feeding SUM must be narrow.
    const auto combine = NYql::FindNode(program, [](const NYql::TExprNode::TPtr& node) {
        return node->IsCallable("DqPhyHashCombine");
    });
    UNIT_ASSERT_C(combine, ast);
    const auto expand = NYql::FindNode(combine->HeadPtr(), [](const NYql::TExprNode::TPtr& node) {
        return node->IsCallable("ExpandMap");
    });
    UNIT_ASSERT_C(expand, ast);
    const auto& projection = expand->Tail();
    UNIT_ASSERT_VALUES_EQUAL_C(projection.ChildrenSize(), 3, ast);
    UNIT_ASSERT_C(projection.Child(1)->IsCallable("Member") && projection.Child(1)->Tail().Content().StartsWith("/Root/EightShard.Text"), ast);
    UNIT_ASSERT_C(projection.Child(2)->IsCallable("Member") && projection.Child(2)->Tail().Content().StartsWith("/Root/EightShard.Data"), ast);
}

void CheckNarrowWindowAggregateResults(const TString& query,
    const std::function<void(const TString& ast, bool narrow)>& checkAst = {},
    NKikimrConfig::TAppConfig appConfig = {})
{
    appConfig.MutableTableServiceConfig()->SetEnableWindowFunctionsV2(true);
    TKikimrRunner kikimr(appConfig);
    auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
    TString expected;
    for (bool narrow : {false, true}) {
        const TString configuredQuery = TStringBuilder()
            << "--!syntax_v1\nPRAGMA ydb.EnableNarrowWindowAggregateInput = '" << (narrow ? "true" : "false") << "';\n"
            << query;
        if (checkAst) {
            auto explain = session.ExecuteQuery(configuredQuery, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(explain.GetStatus(), EStatus::SUCCESS, explain.GetIssues().ToString());
            checkAst(*explain.GetStats()->GetAst(), narrow);
        }
        auto result = session.ExecuteQuery(configuredQuery, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        const auto actual = FormatResultSetYson(result.GetResultSet(0));
        if (narrow) {
            CompareYsonUnordered(expected, actual);
        } else {
            expected = actual;
        }
    }
}

void CheckNarrowWindowAggregateServiceConfig(TMaybe<bool> enableNarrow, bool newRbo) {
    auto appConfig = RowTablePlanConfig(newRbo);
    appConfig.MutableTableServiceConfig()->SetEnableWindowFunctionsV2(true);
    if (enableNarrow) {
        appConfig.MutableTableServiceConfig()->SetEnableNarrowWindowAggregateInput(*enableNarrow);
    }
    TKikimrRunner kikimr(appConfig);
    auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
    // No PRAGMA: the value comes from the table service config.
    const TString query = R"(--!syntax_v1
        $input = SELECT Key, Text, Data,
            Unwrap(CAST(Key AS String) || Text || CAST(Data AS String)) AS unused_fat_col
        FROM `/Root/EightShard`;
        SELECT Key, Text, Data, unused_fat_col, SUM(Data) OVER (PARTITION BY Text) AS total
        FROM $input;
    )";
    auto explain = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(explain.GetStatus(), EStatus::SUCCESS, explain.GetIssues().ToString());
    const TString ast = *explain.GetStats()->GetAst();
    CheckWindowAggregateInput(ast, newRbo, enableNarrow.GetOrElse(false));

    auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

void CheckStandardWindowFunctionAst(const TString& projection, bool useSortForPartitionsByKeys, TMaybe<bool> newRbo = Nothing()) {
    CheckWindowFunctionAst(
        TStringBuilder()
            << "SELECT Key, Text, Data,\n"
            << "    " << projection << "\n"
            << "FROM `/Root/EightShard`\n"
            << "WINDOW w AS (\n"
            << "    PARTITION BY Text\n"
            << "    ORDER BY Key\n"
            << ");\n",
        useSortForPartitionsByKeys, newRbo);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpPartitionsByKeysSort) {

    Y_UNIT_TEST_QUAD(WindowFunctionAst, UseSortForPartitionsByKeys, NewRbo) {
        CheckWindowFunctionAst(
            "SELECT Key, Text,\n"
            "    row_number() OVER (PARTITION BY Text ORDER BY Key) AS rn\n"
            "FROM `/Root/EightShard`\n"
            "WHERE Text = 'Value2';\n",
            UseSortForPartitionsByKeys, NewRbo);
    }

    Y_UNIT_TEST_QUAD(WindowFunctionMultiSortKeyAst, UseSortForPartitionsByKeys, NewRbo) {
        CheckWindowFunctionAst(
            "SELECT Key, Text, Data,\n"
            "    row_number() OVER (PARTITION BY Text ORDER BY Data, Key) AS rn\n"
            "FROM `/Root/EightShard`;\n",
            UseSortForPartitionsByKeys, NewRbo);
    }

    Y_UNIT_TEST_QUAD(WindowFunctionExpressionSortKeyAst, UseSortForPartitionsByKeys, NewRbo) {
        CheckWindowFunctionAst(
            "SELECT Key, Text, Data,\n"
            "    row_number() OVER (PARTITION BY Text ORDER BY Key + 1) AS rn\n"
            "FROM `/Root/EightShard`;\n",
            UseSortForPartitionsByKeys, NewRbo);
    }

    Y_UNIT_TEST_QUAD(WindowFunctionMixedDirectionsAst, UseSortForPartitionsByKeys, NewRbo) {
        CheckWindowFunctionAst(
            "SELECT Key, Text, Data,\n"
            "    row_number() OVER (PARTITION BY Text ORDER BY Data DESC, Key) AS rn\n"
            "FROM `/Root/EightShard`;\n",
            UseSortForPartitionsByKeys, NewRbo);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionRepeatedKeyAst, UseSortForPartitionsByKeys) {
        CheckWindowFunctionAst(
            "SELECT Key, Text, Data,\n"
            "    row_number() OVER (PARTITION BY Text ORDER BY Text DESC, Key) AS rn\n"
            "FROM `/Root/EightShard`;\n",
            UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionLagMultiPartitionKeyAst, UseSortForPartitionsByKeys) {
        CheckWindowFunctionAst(
            "SELECT Key, Text, Data,\n"
            "    LAG(Data) OVER w AS prev_data\n"
            "FROM `/Root/EightShard`\n"
            "WINDOW w AS (\n"
            "    PARTITION BY Key, Text\n"
            "    ORDER BY Data\n"
            ");\n",
            UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_QUAD(WindowFunctionAggregateSumAst, UseSortForPartitionsByKeys, NewRbo) {
        CheckWindowFunctionAst(
            "SELECT Key, Text, Data,\n"
            "    SUM(Data) OVER w AS running_total\n"
            "FROM `/Root/EightShard`\n"
            "WINDOW w AS (\n"
            "    PARTITION BY Text\n"
            "    ORDER BY Key\n"
            "    ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW\n"
            ");\n",
            UseSortForPartitionsByKeys, NewRbo);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionLeadAst, UseSortForPartitionsByKeys) {
        CheckStandardWindowFunctionAst("LEAD(Data) OVER w AS next_data", UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionFirstValueAst, UseSortForPartitionsByKeys) {
        CheckStandardWindowFunctionAst("FIRST_VALUE(Data) OVER w AS first_data", UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionLastValueAst, UseSortForPartitionsByKeys) {
        CheckStandardWindowFunctionAst("LAST_VALUE(Data) IGNORE NULLS OVER w AS last_data", UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionNthValueAst, UseSortForPartitionsByKeys) {
        CheckStandardWindowFunctionAst("NTH_VALUE(Data, 2) OVER w AS second_data", UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_QUAD(WindowFunctionRankAst, UseSortForPartitionsByKeys, NewRbo) {
        CheckStandardWindowFunctionAst("RANK() OVER w AS r", UseSortForPartitionsByKeys, NewRbo);
    }

    Y_UNIT_TEST_QUAD(WindowFunctionDenseRankAst, UseSortForPartitionsByKeys, NewRbo) {
        CheckStandardWindowFunctionAst("DENSE_RANK() OVER w AS dr", UseSortForPartitionsByKeys, NewRbo);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionPercentRankAst, UseSortForPartitionsByKeys) {
        CheckStandardWindowFunctionAst("PERCENT_RANK() OVER w AS pr", UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionNtileAst, UseSortForPartitionsByKeys) {
        CheckStandardWindowFunctionAst("NTILE(10) OVER w AS group_num", UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_TWIN(WindowFunctionCumeDistAst, UseSortForPartitionsByKeys) {
        CheckStandardWindowFunctionAst("CUME_DIST() OVER w AS dist", UseSortForPartitionsByKeys);
    }

    Y_UNIT_TEST_QUAD(WindowFunctionFullFrameAggregateAst, WindowFunctionsV2, NewRbo) {
        CheckFullFrameSumPlan(
            "SELECT Key, Text, Data,\n"
            "    SUM(Data) OVER (PARTITION BY Text) AS tot\n"
            "FROM `/Root/EightShard`;\n",
            WindowFunctionsV2, NewRbo);
    }

    Y_UNIT_TEST_TWIN(NarrowWindowAggregateInputDropsUnusedColumn, NewRbo) {
        for (bool ordered : {false, true}) {
            const TStringBuf order = ordered ? "ORDER BY Key ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING" : "";
            CheckNarrowWindowAggregateResults(TStringBuilder() << R"(
                $input = SELECT Key, Text, Data,
                    Unwrap(CAST(Key AS String) || Text || CAST(Data AS String)) AS unused_fat_col
                FROM `/Root/EightShard`;
                SELECT Key, Text, Data, unused_fat_col, SUM(Data) OVER w AS total
                FROM $input WINDOW w AS (PARTITION BY Text
            )" << order << ");", [&](const TString& ast, bool narrow) {
                CheckWindowAggregateInput(ast, NewRbo, narrow, ordered);
            }, RowTablePlanConfig(NewRbo));
        }
    }

    // #59253: AGGREGATE_LIST(TableRow()) reads the whole row, so the aggregate input must stay wide.
    Y_UNIT_TEST(NarrowWindowAggregateInputKeepsPlainWholeRowAggregate) {
        CheckNarrowWindowAggregateResults(R"(
            $input = SELECT Key, Text, Data, CAST(Key AS String) AS trace_id,
                Text AS extra1, Text AS extra2, Text AS extra3
            FROM `/Root/EightShard`;
            SELECT COUNT(*) AS rows, COUNT(DISTINCT trace_id) AS unique_rows,
                ListSort(AGGREGATE_LIST(TableRow()), ($row) -> ($row.Key)) AS all_rows
            FROM $input;
        )");
    }

    Y_UNIT_TEST(NarrowWindowAggregateInputCountOverWholeTable) {
        CheckNarrowWindowAggregateResults(R"(
            $input = SELECT Key, Text, Data,
                Unwrap(CAST(Key AS String) || Text || CAST(Data AS String)) AS unused_fat_col
            FROM `/Root/EightShard`;
            SELECT Key, unused_fat_col, COUNT(*) OVER () AS rows
            FROM $input;
        )");
    }

    Y_UNIT_TEST(NarrowWindowAggregateInputKeepsNestedWindowResults) {
        CheckNarrowWindowAggregateResults(R"(
            $first = SELECT Key, Text, Data, SUM(Data) OVER (PARTITION BY Text) AS total
            FROM `/Root/EightShard`;
            SELECT Key, Text, Data, total, SUM(total) OVER (PARTITION BY Text) AS second_total
            FROM $first;
        )");
    }

    Y_UNIT_TEST_TWIN(NarrowWindowAggregateInputDisabledByDefault, NewRbo) {
        CheckNarrowWindowAggregateServiceConfig(Nothing(), NewRbo);
    }

    Y_UNIT_TEST_TWIN(NarrowWindowAggregateInputEnabledByServiceConfig, NewRbo) {
        CheckNarrowWindowAggregateServiceConfig(true, NewRbo);
    }

    // Random(TableRow()) adds DependsOn(row) to the window aggregate lambdas; narrowing must keep the query valid.
    Y_UNIT_TEST(NarrowWindowAggregateInputKeepsRowDependency) {
        CheckNarrowWindowAggregateResults(R"(
            $input = SELECT Key, Text, Data,
                Unwrap(CAST(Key AS String) || Text || CAST(Data AS String)) AS unused_fat_col
            FROM `/Root/EightShard`;
            SELECT Key, Text, Data, unused_fat_col,
                SUM(Data + CAST(Random(TableRow()) * 0.0 AS Int32)) OVER (PARTITION BY Text) AS total
            FROM $input;
        )");
    }

    Y_UNIT_TEST_TWIN(WindowFunctionFullFrameFromJoinAst, NewRbo) {
        CheckFullFrameSumPlan(
            "SELECT a.Key, a.Text, a.Data, SUM(a.Data) OVER (PARTITION BY a.Text) AS tot\n"
            "FROM `/Root/EightShard` AS a\n"
            "INNER JOIN `/Root/EightShard` AS b ON a.Key = b.Key;\n",
            /*windowFunctionsV2=*/true, NewRbo, /*fromJoin=*/true);
    }
}

} // namespace NKikimr::NKqp
