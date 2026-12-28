#include <ydb/core/kqp/ut/common/kqp_olap_plan_helpers.h>

namespace NKikimr::NKqp {

namespace {

void CheckPushedFilterColumns(const TString& ast, const TVector<TString>& columns) {
    const TOlapPhysicalPlan physical(ast);
    const auto filter = physical.FindInProcess("KqpOlapFilter");
    UNIT_ASSERT_VALUES_EQUAL_C(bool(filter), !columns.empty(), ast);
    if (!filter) {
        return;
    }
    const auto condition = NYql::NNodes::TKqpOlapFilter(filter).Condition().Ptr();
    for (const auto& column : columns) {
        UNIT_ASSERT_C(NYql::FindNode(condition, [&](const NYql::TExprNode::TPtr& node) {
            return node->IsAtom(column);
        }), ast);
    }
}

} // namespace

Y_UNIT_TEST_SUITE(KqpOlapFilter) {
    Y_UNIT_TEST_QUAD(StructComparisonWithScalarFields, NewRbo, UnpushableField) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapScalarApply(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/t` (
                id Uint64 NOT NULL,
                metric Int64 NOT NULL,
                other Int64,
                PRIMARY KEY (id)
            )
            PARTITION BY HASH(id)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        NYdb::TValueBuilder rows;
        rows.BeginList();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(1).AddMember("metric").Int64(10).AddMember("other").Int64(1).EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(2).AddMember("metric").Int64(20).AddMember("other").Int64(1).EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(3).AddMember("metric").Int64(10).AddMember("other").Int64(0).EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(4).AddMember("metric").Int64(10).AddMember("other").Int64(2).EndStruct();
        rows.EndList();
        auto seeded = kikimr.GetTableClient().BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(seeded.IsSuccess(), seeded.GetIssues().ToString());

        for (const bool withPushableConjunct : {false, true}) {
            // In the legacy optimizer, the retry's peephole expands this single struct comparison
            // into three conjuncts, which can be pushed together as one OlapApply. For the standalone comparison,
            // the new optimizer extracts the native row comparison first and keeps scalar conjuncts outside the shard.
            // Stable RBO still evaluates the scalar parameters in the ranges with the extra nullable conjunct.
            // An unsupported field leaves multiple conjuncts after the retry, so retain the original comparison.
            const TString query = TStringBuilder() << R"(
                PRAGMA Kikimr.OptEnableOlapPushdown = "true";
                DECLARE $p AS Uint64;
                DECLARE $q AS Uint64;
                SELECT id, metric FROM `/Root/t`
                WHERE AsStruct(metric AS a, $p AS b, $q AS c
            )" << (UnpushableField ? ", (other + 1) IS NOT NULL AS d" : "")
                << ") = AsStruct(10l AS a, 7u AS b, 9u AS c" << (UnpushableField ? ", true AS d" : "") << ")"
                << (withPushableConjunct ? " AND other > 0" : "") << " ORDER BY id;";

            for (const auto& [p, q] : TVector<std::pair<ui64, ui64>>{{7, 9}, {8, 9}, {7, 10}}) {
                const auto params = NYdb::TParamsBuilder()
                    .AddParam("$p").Uint64(p).Build()
                    .AddParam("$q").Uint64(q).Build()
                    .Build();
                if (p == 7 && q == 9) {
                    auto explained = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params,
                        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
                    UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
                    UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetAst());
                    const TString ast(*explained.GetStats()->GetAst());
                    TVector<TString> pushedColumns;
                    if (NewRbo || !UnpushableField) {
                        pushedColumns.push_back("metric");
                    }
                    if (withPushableConjunct) {
                        pushedColumns.push_back("other");
                    }
                    CheckPushedFilterColumns(ast, pushedColumns);
                    const TOlapPhysicalPlan physical(ast);
                    const bool expectApply = !UnpushableField && !NewRbo;
                    UNIT_ASSERT_VALUES_EQUAL_C(bool(physical.FindInProcess("Parameter")), expectApply, ast);
                    UNIT_ASSERT_VALUES_EQUAL_C(bool(physical.FindInProcess("KqpOlapApply")), expectApply, ast);
                }

                auto executed = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).GetValueSync();
                UNIT_ASSERT_C(executed.IsSuccess(), executed.GetIssues().ToString());
                const TString expected = p != 7 || q != 9 ? "[]"
                    : withPushableConjunct ? "[[1u;10];[4u;10]]" : "[[1u;10];[3u;10];[4u;10]]";
                CompareYson(expected, FormatResultSetYson(executed.GetResultSet(0)));
            }
        }
    }

    Y_UNIT_TEST_QUAD(ScalarPredicateInOlapApply, NewRbo, TrivialReader) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.SetColumnShardReaderClassName(TrivialReader ? "TRIVIAL" : "SIMPLE");
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapScalarApply(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/t` (
                id Uint64 NOT NULL,
                payload String NOT NULL,
                PRIMARY KEY (id)
            )
            PARTITION BY HASH(id)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        NYdb::TValueBuilder rows;
        rows.BeginList();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(1).AddMember("payload").String("").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(2).AddMember("payload").String("x").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(3).AddMember("payload").String("abc").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Uint64(4).AddMember("payload").String("abcd").EndStruct();
        rows.EndList();
        auto seeded = kikimr.GetTableClient().BulkUpsert("/Root/t", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(seeded.IsSuccess(), seeded.GetIssues().ToString());

        struct TTestCase {
            TString Predicate;
            TString ExpectedFalse;
            TString ExpectedTrue;
            bool WholeApply;
        };
        const TVector<TTestCase> cases = {
            {"$mode = 1u OR LENGTH(payload) > 3u", "[[4u]]", "[[1u];[2u];[3u];[4u]]", true},
            {"($mode = 1u AND LENGTH(payload) > 3u) OR payload = 'x'", "[[2u]]", "[[2u];[4u]]", true},
            // The scalar subtree is supported inside the enclosing lambda, even though it cannot be a filter.
            {"($mode = 1u AND $other = 2u) OR LENGTH(payload) > 3u", "[[4u]]", "[[1u];[2u];[3u];[4u]]", true},
            // Partial pushdown must still leave the standalone scalar conjunct outside the column shard.
            {"$mode = 1u AND LENGTH(payload) > 3u", "[]", "[[4u]]", false},
        };
        for (const auto& test : cases) {
            const TString query = TStringBuilder() << R"(
                PRAGMA Kikimr.OptEnableOlapPushdown = "true";
                DECLARE $mode AS Uint32;
                DECLARE $other AS Uint32;
                SELECT id FROM `/Root/t` WHERE
            )" << test.Predicate << " ORDER BY id;";
            for (const ui32 mode : {0u, 1u}) {
                const auto params = NYdb::TParamsBuilder()
                    .AddParam("$mode").Uint32(mode).Build()
                    .AddParam("$other").Uint32(2).Build()
                    .Build();
                auto explained = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params,
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
                UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
                UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetAst());
                const TString ast(*explained.GetStats()->GetAst());
                CheckPushedFilterColumns(ast, {"payload"});
                const TOlapPhysicalPlan physical(ast);
                const auto applies = NYql::FindNodes(physical.GetRead().Process().Ptr(), [](const NYql::TExprNode::TPtr& node) {
                    return node->IsCallable("KqpOlapApply");
                });
                UNIT_ASSERT_VALUES_EQUAL_C(applies.size(), 1, ast);
                UNIT_ASSERT_VALUES_EQUAL_C(bool(physical.FindInProcess("Parameter")), test.WholeApply, ast);
                UNIT_ASSERT_C(!physical.FindInProcess("KqpOlapOr"), ast);
                UNIT_ASSERT_C(!physical.FindInProcess("KqpOlapAnd"), ast);

                auto executed = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).GetValueSync();
                UNIT_ASSERT_C(executed.IsSuccess(), test.Predicate << ": " << executed.GetIssues().ToString());
                CompareYson(mode ? test.ExpectedTrue : test.ExpectedFalse, FormatResultSetYson(executed.GetResultSet(0)));
            }
        }
    }

    // YDBBUGS-1424: a WHERE clause whose conjuncts are a row-independent comparison
    // and a row-dependent predicate that cannot be pushed down. Partial pushdown used to send the row-independent
    // comparison alone to the column shard, so the shard program became Filter(NotEquals(Const, Const)).
    // The kernel over two constants yields a scalar (stored as a constant, not an accessor), so TFilterProcessor
    // aborted the node with "VERIFY failed: it != Accessors.end(); collection.h; id=<filter input>" (SIMPLE reader),
    // or the scan failed with "deduplication mask row count does not match the current arrays" (TRIVIAL reader).
    // Now row-independent predicates in the filter position are never pushed down (predicate_collector.cpp,
    // RejectRowIndependentPredicate).
    Y_UNIT_TEST_TWIN(ConstantPredicatePushedAlone, TrivialReader) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.SetColumnShardReaderClassName(TrivialReader ? "TRIVIAL" : "SIMPLE");
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::SSA_GRAPH_EXECUTION, NActors::NLog::PRI_TRACE);
        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/t0` (
                c0 Timestamp NOT NULL,
                c1 Bool NOT NULL,
                c2 Int64,
                PRIMARY KEY (c1, c0)
            )
            PARTITION BY HASH(c1, c0)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        NYdb::TValueBuilder rows;
        rows.BeginList();
        rows.AddListItem().BeginStruct().AddMember("c0").Timestamp(TInstant::Seconds(0)).AddMember("c1").Bool(true).AddMember("c2").OptionalInt64(1).EndStruct();
        rows.AddListItem().BeginStruct().AddMember("c0").Timestamp(TInstant::Seconds(60)).AddMember("c1").Bool(false).AddMember("c2").OptionalInt64(std::nullopt).EndStruct();
        rows.AddListItem().BeginStruct().AddMember("c0").Timestamp(TInstant::Seconds(946684800)).AddMember("c1").Bool(true).AddMember("c2").OptionalInt64(3).EndStruct();
        rows.EndList();
        auto seeded = kikimr.GetTableClient().BulkUpsert("/Root/t0", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(seeded.IsSuccess(), seeded.GetIssues().ToString());

        const TVector<TString> predicates = {
            // Minimal shape: mixed-type literal comparison AND an unpushable row predicate.
            "(1 != 2ul) AND ((c2 + 1) IS NOT NULL)",
            "(Int8(\"127\") != 1ul) AND ((c2 + 1) IS NOT NULL)",
            "(Int8(\"127\") IS DISTINCT FROM 1ul) AND ((c2 + 1) IS NOT NULL)",
            // The production (sqlancer) query shape.
            "(Int8(\"127\") IS DISTINCT FROM 1ul) AND ((c0 - Interval64(\"P0DT0H0M21.000000S\")) IS NOT NULL)",
        };
        for (const auto& predicate : predicates) {
            Cerr << "SQL predicate: " << predicate << Endl;
            const TString query = TStringBuilder() << "SELECT c0, c1, c2 FROM `/Root/t0` WHERE " << predicate << " ORDER BY c1, c0;";
            auto plain = client.ExecuteQuery("PRAGMA Kikimr.OptEnableOlapPushdown = 'false';\n" + query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(plain.IsSuccess(), plain.GetIssues().ToString());
            auto pushed = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(pushed.IsSuccess(), predicate << ": " << pushed.GetIssues().ToString());
            CompareYson(FormatResultSetYson(plain.GetResultSet(0)), FormatResultSetYson(pushed.GetResultSet(0)));
        }
    }

    // YDBBUGS-1427: WHERE (1 != 1ul) AND (c2 > 100 OR c3 = "s1"u) AND ((c2 + 1) IS NOT NULL).
    // Before "!=" was added to constant folding, the row-independent comparison could reach the column
    // shard as And(NotEquals(Const, Const), Or(...)) together with the pushable disjunction (the unpushable third
    // conjunct keeps it out of the key-range computation). On the shard the kernel over two constants yields a scalar
    // and sets the collection row count to 1 while no column has been fetched yet. The scalar is false, i.e. the
    // absorbing value for AND, so the short-circuit logic materialized its result as a 1-row false array without ever
    // fetching c2/c3. The filter built from it had 1 record and was merged with the already collected source filter
    // (portion records count): SIMPLE reader aborted the node with "VERIFY failed: Merge(): requirement
    // Filter1.RecordsCount == Filter2.RecordsCount failed" (TColumnFilter::And <- TAccessorsCollection::AddFilter <-
    // TFilterProcessor::DoExecute); TRIVIAL reader passed by luck (its deduplication is a program node that the
    // short-circuit never reached). Now row-independent predicates in the filter position are never pushed down.
    Y_UNIT_TEST_TWIN(AbsorbingConstantInLogicalPredicate, TrivialReader) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.SetColumnShardReaderClassName(TrivialReader ? "TRIVIAL" : "SIMPLE");
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::SSA_GRAPH_EXECUTION, NActors::NLog::PRI_TRACE);
        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/t0` (
                c0 Timestamp NOT NULL,
                c1 Bool NOT NULL,
                c2 Int64,
                c3 Utf8,
                PRIMARY KEY (c1, c0)
            )
            PARTITION BY HASH(c1, c0)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        result = client.ExecuteQuery(R"(
            $data = ListMap(ListFromRange(0ul, 1000ul), ($x) -> {
                RETURN AsStruct(
                    Unwrap(CAST($x * 1000000ul AS Timestamp)) AS c0,
                    Unwrap($x % 2 = 0) AS c1,
                    IF($x % 7 = 0, NULL, CAST($x AS Int64) - 50) AS c2,
                    IF($x % 5 = 0, NULL, CAST("s" || CAST($x AS String) AS Utf8)) AS c3
                );
            });
            UPSERT INTO `/Root/t0` SELECT * FROM AS_TABLE($data);
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const TVector<std::pair<TString, bool>> predicates = {
            {"(1 != 1ul) AND (c2 > 100 OR c3 = \"s1\"u) AND ((c2 + 1) IS NOT NULL)", false},
            {"(Int8(\"127\") != 127ul) AND (c2 > 100 OR c3 = \"s1\"u) AND ((c2 + 1) IS NOT NULL)", false},
            // The same shape with the non-absorbing (true) constant must keep working as well.
            {"(Int8(\"127\") != 1ul) AND (c2 > 100 OR c3 = \"s1\"u) AND ((c2 + 1) IS NOT NULL)", true},
            // A parameter cannot be folded: keep rejecting the scalar while pushing the row-dependent OR.
            {"($scalar != 1ul) AND (c2 > 100 OR c3 = \"s1\"u) AND ((c2 + 1) IS NOT NULL)", true},
        };
        const auto params = NYdb::TParamsBuilder().AddParam("$scalar").Int8(127).Build().Build();
        for (const auto& [predicate, checkPushdown] : predicates) {
            Cerr << "SQL predicate: " << predicate << Endl;
            const TString query = TStringBuilder() << "DECLARE $scalar AS Int8;\n"
                << "SELECT c0, c1, c2 FROM `/Root/t0` WHERE " << predicate << " ORDER BY c1, c0;";
            auto plain = client.ExecuteQuery("PRAGMA Kikimr.OptEnableOlapPushdown = 'false';\n" + query,
                NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).GetValueSync();
            UNIT_ASSERT_C(plain.IsSuccess(), plain.GetIssues().ToString());
            auto pushed = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).GetValueSync();
            UNIT_ASSERT_C(pushed.IsSuccess(), predicate << ": " << pushed.GetIssues().ToString());
            CompareYson(FormatResultSetYson(plain.GetResultSet(0)), FormatResultSetYson(pushed.GetResultSet(0)));
            if (checkPushdown) {
                auto explained = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params,
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
                UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
                UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetAst());
                const TString ast(*explained.GetStats()->GetAst());
                CheckPushedFilterColumns(ast, {"c2", "c3"});
                const TOlapPhysicalPlan physical(ast);
                UNIT_ASSERT_C(physical.FindInProcess("KqpOlapOr"), ast);
                UNIT_ASSERT_C(!physical.FindInProcess("Parameter"), ast);
            }
        }
    }

    Y_UNIT_TEST_TWIN(NonAbsorbingConstantInOr, TrivialReader) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.SetColumnShardReaderClassName(TrivialReader ? "TRIVIAL" : "SIMPLE");
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto created = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/t0` (
                id Int64 NOT NULL,
                metric Int64 NOT NULL,
                payload Utf8,
                PRIMARY KEY (id)
            )
            PARTITION BY HASH(id)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        NYdb::TValueBuilder rows;
        rows.BeginList();
        rows.AddListItem().BeginStruct().AddMember("id").Int64(1).AddMember("metric").Int64(0).AddMember("payload").Utf8("zero").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Int64(2).AddMember("metric").Int64(101).AddMember("payload").Utf8("first").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Int64(3).AddMember("metric").Int64(100).AddMember("payload").Utf8("boundary").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Int64(4).AddMember("metric").Int64(200).AddMember("payload").Utf8("second").EndStruct();
        rows.AddListItem().BeginStruct().AddMember("id").Int64(5).AddMember("metric").Int64(-1).AddMember("payload").Utf8("negative").EndStruct();
        rows.EndList();
        auto seeded = kikimr.GetTableClient().BulkUpsert("/Root/t0", rows.Build()).GetValueSync();
        UNIT_ASSERT_C(seeded.IsSuccess(), seeded.GetIssues().ToString());

        const TVector<std::pair<TString, bool>> comparisons = {
            {"Int8(\"127\") != 127ul", false},
            {"127ul != Int8(\"127\")", false},
            {"Int64(\"9223372036854775807\") != Uint64(\"9223372036854775807\")", false},
            {"Int8(\"127\") != 1ul", true},
            // Signed/unsigned comparison must not wrap a negative value into Uint64.
            {"Int8(\"-1\") != Uint64(\"18446744073709551615\")", true},
        };
        for (const auto& [comparison, constantValue] : comparisons) {
            for (const bool constantFirst : {false, true}) {
                const TString rowPredicate = "metric > 100";
                const TString predicate = constantFirst
                    ? "(" + comparison + ") OR (" + rowPredicate + ")"
                    : "(" + rowPredicate + ") OR (" + comparison + ")";
                const TString query = "SELECT id, payload FROM `/Root/t0` WHERE " + predicate + " ORDER BY id;";
                for (const bool pushdown : {false, true}) {
                    const TString sql = TStringBuilder() << "PRAGMA Kikimr.OptEnableOlapPushdown = '"
                        << (pushdown ? "true" : "false") << "';\n" << query;
                    auto explained = client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(),
                        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
                    UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
                    UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetAst());
                    const TString ast(*explained.GetStats()->GetAst());
                    const TOlapPhysicalPlan physical(ast);
                    // Stable can evaluate the entire OR in a row-dependent Apply.
                    const bool wholeApply = bool(physical.FindInProcess("KqpOlapApply"));
                    CheckPushedFilterColumns(ast, pushdown && (!constantValue || wholeApply) ? TVector<TString>{"metric"} : TVector<TString>{});
                    UNIT_ASSERT_C(!physical.FindInProcess("KqpOlapOr"), ast);

                    auto executed = client.ExecuteQuery(sql, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
                    UNIT_ASSERT_C(executed.IsSuccess(), predicate << ": " << executed.GetIssues().ToString());
                    const TString expected = constantValue
                        ? R"([[1;["zero"]];[2;["first"]];[3;["boundary"]];[4;["second"]];[5;["negative"]]])"
                        : R"([[2;["first"]];[4;["second"]]])";
                    CompareYson(expected, FormatResultSetYson(executed.GetResultSet(0)));
                }
            }
        }
    }

    // CASE over a parameter. A single WHEN yields `If($p = "One", ...)`: the row-independent comparison is an operand
    // of the `If` kernel which broadcasts the scalar, so the pushdown is kept (KqpOlap::PushdownIfWithParams).
    // Nested WHENs yield `If(Or($p = "One", $p = "Two"), ...)`: `Or` over scalars is a short-circuit processor on the
    // shard which materializes a single-row result and used to crash the shard with "ArraysOriginal.back()->
    // GetRecordsCount() == arr->GetRecordsCount()" (collection.h) once the `If` kernel got the real columns.
    // The nested form must use a single OlapApply instead; both forms must return the same rows as without pushdown.
    Y_UNIT_TEST_TWIN(ConstantPredicateInIfCondition, TrivialReader) {
        auto settings = TKikimrSettings().SetWithSampleTables(false);
        settings.SetColumnShardReaderClassName(TrivialReader ? "TRIVIAL" : "SIMPLE");
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapScalarApply(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
        TKikimrRunner kikimr(settings);
        auto client = kikimr.GetQueryClient();
        auto result = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/t0` (
                c0 Timestamp NOT NULL,
                c1 Bool NOT NULL,
                c2 Int64,
                PRIMARY KEY (c1, c0)
            )
            PARTITION BY HASH(c1, c0)
            WITH (STORE = COLUMN, PARTITION_COUNT = 1);
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        result = client.ExecuteQuery(R"(
            $data = ListMap(ListFromRange(0ul, 1000ul), ($x) -> {
                RETURN AsStruct(
                    Unwrap(CAST($x * 1000000ul AS Timestamp)) AS c0,
                    Unwrap($x % 2 = 0) AS c1,
                    IF($x % 7 = 0, NULL, CAST($x % 3 AS Int64)) AS c2
                );
            });
            UPSERT INTO `/Root/t0` SELECT * FROM AS_TABLE($data);
        )", NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        const TVector<TString> filters = {
            R"(
                $filter = ($v) -> {
                    RETURN CASE
                        WHEN $str_param = "One" THEN IF($v = 1, True, False)
                        ELSE True
                        END
                };
            )",
            R"(
                $filter = ($v) -> {
                    RETURN CASE
                        WHEN $str_param = "One" THEN IF($v = 1, True, False)
                        WHEN $str_param = "Two" THEN IF($v = 2, True, False)
                        ELSE True
                        END
                };
            )",
        };
        for (size_t i = 0; i < filters.size(); ++i) {
            const auto& filter = filters[i];
            for (const TString& param : { "One", "Two", "Zero" }) {
                Cerr << "SQL filter: " << filter << " param: " << param << Endl;
                const TString query = TStringBuilder() << "DECLARE $str_param AS String;\n" << filter
                    << "SELECT c0, c1, c2 FROM `/Root/t0` WHERE $filter(c2) ORDER BY c1, c0;";
                const auto params = NYdb::TParamsBuilder().AddParam("$str_param").String(param).Build().Build();
                if (param == "One") {
                    auto explained = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params,
                        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NYdb::NQuery::EExecMode::Explain)).GetValueSync();
                    UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
                    UNIT_ASSERT(explained.GetStats() && explained.GetStats()->GetAst());
                    const TString ast(*explained.GetStats()->GetAst());
                    const TOlapPhysicalPlan physical(ast);
                    UNIT_ASSERT_C(physical.FindInProcess("KqpOlapFilter"), ast);
                    UNIT_ASSERT_C(!physical.FindInProcess("KqpOlapOr"), ast);
                    if (i > 0) {
                        UNIT_ASSERT_C(physical.FindInProcess("KqpOlapApply"), ast);
                    }
                }
                auto plain = client.ExecuteQuery("PRAGMA Kikimr.OptEnableOlapPushdown = 'false';\n" + query,
                    NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).GetValueSync();
                UNIT_ASSERT_C(plain.IsSuccess(), plain.GetIssues().ToString());
                auto pushed = client.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), params).GetValueSync();
                UNIT_ASSERT_C(pushed.IsSuccess(), param << ": " << pushed.GetIssues().ToString());
                CompareYson(FormatResultSetYson(plain.GetResultSet(0)), FormatResultSetYson(pushed.GetResultSet(0)));
            }
        }
    }
}

} // namespace NKikimr::NKqp
