#include "kqp_fulltext_ut_common.h"

#include <ydb/core/base/table_index.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>

#include <library/cpp/json/json_reader.h>

namespace NKikimr::NKqp {
namespace {

struct TExpressionTestOptions {
    bool Compact = false;
    bool Utf8 = true;
    bool NotNull = false;
    bool Prefixed = false;
    bool FilterScope = false;
    bool Ngram = false;
    bool EdgeNgram = false;
    bool Lowercase = true;
    bool Relevance = false;
    bool Empty = false;
    bool RowId = false;
    const char* Tokenizer = "standard";
};

TKikimrRunner ExpressionKikimr(bool compact, bool rowId) {
    NKikimrConfig::TFeatureFlags flags;
    flags.SetEnableFulltextIndex(true);
    flags.SetEnableCompactFulltextIndex(compact);
    flags.SetEnableFulltextIndexPrefix(true);
    if (rowId) {
        flags.SetEnableAddUniqueIndex(true);
        flags.SetEnableFulltextIndexRowId(true);
    }
    return Kikimr(std::move(flags));
}

struct TExpressionFixture {
    const TExpressionTestOptions Options;
    TKikimrRunner Runner;
    NYdb::NQuery::TQueryClient Db;

    explicit TExpressionFixture(TExpressionTestOptions options)
        : Options(options)
        , Runner(ExpressionKikimr(options.Compact, options.RowId))
        , Db(Runner.GetQueryClient())
    {
        const TString ngramSettings = Options.Ngram || Options.EdgeNgram
            ? Sprintf(", use_filter_ngram=%s, use_filter_edge_ngram=%s, filter_ngram_min_length=2, filter_ngram_max_length=3",
                Options.Ngram ? "true" : "false", Options.EdgeNgram ? "true" : "false")
            : "";
        Execute(Sprintf(R"sql(
            CREATE TABLE `/Root/Docs` (
                Id Uint64 NOT NULL,
                Scope Utf8,
                Text %s %s,
                OtherText %s,
                PRIMARY KEY (Id),
                INDEX fulltext_idx GLOBAL USING %s ON (%sText)
                WITH (tokenizer=%s, use_filter_lowercase=%s%s)
            );
            CREATE TABLE `/Root/Patterns` (
                Id Uint64 NOT NULL,
                Pattern %s,
                PRIMARY KEY (Id),
                INDEX pattern_idx GLOBAL ON (Pattern)
            );
            CREATE TABLE `/Root/Choices` (
                Id Uint64 NOT NULL,
                PatternId Uint64,
                PRIMARY KEY (Id)
            );
        )sql", Type(), Options.NotNull ? "NOT NULL" : "", Type(),
            Options.Relevance ? "fulltext_relevance" : "fulltext_plain",
            Options.Prefixed ? "Scope, " : "",
            Options.Tokenizer,
            Options.Lowercase ? "true" : "false",
            ngramSettings.c_str(),
            Type()));

        Execute(R"sql(
            UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES
                (1ul, "alpha"), (2ul, "beta"), (3ul, "absent"), (4ul, ""), (5ul, NULL);
            UPSERT INTO `/Root/Choices` (Id, PatternId) VALUES (1ul, 1ul), (2ul, 2ul);
        )sql");
        if (!Options.Empty) {
            Execute(R"sql(
                UPSERT INTO `/Root/Docs` (Id, Scope, Text, OtherText) VALUES
                    (1ul, "p1"u, "alpha", "beta"),
                    (2ul, "p1"u, "beta", "alpha"),
                    (3ul, "p2"u, "alpha", "beta"),
                    (4ul, "p1"u, "alphabet", "alpha"),
                    (5ul, "p1"u, "alpha beta", "alpha"),
                    (6ul, "p1"u, "", "alpha"),
                    (8ul, "p1"u, "alp lph pha", "alpha"),
                    (9ul, "p1"u, "Альфа", "beta");
            )sql");
            if (!Options.NotNull) {
                Execute(R"sql(UPSERT INTO `/Root/Docs` (Id, Scope, Text) VALUES (7ul, "p1"u, NULL);)sql");
            }
        }
    }

    const char* Type() const {
        return Options.Utf8 ? "Utf8" : "String";
    }

    TString Declarations() const {
        return Sprintf(R"sql(
            DECLARE $q AS %s;
            DECLARE $other AS %s;
            DECLARE $choose AS Bool;
            DECLARE $lo AS Uint64;
            DECLARE $hi AS Uint64;
            DECLARE $scope AS Utf8;
        )sql", Type(), Type());
    }

    NYdb::TParams Parameters(const TString& q = "alpha", const TString& other = "beta",
        bool choose = true, ui64 lo = 1, ui64 hi = 2, const TString& scope = "p1") const
    {
        NYdb::TParamsBuilder builder;
        if (Options.Utf8) {
            builder.AddParam("$q").Utf8(q).Build();
            builder.AddParam("$other").Utf8(other).Build();
        } else {
            builder.AddParam("$q").String(q).Build();
            builder.AddParam("$other").String(other).Build();
        }
        return builder
            .AddParam("$choose").Bool(choose).Build()
            .AddParam("$lo").Uint64(lo).Build()
            .AddParam("$hi").Uint64(hi).Build()
            .AddParam("$scope").Utf8(scope).Build()
            .Build();
    }

    TString Select(const TString& expression, bool score = false, const TString& namedArgs = "",
        const TString& extraPredicate = "") const
    {
        const TString fulltext = Sprintf("%s(Text, %s%s)",
            score ? "FulltextScore" : "FulltextMatch", expression.c_str(), namedArgs.c_str());
        return Sprintf(R"sql(
            SELECT Id%s FROM `/Root/Docs` VIEW fulltext_idx
            WHERE %s%s%s%s ORDER BY Id;
        )sql", score ? (", " + fulltext + " AS Score").c_str() : "",
            Options.Prefixed || Options.FilterScope ? "Scope = $scope AND " : "", fulltext.c_str(),
            score ? " > 0" : "", extraPredicate.empty() ? "" : (" AND (" + extraPredicate + ")").c_str());
    }

    TString Query(const TString& expression, const TString& setup = "", bool score = false,
        const TString& namedArgs = "", const TString& extraPredicate = "") const
    {
        return Declarations() + setup + Select(expression, score, namedArgs, extraPredicate);
    }

    void Execute(const TString& query) {
        const auto result = Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, query << "\n" << result.GetIssues().ToString());
    }

    static void CheckIds(const NYdb::TResultSet& resultSet, const TVector<ui64>& expected, const TString& query) {
        NYdb::TResultSetParser parser(resultSet);
        TVector<ui64> actual;
        while (parser.TryNextRow()) {
            actual.push_back(parser.ColumnParser("Id").GetUint64());
            if (resultSet.ColumnsCount() == 2) {
                UNIT_ASSERT_C(parser.ColumnParser("Score").GetDouble() > 0, query);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL_C(actual, expected, query);
    }

    NYdb::NQuery::TExecuteQueryResult ExpectResult(const TString& query, const TVector<ui64>& expected,
        const NYdb::TParams& params, std::optional<bool> fromCache, NYdb::NQuery::EStatsMode statsMode)
    {
        const auto settings = NYdb::NQuery::TExecuteQuerySettings().StatsMode(statsMode);
        auto result = Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params, settings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, query << "\n" << result.GetIssues().ToString());
        if (fromCache) {
            UNIT_ASSERT(result.GetStats());
            const auto compilation = result.GetStats()->GetCompilation();
            UNIT_ASSERT(compilation);
            UNIT_ASSERT_VALUES_EQUAL_C(compilation->IsFromCache(), *fromCache, query);
        }
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 1, query);
        CheckIds(result.GetResultSet(0), expected, query);
        return result;
    }

    TString ExpectIds(const TString& query, const TVector<ui64>& expected, const NYdb::TParams& params,
        std::optional<bool> fromCache = std::nullopt)
    {
        const auto statsMode = fromCache ? NYdb::NQuery::EStatsMode::Basic : NYdb::NQuery::EStatsMode::None;
        const auto result = ExpectResult(query, expected, params, fromCache, statsMode);
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    }

    TString ExpectIds(const TString& query, const TVector<ui64>& expected, std::optional<bool> fromCache = std::nullopt) {
        return ExpectIds(query, expected, Parameters(), fromCache);
    }

    NYdb::EStatus ExpectError(const TString& query, const TString& message, const NYdb::TParams& params,
        NYdb::EStatus expectedStatus = NYdb::EStatus::BAD_REQUEST)
    {
        const auto result = Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expectedStatus,
            query << "\n" << result.GetStatus() << "\n" << result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(result.GetIssues().ToString(), message, query);
        return result.GetStatus();
    }

    NYdb::EStatus ExpectError(const TString& query, const TString& message,
        NYdb::EStatus expectedStatus = NYdb::EStatus::BAD_REQUEST)
    {
        return ExpectError(query, message, Parameters(), expectedStatus);
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpFulltextExpressions) {

Y_UNIT_TEST_QUAD(ScalarExpressions, Compact, Utf8) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8});
    const TVector<TString> expressions = {
        "$q",
        "IF($choose, $q, $other)",
        "CASE WHEN $choose THEN $q ELSE $other END",
        "CAST($q AS String) || SUBSTRING(CAST($other AS String), 0, 0)",
        "COALESCE(IF($choose, Just($q), Nothing(" + TString(fixture.Type()) + "?)), $other)",
        "Unwrap(ListHead(AsList($q, $other)))",
        "$record.pattern",
        "$tuple.0",
        "$identity($q)",
        "COALESCE(CAST(CAST($q AS String) AS Utf8), \"\"u)",
        "String::AsciiToLower(CAST($q AS String))",
    };
    const TString setup = R"sql(
        $record = AsStruct($q AS pattern);
        $tuple = AsTuple($q, $other);
        $identity = ($x) -> { RETURN CAST($x AS String) || SUBSTRING(CAST($other AS String), 0, 0); };
    )sql";
    for (const auto& expression : expressions) {
        fixture.ExpectIds(fixture.Query(expression, setup), {1, 3, 5});
        fixture.ExpectIds(fixture.Query(expression, setup), {}, fixture.Parameters("absent"));
    }
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)"), {2, 5}, fixture.Parameters("alpha", "beta", false));
    fixture.ExpectIds(fixture.Query("CAST($lo AS String)"), {});
    // A nullable value becomes valid after an explicit default or unwrap.
    fixture.ExpectIds(fixture.Query("COALESCE(Nothing(String?), CAST($q AS String))"), {1, 3, 5});
    fixture.ExpectIds(fixture.Query("COALESCE(CAST($q AS Utf8), \"\"u)"), {1, 3, 5});
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)"), {9}, fixture.Parameters("альфа"));
}

Y_UNIT_TEST_QUAD(ComputedPlainIndexQueriesAcrossLayouts, Compact, Prefixed) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Prefixed});
    const TString query = fixture.Query("$search", R"sql(
        $term = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
        $search = COALESCE($term, $q) || $other;
    )sql");
    const TVector<ui64> alpha = Prefixed ? TVector<ui64>{1, 5} : TVector<ui64>{1, 3, 5};
    fixture.ExpectIds(query, alpha, fixture.Parameters("absent", "", true, 1), false);
    fixture.ExpectIds(query, {5}, fixture.Parameters("absent", " beta", true, 1), true);
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("absent", "", true, 2), true);
    fixture.ExpectIds(query, {}, fixture.Parameters("absent", "", true, 20), true);
}

Y_UNIT_TEST_QUAD(SubqueryRanges, Compact, Utf8) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Prefixed = true});
    const TString setup = R"sql(
        $use_fixed = (SELECT COUNT(*) > 0 FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi);
        $search = IF($use_fixed, $q, $other);
    )sql";
    const TString query = fixture.Query("$search", setup);
    fixture.ExpectIds(query, {1, 5});
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 10, 20));
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 1, 1));
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 2, 1));
    fixture.ExpectIds(query, {}, fixture.Parameters("absent"));
    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "beta", true, 1, 2, "missing"));
    fixture.ExpectIds(query, {3}, fixture.Parameters("alpha", "beta", true, 1, 2, "p2"));
    fixture.ExpectIds(fixture.Query("$search", setup, false, "", "Id >= $hi AND Id < $lo"), {});

    const TString scalar = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
    )sql");
    fixture.ExpectIds(scalar, {1, 5});
    fixture.ExpectIds(scalar, {2, 5}, fixture.Parameters("alpha", "beta", true, 20));
    fixture.ExpectIds(scalar, {2, 5}, fixture.Parameters("alpha", "beta", true, 5));
    fixture.ExpectIds(scalar, {}, fixture.Parameters("alpha", "beta", true, 3));
}

Y_UNIT_TEST_QUAD(DependentReads, Compact, Utf8) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Prefixed = true});
    const TVector<TString> setups = {
        R"sql(
            $id = (SELECT PatternId FROM `/Root/Choices` WHERE Id = $lo);
            $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $id);
        )sql",
        R"sql(
            $search = (SELECT p.Pattern FROM `/Root/Patterns` AS p
                INNER JOIN `/Root/Choices` AS c ON p.Id = c.PatternId WHERE c.Id = $lo);
        )sql",
        R"sql(
            $patterns = SELECT Id, Pattern FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi;
            $search = (SELECT MIN(Pattern) FROM $patterns);
        )sql",
        R"sql(
            $present = (SELECT COUNT(*) > 0 FROM `/Root/Docs` WHERE Id = $lo);
            $first = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
            $second = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $hi);
            $search = IF($present, $first, $second);
        )sql",
    };
    for (const auto& setup : setups) {
        const TString query = fixture.Query("COALESCE($search, $other)", setup);
        fixture.ExpectIds(query, {1, 5});
        fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 2, 3));
        fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 20, 21));
    }

    // The same read is used by both the index query and an ordinary predicate.
    const TString sharedCount = fixture.Query("IF($count > 0, $q, $other)", R"sql(
        $count = (SELECT COUNT(*) FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi);
    )sql", false, "", "Id >= $count");
    fixture.ExpectIds(sharedCount, {1, 5});
    fixture.ExpectIds(sharedCount, {5}, fixture.Parameters("alpha", "beta", true, 1, 3));

    const TString indexedRead = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` VIEW pattern_idx WHERE Pattern = $q AND Id = $lo);
    )sql");
    fixture.ExpectIds(indexedRead, {1, 5});
    fixture.ExpectIds(indexedRead, {2, 5}, fixture.Parameters("beta", "absent", true, 2));
    fixture.ExpectIds(indexedRead, {}, fixture.Parameters("missing", "absent"));
}

Y_UNIT_TEST_QUAD(NestedFulltextReads, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    const TString query = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT OtherText FROM `/Root/Docs` VIEW fulltext_idx
            WHERE Scope = $scope AND FulltextMatch(Text, $q) AND Id = $lo);
    )sql", Score);
    fixture.ExpectIds(query, {2, 5});
    fixture.ExpectIds(query, {1, 5}, fixture.Parameters("beta", "absent", true, 2));
    fixture.ExpectIds(query, {}, fixture.Parameters("missing", "absent"));
}

Y_UNIT_TEST_QUAD(SharedRowsetFeedsAggregateAndJoin, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    // Like JoinWithPrecompute, the same rowset supplies an aggregate and a join.
    // Losing either dependency changes the query text or the residual bound.
    const TString query = fixture.Query("$search", R"sql(
        $data = SELECT Id, Pattern FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi;
        $max = (SELECT MAX(Id) FROM $data);
        $joined = SELECT p.Pattern AS Pattern FROM $data AS p
            INNER JOIN `/Root/Choices` AS c ON p.Id = c.PatternId;
        $search = COALESCE((SELECT MIN(Pattern) FROM $joined), $other);
    )sql", Score, "", "Id >= COALESCE($max, 0ul)");
    fixture.ExpectIds(query, {5}, fixture.Parameters("absent", "beta", true, 1, 3));
    fixture.ExpectIds(query, {1, 5});
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("absent", "beta", true, 2, 3));
    fixture.ExpectIds(query, {5}, fixture.Parameters("absent", "beta", true, 3, 4));
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("absent", "beta", true, 20, 21));
}

Y_UNIT_TEST_QUAD(FulltextRowsetFeedsJoinAndPrecompute, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    // FlatMapLambdaInnerPrecompute also compares counts of a shared source and
    // its joined result. Here the shared source itself has a fulltext precompute.
    const TString query = fixture.Declarations() + R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
        $rows = SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE Scope = $scope AND
    )sql" + (Score ? "FulltextScore(Text, $search) > 0;" : "FulltextMatch(Text, $search);") + R"sql(
        $cnt = (SELECT COUNT(*) FROM $rows);
        $joined = SELECT r.Id AS Id FROM $rows AS r
            LEFT JOIN `/Root/Choices` AS c ON r.Id = c.PatternId;
        $check = (SELECT COUNT(*) FROM $joined);
        SELECT Id FROM $rows WHERE $check = $cnt ORDER BY Id;
    )sql";
    fixture.ExpectIds(query, {1, 5});
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 2));
    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "beta", true, 3));
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 20));
    // Duplicate the non-key join value: removing the join or its count would now
    // incorrectly retain the fulltext rows.
    fixture.Execute("UPSERT INTO `/Root/Choices` (Id, PatternId) VALUES (3ul, 1ul);");
    fixture.ExpectIds(query, {});
}

Y_UNIT_TEST_QUAD(FulltextPrecomputeFeedsLookupKey, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = Score});
    const TString query = fixture.Declarations() + R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
        $key = (SELECT MIN(Id) FROM `/Root/Docs` VIEW fulltext_idx WHERE
    )sql" + (Score ? "FulltextScore(Text, $search) > 0);" : "FulltextMatch(Text, $search));") + R"sql(
        SELECT Id FROM `/Root/Choices` WHERE Id = $key ORDER BY Id;
    )sql";
    fixture.ExpectIds(query, {1});
    fixture.ExpectIds(query, {2}, fixture.Parameters("alpha", "beta", true, 2));
    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "beta", true, 3));
    fixture.ExpectIds(query, {2}, fixture.Parameters("alpha", "beta", true, 20));
}

Y_UNIT_TEST_QUAD(OrderedScalarSubquery, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    const TString query = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns`
            WHERE Id >= $lo AND Id < $hi ORDER BY Id DESC LIMIT 1);
    )sql", Score);
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 1, 3));
    fixture.ExpectIds(query, {1, 5});
    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "beta", true, 3, 4));
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 5, 6));
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 20, 21));
    fixture.ExpectError(query, "Expected non-empty query", fixture.Parameters("alpha", "beta", true, 4, 5));
}

Y_UNIT_TEST_TWIN(SearchFromMergedSubquery, Compact) {
    TExpressionFixture fixture({.Compact = Compact});
    fixture.Execute(R"sql(
        CREATE TABLE `/Root/SortedPatterns` (
            Id Uint64 NOT NULL,
            OrderKey Uint64 NOT NULL,
            Pattern Utf8 NOT NULL,
            PRIMARY KEY (Id)
        ) WITH (PARTITION_AT_KEYS = ((10ul)));
    )sql");
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/SortedPatterns` (Id, OrderKey, Pattern) VALUES
            (1ul, 9ul, "alpha"u), (2ul, 7ul, "absent"u), (11ul, 10ul, "beta"u);
    )sql");
    const TString query = fixture.Declarations() + R"sql(
        $search = (SELECT Pattern FROM `/Root/SortedPatterns`
            WHERE Id < $hi ORDER BY OrderKey DESC LIMIT 1);
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE FulltextMatch(Text, COALESCE($search, $other)) AND Id = 2ul;
    )sql";
    const auto result = fixture.ExpectResult(query, {2}, fixture.Parameters("alpha", "absent", true, 1, 20),
        std::nullopt, NYdb::NQuery::EStatsMode::Full);
    UNIT_ASSERT(result.GetStats());
    const auto queryPlan = result.GetStats()->GetPlan();
    UNIT_ASSERT(queryPlan);
    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*queryPlan, &plan, true);
    UNIT_ASSERT_C(FindPlanNodeByKv(plan, "Node Type", "Merge").IsDefined(), *queryPlan);

    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "absent", true, 1, 10));
}

Y_UNIT_TEST_QUAD(ScalarSubqueryCardinalityKeepsOrdinarySemantics, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = Score});
    fixture.Execute("UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (2ul, \"alpha\");");
    const TString setup = R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi);
    )sql";
    const TString controlQuery = fixture.Declarations() + setup + "SELECT COALESCE($search, $other) AS Search;";
    const TString query = fixture.Query("COALESCE($search, $other)", setup, Score);
    // Ordinary YQL scalar expressions take the first row. Use equal values so
    // the multiple-row case tests cardinality without depending on row order.
    for (ui64 hi : {1ul, 2ul, 3ul}) {
        const auto params = fixture.Parameters("alpha", "beta", true, 1, hi);
        const auto control = fixture.Db.ExecuteQuery(controlQuery, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(control.GetStatus(), NYdb::EStatus::SUCCESS, control.GetIssues().ToString());
        NYdb::TResultSetParser parser(control.GetResultSet(0));
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(TString(parser.ColumnParser("Search").GetUtf8()), hi == 1 ? "beta" : "alpha");
        fixture.ExpectIds(query, hi == 1 ? TVector<ui64>{2, 5} : TVector<ui64>{1, 3, 5}, params);
    }
}

Y_UNIT_TEST_TWIN(DeterministicSearchPhaseCount, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = false});
    const auto parameter = fixture.ExpectResult(fixture.Query("$q"), {1, 3, 5}, fixture.Parameters(),
        std::nullopt, NYdb::NQuery::EStatsMode::Full);
    const auto computed = fixture.ExpectResult(fixture.Query("String::AsciiToLower($q)"), {1, 3, 5},
        fixture.Parameters("ALPHA"), std::nullopt, NYdb::NQuery::EStatsMode::Full);
    UNIT_ASSERT(parameter.GetStats());
    UNIT_ASSERT(computed.GetStats());
    const auto& parameterStats = NYdb::TProtoAccessor::GetProto(*parameter.GetStats());
    const auto& computedStats = NYdb::TProtoAccessor::GetProto(*computed.GetStats());
    UNIT_ASSERT_GT(parameterStats.query_phases_size(), 0);
    UNIT_ASSERT_GT(computedStats.query_phases_size(), 0);
    UNIT_ASSERT_LE_C(computedStats.query_phases_size(), parameterStats.query_phases_size() + 1,
        computedStats.DebugString());
}

Y_UNIT_TEST_QUAD(PrecomputeExecutionModes, Compact, Score) {
    for (bool utf8 : {false, true}) {
        TExpressionFixture fixture({.Compact = Compact, .Utf8 = utf8, .Prefixed = Compact || !Score,
            .FilterScope = true, .Relevance = Score});
        auto tableClient = fixture.Runner.GetTableClient();
        auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
        const TVector<TString> expressions = {
            "\"alpha\"",
            "$q",
            "IF($choose, $q, $other)",
            "COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other)",
        };
        for (const auto& expression : expressions) {
            const TString query = fixture.Query(expression, "", Score);
            const auto initial = fixture.Parameters();
            const auto changed = fixture.Parameters("beta", "beta", false, 2);
            const TVector<ui64> changedIds = expression == "\"alpha\""
                ? TVector<ui64>{1, 5} : TVector<ui64>{2, 5};
            const TString initialYson = fixture.ExpectIds(query, {1, 5}, initial);
            const TString changedYson = fixture.ExpectIds(query, changedIds, changed);

            for (const auto& txSettings : {NYdb::NQuery::TTxSettings::SerializableRW(), NYdb::NQuery::TTxSettings::SnapshotRO()}) {
                const auto result = fixture.Db.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::BeginTx(txSettings).CommitTx(), changed).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, query << result.GetIssues().ToString());
                TExpressionFixture::CheckIds(result.GetResultSet(0), changedIds, query);
                CompareYson(changedYson, NYdb::FormatResultSetYson(result.GetResultSet(0)), query);
            }

            // Execute the same prepared plan with different parameters, as in
            // ordinary data-query precompute/cache tests.
            const auto prepared = tableSession.PrepareDataQuery(query).GetValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(prepared.GetStatus(), NYdb::EStatus::SUCCESS, query << prepared.GetIssues().ToString());
            auto dataQuery = prepared.GetQuery();
            for (const auto& txSettings : {NYdb::NTable::TTxSettings::SerializableRW(), NYdb::NTable::TTxSettings::SnapshotRO()}) {
                const auto first = dataQuery.Execute(NYdb::NTable::TTxControl::BeginTx(txSettings).CommitTx(), initial).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(first.GetStatus(), NYdb::EStatus::SUCCESS, query << first.GetIssues().ToString());
                TExpressionFixture::CheckIds(first.GetResultSet(0), {1, 5}, query);
                CompareYson(initialYson, NYdb::FormatResultSetYson(first.GetResultSet(0)), query);
                const auto second = dataQuery.Execute(NYdb::NTable::TTxControl::BeginTx(txSettings).CommitTx(), changed).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(second.GetStatus(), NYdb::EStatus::SUCCESS, query << second.GetIssues().ToString());
                TExpressionFixture::CheckIds(second.GetResultSet(0), changedIds, query);
                CompareYson(changedYson, NYdb::FormatResultSetYson(second.GetResultSet(0)), query);
            }
            if (expression.StartsWith("COALESCE(")) {
                fixture.Execute("UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, \"beta\");");
                const auto reread = dataQuery.Execute(NYdb::NTable::TTxControl::BeginTx().CommitTx(), initial).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(reread.GetStatus(), NYdb::EStatus::SUCCESS, query << reread.GetIssues().ToString());
                TExpressionFixture::CheckIds(reread.GetResultSet(0), {2, 5}, query);
                fixture.Execute("UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, \"alpha\");");
            }

            // Scan executes pure and table-reading precompute phases separately.
            for (bool useChanged : {false, true}) {
                auto iterator = tableClient.StreamExecuteScanQuery(query, useChanged ? changed : initial).GetValueSync();
                UNIT_ASSERT_C(iterator.IsSuccess(), query << iterator.GetIssues().ToString());
                const auto result = CollectStreamResult(iterator);
                CompareYson(useChanged ? changedYson : initialYson, result.ResultSetYson, query);
            }
        }
    }
}

Y_UNIT_TEST_QUAD(FulltextPrecomputeFeedsWrite, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    auto tableClient = fixture.Runner.GetTableClient();
    auto tableSession = tableClient.CreateSession().GetValueSync().GetSession();
    const TVector<TString> expressions = {
        "\"alpha\"",
        "$q",
        "COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other)",
    };
    struct TCase {
        TString Term;
        ui64 PatternId;
        TVector<ui64> Expected;
    };
    const TVector<TCase> cases = {
        {"alpha", 1, {1, 5}}, {"beta", 2, {2, 5}},
        {"absent", 3, {}}, {"beta", 20, {2, 5}},
    };
    for (const auto& expression : expressions) {
        const TString predicate = Score ? "FulltextScore(Text, " + expression + ") > 0"
            : "FulltextMatch(Text, " + expression + ")";
        const TString query = fixture.Declarations() + R"sql(
            $hits = SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
                WHERE Scope = $scope AND
        )sql" + predicate + R"sql(;
            UPSERT INTO `/Root/Choices` (Id, PatternId)
                SELECT Id, Id AS PatternId FROM $hits;
            SELECT Id FROM $hits ORDER BY Id;
            SELECT Id FROM `/Root/Choices` ORDER BY Id;
        )sql";
        for (const auto& testCase : cases) {
            const auto params = fixture.Parameters(testCase.Term, "beta", true, testCase.PatternId);
            const TVector<ui64> expected = expression == "\"alpha\"" ? TVector<ui64>{1, 5} : testCase.Expected;
            for (bool dataQuery : {false, true}) {
                fixture.Execute("DELETE FROM `/Root/Choices`;");
                if (dataQuery) {
                    const auto result = tableSession.ExecuteDataQuery(query,
                        NYdb::NTable::TTxControl::BeginTx(NYdb::NTable::TTxSettings::SerializableRW()).CommitTx(), params).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, query << result.GetIssues().ToString());
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 2, query);
                    TExpressionFixture::CheckIds(result.GetResultSet(0), expected, query);
                    TExpressionFixture::CheckIds(result.GetResultSet(1), expected, query);
                } else {
                    const auto result = fixture.Db.ExecuteQuery(query,
                        NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, query << result.GetIssues().ToString());
                    UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 2, query);
                    TExpressionFixture::CheckIds(result.GetResultSet(0), expected, query);
                    TExpressionFixture::CheckIds(result.GetResultSet(1), expected, query);
                }
                // Check the committed sink independently of the query's shared rowset.
                fixture.ExpectIds("SELECT Id FROM `/Root/Choices` ORDER BY Id;", expected);
            }
        }
    }
}

Y_UNIT_TEST_QUAD(PrecomputeReadsTransactionLocalChanges, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    const TString query = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
    )sql", Score);
    fixture.ExpectIds(query, {1, 5});
    auto session = fixture.Db.GetSession().GetValueSync().GetSession();
    const auto update = session.ExecuteQuery(
        "UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, \"beta\");",
        NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SerializableRW())).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(update.GetStatus(), NYdb::EStatus::SUCCESS, update.GetIssues().ToString());
    UNIT_ASSERT(update.GetTransaction());
    auto tx = *update.GetTransaction();
    const auto result = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::Tx(tx), fixture.Parameters()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, query << result.GetIssues().ToString());
    TExpressionFixture::CheckIds(result.GetResultSet(0), {2, 5}, query);
    const auto rollback = tx.Rollback().ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(rollback.GetStatus(), NYdb::EStatus::SUCCESS, rollback.GetIssues().ToString());
    fixture.ExpectIds(query, {1, 5});
}

Y_UNIT_TEST_QUAD(PrecomputeAndFulltextReadKeepTransactionSnapshot, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = Score});
    const TString query = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
    )sql", Score);
    auto session = fixture.Db.GetSession().GetValueSync().GetSession();
    const auto first = session.ExecuteQuery(query,
        NYdb::NQuery::TTxControl::BeginTx(NYdb::NQuery::TTxSettings::SnapshotRO()),
        fixture.Parameters()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(first.GetStatus(), NYdb::EStatus::SUCCESS, first.GetIssues().ToString());
    TExpressionFixture::CheckIds(first.GetResultSet(0), {1, 3, 5}, query);
    UNIT_ASSERT(first.GetTransaction());
    auto tx = *first.GetTransaction();

    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, "beta");
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES (1ul, "beta");
    )sql");
    fixture.ExpectIds(query, {1, 2, 5});

    const auto second = session.ExecuteQuery(query, NYdb::NQuery::TTxControl::Tx(tx).CommitTx(),
        fixture.Parameters()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(second.GetStatus(), NYdb::EStatus::SUCCESS, second.GetIssues().ToString());
    TExpressionFixture::CheckIds(second.GetResultSet(0), {1, 3, 5}, query);
}

Y_UNIT_TEST_QUAD(ComputedSearchOverCompositeKeyAndMultiplePartitions, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = Score, .RowId = true});
    fixture.Execute(Sprintf(R"sql(
        CREATE TABLE `/Root/PartitionedDocs` (
            Category Utf8 NOT NULL,
            Id Uint64 NOT NULL,
            Text Utf8,
            PRIMARY KEY (Category, Id),
            INDEX fulltext_idx GLOBAL USING %s ON (Text)
            WITH (tokenizer=standard, use_filter_lowercase=true)
        ) WITH (PARTITION_AT_KEYS = (("m"u)));
    )sql", Score ? "fulltext_relevance" : "fulltext_plain"));
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/PartitionedDocs` (Category, Id, Text) VALUES
            ("a"u, 1ul, "alpha"u), ("a"u, 2ul, "beta"u),
            ("z"u, 1ul, "alpha"u), ("z"u, 2ul, "alpha beta"u);
    )sql");
    const TString predicate = Score ? "FulltextScore(Text, $search) > 0" : "FulltextMatch(Text, $search)";
    const TString query = fixture.Declarations() + R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
        SELECT Category, Id FROM `/Root/PartitionedDocs` VIEW fulltext_idx WHERE
    )sql" + predicate + " ORDER BY Category, Id;";
    const auto expect = [&](const TString& statement, ui64 patternId,
                            const TVector<std::pair<TString, ui64>>& expected) {
        const auto result = fixture.Db.ExecuteQuery(statement, NYdb::NQuery::TTxControl::NoTx(),
            fixture.Parameters("alpha", "absent", true, patternId)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        TVector<std::pair<TString, ui64>> actual;
        while (parser.TryNextRow()) {
            actual.emplace_back(TString(parser.ColumnParser("Category").GetUtf8()), parser.ColumnParser("Id").GetUint64());
        }
        UNIT_ASSERT_VALUES_EQUAL_C(actual, expected, statement);
    };
    expect(query, 1, {{"a", 1}, {"z", 1}, {"z", 2}});
    expect(query, 2, {{"a", 2}, {"z", 2}});
    expect(query, 20, {});
    expect(fixture.Declarations() + "$search = IF($choose, $q, $other); "
        "SELECT Category, Id FROM `/Root/PartitionedDocs` VIEW fulltext_idx "
        "WHERE Category = \"z\"u AND Id = 1ul AND " + predicate + ";", 1, {{"z", 1}});
}

Y_UNIT_TEST_QUAD(RowsetExpressions, Compact, Score) {
    for (bool utf8 : {false, true}) {
        TExpressionFixture fixture({.Compact = Compact, .Utf8 = utf8, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
        const TString setup = R"sql(
            $patterns = SELECT Pattern FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi ORDER BY Id;
            $values = (SELECT AGGREGATE_LIST(CAST(Pattern AS String)) FROM $patterns);
            $joined = COALESCE(String::JoinFromList($values, " "), "");
            $search = IF(LENGTH($joined) > 0, $joined, CAST($other AS String));
        )sql";
        const TString query = fixture.Query("$search", setup, Score, ", \"and\" AS DefaultOperator");
        fixture.ExpectIds(query, {1, 5});
        fixture.ExpectIds(query, {5}, fixture.Parameters("alpha", "beta", true, 1, 3));
        fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 2, 3));
        fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "beta", true, 3, 4));
        // Empty and NULL strings, empty ranges, and reversed ranges all use the default.
        for (const auto& [lo, hi] : TVector<std::pair<ui64, ui64>>{{4, 5}, {5, 6}, {10, 20}, {1, 1}, {2, 1}}) {
            fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, lo, hi));
        }
        fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "absent", true, 20, 21));

        // Both the fulltext source and a residual predicate consume the same rowset.
        fixture.ExpectIds(fixture.Query("$search", setup, Score, ", \"and\" AS DefaultOperator",
            "Id >= ListLength($values)"), {5}, fixture.Parameters("alpha", "beta", true, 1, 3));

        const TString shared = fixture.Declarations() + setup
            + "SELECT Pattern FROM $patterns ORDER BY Pattern;"
            + fixture.Select("$search", Score, ", \"and\" AS DefaultOperator");
        const auto result = fixture.Db.ExecuteQuery(shared, NYdb::NQuery::TTxControl::NoTx(),
            fixture.Parameters("alpha", "beta", true, 1, 3)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 2);
        CompareYson(R"([[["alpha"]];[["beta"]]])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        TExpressionFixture::CheckIds(result.GetResultSet(1), {5}, shared);
    }
}

Y_UNIT_TEST_TWIN(MultipleSearchExpressions, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = true});
    const TString query = fixture.Declarations() + R"sql(
        $first = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $q);
        $second = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $hi), $other);
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE Scope = $scope AND FulltextMatch(Text, $first) AND FulltextMatch(Text, $second)
        ORDER BY Id;
    )sql";
    fixture.ExpectIds(query, {5});
    fixture.ExpectIds(query, {1, 5}, fixture.Parameters("alpha", "beta", true, 1, 1));
    fixture.ExpectIds(query, {}, fixture.Parameters("absent", "beta", true, 20, 2));

    const TString mixedEmpty = fixture.Declarations() + R"sql(
        $first = IF($choose, "", $q);
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE Scope = $scope AND FulltextMatch(Text, $first) AND FulltextMatch(Text, $other)
        ORDER BY Id;
    )sql";
    fixture.ExpectError(mixedEmpty, "Expected non-empty query");

    for (const auto& queries : TVector<TVector<TString>>{
            {"$q", "$first"}, {"$first", "$q", "$other"},
            {"$q", "$first", "$other"}, {"$q", "$other", "$first"}}) {
        TString predicates;
        for (const auto& expression : queries) {
            if (!predicates.empty()) {
                predicates += " AND ";
            }
            predicates += "FulltextMatch(Text, " + expression + ")";
        }
        const TString query = fixture.Declarations()
            + "$first = IF($choose, \"\", $q); SELECT Id FROM `/Root/Docs` VIEW fulltext_idx "
              "WHERE Scope = $scope AND " + predicates + " ORDER BY Id;";
        fixture.ExpectError(query, "Expected non-empty query");
        fixture.ExpectIds(query, queries.size() == 2 ? TVector<ui64>{1, 5} : TVector<ui64>{5},
            fixture.Parameters("alpha", "beta", false));
    }
}

Y_UNIT_TEST_QUAD(RejectsEmptyKeywordQueriesOnNgramIndexes, Compact, EdgeNgram) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = !EdgeNgram, .EdgeNgram = EdgeNgram});
    const TString setup = R"sql(
        $search = IF($choose, $q, $other);
    )sql";
    const TString single = fixture.Query("$search", setup, false, ", \"Keywords\" AS Mode");
    const TString multiple = fixture.Query("$search", setup, false, "", "FulltextMatch(Text, $other)");
    fixture.ExpectError(single, "Expected non-empty query", fixture.Parameters(""));
    fixture.ExpectError(multiple, "Expected non-empty query", fixture.Parameters(""));
}

Y_UNIT_TEST_TWIN(RejectsTermlessKeywordArgumentInConjunction, Compact) {
    TExpressionFixture fixture({.Compact = Compact});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (6ul, "   "), (7ul, "!?");
    )sql");
    const TString setup = R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
    )sql";
    const TString single = fixture.Query("$search", setup);
    const TString forward = fixture.Query("$search", setup, false, "", "FulltextMatch(Text, $q)");
    const TString reverse = fixture.Query("$q", setup, false, "", "FulltextMatch(Text, $search)");
    for (const ui64 id : {6ul, 7ul}) {
        const auto params = fixture.Parameters("alpha", "beta", true, id);
        for (const auto& query : {single, forward, reverse}) {
            fixture.ExpectError(query, "No search terms were extracted from the query", params);
        }
    }
    fixture.ExpectIds(forward, {5}, fixture.Parameters("alpha", "beta", true, 2));
    fixture.ExpectIds(reverse, {5}, fixture.Parameters("alpha", "beta", true, 2));
}

Y_UNIT_TEST_TWIN(DependentSearchExpressionsSharePrecompute, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = true});
    const TString setup = R"sql(
        $search = IF(Random(true) < 0.5, "alpha", "beta");
    )sql";
    const TVector<TString> predicates = {
        "FulltextMatch(Text, $search) AND FulltextMatch(Text, $search || \" beta\")",
        "FulltextMatch(Text, $search || \" beta\") AND FulltextMatch(Text, $search)",
    };
    for (const auto& predicate : predicates) {
        const TString query = fixture.Declarations() + setup
            + "SELECT Id, $search AS Search FROM `/Root/Docs` VIEW fulltext_idx "
              "WHERE Scope = $scope AND " + predicate + " ORDER BY Id;";
        for (ui32 iteration = 0; iteration < 32; ++iteration) {
            const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                fixture.Parameters()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());

            NYdb::TResultSetParser parser(result.GetResultSet(0));
            TVector<ui64> ids;
            TString search;
            while (parser.TryNextRow()) {
                ids.push_back(parser.ColumnParser("Id").GetUint64());
                const TString current(parser.ColumnParser("Search").GetString());
                if (search.empty()) {
                    search = current;
                }
                UNIT_ASSERT_VALUES_EQUAL(current, search);
            }
            UNIT_ASSERT_C(search == "alpha" || search == "beta", NYdb::FormatResultSetYson(result.GetResultSet(0)));
            const TVector<ui64> expected = search == "alpha" ? TVector<ui64>{5} : TVector<ui64>{2, 5};
            UNIT_ASSERT_VALUES_EQUAL_C(ids, expected, query << "\n" << NYdb::FormatResultSetYson(result.GetResultSet(0)));
        }
    }
}

Y_UNIT_TEST_TWIN(SharedVolatileDescendantsKeepQueryRootsConsistent, Compact) {
    TExpressionFixture fixture({.Compact = Compact});
    for (bool reverse : {false, true}) {
        const TString first = reverse ? "$right" : "$left";
        const TString second = reverse ? "$left" : "$right";
        const TString query = fixture.Declarations() + R"sql(
            $base = IF(Random($choose) < 0.5, $q, $other);
            $left = $base || " "u;
            $right = " "u || $base;
            SELECT Id, $left AS LeftQuery, $right AS RightQuery
            FROM `/Root/Docs` VIEW fulltext_idx WHERE
        )sql" + "FulltextMatch(Text, " + first + ") AND FulltextMatch(Text, " + second + ") ORDER BY Id;";
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                fixture.Parameters()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            NYdb::TResultSetParser parser(result.GetResultSet(0));
            TVector<ui64> ids;
            TString left;
            TString right;
            while (parser.TryNextRow()) {
                ids.push_back(parser.ColumnParser("Id").GetUint64());
                const TString currentLeft(parser.ColumnParser("LeftQuery").GetUtf8());
                const TString currentRight(parser.ColumnParser("RightQuery").GetUtf8());
                if (left.empty()) {
                    left = currentLeft;
                    right = currentRight;
                }
                UNIT_ASSERT_VALUES_EQUAL(currentLeft, left);
                UNIT_ASSERT_VALUES_EQUAL(currentRight, right);
            }
            UNIT_ASSERT_C(left == "alpha " || left == "beta ", left);
            UNIT_ASSERT_C(right == " alpha" || right == " beta", right);
            // The shared descendant is not itself a query root. Its evaluations may
            // differ, but each materialized root must agree with its own consumers.
            const TVector<ui64> expected = left == "alpha " && right == " alpha"
                ? TVector<ui64>{1, 3, 5}
                : left == "beta " && right == " beta" ? TVector<ui64>{2, 5} : TVector<ui64>{5};
            UNIT_ASSERT_VALUES_EQUAL_C(ids, expected, query);
        }
    }
}

Y_UNIT_TEST_QUAD(WildcardPostfilter, Compact, Utf8) {
    for (bool edge : {false, true}) {
        TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Prefixed = true, .Ngram = !edge, .EdgeNgram = edge});
        const TString setup = R"sql(
            $use_fixed = (SELECT COUNT(*) > 0 FROM `/Root/Docs` WHERE Id >= $lo AND Id < $hi);
            $search = IF($use_fixed, $q, $other);
        )sql";
        const TString query = fixture.Query("$search", setup, false, ", \"Wildcard\" AS Mode");
        // Id=8 has all the query trigrams in different words; the postfilter must reject it.
        fixture.ExpectIds(query, {1, 4, 5}, fixture.Parameters("%alpha%", "%beta%"));
        fixture.ExpectIds(query, {2, 5}, fixture.Parameters("%alpha%", "%beta%", true, 20, 21));
        fixture.ExpectIds(query, {}, fixture.Parameters("%absent%", "%beta%"));
        fixture.ExpectIds(query, {}, fixture.Parameters("%alpha%", "%beta%", true, 1, 2, "missing"));
        fixture.ExpectIds(query, {3}, fixture.Parameters("%alpha%", "%beta%", true, 1, 2, "p2"));
        fixture.ExpectIds(fixture.Query("CAST($q AS String) || CAST($other AS String)", "", false,
            ", \"Wildcard\" AS Mode"), {1, 4, 5}, fixture.Parameters("%alp", "ha%"));

        // LIKE shares the search-expression extraction and must keep its own postfilter.
        const TString like = fixture.Declarations() + setup + R"sql(
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE Scope = $scope AND Text LIKE $search ORDER BY Id;
        )sql";
        fixture.ExpectIds(like, {1, 4, 5}, fixture.Parameters("%alpha%", "%beta%"));
        fixture.ExpectIds(like, {2, 5}, fixture.Parameters("%alpha%", "%beta%", true, 20, 21));
        fixture.ExpectIds(query, {9}, fixture.Parameters("%альф%", "%beta%"));

        fixture.Execute(R"sql(
            UPSERT INTO `/Root/Docs` (Id, Scope, Text) VALUES
                (10ul, "p1"u, "alpha_beta"), (11ul, "p1"u, "alpha%beta");
            UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES
                (1ul, "%alpha!_beta%"), (2ul, "%alpha!%beta%");
        )sql");
        // Escaped wildcard characters must survive both pure and table-reading
        // query precomputes, including the LIKE postfilter's escape character.
        const TString escaped = fixture.Declarations() + R"sql(
            $search = IF($choose, $q, $other);
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE Scope = $scope AND Text LIKE $search ESCAPE '!' ORDER BY Id;
        )sql";
        fixture.ExpectIds(escaped, {10}, fixture.Parameters("%alpha!_beta%", "%alpha!%beta%"));
        fixture.ExpectIds(escaped, {11}, fixture.Parameters("%alpha!_beta%", "%alpha!%beta%", false));
        const TString escapedRead = fixture.Declarations() + R"sql(
            $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE Scope = $scope AND Text LIKE $search ESCAPE '!' ORDER BY Id;
        )sql";
        fixture.ExpectIds(escapedRead, {10}, false);
        fixture.ExpectIds(escapedRead, {11}, fixture.Parameters("alpha", "beta", true, 2), true);
        fixture.ExpectIds(escapedRead, {10}, fixture.Parameters("alpha", "%alpha!_beta%", true, 20), true);
    }
}

Y_UNIT_TEST_TWIN(CaseSensitiveComputedWildcard, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true, .Lowercase = false, .Empty = true});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES
            (1ul, "a"), (2ul, "A"), (3ul, "alpha"), (4ul, "ALPHA"), (5ul, "ALPHA alpha");
        UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, "%a%"), (2ul, "%alpha%");
    )sql");
    const TString setup = R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
    )sql";
    const TString query = fixture.Query("$search", setup, false, ", \"Wildcard\" AS Mode");
    fixture.ExpectIds(query, {1, 3, 5});
    fixture.ExpectIds(query, {3, 5}, fixture.Parameters("alpha", "beta", true, 2));

    const TString residual = fixture.Query("$q", setup, false, "", "FulltextMatch(Text, $search, \"Wildcard\" AS Mode)");
    fixture.ExpectIds(residual, {5}, fixture.Parameters("ALPHA"));
}

Y_UNIT_TEST_TWIN(RejectsComputedWildcardWithoutNgram, Compact) {
    TExpressionFixture fixture({.Compact = Compact});
    fixture.Execute(R"sql(UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, "%alpha%");)sql");
    const TString setup = R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
    )sql";
    fixture.ExpectIds(fixture.Query("$search", setup, false, ", \"Keywords\" AS Mode"), {1, 3, 5});
    fixture.ExpectError(fixture.Query("$search", setup, false, ", \"Wildcard\" AS Mode"), "requires an n-gram index");
}

Y_UNIT_TEST_QUAD(CachedWildcardPrecomputeSwitchesBetweenIndexAndScan, Compact, Utf8) {
    const TString postingTable = TStringBuilder() << "/Root/Docs/fulltext_idx/" << NTableIndex::ImplTable;
    for (bool edge : {false, true}) {
        TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Prefixed = true, .Ngram = !edge, .EdgeNgram = edge});
        const TString query = fixture.Query("$search", R"sql(
            $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
        )sql", false, ", \"Wildcard\" AS Mode");
        // Mirror the literal/parameter fallback cases with a table-reading precompute.
        // Reusing the plan must not retain either a previous pattern or its scan mode.
        const TVector<std::pair<TString, TVector<ui64>>> cases = {
            {"alpha", {1}},
            {"%alpha%", {1, 4, 5}},
            {"%a%", {1, 2, 4, 5, 8}},
            {"%", {1, 2, 4, 5, 6, 8, 9}},
            {"", {6}},
            {"%альф%", {9}},
            {"_eta", {2}},
            {"%absent%", {}},
            {"%alpha%", {1, 4, 5}},
            {"alpha", {1}},
        };
        const auto params = fixture.Parameters();
        const auto run = [&](const TVector<ui64>& expected, bool fromCache) {
            return fixture.ExpectResult(query, expected, params, fromCache, NYdb::NQuery::EStatsMode::Full);
        };
        bool first = true;
        for (const auto& [pattern, expected] : cases) {
            fixture.Execute(Sprintf("UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, \"%s\");", pattern.c_str()));
            const auto result = run(expected, !first);
            if (first) {
                const auto queryPlan = result.GetStats()->GetPlan();
                UNIT_ASSERT(queryPlan);
                NJson::TJsonValue plan;
                NJson::ReadJsonTree(*queryPlan, &plan, true);
                const auto indexRead = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
                UNIT_ASSERT_VALUES_EQUAL_C(indexRead["Index"].GetStringSafe(), "fulltext_idx", *queryPlan);
                const auto fallback = FindPlanNodeByKv(plan, "IndexSelectionInfo",
                    "fulltext_idx: fallback when analyzer extracts no search terms");
                UNIT_ASSERT_VALUES_EQUAL_C(fallback["Name"].GetStringSafe(), "TableFullScan", *queryPlan);
            }
            if (pattern == "alpha") {
                // The index looks up four candidates in p1, of which only one matches exactly.
                AssertTableStats(result, "/Root/Docs", {.ExpectedReads = 4});
                const auto& stats = NYdb::TProtoAccessor::GetProto(*result.GetStats());
                ui64 postingReads = 0;
                for (const auto& phase : stats.query_phases()) {
                    for (const auto& access : phase.table_access()) {
                        if (access.name() == postingTable) {
                            postingReads += access.reads().rows();
                        }
                    }
                }
                UNIT_ASSERT_GT(postingReads, 0);
            } else if (pattern == "%a%") {
                // Scope is outside the primary key, so the fallback reads all nine rows.
                AssertTableStats(result, "/Root/Docs", {.ExpectedReads = 9});
                AssertTableStats(result, postingTable, {.ExpectedReads = 0});
            }
            first = false;
        }
        fixture.Execute("DELETE FROM `/Root/Patterns` WHERE Id = 1ul;");
        run({2}, true);
        fixture.Execute("UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, NULL);");
        run({2}, true);
    }
}

Y_UNIT_TEST_QUAD(ImplicitStringPredicates, Compact, Utf8) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Prefixed = true, .Ngram = true});
    const TString setup = R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
    )sql";
    const TVector<std::pair<TString, TVector<ui64>>> cases = {
        {"StartsWith(Text, $search)", {1, 4, 5}},
        {"EndsWith(Text, $search)", {1}},
        {"YQL::StringContains(Text, $search)", {1, 4, 5}},
        {"Text = $search", {1}},
    };
    for (const auto& [predicate, expected] : cases) {
        const TString query = fixture.Declarations() + setup
            + "SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE Scope = $scope AND " + predicate + " ORDER BY Id;";
        fixture.ExpectIds(query, expected);
        fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "absent", true, 20));
    }
}

Y_UNIT_TEST_QUAD(ScoreExpressions, Compact, Utf8) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Relevance = true});
    const TString expected = fixture.ExpectIds(fixture.Query("\"alpha\"", "", true), {1, 3, 5});
    for (const TString& expression : {TString("IF($choose, $q, $other)"), TString("COALESCE($search, $other)")}) {
        const TString setup = "$search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);";
        const TString actual = fixture.ExpectIds(fixture.Query(expression, setup, true), {1, 3, 5});
        CompareYson(expected, actual);
    }
    const TString query = fixture.Query("IF($use_fixed, $q, $other)", R"sql(
        $use_fixed = (SELECT COUNT(*) > 0 FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi);
    )sql", true);
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 20, 21));
    fixture.ExpectIds(query, {}, fixture.Parameters("absent"));
    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "absent", true, 20, 21));
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)", "", true,
        ", 0.75f AS B, 1.2 AS K1, \"or\" AS DefaultOperator, \"1\" AS MinimumShouldMatch"), {1, 3, 5});
}

Y_UNIT_TEST_QUAD(ScoreOptionsFollowComputedQuery, Compact, Utf8) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Relevance = true});
    const TString declarations = R"sql(
        DECLARE $value AS String;
        DECLARE $b AS Double;
        DECLARE $k1 AS Double;
    )sql";
    const TVector<TString> expressions = {
        "$value",
        "String::AsciiToLower($value)",
        "COALESCE(CAST((SELECT Pattern FROM `/Root/Patterns` WHERE Id = 1ul) AS String), $value)",
    };
    const TVector<std::pair<double, double>> factors = {{0.2, 0.5}, {0.8, 0.5}, {0.8, 2.0}};
    TString previous;
    for (ui32 index = 0; index < factors.size(); ++index) {
        const auto [b, k1] = factors[index];
        const auto params = NYdb::TParamsBuilder()
            .AddParam("$value").String("alpha").Build()
            .AddParam("$b").Double(b).Build()
            .AddParam("$k1").Double(k1).Build()
            .Build();
        const TString literal = fixture.ExpectIds(declarations + fixture.Select("\"alpha\"", true,
            Sprintf(", %.1f AS B, %.1f AS K1", b, k1)), {1, 3, 5}, params);
        // Change one factor at a time: comparing only matching IDs would miss
        // ignored score options or values retained by a cached source.
        UNIT_ASSERT_C(previous.empty() || previous != literal, literal);
        previous = literal;
        for (const auto& expression : expressions) {
            const TString query = declarations + fixture.Select(expression, true, ", $b AS B, $k1 AS K1");
            CompareYson(literal, fixture.ExpectIds(query, {1, 3, 5}, params, index != 0), query);
        }
    }
}

Y_UNIT_TEST_QUAD(RelevanceOrderingWithComputedQueries, Compact, Utf8) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = Utf8, .Relevance = true});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES
            (1ul, "alpha alpha filler"), (2ul, "beta beta filler"),
            (3ul, "alpha alpha alpha"), (5ul, "alpha beta filler");
    )sql");
    // Equal document lengths and distinct term frequencies give the strict
    // orders alpha: 3,1,5 and beta: 2,5.
    const auto query = [&](const TString& expression, const TString& predicate = "") {
        const TString score = "FulltextScore(Text, " + expression + ", 0.5 AS B)";
        return fixture.Declarations() + R"sql(
            $search = IF($choose, $q, $other);
        )sql" + "SELECT Id, " + score + " AS Score FROM `/Root/Docs` VIEW fulltext_idx WHERE "
            + (predicate.empty() ? score + " > 0" : "0 < " + score + " AND (" + predicate + ")")
            + " ORDER BY Score DESC;";
    };
    const TVector<TString> expressions = {
        "$q", "$search", "COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other)",
    };
    for (const auto& [term, id] : TVector<std::pair<TString, ui64>>{{"alpha", 1}, {"beta", 2}, {"absent", 3}}) {
        const auto params = fixture.Parameters(term, "absent", true, id);
        const TVector<ui64> expected = term == "alpha" ? TVector<ui64>{3, 1, 5}
            : term == "beta" ? TVector<ui64>{2, 5} : TVector<ui64>{};
        const TString literal = fixture.ExpectIds(query("\"" + term + "\""), expected, params);
        for (const auto& expression : expressions) {
            CompareYson(literal, fixture.ExpectIds(query(expression), expected, params));
        }
    }
    fixture.ExpectIds(query("$search"), {2, 5}, fixture.Parameters("alpha", "beta", false));
    for (const auto& [predicate, expected] : TVector<std::pair<TString, TVector<ui64>>>{
            {"Id = 1ul", {1}}, {"Id = 3ul", {3}}, {"Id >= 2ul AND Id < 6ul", {3, 5}},
            {"Id >= 6ul AND Id < 2ul", {}}, {"Id >= CAST(LENGTH($search) AS Uint64)", {5}}}) {
        fixture.ExpectIds(query("$search", predicate), expected);
    }
}

Y_UNIT_TEST_QUAD(ExplicitPredicateKeepsStringFilters, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true, .Relevance = Score});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES (10ul, "beta alpha");
    )sql");
    const TVector<std::pair<TString, TVector<ui64>>> filters = {
        {"Text = IF($choose, $q, $other)", {1, 3}},
        {"StartsWith(Text, IF($choose, $q, $other))", {1, 3, 4, 5}},
        {"EndsWith(Text, IF($choose, $q, $other))", {1, 3, 10}},
        {"Text LIKE IF($choose, $q, $other)", {1, 3}},
    };
    for (const auto& [filter, expected] : filters) {
        fixture.ExpectIds(fixture.Query("$q", "", Score, "", filter), expected);
        fixture.ExpectIds(fixture.Query("$q", "", Score, "", filter), {},
            fixture.Parameters("alpha", "absent", false));
    }
}

Y_UNIT_TEST_TWIN(DiscardedPatternDoesNotRunForEmptyInput, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true});
    const TString declarations = R"sql(
        DECLARE $q AS Utf8;
        DECLARE $suffix AS Utf8?;
        DECLARE $choose AS Bool;
    )sql";
    const auto parameters = [](const TString& q, std::optional<std::string> suffix, bool choose = true) {
        return NYdb::TParamsBuilder()
            .AddParam("$q").Utf8(q).Build()
            .AddParam("$suffix").OptionalUtf8(suffix).Build()
            .AddParam("$choose").Bool(choose).Build()
            .Build();
    };
    for (const TString& predicate : {
            TString("StartsWith(Text, Unwrap($suffix))"),
            TString("Text = Unwrap($suffix)")}) {
        const TString query = declarations + R"sql(
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE FulltextMatch(Text, $q) AND
        )sql" + predicate + " ORDER BY Id;";
        fixture.ExpectIds(query, {}, parameters("absent", std::nullopt));
        fixture.ExpectError(query, "Failed to unwrap empty optional", parameters("alpha", std::nullopt),
            NYdb::EStatus::PRECONDITION_FAILED);
        fixture.ExpectIds(query, predicate.StartsWith("StartsWith") ? TVector<ui64>{1, 3, 4, 5} : TVector<ui64>{1, 3},
            parameters("alpha", std::string("alpha")));
    }

    for (const TString& search : {
            TString("IF($choose, $q, $p)"),
            TString("COALESCE(ListHead(ListReplicate($p, IF($choose, 0ul, 1ul))), $q)")}) {
        const TString query = declarations + Sprintf(R"sql(
            $p = Unwrap($suffix);
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE FulltextMatch(Text, %s) AND StartsWith(Text, $p)
            ORDER BY Id;
        )sql", search.c_str());
        fixture.ExpectIds(query, {}, parameters("absent", std::nullopt));
        fixture.ExpectError(query, "Failed to unwrap empty optional", parameters("absent", std::nullopt, false),
            NYdb::EStatus::PRECONDITION_FAILED);
    }
}

Y_UNIT_TEST_TWIN(WildcardDoesNotEvaluateFailingResidualWithoutCandidates, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true});
    const TString setup = R"sql(
        DECLARE $pattern AS Utf8;
        DECLARE $seed AS Uint64;
        DECLARE $missingA AS Utf8?;
        DECLARE $missingB AS Utf8?;
        $prefix = Unwrap(IF(Random($seed) < 0.5, $missingA, $missingB));
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE
    )sql";
    const auto parameters = [](const TString& pattern) {
        return NYdb::TParamsBuilder()
            .AddParam("$pattern").Utf8(pattern).Build()
            .AddParam("$seed").Uint64(1).Build()
            .AddParam("$missingA").OptionalUtf8(std::nullopt).Build()
            .AddParam("$missingB").OptionalUtf8(std::nullopt).Build()
            .Build();
    };
    const TString wildcard = "FulltextMatch(Text, $pattern, \"Wildcard\" AS Mode)";
    const TString residual = "StartsWith(Text, $prefix)";
    for (bool reverse : {false, true}) {
        const TString query = setup + (reverse ? residual + " AND " + wildcard : wildcard + " AND " + residual)
            + " ORDER BY Id;";
        fixture.ExpectIds(query, {}, parameters("%zzzzzz%"));
        fixture.ExpectError(query, "Failed to unwrap empty optional", parameters("%alpha%"),
            NYdb::EStatus::PRECONDITION_FAILED);
    }
}

Y_UNIT_TEST_TWIN(WildcardUsesComputedPrefixForIndexRead, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = false, .Ngram = true, .Empty = true});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES
            (1ul, "alpha"), (2ul, "bravo"), (3ul, "charlie"), (4ul, "delta");
    )sql");
    for (const auto& [pattern, value] : TVector<std::pair<TString, TString>>{
            {"$q || \"pha\"", "al"},
            {"String::AsciiToLower($q)", "ALPHA"},
            {"String::Strip($q)", "  alpha  "},
        }) {
        const TString query = fixture.Query("$other", "", false, ", \"Wildcard\" AS Mode",
            "StartsWith(Text, " + pattern + ")");
        const auto result = fixture.ExpectResult(query, {1}, fixture.Parameters(value, "%"),
            std::nullopt, NYdb::NQuery::EStatsMode::Full);
        AssertTableStats(result, "/Root/Docs", {.ExpectedReads = 1});
    }

    const TString query = R"sql(
        DECLARE $prefix AS String;
        DECLARE $suffix AS String?;
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE FulltextMatch(Text, "%", "Wildcard" AS Mode)
            AND StartsWith(Text, String::Strip($prefix))
            AND EndsWith(Text, String::Strip(Unwrap($suffix)));
    )sql";
    const auto params = [](const TString& prefix, std::optional<std::string> suffix = std::nullopt) {
        return NYdb::TParamsBuilder()
            .AddParam("$prefix").String(prefix).Build()
            .AddParam("$suffix").OptionalString(suffix).Build()
            .Build();
    };
    fixture.ExpectIds(query, {}, params(" absent "));
    fixture.ExpectError(query, "Failed to unwrap empty optional", params(" alpha "),
        NYdb::EStatus::PRECONDITION_FAILED);
    fixture.ExpectIds(query, {}, params(" alpha ", " avo "));
    fixture.ExpectIds(query, {1}, params(" alpha ", " pha "));
}

Y_UNIT_TEST_TWIN(ComputedOnlyPatternsPreserveIndexReads, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = false, .Ngram = true, .Empty = true});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES
            (1ul, "alpha beta"), (2ul, "bravo"), (3ul, "charlie"), (4ul, "delta");
    )sql");
    const TString query = R"sql(
        DECLARE $choose AS Bool;
        DECLARE $suffix AS String;
        DECLARE $length AS Uint32;
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE StartsWith(Text, IF($choose, "a", "b"))
            AND EndsWith(Text, SUBSTRING($suffix, 0u, $length));
    )sql";
    const auto params = NYdb::TParamsBuilder()
        .AddParam("$choose").Bool(true).Build()
        .AddParam("$suffix").String("beta").Build()
        .AddParam("$length").Uint32(4).Build()
        .Build();
    const auto result = fixture.ExpectResult(query, {1}, params, std::nullopt, NYdb::NQuery::EStatsMode::Full);
    AssertTableStats(result, "/Root/Docs", {.ExpectedReads = 1});
}

Y_UNIT_TEST_QUAD(ImplicitPatternDoesNotEvaluateFailingResidualWithoutCandidates, Compact, Ngram) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = Ngram});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES (10ul, "alpha gamma");
    )sql");
    const TString setup = R"sql(
        DECLARE $prefix AS Utf8;
        DECLARE $suffixA AS Utf8?;
        DECLARE $suffixB AS Utf8?;
        $suffix = Unwrap(IF(Random(1) < 0.5, $suffixA, $suffixB));
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE
    )sql";
    const auto parameters = [](const TString& prefix, std::optional<std::string> suffix = std::nullopt) {
        return NYdb::TParamsBuilder()
            .AddParam("$prefix").Utf8(prefix).Build()
            .AddParam("$suffixA").OptionalUtf8(suffix).Build()
            .AddParam("$suffixB").OptionalUtf8(suffix).Build()
            .Build();
    };
    for (bool reverse : {false, true}) {
        const auto query = [&](const TString& prefix) {
            const TString driver = "StartsWith(Text, " + prefix + ")";
            const TString residual = "EndsWith(Text, $suffix)";
            return setup + (reverse ? residual + " AND " + driver : driver + " AND " + residual) + " ORDER BY Id;";
        };
        const TString missing = Ngram ? "\"zzzzzz\"u" : "\"nevermatches \"u";
        const TString present = Ngram ? "\"alpha\"u" : "\"alpha \"u";
        fixture.ExpectIds(query(missing), {}, parameters("zzzzzz"));
        fixture.ExpectError(query(present), "Failed to unwrap empty optional", parameters("alpha"),
            NYdb::EStatus::PRECONDITION_FAILED);
        fixture.ExpectIds(query(present), {5}, parameters("alpha", "beta"));

        const TString parameterized = query("$prefix");
        const TString hitPrefix = Ngram ? "alpha" : "alpha ";
        fixture.ExpectIds(parameterized, {}, parameters(Ngram ? "zzzzzz" : "nevermatches "));
        fixture.ExpectError(parameterized, "Failed to unwrap empty optional", parameters(hitPrefix),
            NYdb::EStatus::PRECONDITION_FAILED);
        fixture.ExpectIds(parameterized, {5}, parameters(hitPrefix, "beta"));
        if (Ngram) {
            fixture.ExpectIds(parameterized, {5}, parameters("a", "beta"));

            const TString computed = query(R"sql($prefix || "pha"u)sql");
            fixture.ExpectIds(computed, {}, parameters("zzzzzz"));
            fixture.ExpectError(computed, "Failed to unwrap empty optional", parameters("al"),
                NYdb::EStatus::PRECONDITION_FAILED);
            fixture.ExpectIds(computed, {5}, parameters("al", "beta"));
        }
    }
}

Y_UNIT_TEST_TWIN(ImplicitPatternsPreserveNonNgramSearchTerms, Compact) {
    TExpressionFixture fixture({.Compact = Compact});
    // The prefix supplies no whole tokens. The computed suffix supplies "beta".
    for (const char* prefix : {"$q", "\"alpha\"u"}) {
        const TString query = fixture.Declarations() + Sprintf(R"sql(
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE StartsWith(Text, %s) AND EndsWith(Text, IF($choose, $other, $q))
            ORDER BY Id;
        )sql", prefix);
        fixture.ExpectIds(query, {5}, fixture.Parameters("alpha", " beta"));
    }

    const TString declarations = R"sql(
        DECLARE $prefix AS Utf8;
        DECLARE $suffix AS Utf8?;
    )sql";
    const auto params = NYdb::TParamsBuilder()
        .AddParam("$prefix").Utf8("alpha").Build()
        .AddParam("$suffix").OptionalUtf8(std::string(" beta")).Build()
        .Build();
    for (const char* prefix : {"$prefix", "\"alpha\"u"}) {
        const TString query = declarations + Sprintf(R"sql(
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE StartsWith(Text, %s) AND EndsWith(Text, Unwrap($suffix))
            ORDER BY Id;
        )sql", prefix);
        fixture.ExpectIds(query, {5}, params);
    }
}

Y_UNIT_TEST_TWIN(DiscardedWildcardKeepsPostfilter, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true});
    for (bool reverse : {false, true}) {
        const TString match = "FulltextMatch(Text, $q)";
        const TString wildcard = "FulltextMatch(Text, $pattern, \"Wildcard\" AS Mode)";
        const TString query = fixture.Declarations() + R"sql(
            $pattern = IF($choose, $other, $q);
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE
        )sql" + (reverse ? wildcard + " AND " + match : match + " AND " + wildcard) + " ORDER BY Id;";
        fixture.ExpectIds(query, {1, 3}, fixture.Parameters("alpha", "alpha"));
        fixture.ExpectIds(query, {5}, fixture.Parameters("alpha", "%beta%"));
        fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "%absent%"));
    }
}

Y_UNIT_TEST_TWIN(DiscardedPatternSharesNestedSourceQuery, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true});
    for (bool reverse : {false, true}) {
        const TString match = "FulltextMatch(Text, $search || \" beta\"u)";
        const TString residual = "StartsWith(Text, $search)";
        const TString query = fixture.Declarations() + R"sql(
            $search = IF(Random($choose) < 0.5, $q, $other);
            SELECT Id, $search AS Search FROM `/Root/Docs` VIEW fulltext_idx WHERE
        )sql" + (reverse ? residual + " AND " + match : match + " AND " + residual) + " ORDER BY Id;";
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                fixture.Parameters()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSet(0).RowsCount(), 1,
                NYdb::FormatResultSetYson(result.GetResultSet(0)));
            NYdb::TResultSetParser parser(result.GetResultSet(0));
            UNIT_ASSERT(parser.TryNextRow());
            const TString search(parser.ColumnParser("Search").GetUtf8());
            UNIT_ASSERT_C(search == "alpha" || search == "beta", search);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Id").GetUint64(), search == "alpha" ? 5ul : 2ul);
        }
    }
}

Y_UNIT_TEST_QUAD(DiscardedPatternSharesEagerScalarInput, Compact, Udf) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = false, .Ngram = true, .Empty = true});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES
            (1ul, "alpha"), (2ul, "bravo"), (3ul, "first alpha"), (4ul, "first bravo");
    )sql");
    const auto params = NYdb::TParamsBuilder().AddParam("$length").Uint32(5).Build().Build();
    const TString match = Udf ? "FulltextMatch(Text, String::AsciiToLower($search))"
        : "FulltextMatch(Text, SUBSTRING($search, 0u, $length))";
    const TString residual = "StartsWith(Text, $search)";
    for (bool reverse : {false, true}) {
        const TString query = R"sql(
            DECLARE $length AS Uint32;
            $search = IF(Random(1) < 0.5, "alpha", "bravo");
            SELECT Id, $search AS Search FROM `/Root/Docs` VIEW fulltext_idx WHERE
        )sql" + (reverse ? residual + " AND " + match : match + " AND " + residual) + ";";
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            const auto& rows = result.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL_C(rows.RowsCount(), 1, NYdb::FormatResultSetYson(rows));
            NYdb::TResultSetParser parser(rows);
            UNIT_ASSERT(parser.TryNextRow());
            const TString search(parser.ColumnParser("Search").GetString());
            UNIT_ASSERT_C(search == "alpha" || search == "bravo", search);
            UNIT_ASSERT_VALUES_EQUAL(parser.ColumnParser("Id").GetUint64(), search == "alpha" ? 1ul : 2ul);
        }
    }
}

Y_UNIT_TEST_TWIN(DiscardedPatternSharesIfConditionOperand, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = false, .Ngram = true, .Empty = true});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text, OtherText) VALUES
            (1ul, "alpha", "alpha"), (2ul, "bravo", "bravo"),
            (3ul, "first alpha", "other"), (4ul, "first bravo", "other");
    )sql");
    const auto params = NYdb::TParamsBuilder().AddParam("$bravo").String("bravo").Build().Build();
    for (const auto& [comparison, residual] : TVector<std::pair<TString, TString>>{
            {"$search = $bravo", "StartsWith(Text, $search)"},
            {"$search >= $bravo", "StartsWith(Text, $search)"},
            {"$search = $bravo", "OtherText = $search"},
        }) {
        const TString query = Sprintf(R"sql(
            DECLARE $bravo AS String;
            $search = IF(Random(1) < 0.5, "alpha", "bravo");
            $keyword = IF(%s, "bravo", "alpha");
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE FulltextMatch(Text, $keyword) AND %s;
        )sql", comparison.c_str(), residual.c_str());
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            const auto& rows = result.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL_C(rows.RowsCount(), 1, query << "\n" << NYdb::FormatResultSetYson(rows));
            NYdb::TResultSetParser parser(rows);
            UNIT_ASSERT(parser.TryNextRow());
            const ui64 id = parser.ColumnParser("Id").GetUint64();
            UNIT_ASSERT_C(id == 1 || id == 2, id);
        }
    }
}

Y_UNIT_TEST_TWIN(VolatileFulltextQueryIsSharedWithPagination, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Empty = true});
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Text) VALUES
            (1ul, "alpha one"), (2ul, "alpha two"), (3ul, "alpha three"),
            (4ul, "bravo one"), (5ul, "bravo two"), (6ul, "bravo three");
    )sql");
    const TString select = R"sql(
        $search = IF(Random(1) < 0.5, "alpha"u, "bravo"u);
        SELECT Id, $search AS Search FROM `/Root/Docs` VIEW fulltext_idx
        WHERE FulltextMatch(Text, $search) ORDER BY Id
    )sql";
    for (bool offset : {false, true}) {
        const TString query = select + (offset
            ? "LIMIT 1 OFFSET IF($search = \"alpha\"u, 0ul, 2ul);"
            : "LIMIT IF($search = \"alpha\"u, 1ul, 3ul);");
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            const auto& rows = result.GetResultSet(0);
            UNIT_ASSERT_C(rows.RowsCount(), query);
            NYdb::TResultSetParser parser(rows);
            TVector<ui64> ids;
            TString search;
            while (parser.TryNextRow()) {
                ids.push_back(parser.ColumnParser("Id").GetUint64());
                const TString current(parser.ColumnParser("Search").GetUtf8());
                if (search.empty()) {
                    search = current;
                }
                UNIT_ASSERT_VALUES_EQUAL(current, search);
            }
            UNIT_ASSERT_C(search == "alpha" || search == "bravo", search);
            const TVector<ui64> expected = search == "alpha"
                ? TVector<ui64>{1}
                : (offset ? TVector<ui64>{6} : TVector<ui64>{4, 5, 6});
            UNIT_ASSERT_VALUES_EQUAL_C(ids, expected, query << "\n" << NYdb::FormatResultSetYson(rows));
        }
    }
}

Y_UNIT_TEST_TWIN(DiscardedPatternStaysLazyUnderScalarCall, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Utf8 = false, .Ngram = true});
    const TString select = R"sql(
        DECLARE $choose AS Bool;
        DECLARE $missing AS String?;
        $pattern = Unwrap($missing);
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE
    )sql";
    const auto params = [](bool choose) {
        return NYdb::TParamsBuilder()
            .AddParam("$choose").Bool(choose).Build()
            .AddParam("$missing").OptionalString(std::nullopt).Build()
            .Build();
    };
    for (const TString& keyword : {
            TString(R"sql(String::AsciiToLower(IF($choose, "absent", $pattern)))sql"),
            TString(R"sql(IF(IF($choose, true, $pattern = "absent"), "absent", "alpha"))sql")}) {
        const TString query = select + "FulltextMatch(Text, " + keyword + ") AND StartsWith(Text, $pattern);";
        fixture.ExpectIds(query, {}, params(true));
        fixture.ExpectError(query, "Failed to unwrap empty optional", params(false), NYdb::EStatus::PRECONDITION_FAILED);
    }
}

Y_UNIT_TEST(CompactRelevanceViewPrimaryKeyOnlyRead) {
    TExpressionFixture fixture({.Compact = true, .Relevance = true});
    fixture.ExpectIds("SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE Id = 1ul;", {1});
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)", "", false, "", "Id = 1ul"), {1});
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)", "", true, "", "Id = 1ul"), {1});
}

Y_UNIT_TEST(CompactRelevanceViewPrimaryKeyInequality) {
    TExpressionFixture fixture({.Compact = true, .Empty = true});
    fixture.Execute(R"sql(
        CREATE TABLE `/Root/SignedDocs` (
            Id Int64 NOT NULL,
            Text Utf8,
            PRIMARY KEY (Id),
            INDEX fulltext_idx GLOBAL USING fulltext_relevance ON (Text)
            WITH (tokenizer=standard)
        );
    )sql");
    fixture.Execute(R"sql(
        UPSERT INTO `/Root/SignedDocs` (Id, Text) VALUES
            (-1l, "alpha"), (0l, "alpha"), (1l, "alpha"), (2l, "beta");
    )sql");
    for (const TString& inequality : {TString("Id > 0l"), TString("0l < Id")}) {
        const TString query = "SELECT Id FROM `/Root/SignedDocs` VIEW fulltext_idx WHERE " + inequality
            + " AND FulltextMatch(Text, \"alpha\") ORDER BY Id;";
        const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, query << "\n" << result.GetIssues().ToString());
        CompareYson("[[1]]", NYdb::FormatResultSetYson(result.GetResultSet(0)), query);
    }
}

Y_UNIT_TEST_TWIN(OptionalImplicitQueryPreservesResultType, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .NotNull = true, .Ngram = true});
    for (const TString& predicate : {TString("Text = $search"), TString("StartsWith(Text, $search)")}) {
        const TString prefix = fixture.Declarations()
            + "$search = Just($q); SELECT Id, $search AS Search FROM `/Root/Docs` VIEW ";
        const auto run = [&](const TString& view) {
            return fixture.Db.ExecuteQuery(prefix + view + " WHERE " + predicate + " ORDER BY Id;",
                NYdb::NQuery::TTxControl::NoTx(), fixture.Parameters()).ExtractValueSync();
        };
        const auto control = run("PRIMARY KEY");
        UNIT_ASSERT_VALUES_EQUAL_C(control.GetStatus(), NYdb::EStatus::SUCCESS, control.GetIssues().ToString());
        const auto indexed = run("fulltext_idx");
        UNIT_ASSERT_VALUES_EQUAL_C(indexed.GetStatus(), NYdb::EStatus::SUCCESS, indexed.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(indexed.GetResultSet(0).GetColumnsMeta()[1].Type.ToString(),
            control.GetResultSet(0).GetColumnsMeta()[1].Type.ToString(), predicate);
        CompareYson(NYdb::FormatResultSetYson(control.GetResultSet(0)),
            NYdb::FormatResultSetYson(indexed.GetResultSet(0)), predicate);
    }
}

Y_UNIT_TEST_TWIN(WildcardExpressionEvaluatedOnce, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true});
    const TString setup = R"sql(
        $search = IF(Random($choose) < 0.5, $q, $other);
    )sql";
    for (const TString& predicate : {TString("FulltextMatch(Text, $search, \"Wildcard\" AS Mode)"),
            TString("Text LIKE $search")}) {
        const TString query = fixture.Declarations() + setup
            + "SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE " + predicate + " ORDER BY Id;";
        for (ui32 iteration = 0; iteration < 16; ++iteration) {
            const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                fixture.Parameters()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
            NYdb::TResultSetParser parser(result.GetResultSet(0));
            TVector<ui64> ids;
            while (parser.TryNextRow()) {
                ids.push_back(parser.ColumnParser("Id").GetUint64());
            }
            // Either scalar value must be used consistently by the index and the postfilter.
            UNIT_ASSERT_C(ids == TVector<ui64>({1, 3}) || ids == TVector<ui64>({2}),
                query << "\n" << NYdb::FormatResultSetYson(result.GetResultSet(0)));
        }
    }
}

Y_UNIT_TEST_QUAD(ColumnNullability, Utf8, NotNull) {
    TExpressionFixture fixture({.Utf8 = Utf8, .NotNull = NotNull});
    fixture.ExpectIds(fixture.Query("IF($choose, CAST($q AS String), CAST($other AS String))"), {1, 3, 5});
    fixture.ExpectIds(fixture.Query("COALESCE(IF($choose, CAST($q AS Utf8), CAST($other AS Utf8)), \"\"u)"), {1, 3, 5});
}

Y_UNIT_TEST_TWIN(FallbackBoundsUseSharedExpression, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Ngram = true});
    const TString query = fixture.Declarations() + R"sql(
        $search = IF(Random($choose) < 0.5, "%", "%a%");
        SELECT Id, $search AS Search FROM `/Root/Docs` VIEW fulltext_idx
        WHERE Text LIKE $search AND Id >= CAST(LENGTH($search) AS Uint64)
        ORDER BY Id;
    )sql";
    // Neither pattern yields a two-character ngram: both must use the fallback scan.
    // Its PK bounds, residual predicate, and projection must use the same random value.
    for (ui32 iteration = 0; iteration < 32; ++iteration) {
        const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            fixture.Parameters()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        TVector<ui64> ids;
        TString search;
        while (parser.TryNextRow()) {
            ids.push_back(parser.ColumnParser("Id").GetUint64());
            const TString current(parser.ColumnParser("Search").GetString());
            if (search.empty()) {
                search = current;
            }
            UNIT_ASSERT_VALUES_EQUAL(current, search);
        }
        UNIT_ASSERT_C(search == "%" || search == "%a%", search);
        const TVector<ui64> expected = search == "%"
            ? TVector<ui64>{1, 2, 3, 4, 5, 6, 8, 9}
            : TVector<ui64>{3, 4, 5, 8};
        UNIT_ASSERT_VALUES_EQUAL_C(ids, expected, search);
    }
}

Y_UNIT_TEST_QUAD(EmptyTable, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score, .Empty = true});
    const TString query = fixture.Query("IF($use_fixed, $q, $other)", R"sql(
        $use_fixed = (SELECT COUNT(*) > 0 FROM `/Root/Patterns` WHERE Id >= $lo AND Id < $hi);
    )sql", Score);
    fixture.ExpectIds(query, {});
    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "beta", true, 20, 21));
}

Y_UNIT_TEST_QUAD(EmptySearchExpression, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = Score});
    const TString query = fixture.Query("IF($choose, $q, $other)", "", Score);
    UNIT_ASSERT_VALUES_EQUAL(fixture.ExpectError(query, "Expected non-empty query", fixture.Parameters("")),
        NYdb::EStatus::BAD_REQUEST);
    UNIT_ASSERT_VALUES_EQUAL(fixture.ExpectError(query, "No search terms were extracted", fixture.Parameters("   ")),
        NYdb::EStatus::BAD_REQUEST);
    const TString fromRead = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
    )sql", Score);
    UNIT_ASSERT_VALUES_EQUAL(fixture.ExpectError(fromRead, "Expected non-empty query", fixture.Parameters("alpha", "beta", true, 4)),
        NYdb::EStatus::BAD_REQUEST);
    UNIT_ASSERT_VALUES_EQUAL(fixture.ExpectError(fromRead, "Expected non-empty query", fixture.Parameters("alpha", "", true, 20)),
        NYdb::EStatus::BAD_REQUEST);
}

Y_UNIT_TEST_QUAD(CachedQueriesObserveParametersAndReads, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    const TString query = fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
    )sql", Score);
    fixture.ExpectIds(query, {1, 5}, false);
    fixture.ExpectIds(query, {2, 5}, fixture.Parameters("alpha", "beta", true, 2), true);
    fixture.ExpectIds(query, {1, 5}, true);
    fixture.Execute(R"sql(UPSERT INTO `/Root/Patterns` (Id, Pattern) VALUES (1ul, "beta");)sql");
    fixture.ExpectIds(query, {2, 5}, true);
    fixture.Execute(R"sql(DELETE FROM `/Root/Patterns` WHERE Id = 1ul;)sql");
    fixture.ExpectIds(query, {}, fixture.Parameters("alpha", "absent"), true);
    fixture.ExpectIds(query, {1, 5}, fixture.Parameters("beta", "alpha"), true);

    const TString pureQuery = fixture.Query("IF($choose, $q, $other)", "", Score);
    fixture.ExpectIds(pureQuery, {1, 5}, false);
    fixture.ExpectIds(pureQuery, {2, 5}, fixture.Parameters("alpha", "beta", false), true);
    fixture.ExpectIds(pureQuery, {}, fixture.Parameters("absent"), true);
    fixture.ExpectIds(pureQuery, {1, 5}, true);
    fixture.ExpectError(pureQuery, "Expected non-empty query", fixture.Parameters(""));
    fixture.ExpectIds(pureQuery, {2, 5}, fixture.Parameters("beta"), true);
}

Y_UNIT_TEST_QUAD(SharedReadAndMultipleResults, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Prefixed = Compact || !Score, .FilterScope = true, .Relevance = Score});
    const TString query = fixture.Declarations() + R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
        SELECT $search AS Pattern;
    )sql" + fixture.Select("$search", Score) + fixture.Select("$search", Score, "", "Id = 1ul");
    const auto settings = NYdb::NQuery::TExecuteQuerySettings().StatsMode(NYdb::NQuery::EStatsMode::Full);
    const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
        fixture.Parameters(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 3);
    CompareYson(R"([["alpha"]])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    TExpressionFixture::CheckIds(result.GetResultSet(1), {1, 5}, query);
    TExpressionFixture::CheckIds(result.GetResultSet(2), {1}, query);
    // Stable values alone cannot expose duplicated source work. Count the actual
    // lookup rows, including work done by every precompute phase and result.
    AssertTableStats(result, "/Root/Patterns", {.ExpectedReads = 1});

    const TString ordinary = fixture.Declarations() + R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
        SELECT $search AS Pattern;
        SELECT Id FROM `/Root/Docs` VIEW PRIMARY KEY
        WHERE Scope = $scope AND (Text = $search OR Text = "alpha beta"u) ORDER BY Id;
        SELECT Id FROM `/Root/Docs` VIEW PRIMARY KEY
        WHERE Scope = $scope AND (Text = $search OR Text = "alpha beta"u) AND Id = 1ul ORDER BY Id;
    )sql";
    const auto control = fixture.Db.ExecuteQuery(ordinary, NYdb::NQuery::TTxControl::NoTx(),
        fixture.Parameters(), settings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(control.GetStatus(), NYdb::EStatus::SUCCESS, control.GetIssues().ToString());
    TExpressionFixture::CheckIds(control.GetResultSet(1), {1, 5}, ordinary);
    TExpressionFixture::CheckIds(control.GetResultSet(2), {1}, ordinary);
    AssertTableStats(control, "/Root/Patterns", {.ExpectedReads = 1});
}

Y_UNIT_TEST_QUAD(SeparateResultsKeepOwnVolatileSearchesConsistent, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = Score});
    for (bool indexed : {false, true}) {
        for (bool volatileQuery : {false, true}) {
            const TString setup = volatileQuery
                ? "$search = IF(Random($choose) < 0.5, $q, $other);"
                : "$search = IF($choose, $q, $other);";
            const TString predicate = indexed
                ? (Score ? "FulltextScore(Text, $search) > 0" : "FulltextMatch(Text, $search)")
                : "(Text = $search OR Text = \"alpha beta\"u)";
            const TString source = indexed ? "`/Root/Docs` VIEW fulltext_idx" : "`/Root/Docs` VIEW PRIMARY KEY";
            const TString query = fixture.Declarations() + setup + "SELECT $search AS Search;"
                + "SELECT Id, $search AS Search FROM " + source + " WHERE " + predicate + " ORDER BY Id;"
                + "SELECT Id, $search AS Search FROM " + source + " WHERE " + predicate + " AND Id >= 3ul ORDER BY Id;";
            for (ui32 iteration = 0; iteration < (volatileQuery ? 16u : 2u); ++iteration) {
                const bool choose = iteration % 2 == 0;
                const auto result = fixture.Db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    fixture.Parameters("alpha", "beta", choose)).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
                UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 3);
                for (ui32 index = 0; index < 3; ++index) {
                    NYdb::TResultSetParser parser(result.GetResultSet(index));
                    TString search;
                    TVector<ui64> ids;
                    ui32 rows = 0;
                    while (parser.TryNextRow()) {
                        ++rows;
                        const TString current(parser.ColumnParser("Search").GetUtf8());
                        if (search.empty()) {
                            search = current;
                        }
                        UNIT_ASSERT_VALUES_EQUAL(current, search);
                        if (index != 0) {
                            ids.push_back(parser.ColumnParser("Id").GetUint64());
                        }
                    }
                    UNIT_ASSERT_C(search == "alpha" || search == "beta", search);
                    if (!volatileQuery) {
                        UNIT_ASSERT_VALUES_EQUAL(search, choose ? "alpha" : "beta");
                    }
                    if (index == 0) {
                        UNIT_ASSERT_VALUES_EQUAL(rows, 1);
                    } else {
                        const TVector<ui64> expected = index == 1
                            ? (search == "alpha" ? TVector<ui64>{1, 3, 5} : TVector<ui64>{2, 5})
                            : (search == "alpha" ? TVector<ui64>{3, 5} : TVector<ui64>{5});
                        UNIT_ASSERT_VALUES_EQUAL_C(ids, expected, query);
                    }
                    // Named volatile expressions may be evaluated in different phases.
                    // Compare consumers within this result, not values across results.
                }
            }
        }
    }
}

Y_UNIT_TEST_QUAD(SearchExpressionFailures, Compact, Score) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = Score});
    const TString pure = fixture.Query("Unwrap(IF($choose, Nothing(Utf8?), Just($q)))", "", Score);
    fixture.ExpectError(pure, "Failed to unwrap empty optional", NYdb::EStatus::PRECONDITION_FAILED);
    fixture.ExpectIds(pure, {1, 3, 5}, fixture.Parameters("alpha", "beta", false));

    const TString tableRead = fixture.Query("Unwrap($search)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
    )sql", Score);
    fixture.ExpectIds(tableRead, {1, 3, 5});
    for (ui64 id : {5ul, 20ul}) {
        fixture.ExpectError(tableRead, "Failed to unwrap empty optional", fixture.Parameters("alpha", "beta", true, id),
            NYdb::EStatus::PRECONDITION_FAILED);
    }
}

Y_UNIT_TEST_QUAD(InvalidSearchTypes, Utf8, Score) {
    TExpressionFixture fixture({.Utf8 = Utf8, .Relevance = Score});
    // Each expression has a valid YQL type, but not the required non-optional String/Utf8 type.
    const TVector<TString> invalid = {
        "NULL", "$choose", "$lo", "CAST($lo AS Int8)", "CAST($lo AS Uint8)",
        "CAST($lo AS Int16)", "CAST($lo AS Uint16)", "CAST($lo AS Int32)",
        "CAST($lo AS Uint32)", "CAST($lo AS Int64)", "CAST($lo AS Float)",
        "CAST($lo AS Double)", "CAST($lo AS Decimal(22, 9))",
        "Date(\"2020-01-01\")", "Datetime(\"2020-01-01T00:00:00Z\")",
        "Timestamp(\"2020-01-01T00:00:00Z\")", "Interval(\"P1D\")",
        "Uuid(\"01234567-89ab-cdef-0123-456789abcdef\")", "Json(\"{}\")", "Yson(\"{}\")",
        "Just($q)", "Just(Just($q))", "Nothing(String?)", "Nothing(Utf8?)",
        "AsList($q)", "AsTuple($q, $other)", "AsStruct($q AS pattern)",
        "AsDict(AsTuple($q, $other))", "[]", "{}", "AsTagged($q, \"pattern\")",
        "AsVariant($q, \"text\")", "AsEnum(\"alpha\")",
        "(SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo)",
    };
    for (const auto& expression : invalid) {
        fixture.ExpectError(fixture.Query(expression, "", Score), "Search string must be String or Utf8", NYdb::EStatus::GENERIC_ERROR);
    }
}

Y_UNIT_TEST_QUAD(QueryParameterTypes, Utf8, Score) {
    TExpressionFixture fixture({.Utf8 = Utf8, .Relevance = Score});
    for (bool parameterUtf8 : {false, true}) {
        const TString type = parameterUtf8 ? "Utf8" : "String";
        const TString query = "DECLARE $value AS " + type + ";" + fixture.Select("$value", Score);
        NYdb::TParamsBuilder builder;
        if (parameterUtf8) {
            builder.AddParam("$value").Utf8("alpha").Build();
        } else {
            builder.AddParam("$value").String("alpha").Build();
        }
        fixture.ExpectIds(query, {1, 3, 5}, builder.Build());

        for (bool present : {false, true}) {
            const std::optional<std::string> value = present ? std::make_optional<std::string>("alpha") : std::nullopt;
            NYdb::TParamsBuilder optionalBuilder;
            if (parameterUtf8) {
                optionalBuilder.AddParam("$value").OptionalUtf8(value).Build();
            } else {
                optionalBuilder.AddParam("$value").OptionalString(value).Build();
            }
            const auto params = optionalBuilder.Build();
            const TString declarations = "DECLARE $value AS " + type + "?;";
            fixture.ExpectError(declarations + fixture.Select("$value", Score),
                "Search string must be String or Utf8", params, NYdb::EStatus::GENERIC_ERROR);
            fixture.ExpectIds(declarations + fixture.Select("COALESCE($value, \"beta\")", Score),
                present ? TVector<ui64>{1, 3, 5} : TVector<ui64>{2, 5}, params);
        }
    }

    const TString query = "DECLARE $filter AS Struct<pattern: String, choose: Bool>;"
        + fixture.Select("IF($filter.choose, $filter.pattern, \"beta\")", Score);
    for (bool choose : {true, false}) {
        const auto params = NYdb::TParamsBuilder().AddParam("$filter").BeginStruct()
            .AddMember("pattern").String("alpha")
            .AddMember("choose").Bool(choose)
            .EndStruct().Build().Build();
        fixture.ExpectIds(query, choose ? TVector<ui64>{1, 3, 5} : TVector<ui64>{2, 5}, params);
    }
}

Y_UNIT_TEST_TWIN(InvalidTextTypesAndColumns, Score) {
    TExpressionFixture fixture({.Relevance = Score});
    const TVector<TString> invalidColumns = {
        "Id", "$choose", "NULL", "Just(Id)", "CAST(Id AS Int64)", "CAST(Id AS Float)",
        "CAST(Id AS Double)", "CAST(Id AS Decimal(22, 9))", "Date(\"2020-01-01\")",
        "Datetime(\"2020-01-01T00:00:00Z\")", "Timestamp(\"2020-01-01T00:00:00Z\")",
        "Interval(\"P1D\")", "Uuid(\"01234567-89ab-cdef-0123-456789abcdef\")",
        "Json(\"{}\")", "Yson(\"{}\")", "AsList($q)", "AsStruct($q AS pattern)",
        "AsTuple($q, $other)", "AsDict(AsTuple($q, $other))", "AsTagged($q, \"text\")",
        "AsVariant($q, \"text\")", "AsEnum(\"alpha\")",
    };
    for (const auto& column : invalidColumns) {
        const TString call = Sprintf("%s(%s, IF($choose, $q, $other), \"or\" AS DefaultOperator)",
            Score ? "FulltextScore" : "FulltextMatch", column.c_str());
        fixture.ExpectError(fixture.Declarations() + "SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE "
            + call + (Score ? " > 0;" : ";"), "Expected String or Utf8", NYdb::EStatus::GENERIC_ERROR);
    }
    // Correct type alone is insufficient: the first argument must identify the indexed column.
    for (const TString& column : {TString("OtherText"), TString("$q"), TString("Text || $q")}) {
        const TString call = Sprintf("%s(%s, $q)", Score ? "FulltextScore" : "FulltextMatch", column.c_str());
        fixture.ExpectError(fixture.Declarations() + "SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE "
            + call + (Score ? " > 0;" : ";"), "Unsupported index access");
    }
}

Y_UNIT_TEST_TWIN(SideEffectSearchRejected, Score) {
    TExpressionFixture fixture({.Relevance = Score});
    fixture.ExpectError(fixture.Query("WithSideEffectsMode($q, 'General')", "", Score),
        "search expression must not have side effects");
}

Y_UNIT_TEST_TWIN(RowDependentSearchRejected, Score) {
    TExpressionFixture fixture({.Relevance = Score});
    for (const TString& expression : {TString("COALESCE(OtherText, $q)"),
            TString("IF(Id = $lo, $q, $other)"), TString("CAST(Id AS String)"),
            TString("$q || COALESCE(Text, $other)")}) {
        fixture.ExpectError(fixture.Query(expression, "", Score), "search expression must not depend on the table row");
    }
    // A residual row-dependent string comparison must not invalidate the usable fulltext predicate.
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)", "", Score, "", "Text != OtherText"), {1, 3, 5});
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)", "", Score, "", "Text = OtherText"), {});
}

Y_UNIT_TEST_TWIN(InvalidPredicatePlacement, Score) {
    TExpressionFixture fixture({.Relevance = Score});
    const TString call = Score ? "FulltextScore(Text, IF($choose, $q, $other)) > 0"
                              : "FulltextMatch(Text, IF($choose, $q, $other))";
    for (const TString& predicate : {"(" + call + ") OR Id = $lo", "NOT (" + call + ")"}) {
        fixture.ExpectError(fixture.Declarations() + "SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE "
            + predicate + ";", "not reachable by conjunctions");
    }
    if (!Score) {
        fixture.ExpectError(fixture.Declarations() + R"sql(
            SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
            WHERE IF($choose, FulltextMatch(Text, $q), FulltextMatch(Text, $other));
        )sql", "not reachable by conjunctions");
    }
}

Y_UNIT_TEST_TWIN(ComputedPredicateCombinationValidation, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = true});
    const TString setup = fixture.Declarations() + R"sql(
        $first = IF($choose, $q, $other);
        $second = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $hi), $other);
    )sql";
    struct TCase {
        TString First;
        TString Second;
        TString Error;
    };
    const TVector<TCase> cases = {
        {"FulltextMatch(Text, $first)", "FulltextScore(Text, $second) > 0", "Multiple fulltext predicates"},
        {"FulltextScore(Text, $first) > 0", "FulltextScore(Text, $second) > 0", "Multiple fulltext score predicates"},
        {"FulltextMatch(Text, $first, \"or\" AS DefaultOperator)", "FulltextMatch(Text, $second)",
            "Multiple fulltext match predicates with named options"},
    };
    for (const auto& test : cases) {
        for (bool reverse : {false, true}) {
            fixture.ExpectError(setup + "SELECT Id FROM `/Root/Docs` VIEW fulltext_idx WHERE "
                + (reverse ? test.Second : test.First) + " AND " + (reverse ? test.First : test.Second) + ";", test.Error);
        }
    }
    fixture.ExpectError(setup + R"sql(
        SELECT Id, FulltextScore(Text, $first) AS Score FROM `/Root/Docs` VIEW fulltext_idx ORDER BY Score DESC;
    )sql", "Score restriction is not found");
    fixture.ExpectIds(setup + R"sql(
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE FulltextMatch(Text, $first) AND FulltextMatch(Text, $second) ORDER BY Id;
    )sql", {5});
}

Y_UNIT_TEST_TWIN(RejectsScoreOnOtherIndexColumn, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Relevance = true});
    const TString setup = R"sql(
        $search = COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo), $other);
    )sql";
    const TString score = "FulltextScore(OtherText, \"beta\")";
    for (const TString& restriction : {score + " > 0", "0 < " + score}) {
        fixture.ExpectError(fixture.Query("$search", setup, false, "", restriction), "indexed column 'Text'");
    }
}

Y_UNIT_TEST_TWIN(KeywordTokenizerPrecompute, Compact) {
    TExpressionFixture fixture({.Compact = Compact, .Tokenizer = "keyword"});
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)"), {1, 3});
    fixture.ExpectIds(fixture.Query("IF($choose, $q, $other)"), {2}, fixture.Parameters("alpha", "beta", false));
    fixture.ExpectIds(fixture.Query("CAST($q AS String) || \" \" || CAST($other AS String)"), {5});
    fixture.ExpectIds(fixture.Query("COALESCE($search, $other)", R"sql(
        $search = (SELECT Pattern FROM `/Root/Patterns` WHERE Id = $lo);
    )sql"), {1, 3});
    fixture.ExpectError(fixture.Declarations() + R"sql(
        SELECT Id FROM `/Root/Docs` VIEW fulltext_idx
        WHERE FulltextMatch(Text, IF($choose, $q, $other))
            AND FulltextMatch(Text, COALESCE((SELECT Pattern FROM `/Root/Patterns` WHERE Id = $hi), $other));
    )sql", "Multiple fulltext match predicates with the keyword tokenizer");
}

Y_UNIT_TEST_TWIN(NamedArgumentsWithExpression, Score) {
    TExpressionFixture fixture({.Relevance = Score});
    const TString expression = "IF($choose, $q, $other)";
    const TString scoreOptions = Score ? ", Just(0.75f) AS B, Just(1.2) AS K1" : "";
    fixture.ExpectIds(fixture.Query(expression, "", Score, scoreOptions
        + ", Just(\"or\"u) AS DefaultOperator, Just(\"1\"u) AS MinimumShouldMatch"),
        {1, 2, 3, 5}, fixture.Parameters("alpha beta"));
    fixture.ExpectIds(fixture.Query(expression, "", Score, scoreOptions
        + ", Just(\"or\"u) AS DefaultOperator, Just(\"2\"u) AS MinimumShouldMatch"),
        {5}, fixture.Parameters("alpha beta"));

    for (bool floatB : {false, true}) {
        for (bool utf8Options : {false, true}) {
            const TString declarations = Sprintf(R"sql(
                DECLARE $words AS String;
                DECLARE $choose AS Bool;
                DECLARE $b AS %s;
                DECLARE $k1 AS %s;
                DECLARE $operator AS %s;
                DECLARE $minimum AS %s;
            )sql", floatB ? "Float" : "Double", floatB ? "Double" : "Float",
                utf8Options ? "Utf8" : "String", utf8Options ? "Utf8" : "String");
            const TString namedOptions = (Score ? TString(", $b AS B, $k1 AS K1") : TString())
                + ", $operator AS DefaultOperator, $minimum AS MinimumShouldMatch";
            const TString query = declarations + fixture.Select("IF($choose, $words, \"absent\")", Score, namedOptions);
            for (const auto& [choose, minimum] : TVector<std::pair<bool, TString>>{
                    {false, "1"}, {true, "1"}, {true, "2"},
                }) {
                NYdb::TParamsBuilder builder;
                builder.AddParam("$words").String("alpha beta").Build();
                builder.AddParam("$choose").Bool(choose).Build();
                if (floatB) {
                    builder.AddParam("$b").Float(0.75f).Build();
                    builder.AddParam("$k1").Double(1.2).Build();
                } else {
                    builder.AddParam("$b").Double(0.75).Build();
                    builder.AddParam("$k1").Float(1.2f).Build();
                }
                if (utf8Options) {
                    builder.AddParam("$operator").Utf8("or").Build();
                    builder.AddParam("$minimum").Utf8(minimum).Build();
                } else {
                    builder.AddParam("$operator").String("or").Build();
                    builder.AddParam("$minimum").String(minimum).Build();
                }
                const TVector<ui64> expected = choose
                    ? (minimum == "1" ? TVector<ui64>{1, 2, 3, 5} : TVector<ui64>{5})
                    : TVector<ui64>{};
                fixture.ExpectIds(query, expected, builder.Build());
            }
        }
    }
}

Y_UNIT_TEST_TWIN(FunctionSpecificNamedArguments, Score) {
    TExpressionFixture fixture({.Ngram = !Score, .Relevance = Score});
    const TString expression = "IF($choose, $q, $other)";
    if (Score) {
        for (const TString& mode : {TString("Keywords"), TString("Wildcard"), TString("unknown")}) {
            fixture.ExpectError(fixture.Query(expression, "", true, ", \"" + mode + "\" AS Mode"),
                "unsupported FullTextScore named argument 'Mode'");
        }
    } else {
        for (const TString& option : {TString("B"), TString("K1")}) {
            fixture.ExpectError(fixture.Query(expression, "", false, ", 0.75 AS " + option),
                "unsupported FullTextMatch named argument '" + option + "'");
        }
        for (const TString& mode : {TString("unknown"), TString("")}) {
            fixture.ExpectError(fixture.Query(expression, "", false, ", \"" + mode + "\" AS Mode"),
                "Mode must be 'Keywords' or 'Wildcard'");
        }
        fixture.ExpectIds(fixture.Query(expression, "", false, ", \"kEyWoRdS\" AS Mode"), {1, 3, 4, 5, 8});
        fixture.ExpectIds(fixture.Query(expression, "", false, ", \"wIlDcArD\" AS Mode"), {1, 3},
            fixture.Parameters("alpha"));
    }
}

Y_UNIT_TEST_TWIN(InvalidNamedArgumentTypes, Score) {
    TExpressionFixture fixture({.Ngram = !Score, .Relevance = Score});
    const TVector<TString> invalidValues = {"$lo", "$choose", "AsList($q)", "AsStruct($q AS pattern)", "NULL"};
    for (const auto& value : invalidValues) {
        for (const TString& option : {TString("B"), TString("K1"), TString("DefaultOperator"), TString("MinimumShouldMatch")}) {
            fixture.ExpectError(fixture.Query("IF($choose, $q, $other)", "", Score,
                ", " + value + " AS " + option), "Unsupported index access");
        }
        fixture.ExpectError(fixture.Query("IF($choose, $q, $other)", "", Score,
            ", " + value + " AS Mode"), Score ? "unsupported FullTextScore named argument 'Mode'"
                                              : "Mode must be a String literal");
    }
    for (const TString& value : {TString("$q"), TString("\"Wildcard\"u"), TString("Just(\"Wildcard\")"), TString("0.5"),
            TString("IF($choose, \"Keywords\", \"Wildcard\")")}) {
        fixture.ExpectError(fixture.Query("IF($choose, $q, $other)", "", Score,
            ", " + value + " AS Mode"), Score ? "unsupported FullTextScore named argument 'Mode'"
                                              : "Mode must be a String literal");
    }
    for (const TString& value : {TString("$q"), TString("Just($q)"), TString("AsTuple($q, $other)"),
            TString("IF($choose, 0.75, 0.5)")}) {
        for (const TString& option : {TString("B"), TString("K1")}) {
            fixture.ExpectError(fixture.Query("IF($choose, $q, $other)", "", Score,
                ", " + value + " AS " + option), Score ? "must be a Float or Double literal or parameter"
                    : "unsupported FullTextMatch named argument '" + option + "'");
        }
    }
    // Supporting computed query text does not widen the named-option contract.
    for (const TString& option : {TString("DefaultOperator"), TString("MinimumShouldMatch")}) {
        fixture.ExpectError(fixture.Query("IF($choose, $q, $other)", "", Score,
            ", IF($choose, $q, $other) AS " + option), "must be a String or Utf8 literal or parameter");
    }
}

} // Y_UNIT_TEST_SUITE(KqpFulltextExpressions)
} // namespace NKikimr::NKqp
