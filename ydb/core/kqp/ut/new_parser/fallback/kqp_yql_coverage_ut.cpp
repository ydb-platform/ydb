#include "kqp_frontend_observer.h"

#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_query_helpers.h>
#include <yql/essentials/public/langver/yql_langver.h>
#include <library/cpp/json/json_reader.h>
#include <library/cpp/testing/common/env.h>
#include <util/stream/file.h>

namespace NKikimr::NKqp {
namespace {

using namespace NFrontendTests;
using namespace NYdb;
using namespace NYqlTests;

struct TCoverageFixture {
    TCapturedLog Logs{true};
    TKikimrRunner Kikimr;
    NQuery::TSession Session;
    bool Native;

    TKikimrSettings Settings(bool native, bool optimizerFallback) {
        NKikimrConfig::TAppConfig app;
        // The KQP proxy initializes YQL's filter during bootstrap, before the
        // runner applies LogSettings to the actor logger. Configure both filters.
        auto* yqlLog = app.MutableLogConfig()->AddEntry();
        yqlLog->SetComponent("KQP_YQL");
        yqlLog->SetLevel(NActors::NLog::PRI_INFO);
        auto* config = app.MutableTableServiceConfig();
        config->SetEnableNewYqlParser(native);
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackOnRowTables(false);
        config->SetEnableFallbackOnDML(false);
        config->SetEnableFallbackOnMultipleStatements(false);
        config->SetEnableFallbackToYqlOptimizer(optimizerFallback);
        config->SetCompileQueryCacheSize(0);
        config->SetEnableTempTablesForUser(true);
        config->SetDefaultLangVer(NYql::GetMaxLangVersion());
        config->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        auto settings = TKikimrSettings(app).SetWithSampleTables(false).SetLogCapture(Logs).SetEnableTempTables(true);
        settings.FeatureFlags.SetEnableGeneratedVirtual(true);
        settings.FeatureFlags.SetEnableGeneratedStored(true);
        settings.LogSettings = TTestLogSettings().AddLogPriority(NKikimrServices::KQP_YQL, NActors::NLog::PRI_INFO);
        settings.LogSettings->DefaultLogPriority = NActors::NLog::PRI_CRIT;
        return settings;
    }

    explicit TCoverageFixture(bool native, bool optimizerFallback = false, bool observeFrontend = false)
        : Kikimr(Settings(native, optimizerFallback).SetUseRealThreads(!observeFrontend))
        , Session(observeFrontend ? CreateQuerySession(Kikimr) : Kikimr.GetQueryClient().GetSession().GetValueSync().GetSession())
        , Native(native)
    {}

    void Schema(const TString& sql) {
        const auto result = Kikimr.GetTableClient().CreateSession().GetValueSync().GetSession()
            .ExecuteSchemeQuery(sql).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NQuery::TExecuteQueryResult Run(const TString& sql, bool requireNative = false) {
        const auto start = Logs.Snapshot().size();
        const auto result = Session.ExecuteQuery(sql, NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), sql << ": " << result.GetIssues().ToString());
        if (requireNative) {
            UNIT_ASSERT(Native);
            // The logger actor may flush the compilation record after the query response.
            const auto deadline = TInstant::Now() + TDuration::Seconds(10);
            TString evidence;
            do {
                evidence = Logs.Snapshot().substr(start);
                if (evidence.Contains("New YQL native execution contract built")) { break; }
                Sleep(TDuration::MilliSeconds(10));
            } while (TInstant::Now() < deadline);
            UNIT_ASSERT_C(evidence.Contains("New YQL native execution contract built"), sql << "\n" << evidence);
            UNIT_ASSERT_C(!evidence.Contains("Legacy YQL graph compilation started"), evidence);
        }
        return result;
    }

    void Check(const TString& sql, const TString& expected, bool requireNative = false) {
        const auto result = Run(sql, requireNative || Native);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        CompareYson(FormatResultSetYson(result.GetResultSet(0)), expected);
    }
};

} // namespace

Y_UNIT_TEST_SUITE(KqpYqlCoverage) {
    Y_UNIT_TEST_TWIN(MinMaxBy, ColumnStore) {
        TCoverageFixture f(true);
        f.Schema(TString("CREATE TABLE t (id Int64 NOT NULL, g Int64 NOT NULL, score Int64, v String, PRIMARY KEY(id))")
            + (ColumnStore ? " WITH (STORE = COLUMN);" : ";"));
        f.Check("SELECT MIN_BY(id, g), MAX_BY(v, score), COUNT(*) FROM t;", "[[#;#;0u]]");
        f.Check("SELECT g, MIN_BY(id, score) FROM t GROUP BY g;", "[]");
        // Column-table writes use the legacy frontend. Every SELECT below must run natively.
        f.Run("UPSERT INTO t (id, g, score, v) VALUES "
            "(1, 1, NULL, 'ignored'), (2, 1, 30, NULL), (3, 1, 10, 'low'), "
            "(4, 2, NULL, 'four'), (5, 2, NULL, 'five'), (6, 3, 20, 'six');");

        // A missing payload can win. Rows without a score still contribute to COUNT.
        f.Check("SELECT MinBy(v, score), MAX_BY(v, score), MIN_BY(id, score), MaxBy(id, score), COUNT(*) FROM t;",
            R"([[["low"];#;[3];[2];6u]])");
        f.Check("SELECT MAX_BY(id, NULL), MIN_BY(NULL, id) FROM t;", "[[#;#]]");
        // A list nested in the candidate requires the row combiner even with block aggregation enabled.
        f.Check("SELECT MIN_BY(AsList(id), id) FROM t;", "[[[[1]]]]");
        f.Check("SELECT g, MAX_BY(AsList(id), score) FROM t GROUP BY g ORDER BY g;",
            "[[1;[[2]]];[2;#];[3;[[6]]]]");
        f.Check("SELECT g, MIN_BY(id, score), MAX_BY(v, score), MIN_BY(id, id), MAX_BY(id, id) "
            "FROM t GROUP BY g ORDER BY g;", R"([[1;[3];#;1;3];[2;#;#;4;5];[3;[6];["six"];6;6]])");
        f.Check("SELECT g, MIN_BY(id, id), MAX_BY(id, score) FROM t GROUP BY ROLLUP(g) ORDER BY g;",
            "[[#;[1];[2]];[[1];[1];[2]];[[2];[4];#];[[3];[6];[6]]]");
        f.Check("SELECT g, MAX_BY(id + 10, -score) AS winner FROM t GROUP BY g "
            "HAVING MAX_BY(id + 10, -score) > 0 ORDER BY winner;", "[[1;[13]];[3;[16]]]");
        // Which of the two tied rows wins is unspecified.
        f.Check("SELECT MIN_BY(id, g) IN (4, 5), MAX_BY(id, g) IN (4, 5) FROM t WHERE g = 2;", "[[[%true];[%true]]]");
        for (const TString peephole : {"true", "false"}) {
            const auto pragma = "PRAGMA ydb.EnableNewRBOPhysicalStagePeephole = '" + peephole + "'; ";
            f.Check(pragma + "SELECT g, COUNT(DISTINCT score), MIN_BY(id, id), MAX_BY(id, score), MAX_BY(v, id) "
                "FROM t GROUP BY g ORDER BY g;",
                R"([[1;2u;1;[2];["low"]];[2;0u;4;#;["five"]];[3;1u;6;[6];["six"]]])");
            f.Check(pragma + "SELECT MIN_BY(id, id), MIN_BY(id, -id), MIN_BY(v, score), AVG(score) FROM t;",
                R"([[[1];[6];["low"];[20.0]]])");
            f.Check(pragma + "SELECT MIN_BY(id, AsTuple(g, -id)), MAX_BY(id, AsTuple(g, -id)), "
                "MIN_BY(id, AsTuple(g, score)) FROM t;", "[[[3];[6];[1]]]");
        }
        f.Check("PRAGMA ydb.DqHashOperatorsUseBlocks = 'false'; "
            "SELECT MIN_BY(id, score), MAX_BY(v, id), COUNT(DISTINCT g) FROM t;", R"([[[3];["six"];3u]])");
    }

    Y_UNIT_TEST_TWIN(RollupDistinctPerGroupingSet, ColumnStore) {
        TCoverageFixture f(true);
        f.Schema(TString("CREATE TABLE t (id Int64 NOT NULL, g Int64 NOT NULL, score Int64, PRIMARY KEY(id))")
            + (ColumnStore ? " WITH (STORE = COLUMN);" : ";"));
        f.Run("UPSERT INTO t (id, g, score) VALUES (1, 1, 10), (2, 2, 10);");
        // Both groups contribute 10, but the grand total must count it only once.
        f.Check("SELECT g, MIN_BY(id, id), SUM(DISTINCT score) FROM t GROUP BY ROLLUP(g) ORDER BY g;",
            "[[#;[1];[10]];[[1];[1];[10]];[[2];[2];[10]]]");
        f.Check("SELECT g, COUNT(DISTINCT score) FROM t GROUP BY ROLLUP(g) ORDER BY g;",
            "[[#;1u];[[1];1u];[[2];1u]]");
    }

    Y_UNIT_TEST_TWIN(BigSerialValuesAndReturning, Indexed) {
        TCoverageFixture f(true);
        f.Schema(TString("CREATE TABLE `/Root/t` (id BigSerial NOT NULL, value String, ")
            + (Indexed ? "INDEX by_value GLOBAL ON (value), " : "") + "PRIMARY KEY(id));");
        f.Check("INSERT INTO `/Root/t` (value) VALUES ('first') RETURNING id, value;", "[[1;[\"first\"]]]");
        f.Check("INSERT INTO `/Root/t` (id, value) VALUES (100, 'explicit') RETURNING id;", "[[100]]");
        f.Check("INSERT INTO `/Root/t` (value) SELECT value FROM `/Root/t` WHERE id < 0 RETURNING id;", "[]");
        f.Check("INSERT INTO `/Root/t` (value) VALUES ('second') RETURNING id;", "[[2]]");
        f.Run("INSERT INTO `/Root/t` (value) VALUES ('third'), ('fourth');", true);
        f.Check("SELECT id FROM `/Root/t` ORDER BY id;", "[[1];[2];[3];[4];[100]]");
        if (Indexed) {
            // VIEW reads still use the legacy frontend; the writes above must be native.
            const auto result = f.Run("SELECT id FROM `/Root/t` VIEW by_value WHERE value = 'second';");
            UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
            CompareYson(FormatResultSetYson(result.GetResultSet(0)), "[[2]]");
        }
    }

    Y_UNIT_TEST(BigSerialInsertSelectKeepsSemiJoinAtCbo4) {
        TCoverageFixture f(true);
        f.Schema(
            "CREATE TABLE movements (id Int64 NOT NULL, emp String, amount Int32, PRIMARY KEY(id));"
            "CREATE TABLE employees (emp String NOT NULL, dept String, PRIMARY KEY(emp));"
            "CREATE TABLE rules (id Int64 NOT NULL, emp String, dept String, PRIMARY KEY(id));"
            "CREATE TABLE totals (id BigSerial NOT NULL, emp String, total Int32, PRIMARY KEY(id));");
        f.Run("UPSERT INTO movements (id, emp, amount) VALUES (1,'a1',10), (2,'a2',20), (3,'a3',30);", true);
        f.Run("UPSERT INTO employees (emp, dept) VALUES ('a1','d1'), ('a2','d2'), ('a3','d3');", true);
        f.Run("UPSERT INTO rules (id, emp, dept) VALUES (1,'a1','d1'), (2,'a2','df'), (3,'af','d2'), (4,'a3','d3');", true);
        const auto before = GetNewRBOCompileCounters(f.Kikimr);
        f.Run("PRAGMA ydb.CostBasedOptimizationLevel = '4'; "
            "INSERT INTO totals (emp, total) SELECT m.emp AS emp, m.amount AS total "
            "FROM movements AS m INNER JOIN employees AS e ON m.emp = e.emp "
            "LEFT SEMI JOIN rules AS r ON e.emp = r.emp AND e.dept = r.dept;", true);
        const auto after = GetNewRBOCompileCounters(f.Kikimr);
        UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + 1);
        UNIT_ASSERT_VALUES_EQUAL(after.second, before.second);
        f.Check("SELECT emp, total FROM totals ORDER BY emp;", "[[[\"a1\"];[10]];[[\"a3\"];[30]]]");
        f.Check("SELECT COUNT(DISTINCT id) FROM totals;", "[[2u]]");
    }

    Y_UNIT_TEST(StoredRandomGeneratedSchemaUsesFallback) {
        NJson::TJsonValue fixtures;
        NJson::ReadJsonTree(TIFStream(SRC_("data/schema_fallback.json")).ReadAll(), &fixtures, true);
        for (const auto& [name, fixture] : fixtures.GetMapSafe()) {
            const auto schema = TIFStream(SRC_("../corpus/data/" + fixture["schema"].GetStringSafe())).ReadAll();
            // These queries cannot be explained until their schema is accepted.
            // Keep their original SQL and source associations in the fallback
            // manifest, without counting schema rejection as native coverage.
            for (const auto& query : fixture["queries"].GetArraySafe()) {
                UNIT_ASSERT_C(!TIFStream(SRC_("../corpus/data/" + query["query"].GetStringSafe())).ReadAll().empty(), name);
            }
            for (const bool native : {false, true}) {
                TCoverageFixture f(native, true, true);
                const auto [result, frontend] = ExecuteObserved(f.Kikimr, f.Session, schema, NQuery::TTxControl::NoTx());
                UNIT_ASSERT_C(!result.IsSuccess(), name);
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), fixture["expected_schema_error"].GetStringSafe());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "RandomNumber");
                frontend.AssertLegacy();
                if (native) {
                    UNIT_ASSERT(!frontend.FallbackReason.empty());
                }
            }
        }
    }

    Y_UNIT_TEST(QueryPragmasAndScalarExpressions) {
        TCoverageFixture legacy(false), native(true);
        for (const TString sql : {
            "PRAGMA OrderedColumns; PRAGMA OptimizeSimpleILIKE; PRAGMA UseBlocks; "
                "SELECT 'Abc' ILIKE 'a%', Int8('12'), Int16('-17'), Int32('123');",
            "PRAGMA ClassicDivision='false'; SELECT 3 / 2;",
            "PRAGMA AnsiInForEmptyOrNullableItemsCollections; SELECT NULL IN ();",
            "SELECT Nothing(OptionalType(Int64)), ListFromRange(1, 4);",
            "SELECT String::Contains('abc', 'b'), 'abc' REGEXP 'b', 'abc' NOT RLIKE '^b', 'abc' MATCH 'a.*';",
            "$f = String::Contains; SELECT $f('abc', 'b');",
            R"(SELECT JSON_VALUE(Json('{"x":12}'), '$.x' RETURNING Int64),
                JSON_EXISTS(Json('{"x":12}'), '$.x'), JSON_VALUE(NULL, '$'),
                JSON_VALUE(Json('{}'), '$.x' RETURNING Int64 DEFAULT 7 ON EMPTY),
                JSON_VALUE(Json('{}'), '$v' PASSING 3 AS v RETURNING Int64);)",
            R"(SELECT JSON_QUERY(Json('{"x":[1,2]}'), '$.x');)",
            "SELECT Udf(String::Contains)('abc', 'b'), ListConcat(['a', 'b'], ',');",
            "SELECT CurrentUtcDatetime() > Datetime('1970-01-01T00:00:00Z');",
            "$t = Timestamp('2000-01-10T08:00:00Z'); SELECT $t, $t;",
        }) {
            const auto expected = legacy.Run(sql);
            const auto actual = native.Run(sql, true);
            UNIT_ASSERT_VALUES_EQUAL(actual.GetResultSets().size(), 1);
            CompareYson(FormatResultSetYson(actual.GetResultSet(0)), FormatResultSetYson(expected.GetResultSet(0)), sql);
        }
    }

    Y_UNIT_TEST(NamedScalarSubqueryCoalescesEmptyResults) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/KeyValue` (Key Uint64 NOT NULL, Value Utf8, PRIMARY KEY(Key));");
        const TString sql = "$max_key = (SELECT Key FROM `/Root/KeyValue` ORDER BY Key DESC LIMIT 1); "
            "SELECT $max_key ?? 0;";
        f.Check(sql, "[[0u]]");
        f.Run("UPSERT INTO `/Root/KeyValue` (Key) VALUES (2u), (9u), (4u);");
        f.Check(sql, "[[9u]]");
        f.Check("$max_key = (SELECT Key FROM `/Root/KeyValue` ORDER BY Key DESC LIMIT 1); "
            "$alias = $max_key; SELECT $alias ?? 0, $max_key ?? 0;", "[[9u;9u]]");
        f.Check("$keys = SELECT Key FROM `/Root/KeyValue` WHERE Key > 3u; "
            "SELECT Key FROM `/Root/KeyValue` WHERE Key IN $keys ORDER BY Key;", "[[4u];[9u]]");
        f.Check("$q = (SELECT RandomUuid(1) AS value); SELECT COALESCE($q == $q, false);", "[[%true]]");
    }

    Y_UNIT_TEST(CorrelatedAggregatesWithMixedDomainKeyTypes) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE t (id Int32 NOT NULL, x Int32, y Int64, u Uint32, z Uint64, PRIMARY KEY(id));");
        f.Run("UPSERT INTO t (id, x, y, u, z) VALUES "
            "(1, NULL, 4294967297l, 1u, 4294967297ul), (2, 2, 2l, 2u, 2ul), (3, 3, 4294967298l, 3u, 3ul);");

        for (const TString& pragma : {TString(), TString("PRAGMA ydb.EnableBlockHashJoinEqualNulls = 'false'; "),
                                      TString("PRAGMA ydb.UseBlockHashJoin = 'false'; ")}) {
            // Neither out-of-range Int64 can match the NULL binding or duplicate its row.
            f.Check(pragma + "SELECT o.id, (SELECT MAX(i.id) FROM t AS i WHERE i.y = o.x) AS v FROM t AS o ORDER BY o.id;",
                "[[1;#];[2;[2]];[3;#]]");
            // Signed and unsigned keys need the same representation before serialization.
            f.Check(pragma + "SELECT o.id, (SELECT MAX(i.id) FROM t AS i WHERE i.x = o.u) AS v FROM t AS o ORDER BY o.id;",
                "[[1;#];[2;[2]];[3;[3]]]");
            // An out-of-range Uint64 cannot match the NULL Int32 capture.
            f.Check(pragma + "SELECT o.id, (SELECT MAX(i.id) FROM t AS i WHERE i.z = o.x) AS v FROM t AS o ORDER BY o.id;",
                "[[1;#];[2;[2]];[3;[3]]]");
            // Both levels must keep the original Uint32 key when binding it to Int64 and Uint64.
            f.Check(pragma + "SELECT o.id, (SELECT MAX((SELECT MAX(j.id) FROM t AS j WHERE j.z = o.u)) "
                "FROM t AS i WHERE i.y = o.u) AS v FROM t AS o ORDER BY o.id;",
                "[[1;#];[2;[2]];[3;#]]");
            // A failed cast must be discarded before restoring a required capture and counting its rows.
            f.Check(pragma + "SELECT o.id, (SELECT COUNT(*) FROM t AS i WHERE i.z = o.id) AS v FROM t AS o ORDER BY o.id;",
                "[[1;[0u]];[2;[1u]];[3;[1u]]]");
        }
    }

    Y_UNIT_TEST(TemporaryTablesUseSessionMetadata) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/session_table` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));");
        f.Check("UPSERT INTO `/Root/session_table` (k, v) VALUES (1l, 10l) RETURNING k, v;", "[[1;[10]]]");
        const auto created = f.Session.ExecuteQuery(
            "CREATE TEMP TABLE `/Root/session_table` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));", NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        f.Check("UPSERT INTO session_table (k, v) VALUES (2l, 20l) RETURNING k, v;", "[[2;[20]]]");
        f.Check("SELECT * FROM session_table ORDER BY k;", "[[2;[20]]]");
        f.Check("SELECT a.k, b.v FROM session_table AS a JOIN session_table AS b ON a.k = b.k;", "[[2;[20]]]");
        auto other = f.Kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto permanent = other.ExecuteQuery("SELECT k, v FROM `/Root/session_table`;",
            NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(permanent.IsSuccess(), permanent.GetIssues().ToString());
        CompareYson(FormatResultSetYson(permanent.GetResultSet(0)), "[[1;[10]]]");
    }

    Y_UNIT_TEST(SystemColumnsStayHiddenAndRemainAddressable) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/t` (k, v) VALUES (1l, 10l), (2l, 20l);");
        const TString pragma = "PRAGMA kikimr.EnableSystemColumns = 'true'; ";
        f.Check(pragma + "SELECT * FROM `/Root/t` ORDER BY k;", "[[1;[10]];[2;[20]]]");
        f.Check(pragma + "SELECT COUNT(_yql_partition_id) AS n FROM `/Root/t`;", "[[2u]]");
        f.Check(pragma + "SELECT a.* FROM `/Root/t` AS a (id, value) WHERE a._yql_partition_id IS NOT NULL ORDER BY id;",
            "[[1;[10]];[2;[20]]]");
        const auto explicitColumn = f.Run(pragma + "SELECT * FROM (SELECT _yql_partition_id AS pid FROM `/Root/t`) AS s;", true);
        UNIT_ASSERT_VALUES_EQUAL(explicitColumn.GetResultSet(0).GetColumnsMeta().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(explicitColumn.GetResultSet(0).GetColumnsMeta()[0].Name, "pid");
        f.Check(pragma + "REPLACE INTO `/Root/t` (k) VALUES (3l) RETURNING *;", "[[3;#]]");
        f.Run(pragma + "DELETE FROM `/Root/t` WHERE k = 3l AND _yql_partition_id IS NOT NULL;", true);
        f.Check("SELECT k FROM `/Root/t` ORDER BY k;", "[[1];[2]]");
        const auto disabled = f.Session.ExecuteQuery("SELECT _yql_partition_id FROM `/Root/t`;",
            NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT(!disabled.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(disabled.GetIssues().ToString(), "Unknown column");
    }

    Y_UNIT_TEST(HiddenStarPreservesRowsWithoutColumns) {
        TCoverageFixture f(true);
        f.Check("WITH c AS (SELECT * FROM (SELECT 1 AS __ydb_row_id) AS s) SELECT 1 FROM c;", "[[1]]");

        const TString named = "$q = SELECT * FROM (SELECT 1 AS __ydb_offset) AS s; ";
        f.Check(named + "SELECT 1 FROM $q AS d;", "[[1]]");
        f.Check(named + "SELECT 1 AS k FROM $q AS d UNION ALL SELECT 1 AS k FROM $q AS d;", "[[1];[1]]");
    }

    Y_UNIT_TEST(HiddenRowIdInStarProjection) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/docs` (k Uint64 NOT NULL, v Utf8 NOT NULL, __ydb_row_id Uint64, PRIMARY KEY(k));");
        TValueBuilder rows;
        rows.BeginList();
        for (ui64 key : {1, 2}) {
            rows.AddListItem().BeginStruct()
                .AddMember("k").Uint64(key)
                .AddMember("v").Utf8(key == 1 ? "a" : "b")
                .AddMember("__ydb_row_id").OptionalUint64(30 - 10 * key)
                .EndStruct();
        }
        const auto seed = f.Kikimr.GetTableClient().BulkUpsert("/Root/docs", rows.EndList().Build()).GetValueSync();
        UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());

        f.Check("SELECT * FROM `/Root/docs` ORDER BY __ydb_row_id;", R"([[2u;"b"];[1u;"a"]])");
        f.Check("SELECT d.* FROM `/Root/docs` AS d ORDER BY d.k;", R"([[1u;"a"];[2u;"b"]])");
        f.Check("SELECT d.* FROM `/Root/docs` AS d (id, value) ORDER BY d.__ydb_row_id;", R"([[2u;"b"];[1u;"a"]])");
        f.Check("SELECT d.aa, d.bb, d.rid FROM `/Root/docs` AS d (aa, bb, rid) ORDER BY aa;",
            R"([[1u;"a";[20u]];[2u;"b";[10u]]])");
        f.Check("PRAGMA kikimr.EnableSystemColumns = 'true'; SELECT d.* FROM `/Root/docs` AS d (aa, bb, rid) ORDER BY aa;",
            R"([[1u;"a";[20u]];[2u;"b";[10u]]])");
        f.Check("SELECT d.* FROM (SELECT __ydb_row_id FROM `/Root/docs`) AS d (rid) ORDER BY rid;",
            "[[[10u]];[[20u]]]");
        f.Check("SELECT * FROM (SELECT 1 AS k, 2 AS __ydb_offset) AS d;", "[[1]]");
        f.Check("PRAGMA OrderedColumns; SELECT d.*, d.__ydb_row_id AS rid FROM `/Root/docs` AS d ORDER BY d.k;",
            R"([[1u;"a";[20u]];[2u;"b";[10u]]])");
        f.Check("SELECT k AS __ydb_row_id FROM `/Root/docs` ORDER BY k;", "[[1u];[2u]]");
        f.Check("$d = SELECT k, __ydb_row_id FROM `/Root/docs`; SELECT __ydb_row_id FROM $d ORDER BY k;",
            "[[[20u]];[[10u]]]");
        f.Check("SELECT * FROM (SELECT * FROM `/Root/docs`) AS d ORDER BY k;", R"([[1u;"a"];[2u;"b"]])");
        f.Check("SELECT * FROM (SELECT 1 AS k, 10 AS __ydb_row_id) AS a "
            "UNION SELECT * FROM (SELECT 1 AS k, 20 AS __ydb_row_id) AS b;", "[[1]]");

        f.Check("WITH c AS (SELECT * FROM (SELECT __ydb_row_id FROM `/Root/docs`) AS s) "
            "SELECT 1 FROM c;", "[[1];[1]]");

        const auto hidden = f.Session.ExecuteQuery("SELECT d.__ydb_row_id FROM (SELECT * FROM `/Root/docs`) AS d;",
            NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT(!hidden.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(hidden.GetIssues().ToString(), "Unknown column");
    }

    Y_UNIT_TEST(SystemViewsUseNativeCatalogIdentity) {
        TCoverageFixture f(true);
        const auto result = f.Run("SELECT NodeId FROM `/Root/.sys/nodes` WHERE NodeId > 0u;", true);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 1);
        UNIT_ASSERT(result.GetResultSet(0).RowsCount() > 0);
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).GetColumnsMeta()[0].Name, "NodeId");
        f.Check("SELECT COUNT(*) AS n FROM `/Root/.sys/nodes` WHERE NodeId = 0u;", "[[0u]]");
    }

    Y_UNIT_TEST(ViewMetadataRetainsExplicitExpansionFallback) {
        TCoverageFixture f(true, true, true);
        f.Kikimr.RunCall([&] {
            f.Schema("CREATE VIEW `/Root/v` WITH (security_invoker = true) AS SELECT 42 AS answer;");
            return true;
        });
        const auto [result, frontend] = ExecuteObserved(f.Kikimr, f.Session, "SELECT answer FROM `/Root/v`;",
            NQuery::TTxControl::BeginTx().CommitTx());
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(FormatResultSetYson(result.GetResultSet(0)), "[[42]]");
        frontend.AssertFallback("SQL view expansion");
        UNIT_ASSERT(!frontend.FallbackReason.Contains("Unsupported catalog schema"));
    }

    Y_UNIT_TEST(VirtualGeneratedColumnsStayNative) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, "
            "g Int64 GENERATED ALWAYS AS (v * 2) VIRTUAL, "
            "h Int64 NOT NULL GENERATED ALWAYS AS (COALESCE(v, 0) + k) VIRTUAL, "
            "w Double GENERATED ALWAYS AS (v + 1) VIRTUAL, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/t` (k, v) VALUES (1l, 10l), (2l, NULL), (3l, 30l);");
        f.Check("SELECT k, g, h FROM `/Root/t` ORDER BY k;", "[[1;[20];11];[2;#;2];[3;[60];33]]", true);
        f.Check("SELECT CAST(w AS Int64) AS w FROM `/Root/t` ORDER BY k;", "[[[11]];[#];[[31]]]", true);
        f.Check("SELECT k FROM `/Root/t` WHERE g > 20 ORDER BY g;", "[[3]]", true);
        f.Check("SELECT SUM(g) AS s, COUNT(g) AS n FROM `/Root/t`;", "[[[80];2u]]", true);
        f.Check("SELECT a.k, b.g FROM `/Root/t` AS a JOIN `/Root/t` AS b ON a.h = b.h ORDER BY a.k;",
            "[[1;[20]];[2;#];[3;[60]]]", true);
        f.Check("SELECT k FROM `/Root/t` ORDER BY k;", "[[1];[2];[3]]", true);
        f.Run("UPDATE `/Root/t` SET v = 7l WHERE k = 2l;");
        f.Check("SELECT g, h FROM `/Root/t` WHERE k = 2l;", "[[[14];9]]", true);
    }

    Y_UNIT_TEST(NativeUsingJoinsPreserveMergedKeys) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/l` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));"
            "CREATE TABLE `/Root/r` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));"
            "CREATE TABLE `/Root/out` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/l` (k, v) VALUES (1l, 10l), (2l, 20l);");
        f.Run("UPSERT INTO `/Root/r` (k, v) VALUES (2l, 200l), (3l, 300l);");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[2;20]]"}, {"LEFT", "[[1;10];[2;20]]"},
                {"RIGHT", "[[2;20];[3;300]]"}, {"FULL", "[[1;10];[2;20];[3;300]]"}}) {
            const TString source = "SELECT COALESCE(k, -1l) AS k, COALESCE(l.v, r.v, -1l) AS v "
                "FROM `/Root/l` AS l " + kind + " JOIN `/Root/r` AS r USING(k)";
            f.Check(source + " ORDER BY k;", expected);
            f.Run("DELETE FROM `/Root/out`;");
            f.Run("INSERT INTO `/Root/out` (k, v) " + source + ";", true);
            f.Check("SELECT k, COALESCE(v, -1l) AS v FROM `/Root/out` ORDER BY k;", expected);
        }
        f.Check("SELECT COALESCE(k, -1l) AS k FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r USING(k) "
            "FULL JOIN `/Root/out` AS o USING(k) ORDER BY k;", "[[1];[2];[3]]");
        f.Check("SELECT COALESCE(l.k, -1l) AS a, COALESCE(r.k, -1l) AS b "
            "FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r USING(k) ORDER BY a, b;",
            "[[-1;3];[1;-1];[2;2]]");
        f.Run("UPSERT INTO `/Root/l` (k, v) VALUES (4l, NULL);");
        f.Run("UPSERT INTO `/Root/r` (k, v) VALUES (4l, NULL);");
        f.Check("SELECT COALESCE(k, -1l) AS k, COALESCE(v, -1l) AS v FROM `/Root/l` AS l "
            "FULL JOIN `/Root/r` AS r USING(k, v) ORDER BY k, v;",
            "[[1;10];[2;20];[2;200];[3;300];[4;-1];[4;-1]]");
    }

    Y_UNIT_TEST(NativeUsingSupportsEveryJoinKind) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/l` (k Int64 NOT NULL, PRIMARY KEY(k));"
            "CREATE TABLE `/Root/r` (k Int32 NOT NULL, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/l` (k) VALUES (1l), (2l);");
        f.Run("UPSERT INTO `/Root/r` (k) VALUES (2), (3);");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[2]]"}, {"LEFT", "[[1];[2]]"}, {"RIGHT", "[[2];[3]]"},
                {"FULL", "[[1];[2];[3]]"}, {"LEFT SEMI", "[[2]]"}, {"RIGHT SEMI", "[[2]]"},
                {"LEFT ONLY", "[[1]]"}, {"RIGHT ONLY", "[[3]]"}, {"EXCLUSION", "[[1];[3]]"}}) {
            f.Check("SELECT COALESCE(k, -1l) AS k FROM `/Root/l` AS l " + kind +
                " JOIN `/Root/r` AS r USING(k) ORDER BY k;", expected);
        }
        f.Check("SELECT COALESCE(k, -1l) AS k FROM (SELECT * FROM `/Root/l` AS l "
            "FULL JOIN `/Root/r` AS r USING(k)) AS s ORDER BY k;", "[[1];[2];[3]]");
        f.Check("SELECT * FROM `/Root/l` AS l LEFT SEMI JOIN `/Root/r` AS r USING(k) ORDER BY k;", "[[2]]");
        f.Check("SELECT l.* FROM `/Root/l` AS l LEFT ONLY JOIN `/Root/r` AS r USING(k) ORDER BY k;", "[[1]]");
        f.Check("SELECT r.* FROM `/Root/l` AS l RIGHT ONLY JOIN `/Root/r` AS r USING(k) ORDER BY k;", "[[3]]");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[0u]]"}, {"LEFT", "[[1u]]"}, {"RIGHT", "[[1u]]"},
                {"FULL", "[[2u]]"}, {"LEFT SEMI", "[[0u]]"}, {"RIGHT SEMI", "[[0u]]"},
                {"LEFT ONLY", "[[1u]]"}, {"RIGHT ONLY", "[[1u]]"}, {"EXCLUSION", "[[2u]]"}}) {
            f.Check("SELECT COUNT(*) FROM (SELECT NULL AS k) AS l " + kind +
                " JOIN (SELECT NULL AS k) AS r USING(k);", expected);
        }
    }

    Y_UNIT_TEST(NativeUsingNormalizesDecimalKeys) {
        TCoverageFixture f(true);
        f.Schema("CREATE TABLE `/Root/l` (id Int64 NOT NULL, k Decimal(10,2), PRIMARY KEY(id));"
            "CREATE TABLE `/Root/r` (id Int64 NOT NULL, k Decimal(12,3), PRIMARY KEY(id));");
        f.Run("UPSERT INTO `/Root/l` (id, k) VALUES (1l, CAST('1.20' AS Decimal(10,2))), "
            "(2l, CAST('2.30' AS Decimal(10,2))), (3l, NULL);");
        f.Run("UPSERT INTO `/Root/r` (id, k) VALUES (1l, CAST('1.200' AS Decimal(12,3))), "
            "(2l, CAST('3.400' AS Decimal(12,3))), (3l, NULL);");
        for (const auto& [kind, expected] : TVector<std::pair<TString, TString>>{
                {"INNER", "[[1u]]"}, {"LEFT", "[[3u]]"}, {"RIGHT", "[[3u]]"},
                {"FULL", "[[5u]]"}, {"LEFT SEMI", "[[1u]]"}, {"RIGHT SEMI", "[[1u]]"},
                {"LEFT ONLY", "[[2u]]"}, {"RIGHT ONLY", "[[2u]]"}, {"EXCLUSION", "[[4u]]"}}) {
            f.Check("SELECT COUNT(*) FROM `/Root/l` AS l " + kind + " JOIN `/Root/r` AS r USING(k);", expected);
        }
    }

    Y_UNIT_TEST_TWIN(CompactMembershipPreservesNullSemantics, Native) {
        // Legacy YqlSelect rejects COMPACT and needs the YQL optimizer retry.
        // The native frontend must handle it with optimizer fallback disabled.
        TCoverageFixture f(Native, /*optimizerFallback=*/!Native);
        f.Schema("CREATE TABLE `/Root/t` (k Int64 NOT NULL, v Int64, PRIMARY KEY(k));");
        f.Run("UPSERT INTO `/Root/t` (k, v) VALUES (1l, 10l), (2l, NULL), (3l, 30l);");
        for (const TString rhs : {"(10l, NULL)", "(SELECT v FROM `/Root/t` WHERE k <= 2l)",
                "(SELECT v FROM `/Root/t` WHERE k < 0l)"}) {
            for (const TString negation : {"", "NOT "}) {
                const TString prefix = "SELECT k, v " + negation + "IN ";
                const TString suffix = " AS member FROM `/Root/t` ORDER BY k;";
                const auto baseline = f.Run(prefix + rhs + suffix, Native);
                const auto before = GetNewRBOCompileCounters(f.Kikimr);
                const auto compact = f.Run(prefix + "COMPACT " + rhs + suffix, Native);
                const auto after = GetNewRBOCompileCounters(f.Kikimr);
                UNIT_ASSERT_VALUES_EQUAL(after.first, before.first + (Native ? 1 : 0));
                UNIT_ASSERT_VALUES_EQUAL(after.second, before.second + (Native ? 0 : 1));
                CompareYson(FormatResultSetYson(compact.GetResultSet(0)), FormatResultSetYson(baseline.GetResultSet(0)));
            }
        }
        f.Check("SELECT k FROM `/Root/t` WHERE v IN COMPACT (SELECT v FROM `/Root/t` WHERE k <= 2l) ORDER BY k;", "[[1]]");
    }
}

} // namespace NKikimr::NKqp
