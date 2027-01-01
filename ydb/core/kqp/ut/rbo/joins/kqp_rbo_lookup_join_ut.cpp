#include <ydb/core/kqp/ut/common/kqp_stream_lookup_ut_helpers.h>
#include <ydb/core/kqp/ut/common/kqp_rbo_ut_settings.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/rbo/kqp_rbo_yql_plan_helpers.h>
#include <ydb/public/lib/ydb_cli/common/format.h>

#include <library/cpp/testing/unittest/registar.h>

#include <cctype>
#include <optional>
#include <tuple>

namespace NKikimr {
namespace NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

namespace {

void PrintPlan(const TString& plan, bool analyzeMode) {
    NYdb::NConsoleClient::TQueryPlanPrinter queryPlanPrinter(
        NYdb::NConsoleClient::EDataFormat::PrettyTable,
        analyzeMode, Cout, /*maxWidth=*/0
    );
    queryPlanPrinter.Print(plan);
}

} // namespace

Y_UNIT_TEST_SUITE(KqpRboLookupJoin) {

    Y_UNIT_TEST_TWIN(LookupJoins_oldRbo, ScalarHashJoinForMap) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        appConfig.MutableTableServiceConfig()->SetUseScalarHashJoinForMap(ScalarHashJoinForMap);
        appConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        // appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());
        appConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Table` (
                Key Int32,
                SubKey1 Int32,
                SubKey2 String,
                Value1 String,
                Value2 String,
                PRIMARY KEY (Key, SubKey1, SubKey2),
                INDEX Index1_12 GLOBAL ON (SubKey1, SubKey2),
                INDEX Index1_21 GLOBAL ON (SubKey2, Value1),
                INDEX Index1_212 GLOBAL ON (SubKey2) COVER (Value2)
            );

            CREATE TABLE `/Root/Table2` (
                Key Int32,
                SubKey1 Int32,
                SubKey2 String,
                Value1 String,
                Value2 String,
                PRIMARY KEY (Key, SubKey1, SubKey2),
                INDEX Index2_12 GLOBAL ON (SubKey1, SubKey2),
                INDEX Index2_21 GLOBAL ON (SubKey2, Value1),
                INDEX Index2_212 GLOBAL ON (SubKey2) COVER (Value2)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        result = session.ExecuteDataQuery(Q_(R"(
            UPSERT INTO `/Root/Table` (Key, SubKey1, SubKey2, Value1, Value2) VALUES
                (0, 0, "0", "1", "1"),
                (0, 0, "1", "2", "2"),
                (0, 1, "0", "3", "3"),
                (0, 1, "1", "4", "4"),
                (1, 0, "0", "5", "5"),
                (1, 0, "1", "6", "6"),
                (1, 1, "0", "7", "7"),
                (1, 1, "1", "8", "8");

            UPSERT INTO `/Root/Table2` (Key, SubKey1, SubKey2, Value1, Value2) VALUES
                (0, 0, "0", "1", "1"),
                (0, 0, "1", "2", "2"),
                (0, 1, "0", "3", "3"),
                (0, 1, "1", "4", "4"),
                (1, 0, "0", "15", "15"),
                (1, 0, "1", "16", "16"),
                (1, 1, "0", "17", "17"),
                (1, 1, "1", "18", "18");    
            )"), TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        db = kikimr.GetTableClient();
        session = db.CreateSession().GetValueSync().GetSession();
        auto db2 = kikimr.GetQueryClient();
        auto session2 = db2.GetSession().GetValueSync().GetSession();

        std::vector<std::string> queries = {
            R"(
                -- MapJoin, PK left / PK right
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value1 = t2.Value1
                WHERE t1.Key = 0 AND t2.Key = 0
                ORDER BY t1.Value2, t2.Value2;
            )",
            R"(
                -- MapJoin, Index12 left side stream lookup for Value1+Value2 / PK right
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value1 = t2.Value1
                WHERE t1.SubKey1 = 0 AND t1.SubKey2 = "0" AND t2.Key = 0
                ORDER BY t1.Value2, t2.Value2;
            )",
            R"(
                -- MapJoin, PK left / Index21 right side stream lookup for Value2
                SELECT t1.Value2, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value2 = t2.Value2
                WHERE t1.Key = 0 AND t2.SubKey2 = "0"
                ORDER BY t1.Value2, t2.Value1;
            )",
            R"(
                -- MapJoin, Index212 left / Index212 right, no stream lookup needed
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value2 = t2.Value2
                WHERE t1.SubKey2 = "1" AND t2.SubKey2 = "1"
                ORDER BY t1.Value2, t2.Value2;
            )",
            R"(
                -- LookupJoin, PK left / PK right (probe t2 by Key)
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Key = t2.Key
                WHERE t1.Key >= 0
                ORDER BY t1.Value1, t2.Value1;
            )",
            R"(
                -- LookupJoin, Index12 left / PK right (t1 via Index12 filter, probe t2 PK)
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Key = t2.Key
                WHERE t1.SubKey1 = 0 AND t1.SubKey2 = "0"
                ORDER BY t1.Value1, t2.Value1;
            )",
            R"(
                -- LookupJoin, PK left / Index21 right (probe t2 by SubKey2 and need t2.Value1)
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.SubKey2 = t2.SubKey2
                WHERE t1.Key = 1
                ORDER BY t1.Value1, t2.Value1;
            )",
            R"(
                -- LookupJoin, Index212 left / Index212 right
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.SubKey2 = t2.SubKey2
                WHERE t1.SubKey2 >= "0"
                ORDER BY t1.Value2, t2.Value2;
            )",
        };

        std::vector<std::string> results = {
            R"([[["1"];["1"]];[["2"];["2"]];[["3"];["3"]];[["4"];["4"]]])",
            R"([[["1"];["1"]]])",
            R"([[["1"];["1"]];[["3"];["3"]]])",
            R"([[["2"];["2"]];[["4"];["4"]]])",
            R"([[["1"];["1"]];[["1"];["2"]];[["1"];["3"]];[["1"];["4"]];[["2"];["1"]];[["2"];["2"]];[["2"];["3"]];[["2"];["4"]];[["3"];["1"]];[["3"];["2"]];[["3"];["3"]];[["3"];["4"]];[["4"];["1"]];[["4"];["2"]];[["4"];["3"]];[["4"];["4"]];[["5"];["15"]];[["5"];["16"]];[["5"];["17"]];[["5"];["18"]];[["6"];["15"]];[["6"];["16"]];[["6"];["17"]];[["6"];["18"]];[["7"];["15"]];[["7"];["16"]];[["7"];["17"]];[["7"];["18"]];[["8"];["15"]];[["8"];["16"]];[["8"];["17"]];[["8"];["18"]]])",
            R"([[["1"];["1"]];[["1"];["2"]];[["1"];["3"]];[["1"];["4"]];[["5"];["15"]];[["5"];["16"]];[["5"];["17"]];[["5"];["18"]]])",
            R"([[["5"];["1"]];[["5"];["15"]];[["5"];["17"]];[["5"];["3"]];[["6"];["16"]];[["6"];["18"]];[["6"];["2"]];[["6"];["4"]];[["7"];["1"]];[["7"];["15"]];[["7"];["17"]];[["7"];["3"]];[["8"];["16"]];[["8"];["18"]];[["8"];["2"]];[["8"];["4"]]])",
            R"([[["1"];["1"]];[["1"];["15"]];[["1"];["17"]];[["1"];["3"]];[["2"];["16"]];[["2"];["18"]];[["2"];["2"]];[["2"];["4"]];[["3"];["1"]];[["3"];["15"]];[["3"];["17"]];[["3"];["3"]];[["4"];["16"]];[["4"];["18"]];[["4"];["2"]];[["4"];["4"]];[["5"];["1"]];[["5"];["15"]];[["5"];["17"]];[["5"];["3"]];[["6"];["16"]];[["6"];["18"]];[["6"];["2"]];[["6"];["4"]];[["7"];["1"]];[["7"];["15"]];[["7"];["17"]];[["7"];["3"]];[["8"];["16"]];[["8"];["18"]];[["8"];["2"]];[["8"];["4"]]])",
        };

        struct TCase {
            bool Lookup;
            TVector<TString> Impls;
        };
        const std::vector<TCase> cases = {
            {false, {}},
            {false, {"Index1_12/indexImplTable"}},
            {false, {"Index2_21/indexImplTable"}},
            {false, {"Index1_212/indexImplTable", "Index2_212/indexImplTable"}},
            {true,  {}},
            {true,  {"Index1_12/indexImplTable"}},
            {true,  {"Index2_21/indexImplTable"}},
            {true,  {"Index1_212/indexImplTable", "Index2_212/indexImplTable"}},
        };

        const std::string header = "PRAGMA ydb.OptDisableAutoIndexSelection = \"false\";\n";
        for (ui32 i = 0; i < queries.size(); ++i) {
            const std::string query = header + queries[i];
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            //Cout << FormatResultSetYson(result.GetResultSet(0)) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), results[i]);
            Cout << query << "\n";
            auto result2 = session2.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                ).ExtractValueSync();
            UNIT_ASSERT_C(result2.IsSuccess(), result2.GetIssues().ToString());
            const auto plan = TString{*result2.GetStats()->GetPlan()};
            PrintPlan(plan, /*analyzeMode=*/false);
            const auto ast = TString{*result2.GetStats()->GetAst()};
            Cout << "Plan AST:\n" << ast;

            const bool lookupPlan = plan.Contains("InnerJoin (Lookup)") || plan.Contains("TableLookupJoin");
            if (cases[i].Lookup) {
                UNIT_ASSERT_C(lookupPlan, "query #" << i << " expected a lookup join, plan:\n" << plan);
            } else {
                const TStringBuf expectedJoin = ScalarHashJoinForMap ? "InnerJoin (ScalarHash)" : "InnerJoin (Map)";
                UNIT_ASSERT_C(plan.Contains(expectedJoin), "query #" << i << " expected " << expectedJoin << ", plan:\n" << plan);
                UNIT_ASSERT_C(!lookupPlan, "query #" << i << " expected no lookup join, plan:\n" << plan);
            }

            if (cases[i].Impls.empty()) {
                UNIT_ASSERT_C(!ast.Contains("indexImplTable"), "query #" << i << " expected only main-table reads, ast:\n" << ast);
            } else {
                for (const auto& impl : cases[i].Impls) {
                    UNIT_ASSERT_C(ast.Contains(impl), "query #" << i << " expected " << impl << ", ast:\n" << ast);
                    UNIT_ASSERT_C(plan.Contains("indexImplTable"), "query #" << i << " expected an index read, plan:\n" << plan);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(LookupJoinByIndexWithConstPrefix, AllPointPrefixes) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        appConfig.MutableTableServiceConfig()->SetEnablePruneKeyColumns(true);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(AllPointPrefixes);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        // FIXME: Remove these zero-statistics overrides once missing table statistics are handled properly.
        NKikimrKqp::TKqpSetting statistics;
        statistics.SetName("OptOverrideStatistics");
        statistics.SetValue(R"({
            "/Root/t1": {"n_rows": 0, "byte_size": 0},
            "/Root/t2/idx_c_b/indexImplTable": {"n_rows": 0, "byte_size": 0},
            "/Root/t3/idx_c/indexImplTable": {"n_rows": 0, "byte_size": 0},
            "/Root/t4/idx_c_d/indexImplTable": {"n_rows": 0, "byte_size": 0}
        })");
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false).SetKqpSettings({statistics}));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                a Int64,
                PRIMARY KEY (a)
            );

            CREATE TABLE `/Root/t2` (
                a Int64,
                b Int64,
                c Int32,
                PRIMARY KEY (a)
            );

            CREATE TABLE `/Root/t3` (
                a Int64,
                b Int64,
                c Int32,
                PRIMARY KEY (a)
            );

            CREATE TABLE `/Root/t4` (
                a Int64,
                b Int64,
                c Int32,
                d Int32,
                PRIMARY KEY (a)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 a : {1, 2, 3, 4}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("a").OptionalInt64(a)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        for (const auto* table : {"/Root/t2", "/Root/t3"}) {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [a, b, c] : TVector<std::tuple<i64, i64, i32>>{
                     {10, 1, 0}, {11, 2, 1}, {12, 3, 0}, {13, 3, 0}, {14, 5, 0}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("a").OptionalInt64(a)
                    .AddMember("b").OptionalInt64(b)
                    .AddMember("c").OptionalInt32(c)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert(table, rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [a, b, c, d] : TVector<std::tuple<i64, i64, i32, i32>>{
                     {10, 1, 0, 7}, {11, 2, 1, 7}, {12, 3, 0, 7}, {13, 3, 0, 8}, {14, 5, 0, 7}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("a").OptionalInt64(a)
                    .AddMember("b").OptionalInt64(b)
                    .AddMember("c").OptionalInt32(c)
                    .AddMember("d").OptionalInt32(d)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t4", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        // BulkUpsert does not support tables with sync indexes, so indexes are built after loading.
        for (const auto* addIndex : {
                 "ALTER TABLE `/Root/t2` ADD INDEX idx_c_b GLOBAL ON (c, b);",
                 // Both indexes fit the predicate equally well, so idx_c wins by name. The lookup join has to redirect
                 // the read to idx_c_b, where the join key follows the point prefix.
                 "ALTER TABLE `/Root/t3` ADD INDEX idx_c GLOBAL ON (c) COVER (b);",
                 "ALTER TABLE `/Root/t3` ADD INDEX idx_c_b GLOBAL ON (c, b);",
                 // idx_c_d pins more key columns, so it wins for the predicate although it does not cover b.
                 // The lookup join has to probe the covering idx_c_b instead.
                 "ALTER TABLE `/Root/t4` ADD INDEX idx_c_d GLOBAL ON (c, d);",
                 "ALTER TABLE `/Root/t4` ADD INDEX idx_c_b GLOBAL ON (c, b) COVER (d);",
             }) {
            schemeResult = session.ExecuteSchemeQuery(addIndex).GetValueSync();
            UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());
        }

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto explain = [&](const TString& query) {
            auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
            return std::make_pair(TString{*explained.GetStats()->GetAst()}, TString{*explained.GetStats()->GetPlan()});
        };

        for (const auto& [query, index] : TVector<std::pair<TString, TString>>{
                 {"SELECT a, b, c FROM `/Root/t3` WHERE c = 0;", "/Root/t3/idx_c/indexImplTable"},
                 {"SELECT a, b, c, d FROM `/Root/t4` WHERE c = 0 AND d = 7;", "/Root/t4/idx_c_d/indexImplTable"},
                 {"SELECT a, b, c FROM `/Root/t2` WHERE c = 0 AND b > 1;", "/Root/t2/idx_c_b/indexImplTable"},
                 {"SELECT a, b, c, d FROM `/Root/t4` WHERE c = 0 AND d > 7;", "/Root/t4/idx_c_d/indexImplTable"}}) {
            const auto [ast, plan] = explain(query);
            UNIT_ASSERT_C(ast.Contains(index), "expected a read of " << index << ", ast:\n" << ast);
        }

        struct TCase {
            TString Table;
            TString Predicate;
            TString Result;
            // The index chosen for the predicate, when it is not the one to lookup by.
            TString PredicateIndex;
        };

        const TString allRows = R"([[[1];[10];[1];[0]];[[3];[12];[3];[0]];[[3];[13];[3];[0]]])";
        const TVector<TCase> cases = {
            {"t2", "t.c = 0", allRows, ""},
            {"t3", "t.c = 0", allRows, "idx_c"},
            {"t4", "t.c = 0 AND t.d = 7", R"([[[1];[10];[1];[0]];[[3];[12];[3];[0]]])", "idx_c_d"},
            // The whole predicate is pushed into the ranges of the read, so only the point prefix c is left for the lookup.
            // The range b > 1 has to be applied to fetched rows: the lookup by b = 1 finds a row, which it filters out.
            {"t2", "t.c = 0 AND t.b > 1", R"([[[3];[12];[3];[0]];[[3];[13];[3];[0]]])", ""},
            // The range d > 7 is pushed into idx_c_d, the lookup by idx_c_b has to apply it to fetched rows.
            {"t4", "t.c = 0 AND t.d > 7", R"([[[3];[13];[3];[0]]])", "idx_c_d"},
        };

        for (const auto& [table, predicate, expected, predicateIndex] : cases) {
            // The lookup goes through idx_c_b: c is a constant point prefix and b is the lookup key.
            const TString query = Sprintf(R"(
                SELECT t1.a AS t1_a, t.a AS t_a, t.b AS t_b, t.c AS t_c
                FROM `/Root/t1` AS t1
                JOIN `/Root/%s` AS t
                  ON t1.a = t.b
                WHERE %s
                ORDER BY t_a;
            )", table.c_str(), predicate.c_str());

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), table << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), expected, table);

            const auto [ast, plan] = explain(query);
            if (!AllPointPrefixes && !predicateIndex.empty()) {
                // Only the point prefix of the index chosen for the predicate is known, and b does not follow it.
                UNIT_ASSERT_C(!ast.Contains("/Root/" + table + "/idx_c_b/indexImplTable"), table << ": expected no lookup by idx_c_b, ast:\n" << ast);
                continue;
            }

            UNIT_ASSERT_C(ast.Contains("KqpIndexLookupJoin"), table << ": expected a lookup join, ast:\n" << ast);
            UNIT_ASSERT_C(plan.Contains("TableLookupJoin"), table << ": expected a lookup join, plan:\n" << plan);
            UNIT_ASSERT_C(ast.Contains("/Root/" + table + "/idx_c_b/indexImplTable"), table << ": expected a lookup by idx_c_b, ast:\n" << ast);
            if (!predicateIndex.empty()) {
                const TString predicateIndexTable = "/Root/" + table + "/" + predicateIndex + "/indexImplTable";
                UNIT_ASSERT_C(!ast.Contains(predicateIndexTable), table << ": expected no read of " << predicateIndex << ", ast:\n" << ast);
            }
            UNIT_ASSERT_C(ast.Contains(R"('('"AllowNullKeysPrefixSize" '"1"))"), table << ": expected a lookup by a point prefix, ast:\n" << ast);
        }
    }

    // Returns stream lookups into the table. The AST binds the table and parts of the lookup settings
    // to variables, so the variables of a returned lookup are substituted with their values.
    TVector<TString> StreamLookupsInto(const TString& ast, const TString& table) {
        THashMap<TString, TString> values;
        TVector<TString> lookups;
        TStringBuf rest = ast;
        TString tableVar;
        for (TStringBuf line; rest.NextTok('\n', line);) {
            if (line.StartsWith("(let $") && line.EndsWith(")")) {
                const size_t nameEnd = line.find(' ', 5);
                const TString var(line.substr(5, nameEnd - 5));
                values[var] = TString(line.substr(nameEnd + 1, line.size() - nameEnd - 2));
                if (line.Contains("(KqpTable '\"" + table + "\"")) {
                    tableVar = " " + var + " ";
                }
            }
            if (!tableVar.empty() && line.Contains("(KqpCnStreamLookup ") && line.Contains(tableVar)) {
                lookups.emplace_back(line);
            }
        }

        auto substitute = [&](const TString& text) {
            TString result;
            size_t i = 0;
            while (i < text.size()) {
                if (text[i] == '$') {
                    size_t end = i + 1;
                    while (end < text.size() && std::isdigit(static_cast<unsigned char>(text[end]))) {
                        ++end;
                    }
                    if (const auto it = values.find(text.substr(i, end - i)); it != values.end()) {
                        result += it->second;
                        i = end;
                        continue;
                    }
                }
                result += text[i++];
            }
            return result;
        };

        for (auto& lookup : lookups) {
            for (int depth = 0; depth < 3; ++depth) {
                lookup = substitute(lookup);
            }
        }
        return lookups;
    }

    Y_UNIT_TEST_QUAD(LookupJoinByNonCoveringIndexWithConstPrefix, AllPointPrefixes, CoveringPredicateIndex) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        appConfig.MutableTableServiceConfig()->SetEnablePruneKeyColumns(true);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(AllPointPrefixes);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                id Int64 NOT NULL,
                c  Int32,
                k  Int64,
                v  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/t2` (
                k Int64 NOT NULL,
                c Int32,
                PRIMARY KEY (k)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            TVector<std::tuple<i64, i32, i64, i64>> facts;
            for (i64 id = 0; id < 100; ++id) {
                facts.emplace_back(id, 0, id, id + 1000);
            }
            // A second match for k = 17, and a row which the point prefix c = 0 excludes.
            facts.emplace_back(100, 0, 17, 2000);
            facts.emplace_back(101, 1, 42, 3000);
            for (const auto& [id, c, k, v] : facts) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .AddMember("c").OptionalInt32(c)
                    .AddMember("k").OptionalInt64(k)
                    .AddMember("v").OptionalInt64(v)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            // k = 500 has no match in the index.
            for (const auto& [k, c] : TVector<std::pair<i64, i32>>{{17, 0}, {42, 0}, {50, 1}, {500, 0}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("k").Int64(k)
                    .AddMember("c").OptionalInt32(c)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t2", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        // BulkUpsert does not support tables with sync indexes, so the index is built after loading.
        // The index does not cover v.
        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t1` ADD INDEX idx_c_k GLOBAL ON (c, k);").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());
        if (CoveringPredicateIndex) {
            // A covering index which fits the predicate as well: the read is redirected to it, and the lookup join
            // still has to reach the non-covering idx_c_k, whose key has the join key after the point prefix.
            schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t1` ADD INDEX idx_c GLOBAL ON (c) COVER (k, v);").GetValueSync();
            UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());
        }

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();

        // f is large and d is small, so d has to probe f: by the point prefix c and the join key k in idx_c_k,
        // and then by the primary key in t1 for v.
        const TString query = R"(
            PRAGMA ydb.OptimizerHints = 'Rows(f # 300000) Bytes(f # 10000000) Rows(d # 2) Bytes(d # 20)';
            SELECT f.id, f.v
            FROM `/Root/t1` AS f
            JOIN `/Root/t2` AS d
              ON f.k = d.k
            WHERE f.c = 0 AND d.c = 0
            ORDER BY f.id;
        )";

        auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), R"([[17;[1017]];[42;[1042]];[100;[2000]]])");

        auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const auto ast = TString{*explained.GetStats()->GetAst()};

        auto streamLookupsInto = [&](const TString& table) { return StreamLookupsInto(ast, table); };

        const auto indexLookups = streamLookupsInto("/Root/t1/idx_c_k/indexImplTable");
        if (!AllPointPrefixes) {
            // The index is chosen for the predicate only, so the read cannot be replaced by a lookup.
            UNIT_ASSERT_C(indexLookups.empty(), "expected no lookup by idx_c_k, ast:\n" << ast);
            if (CoveringPredicateIndex) {
                UNIT_ASSERT_C(ast.Contains("/Root/t1/idx_c/indexImplTable"), "expected the read redirected to idx_c, ast:\n" << ast);
            }
            return;
        }

        UNIT_ASSERT_VALUES_EQUAL_C(indexLookups.size(), 1, ast);
        UNIT_ASSERT_C(indexLookups[0].Contains(R"('('"Strategy" '"LookupJoinRows") '('"AllowNullKeysPrefixSize" '"1"))"),
                      "expected a lookup join by the point prefix, ast:\n" << ast);

        // The primary key has no nulls, so the main table lookup does not allow null keys: the rows without a match
        // in the index come with a missing key, which is not looked up.
        const auto mainLookups = streamLookupsInto("/Root/t1");
        UNIT_ASSERT_VALUES_EQUAL_C(mainLookups.size(), 1, ast);
        UNIT_ASSERT_C(mainLookups[0].Contains(R"('('"Strategy" '"LookupJoinRows") '('"AllowNullKeysPrefixSize" '"0"))"),
                      "expected a lookup join by the primary key, ast:\n" << ast);

        // The index lookup feeds the main table lookup directly, so a single lookup join consumes the result.
        size_t lookupJoins = 0;
        for (size_t pos = ast.find("(KqpIndexLookupJoin "); pos != TString::npos; pos = ast.find("(KqpIndexLookupJoin ", pos + 1)) {
            ++lookupJoins;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(lookupJoins, 1, ast);
    }

    Y_UNIT_TEST_TWIN(LookupJoinBackToMainTable, AllPointPrefixes) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        appConfig.MutableTableServiceConfig()->SetEnablePruneKeyColumns(true);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(AllPointPrefixes);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                id Int64 NOT NULL,
                c  Int32,
                x  Int32,
                v  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/t2` (
                id Int64 NOT NULL,
                PRIMARY KEY (id)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 id = 0; id <= 100; ++id) {
                // Only id = 100 is excluded by the predicate c = 0.
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .AddMember("c").OptionalInt32(id == 100 ? 1 : 0)
                    .AddMember("x").OptionalInt32(id % 5)
                    .AddMember("v").OptionalInt64(id + 1000)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            // id = 100 is excluded by the predicate, id = 500 has no match.
            for (i64 id : {17, 42, 100, 500}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t2", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        // BulkUpsert does not support tables with sync indexes, so the index is built after loading. The index covers
        // the read and fits the predicate, so the read is redirected to it. Its key is (c, x, id): x separates the point
        // prefix c from the join key id, so the index cannot be probed by the join key, and the main table can.
        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t1` ADD INDEX idx_c_x GLOBAL ON (c, x) COVER (v);").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const TString query = R"(
            PRAGMA ydb.OptimizerHints = 'Rows(f # 300000) Bytes(f # 10000000) Rows(d # 2) Bytes(d # 20)';
            SELECT f.id, f.v
            FROM `/Root/t1` AS f
            JOIN `/Root/t2` AS d
              ON f.id = d.id
            WHERE f.c = 0
            ORDER BY f.id;
        )";

        auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), R"([[17;[1017]];[42;[1042]]])");

        auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const auto ast = TString{*explained.GetStats()->GetAst()};

        // The cost-based target choice also considers the main table, with or without point prefixes.
        const auto mainLookups = StreamLookupsInto(ast, "/Root/t1");
        if (!AllPointPrefixes) {
            // idx_c_x, chosen for the predicate, cannot be probed by the join key, but the main table is a target without
            // point prefixes too: the 2 rows of t2 probe t1 by its primary key instead of reading idx_c_x.
            UNIT_ASSERT_C(!ast.Contains("/Root/t1/idx_c_x/indexImplTable"), "expected no read of idx_c_x, ast:\n" << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(mainLookups.size(), 1, "expected a lookup join into t1, ast:\n" << ast);
            return;
        }

        UNIT_ASSERT_VALUES_EQUAL_C(mainLookups.size(), 1, ast);
        UNIT_ASSERT_C(mainLookups[0].Contains(R"('('"Strategy" '"LookupJoinRows"))"), "expected a lookup join into t1, ast:\n" << ast);
        UNIT_ASSERT_C(!ast.Contains("/Root/t1/idx_c_x/indexImplTable"), "expected no read of idx_c_x, ast:\n" << ast);

        // The lookup join has statistics of its own, not those of its left input, and costs the lookups of both left
        // rows, at least a probe each.
        const auto plan = NYqlTests::GetSimplifiedPlan(TString{*explained.GetStats()->GetPlan()});
        const auto* lookupJoin = NYqlTests::FindOperatorByStringField(plan, "JoinAlgo", "Lookup");
        UNIT_ASSERT_C(lookupJoin, plan);
        UNIT_ASSERT_C(lookupJoin->GetMapSafe().contains("E-Rows"), plan);
        UNIT_ASSERT_C(lookupJoin->GetMapSafe().at("E-Cost").GetDoubleSafe() >= 2 * 1000.0, plan); // the default probe cost
    }

    Y_UNIT_TEST(LookupJoinByNonCoveringIndexNullablePk) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        appConfig.MutableTableServiceConfig()->SetEnablePruneKeyColumns(true);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        // The primary key is nullable, so the main table lookup has to allow null keys.
        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                id Int64,
                c  Int32,
                k  Int64,
                v  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/t2` (
                k Int64 NOT NULL,
                c Int32,
                PRIMARY KEY (k)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            TVector<std::tuple<std::optional<i64>, i32, i64, i64>> facts;
            for (i64 id = 0; id < 100; ++id) {
                facts.emplace_back(id, 0, id, id + 1000);
            }
            // A second match for k = 17, a row which the point prefix c = 0 excludes, and a row with a null primary key.
            facts.emplace_back(100, 0, 17, 2000);
            facts.emplace_back(101, 1, 42, 3000);
            facts.emplace_back(std::nullopt, 0, 42, 4000);
            for (const auto& [id, c, k, v] : facts) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").OptionalInt64(id)
                    .AddMember("c").OptionalInt32(c)
                    .AddMember("k").OptionalInt64(k)
                    .AddMember("v").OptionalInt64(v)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            // k = 500 has no match in the index.
            for (const auto& [k, c] : TVector<std::pair<i64, i32>>{{17, 0}, {42, 0}, {50, 1}, {500, 0}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("k").Int64(k)
                    .AddMember("c").OptionalInt32(c)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t2", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t1` ADD INDEX idx_c_k GLOBAL ON (c, k);").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const TString query = R"(
            PRAGMA ydb.OptimizerHints = 'Rows(f # 300000) Bytes(f # 10000000) Rows(d # 2) Bytes(d # 20)';
            SELECT f.id, f.v
            FROM `/Root/t1` AS f
            JOIN `/Root/t2` AS d
              ON f.k = d.k
            WHERE f.c = 0 AND d.c = 0
            ORDER BY f.v;
        )";

        auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), R"([[[17];[1017]];[[42];[1042]];[[100];[2000]];[#;[4000]]])");

        auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const auto ast = TString{*explained.GetStats()->GetAst()};

        const auto indexLookups = StreamLookupsInto(ast, "/Root/t1/idx_c_k/indexImplTable");
        UNIT_ASSERT_VALUES_EQUAL_C(indexLookups.size(), 1, ast);
        UNIT_ASSERT_C(indexLookups[0].Contains(R"('('"Strategy" '"LookupJoinRows") '('"AllowNullKeysPrefixSize" '"1"))"),
                      "expected a lookup join by the point prefix, ast:\n" << ast);

        // The main table lookup allows a null primary key.
        const auto mainLookups = StreamLookupsInto(ast, "/Root/t1");
        UNIT_ASSERT_VALUES_EQUAL_C(mainLookups.size(), 1, ast);
        UNIT_ASSERT_C(mainLookups[0].Contains(R"('('"Strategy" '"LookupJoinRows") '('"AllowNullKeysPrefixSize" '"1"))"),
                      "expected a lookup join by a nullable primary key, ast:\n" << ast);

        // A lookup join drops the rows without a match in the index before the main table lookup.
        size_t lookupJoins = 0;
        for (size_t pos = ast.find("(KqpIndexLookupJoin "); pos != TString::npos; pos = ast.find("(KqpIndexLookupJoin ", pos + 1)) {
            ++lookupJoins;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(lookupJoins, 2, ast);
    }

    // Review check: which table a lookup join probes when the join key is the whole primary key and a non-covering
    // index has a point prefix followed by the same key. Prints the plan shape, asserts only the result.
    Y_UNIT_TEST(ReviewLookupJoinIndexVsPrimaryKey) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        appConfig.MutableTableServiceConfig()->SetEnablePruneKeyColumns(true);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/t1` (
                id Int64 NOT NULL,
                c  Int32,
                v  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/t2` (
                id Int64 NOT NULL,
                PRIMARY KEY (id)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 id = 0; id <= 100; ++id) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .AddMember("c").OptionalInt32(id == 100 ? 1 : 0)
                    .AddMember("v").OptionalInt64(id + 1000)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t1", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 id : {17, 42, 100, 500}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t2", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        // Non-covering: v is not in the index.
        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/t1` ADD INDEX idx_c_id GLOBAL ON (c, id);").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const TString query = R"(
            PRAGMA ydb.OptimizerHints = 'Rows(f # 300000) Bytes(f # 10000000) Rows(d # 2) Bytes(d # 20)';
            SELECT f.id, f.v
            FROM `/Root/t1` AS f
            JOIN `/Root/t2` AS d
              ON f.id = d.id
            WHERE f.c = 0
            ORDER BY f.id;
        )";

        auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), R"([[17;[1017]];[42;[1042]]])");

        auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const auto ast = TString{*explained.GetStats()->GetAst()};

        size_t lookupJoins = 0;
        for (size_t pos = ast.find("(KqpIndexLookupJoin "); pos != TString::npos; pos = ast.find("(KqpIndexLookupJoin ", pos + 1)) {
            ++lookupJoins;
        }
        Cerr << "REVIEW-CHECK index lookups: " << StreamLookupsInto(ast, "/Root/t1/idx_c_id/indexImplTable").size()
             << ", main table lookups: " << StreamLookupsInto(ast, "/Root/t1").size()
             << ", lookup joins: " << lookupJoins << Endl;
        Cerr << "REVIEW-CHECK ast:\n" << ast << Endl;
    }

    Y_UNIT_TEST_TWIN(LookupJoinRepeatedPrefix, NewRbo) {
        auto settings = StreamLookupSettings(/*streamLookup=*/true, NewRbo);
        settings.AppConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(2);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE l (pk Int32, a Int32, b Int32, id Int32, PRIMARY KEY (pk))
                WITH (PARTITION_AT_KEYS = (2, 3, 4));
            CREATE TABLE r (tenant Int32, id Int32, ver Int32, PRIMARY KEY (tenant, id, ver));
        )").GetValueSync());
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            REPLACE INTO l (pk, a, b, id) VALUES (1, 7, 8, 10), (2, 8, 7, 10), (3, 7, NULL, 10), (4, 7, 7, 11);
            REPLACE INTO r (tenant, id, ver) VALUES (7, 10, 1), (7, 10, 2), (7, 11, 3), (7, 11, 4);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());

        // Only the last row satisfies both prefix equalities. Keep all unmatched left rows.
        auto result = ExecQueryAndTestResult(session, R"(
            SELECT l.pk, r.ver FROM l AS l
            LEFT JOIN (SELECT * FROM r WHERE tenant = 7) AS r
                ON l.a = r.tenant AND l.b = r.tenant AND l.id = r.id
            ORDER BY l.pk, r.ver;
        )", "[[[1];#];[[2];#];[[3];#];[[4];[3]];[[4];[4]]]");
        AssertTableReads(result, "/Root/r", 2);
    }

    Y_UNIT_TEST(MaterializedLookupCteLinks) {
        TKikimrRunner kikimr(StreamLookupSettings(/*streamLookup=*/false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateStreamLookupTables(session);

        auto check = [&](const TString& query, ui32 tx) {
            const auto result = session.ExplainDataQuery(query).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            NJson::TJsonValue plan;
            NJson::ReadJsonTree(result.GetPlan(), &plan, true);
            for (ui32 i = 0; i < 2; ++i) {
                const TString name = TStringBuilder() << "precompute_" << tx << "_" << i;
                UNIT_ASSERT_C(FindPlanNodeByKv(plan, "CTE Name", name).IsDefined(), result.GetPlan());
                UNIT_ASSERT_C(FindPlanNodeByKv(plan, "Subplan Name", "CTE " + name).IsDefined(), result.GetPlan());
            }
        };
        check(R"(
            SELECT l.Value, r.Value1 FROM KeyValue AS l INNER JOIN TwoShard AS r ON l.Key = r.Key;
            SELECT l.Value1, r.Value FROM TwoShard AS l LEFT JOIN KeyValue AS r ON l.Key = r.Key;
        )", 0);
        // Both materialized reads share a transaction after the computed count.
        check(R"(
            DECLARE $n AS Uint64;
            SELECT l.Value, r.Value1 FROM (SELECT * FROM KeyValue ORDER BY Key LIMIT ($n + 1ul)) AS l
                INNER JOIN TwoShard AS r ON l.Key = r.Key;
            SELECT l.Value1, r.Value FROM TwoShard AS l LEFT JOIN KeyValue AS r ON l.Key = r.Key;
        )", 1);
    }

    Y_UNIT_TEST_QUAD(SharedMaterializedLookupRows, Spilling, PhysicalStagePeephole) {
        auto settings = StreamLookupSettings(/*streamLookup=*/false);
        auto& config = *settings.AppConfig.MutableTableServiceConfig();
        config.SetEnableNewRBOPhysicalStagePeephole(PhysicalStagePeephole);
        config.SetEnableQueryServiceSpilling(Spilling);
        NKikimrKqp::TKqpSetting spilling;
        spilling.SetName("_KqpEnableSpilling");
        spilling.SetValue("true");
        TKikimrRunner kikimr(settings.SetKqpSettings({spilling}));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateStreamLookupTables(session);

        struct TExpectedPlan {
            ui32 Bindings = 1;
            ui32 KeyValueReads = 2;
            bool KeysOnly = true;
            bool SameProbe = false;
        };
        auto check = [&](const TString& query, const TString& expected, TExpectedPlan plan = {}) {
            auto verify = [&](const auto& result, bool queryService) {
                UNIT_ASSERT_C(result.IsSuccess(), query << " " << result.GetIssues().ToString());
                CompareYsonUnordered(expected, FormatResultSetYson(result.GetResultSet(0)), query);
                UNIT_ASSERT(result.GetStats() && result.GetStats()->GetAst());
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStats()->GetQueryPhases().size(), 2, query);
                const TString ast{*result.GetStats()->GetAst()};
                UNIT_ASSERT_C(ast.Contains("KqpCnStreamLookup"), ast);
                AssertTableStats(result, "/Root/KeyValue", {.ExpectedReads = plan.KeyValueReads});
                if (query.Contains("Random(")) {
                    UNIT_ASSERT_C(ast.Contains("(Random ") && ast.find("(Random ") == ast.rfind("(Random "), ast);
                }
                if (plan.SameProbe) {
                    AssertTableStats(result, "/Root/TwoShard", {.ExpectedReads = queryService && Spilling ? 2u : 4u});
                }
                for (ui32 i = 0; i <= plan.Bindings; ++i) {
                    const auto declaration = "(declare %kqp_physical_tx_param_binding_" + ToString(i) + " ";
                    UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains(declaration), i < plan.Bindings, ast);
                }
                if (plan.KeysOnly) {
                    // A filter-only String in the stored rows can exceed the transaction result limit.
                    UNIT_ASSERT_C(!TStringBuf(ast).SubStr(0, ast.find("(let ")).Contains("String"), ast);
                }
            };
            verify(session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx(),
                TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full)).ExtractValueSync(), false);
            verify(kikimr.GetQueryClient().ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync(), true);
        };

        // Each join uses its own column IDs for the same materialized rows.
        check(R"(
            SELECT r.Value1 AS v FROM KeyValue AS a LEFT JOIN TwoShard AS r ON a.Key = r.Key
            UNION ALL
            SELECT r.Value1 AS v FROM KeyValue AS b INNER JOIN TwoShard AS r ON b.Key = r.Key;
        )", R"([[["One"]];[["Two"]];[["One"]];[["Two"]]])", {.SameProbe = true});
        // Different key columns on the same scan must keep separate probes.
        check(R"(
            SELECT d.Value AS v FROM TwoShard AS s INNER JOIN KeyValue AS d ON s.Value2 = d.Key
            UNION ALL
            SELECT d.Value AS v FROM TwoShard AS s INNER JOIN KeyValue AS d ON s.Key = d.Key;
        )", R"([[["One"]];[["One"]];[["One"]];[["Two"]]])", {.KeyValueReads = 3});
        // Only one branch needs the extra column and filters its rows.
        check(R"(
            SELECT a.Value AS v FROM KeyValue AS a INNER JOIN TwoShard AS r ON a.Key = r.Key WHERE a.Value = 'Two'
            UNION ALL
            SELECT r.Value1 AS v FROM KeyValue AS b LEFT JOIN TwoShard AS r ON b.Key = r.Key;
        )", R"([[["Two"]];[["One"]];[["Two"]]])", {.Bindings = 2, .KeysOnly = false});
        // The filter column must be removed before collection.
        check(R"(
            SELECT r.Value1 AS v FROM KeyValue AS a LEFT JOIN TwoShard AS r ON a.Key = r.Key
            UNION ALL
            SELECT r.Value1 AS v FROM KeyValue AS b INNER JOIN TwoShard AS r ON b.Key = r.Key WHERE b.Value = 'One';
        )", R"([[["One"]];[["Two"]];[["One"]]])", {.Bindings = 2});
        // Two independently filtered branches share the scan without an unfiltered input.
        check(R"(
            SELECT r.Value1 AS v FROM KeyValue AS a LEFT JOIN TwoShard AS r ON a.Key = r.Key WHERE a.Value = 'Two'
            UNION ALL
            SELECT r.Value1 AS v FROM KeyValue AS b INNER JOIN TwoShard AS r ON b.Key = r.Key WHERE b.Value = 'One';
        )", R"([[["Two"]];[["One"]]])", {.Bindings = 2});
        // Store the computed key without retaining the source string.
        check(R"(
            SELECT r.Value1 AS v FROM KeyValue AS a INNER JOIN TwoShard AS r ON a.Key = r.Key
            UNION ALL
            SELECT r.Value1 AS v FROM (SELECT CAST(LENGTH(Value) AS Uint32) AS k FROM KeyValue) AS b
            LEFT JOIN TwoShard AS r ON b.k = r.Key;
        )", R"([[["One"]];[["Two"]];[["Three"]];[["Three"]]])", {.Bindings = 2});
        // A volatile filter must run once before its result is reused by both consumers.
        check(R"(
            SELECT r.Value1 AS v FROM KeyValue AS a LEFT JOIN TwoShard AS r ON a.Key = r.Key
            UNION ALL
            SELECT r.Value1 AS v FROM KeyValue AS b LEFT JOIN TwoShard AS r ON b.Key = r.Key WHERE Random(b.Key) >= 0.0;
        )", R"([[["One"]];[["Two"]];[["One"]];[["Two"]]])", {.Bindings = 2});
        // The shifted key must be used for both the probe and the final LEFT JOIN.
        check(R"(
            SELECT r.Value1 AS v FROM KeyValue AS a INNER JOIN TwoShard AS r ON a.Key = r.Key
            UNION ALL
            SELECT r.Value1 AS v FROM (SELECT Key + 2ul AS k FROM KeyValue) AS b LEFT JOIN TwoShard AS r ON b.k = r.Key;
        )", R"([[["One"]];[["Two"]];[["Three"]];[#]])");
        // A shared channel cannot supply a filtered lookup input and a later result transaction.
        check(R"(
            SELECT a.Value AS v FROM KeyValue AS a INNER JOIN TwoShard AS r ON a.Key = r.Key WHERE a.Value = 'One'
            UNION ALL
            SELECT Value AS v FROM KeyValue WHERE Value = 'Two';
        )", R"([[["One"]];[["Two"]]])", {.KeyValueReads = 4, .KeysOnly = false});
        // A later result must not add its filter column to the lookup binding.
        check(R"(
            SELECT r.Value1 AS v FROM KeyValue AS a LEFT JOIN TwoShard AS r ON a.Key = r.Key
            UNION ALL
            SELECT Just('Match') AS v FROM KeyValue WHERE Value = 'One';
        )", R"([[["One"]];[["Two"]];[["Match"]]])", {.KeyValueReads = 4});
    }

    Y_UNIT_TEST_QUAD(MaterializedForwardLookupJoin, QueryService, PhysicalStagePeephole) {
        auto settings = StreamLookupSettings(/*streamLookup=*/false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(PhysicalStagePeephole);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE src (id Uint32, k Uint64, PRIMARY KEY (id)) WITH (PARTITION_AT_KEYS = (100));
            CREATE TABLE dst (k Uint64, seq Uint32, v Uint32, PRIMARY KEY (k, seq));
        )").GetValueSync());
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            REPLACE INTO src (id, k) VALUES (1u, 1ul), (2u, NULL), (101u, 1ul), (102u, 2ul), (103u, 3ul);
            REPLACE INTO dst (k, seq, v) VALUES
                (NULL, 1u, 0u), (1ul, 1u, 10u), (1ul, 2u, 11u), (2ul, 1u, 20u), (4ul, 1u, 40u);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());

        auto check = [&](const TString& sql, const TString& expected, ui64 rightReads, ui64 leftReads = 5,
                         const TParams& params = TParamsBuilder().Build()) {
            if (QueryService) {
                auto result = kikimr.GetQueryClient().ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params,
                    NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), sql);
                AssertTableStats(result, "/Root/src", {.ExpectedReads = leftReads});
                AssertTableStats(result, "/Root/dst", {.ExpectedReads = rightReads});
                return result.GetStats()->GetQueryPhases().size();
            } else {
                auto result = ExecQueryAndTestResult(session, sql, params, expected);
                AssertTableReads(result, "/Root/src", leftReads);
                AssertTableReads(result, "/Root/dst", rightReads);
                return result.GetStats()->GetQueryPhases().size();
            }
        };

        // The same prefix occurs on both shards. Fetch its two rows once and join both to each left row.
        check("SELECT s.id, d.v FROM src AS s INNER JOIN dst AS d ON s.k = d.k ORDER BY s.id, d.v",
              "[[[1u];[10u]];[[1u];[11u]];[[101u];[10u]];[[101u];[11u]];[[102u];[20u]]]", 3);
        check("SELECT s.id, d.v FROM src AS s LEFT JOIN dst AS d ON s.k = d.k ORDER BY s.id, d.v",
              "[[[1u];[10u]];[[1u];[11u]];[[2u];#];[[101u];[10u]];[[101u];[11u]];[[102u];[20u]];[[103u];#]]", 3);
        // A right-side filter must run before the join so a rejected match still produces a left row.
        check("SELECT s.id, d.v FROM src AS s LEFT JOIN (SELECT * FROM dst WHERE v = 11u) AS d "
              "ON s.k = d.k ORDER BY s.id", "[[[1u];[11u]];[[2u];#];[[101u];[11u]];[[102u];#];[[103u];#]]", 3);
        check("SELECT COUNT(*) FROM src AS s INNER JOIN dst AS d ON s.k = d.k AND s.id = d.seq", "[[1u]]", 1);
        // Only k is a lookup key. The computed equality still belongs to the final join.
        check("SELECT s.id, d.v FROM (SELECT id, k, id + 9u AS v FROM src) AS s LEFT JOIN dst AS d "
              "ON s.k = d.k AND s.v = d.v ORDER BY s.id", "[[[1u];[10u]];[[2u];#];[[101u];#];[[102u];#];[[103u];#]]", 3);
        check("SELECT s.id, d.v FROM (SELECT * FROM src WHERE id >= 100u) AS s LEFT JOIN dst AS d "
              "ON s.k = d.k ORDER BY s.id, d.v", "[[[101u];[10u]];[[101u];[11u]];[[102u];[20u]];[[103u];#]]", 3, 3);
        // A pushed range on the right already reads fewer rows than probing all left keys.
        check("SELECT s.id, d.v FROM src AS s INNER JOIN (SELECT * FROM dst WHERE k > 1ul) AS d "
              "ON s.k = d.k ORDER BY s.id", "[[[102u];[20u]]]", 2);
        check("SELECT s.id, d.v FROM src AS s LEFT JOIN (SELECT * FROM dst WHERE k > 1ul) AS d "
              "ON s.k = d.k ORDER BY s.id", "[[[1u];#];[[2u];#];[[101u];#];[[102u];[20u]];[[103u];#]]", 2);

        // The pushed-down count and ranges must be available before the left read executes.
        const auto page = TParamsBuilder().AddParam("$n").Uint64(2).Build().AddParam("$skip").Uint64(1).Build().Build();
        UNIT_ASSERT_VALUES_EQUAL(check(R"(
            DECLARE $n AS Uint64;
            DECLARE $skip AS Uint64;
            SELECT s.id, d.v FROM (SELECT * FROM src ORDER BY id LIMIT $n OFFSET $skip) AS s
            LEFT JOIN dst AS d ON s.k = d.k ORDER BY s.id, d.v
        )", "[[[2u];#];[[101u];[10u]];[[101u];[11u]]]", 2, 3, page), 3);
        const auto count = TParamsBuilder().AddParam("$n").Uint64(2).Build().Build();
        UNIT_ASSERT_VALUES_EQUAL(check(R"(
            DECLARE $n AS Uint64;
            SELECT s.id, d.v FROM (SELECT * FROM src ORDER BY id DESC LIMIT ($n + 1ul)) AS s
            INNER JOIN dst AS d ON s.k = d.k ORDER BY s.id, d.v
        )", "[[[101u];[10u]];[[101u];[11u]];[[102u];[20u]]]", 3, 3, count), 3);
        UNIT_ASSERT_VALUES_EQUAL(check(R"(
            SELECT s.id, d.v FROM (SELECT * FROM src WHERE id IN (1u, 101u)) AS s
            INNER JOIN dst AS d ON s.k = d.k ORDER BY s.id, d.v
        )", "[[[1u];[10u]];[[1u];[11u]];[[101u];[10u]];[[101u];[11u]]]", 2, 2), 3);
    }

    Y_UNIT_TEST(MaterializedLookupKeyProjection) {
        TKikimrRunner kikimr(StreamLookupSettings(/*streamLookup=*/false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE src (id Uint32, sk Utf8, x String, y String, PRIMARY KEY (id));
            CREATE TABLE dst (k String, v Uint32, PRIMARY KEY (k));
        )").GetValueSync());

        // A generated lookup key can double the bound data and exceed the intermediate result limit.
        // Inspect the materialized row type without building a 48 MiB fixture.
        for (const TString& predicate : {TString("s.sk = d.k"), TString("s.x = d.k AND s.y = d.k")}) {
            const auto result = session.ExplainDataQuery(
                "SELECT s.id, d.v FROM src AS s INNER JOIN dst AS d ON " + predicate).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            const TString ast{result.GetAst()};
            UNIT_ASSERT_C(ast.Contains("KqpCnStreamLookup"), ast);
            const auto start = ast.find("(declare %kqp_physical_tx_param_binding_");
            UNIT_ASSERT_C(start != TString::npos, ast);
            const auto type = ast.substr(start, ast.find('\n', start) - start);
            UNIT_ASSERT_C(type.Contains("ListType") && type.Contains("StructType"), ast);
            UNIT_ASSERT_C(!type.Contains("lookup_key_cast") && !type.Contains("conditional_lookup_key"), ast);
        }
    }

    Y_UNIT_TEST(ScalarSubqueryLookup) {
        TKikimrRunner kikimr(StreamLookupSettings(/*streamLookup=*/true));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateStreamLookupTables(session);

        auto result = ExecQueryAndTestResult(session, R"(
            $key = (SELECT Value2 FROM TwoShard WHERE Key = 3u);
            SELECT Value FROM KeyValue WHERE Key = $key;
        )", R"([[["One"]]])");
        AssertTableReads(result, "/Root/TwoShard", 1);
        AssertTableReads(result, "/Root/KeyValue", 1);

        auto empty = ExecQueryAndTestResult(session, R"(
            $key = (SELECT Value2 FROM TwoShard WHERE Key = 9999u);
            SELECT Value FROM KeyValue WHERE Key = $key;
        )", "[]");
        AssertTableReads(empty, "/Root/KeyValue", 0);

        auto multiple = session.ExecuteDataQuery(R"(
            $key = (SELECT Value2 FROM TwoShard WHERE Key IN (2u, 3u));
            SELECT Value FROM KeyValue WHERE Key = $key;
        )", TTxControl::BeginTx().CommitTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL(multiple.GetStatus(), EStatus::PRECONDITION_FAILED);
        UNIT_ASSERT_STRING_CONTAINS(multiple.GetIssues().ToString(), "Scalar subquery returned more than one row");
    }

    Y_UNIT_TEST(InLookupWithFixedPrefix) {
        TKikimrRunner kikimr(StreamLookupSettings(/*streamLookup=*/true));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE src (k Int32, PRIMARY KEY (k));
            CREATE TABLE pairs (a Uint64, b Int64, v Uint32, PRIMARY KEY (a, b));
        )").GetValueSync());
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            REPLACE INTO src (k) VALUES (101), (102), (103);
            REPLACE INTO pairs (a, b, v) VALUES
                (2ul, 101, 30u), (2ul, 102, 10u), (2ul, 103, 20u), (3ul, 103, 40u), (NULL, 101, 50u);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());

        // A restricted left input should probe src even when the lookup key needs a cast.
        auto check = [&](i32 prefix, const TString& expected, ui64 reads) {
            auto result = ExecQueryAndTestResult(session, R"(
                DECLARE $p AS Int32;
                SELECT v FROM pairs WHERE a = $p AND b IN (SELECT k FROM src);
            )", TParamsBuilder().AddParam("$p").Int32(prefix).Build().Build(), expected);
            AssertTableReads(result, "/Root/pairs", reads);
            AssertTableReads(result, "/Root/src", reads);
        };
        check(3, "[[[40u]]]", 1);
        check(-2, "[]", 0);

        AssertSuccessResult(session.ExecuteSchemeQuery("ALTER TABLE pairs ADD INDEX by_v GLOBAL ON (a, v);").GetValueSync());
        auto indexed = ExecQueryAndTestResult(session, R"(
            DECLARE $p AS Int32;
            SELECT v FROM pairs VIEW by_v WHERE a = $p AND b IN (SELECT k FROM src);
        )", TParamsBuilder().AddParam("$p").Int32(3).Build().Build(), "[[[40u]]]");
        AssertTableReads(indexed, "/Root/pairs/by_v/indexImplTable", 1);
        AssertTableReads(indexed, "/Root/src", 1);

        // In the other direction, limit the index rows before fetching the base rows.
        auto limited = ExecQueryAndTestResult(session, R"(
            SELECT b FROM pairs WHERE a = 2ul AND b IN (
                SELECT b FROM pairs VIEW by_v WHERE a = 2ul ORDER BY a DESC, v DESC LIMIT 2
            ) ORDER BY b;
        )", "[[[101]];[[103]]]");
        AssertTableReads(limited, "/Root/pairs/by_v/indexImplTable", 2);
        AssertTableReads(limited, "/Root/pairs", 2);
    }

    Y_UNIT_TEST_TWIN(ReverseSemiJoinFilteredPrefix, NewRbo) {
        auto settings = StreamLookupSettings(/*streamLookup=*/true, NewRbo);
        settings.AppConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(2);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE reports (component_id Int32, flow_id Int32, id Int32, PRIMARY KEY (component_id, flow_id, id));
            CREATE TABLE stages (component_id Int32, flow_id Int32, seq Int32, ts Int32, PRIMARY KEY (component_id, flow_id, seq));
        )").GetValueSync());
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            REPLACE INTO reports (component_id, flow_id, id) VALUES
                (1, 10, 1), (1, 10, 2), (1, NULL, 3), (2, 20, 4);
            REPLACE INTO stages (component_id, flow_id, seq, ts) VALUES
                (1, 10, 1, 10), (1, 10, 2, 20), (1, 10, 3, 30),
                (1, 20, 4, 20), (1, NULL, 5, 20), (2, 10, 6, 20);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());

        // Both directions admit a lookup. Only one distinct non-null flow should be
        // probed, fetching all three stages before the timestamp filter drops one.
        auto result = ExecQueryAndTestResult(session, R"(
            SELECT seq FROM stages
            WHERE component_id = 1 AND flow_id IN (SELECT flow_id FROM reports WHERE component_id = 1)
                AND ts BETWEEN 10 AND 20
            ORDER BY seq;
        )", "[[[1]];[[2]]]");
        AssertTableReads(result, "/Root/reports", 3);
        AssertTableReads(result, "/Root/stages", 3);

        NJson::TJsonValue plan;
        UNIT_ASSERT(NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true));
        const auto scan = FindPlanNodeByKv(plan, "Name", "TableRangeScan");
        UNIT_ASSERT_VALUES_EQUAL_C(scan["Path"], "/Root/reports", plan);

        if (NewRbo) {
            // Only the new RBO profile contains the per-table read columns.
            UNIT_ASSERT_C(plan["tables"].IsArray(), plan);
            const auto stages = FindPlanNodeByKv(plan["tables"], "name", "/Root/stages");
            const auto& columns = stages["reads"][0]["columns"].GetArraySafe();
            UNIT_ASSERT_C(!IsIn(columns, "component_id"), plan);
            UNIT_ASSERT_C(IsIn(columns, "ts"), plan);
        }

        // A projected prefix is live even though the lookup enforces its value.
        ExecQueryAndTestResult(session, R"(
            SELECT component_id, seq FROM stages
            WHERE component_id = 1 AND flow_id IN (SELECT flow_id FROM reports WHERE component_id = 1)
            ORDER BY seq;
        )", "[[[1];[1]];[[1];[2]];[[1];[3]]]");

        // A range on the next key is not enforced by the component prefix.
        ExecQueryAndTestResult(session, R"(
            SELECT seq FROM stages
            WHERE component_id = 1 AND flow_id > 10
                AND flow_id IN (SELECT flow_id FROM reports WHERE component_id = 1);
        )", "[]");
    }

    Y_UNIT_TEST_TWIN(LeftLookupByNonCoveringIndex, CookieV2) {
        auto settings = StreamLookupSettings(/*streamLookup=*/true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableStreamLookupJoinCookieV2(CookieV2);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE src (id Uint32, k Uint32, b Uint32, PRIMARY KEY (id));
            CREATE TABLE dst (id Uint32, k Uint32, b Uint32, v String, PRIMARY KEY (id));
        )").GetValueSync());
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            REPLACE INTO src (id, k, b) VALUES (1u, 6u, 1u), (2u, 8u, 1u), (3u, 6u, 2u), (4u, 6u, 3u);
            REPLACE INTO dst (id, k, b, v) VALUES (1u, 6u, 1u, "x"), (NULL, 6u, 2u, "y"), (2u, 7u, 1u, "z");
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());
        AssertSuccessResult(session.ExecuteSchemeQuery("ALTER TABLE dst ADD INDEX by_k GLOBAL ON (k);").GetValueSync());

        // An index miss must not probe the real row with a NULL primary key.
        auto result = ExecQueryAndTestResult(session, R"(
            SELECT s.id, d.v FROM src AS s LEFT JOIN dst VIEW by_k AS d ON s.k = d.k
            WHERE s.id <= 2u ORDER BY s.id, d.v;
        )", R"([[[1u];["x"]];[[1u];["y"]];[[2u];#]])");
        AssertTableReads(result, "/Root/dst/by_k/indexImplTable", 2);
        AssertTableReads(result, "/Root/dst", 2);

        // Rows 1, 3 and 4 probe the same key. Only row 4 rejects both candidates.
        const TString query = R"(
            SELECT s.id, d.v FROM src AS s LEFT JOIN dst VIEW by_k AS d ON s.k = d.k AND s.b = d.b
            ORDER BY s.id;
        )";
        ExecQueryAndTestResult(session, query, R"([[[1u];["x"]];[[2u];#];[[3u];["y"]];[[4u];#]])");
        const auto explained = session.ExplainDataQuery(query).ExtractValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const TString ast{explained.GetAst()};
        UNIT_ASSERT_VALUES_EQUAL_C(StreamLookupsInto(ast, "/Root/dst/by_k/indexImplTable").size(), 1, ast);
        UNIT_ASSERT_VALUES_EQUAL_C(StreamLookupsInto(ast, "/Root/dst").size(), 1, ast);
        UNIT_ASSERT_C(ast.Contains("KqpIndexLookupJoin"), ast);
    }

    Y_UNIT_TEST_TWIN(ReverseSemiJoinTableSource, StreamLookup) {
        TKikimrRunner kikimr(StreamLookupSettings(StreamLookup));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateStreamLookupTables(session);

        auto params = TParamsBuilder().AddParam("$in").BeginList()
            .AddListItem().BeginStruct().AddMember("k").Uint32(1).EndStruct()
            .AddListItem().BeginStruct().AddMember("k").Uint32(1).EndStruct()
            .AddListItem().BeginStruct().AddMember("k").Uint32(5).EndStruct()
            .EndList().Build().Build();
        auto result = ExecQueryAndTestResult(session, R"(
            DECLARE $in AS List<Struct<k: Uint32>>;
            SELECT Value1 FROM `/Root/TwoShard` WHERE Key IN (SELECT k FROM AS_TABLE($in));
        )", params, R"([[["One"]]])");
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetQueryPlan(), &plan, true);
        UNIT_ASSERT_VALUES_EQUAL_C(FindPlanNodeByKv(plan, "Name", "TableLookup").IsDefined(), StreamLookup, result.GetQueryPlan());
        if (StreamLookup) {
            AssertTableReads(result, "/Root/TwoShard", 1);
        }
    }

    Y_UNIT_TEST_TWIN(ReverseSemiJoinMixedKeyTypes, NewRbo) {
        auto settings = StreamLookupSettings(/*streamLookup=*/true, NewRbo);
        settings.AppConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(2);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateStreamLookupTables(session);

        // Both keys are primary keys. Read the two Uint64 keys and probe TwoShard by Uint32.
        auto result = ExecQueryAndTestResult(session, R"(
            SELECT Key FROM TwoShard WHERE Key IN (SELECT Key FROM KeyValue) ORDER BY Key;
        )", "[[[1u]];[[2u]]]");
        AssertTableReads(result, "/Root/KeyValue", 2);
        AssertTableReads(result, "/Root/TwoShard", 2);
    }

    Y_UNIT_TEST(ReverseSemiJoinMultipleResults) {
        TKikimrRunner kikimr(StreamLookupSettings(/*streamLookup=*/false));
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        CreateStreamLookupTables(session);
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE EightShard (Key Uint64, Text String, Data Int32, PRIMARY KEY (Key))
                WITH (PARTITION_AT_KEYS = (100, 200, 300, 400, 500, 600, 700));
        )").GetValueSync());
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            REPLACE INTO EightShard (Key, Text) VALUES
                (1ul, "First"), (2ul, "Second"), (101ul, "Value1"), (801ul, "Value2");
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());

        // One transaction materializes two independent key lists and a parameterized range.
        auto params = TParamsBuilder().AddParam("$keys").BeginList().AddListItem().Uint64(1).EndList().Build().Build();
        auto result = session.ExecuteDataQuery(R"(
            DECLARE $keys AS List<Uint64>;
            SELECT Key FROM `/Root/TwoShard` WHERE Key IN (SELECT Key FROM `/Root/KeyValue`) ORDER BY Key;
            SELECT Text FROM `/Root/EightShard` WHERE Key IN $keys;
            SELECT Value FROM `/Root/KeyValue` WHERE Key IN (SELECT Key FROM `/Root/EightShard`) ORDER BY Key;
        )", TTxControl::BeginTx().CommitTx(), params, TExecDataQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Full))
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSets().size(), 3);
        CompareYson("[[[1u]];[[2u]]]", FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([[["First"]]])", FormatResultSetYson(result.GetResultSet(1)));
        CompareYson(R"([[["One"]];[["Two"]]])", FormatResultSetYson(result.GetResultSet(2)));
        AssertTableReads(result, "/Root/TwoShard", 2);
    }

    Y_UNIT_TEST_QUAD(ReverseSemiJoinDistinctKeys, StreamLookup, PhysicalStagePeephole) {
        auto settings = StreamLookupSettings(StreamLookup);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(PhysicalStagePeephole);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto schema = session.ExecuteSchemeQuery(R"(
            CREATE TABLE src (id Uint32, a Uint64, b Uint32, PRIMARY KEY (id)) WITH (PARTITION_AT_KEYS = (100));
            CREATE TABLE empty_keys (id Uint32, a Uint64, PRIMARY KEY (id));
            CREATE TABLE dst (k Uint32, v Uint32, PRIMARY KEY (k));
            CREATE TABLE pairs (a Uint64, b Uint32, v Uint32, PRIMARY KEY (a, b));
        )").GetValueSync();
        UNIT_ASSERT_C(schema.IsSuccess(), schema.GetIssues().ToString());

        // (1, 2) occurs on both shards. An overflowing cast of 2^32 + 3 must find neither key 3 nor NULL.
        auto data = session.ExecuteDataQuery(R"(
            REPLACE INTO src (id, a, b) VALUES
                (1u, 1ul, 2u), (2u, 1ul, 3u), (3u, NULL, 2u),
                (101u, 1ul, 2u), (102u, 2ul, 3u), (103u, 4294967299ul, 2u), (104u, 2ul, NULL);
            REPLACE INTO dst (k, v) VALUES (NULL, 0u), (1u, 10u), (2u, 20u), (3u, 30u);
            REPLACE INTO pairs (a, b, v) VALUES
                (1ul, 2u, 1u), (1ul, 3u, 2u), (2ul, 3u, 3u), (2ul, 2u, 4u), (2ul, NULL, 5u), (NULL, 2u, 6u);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(data.IsSuccess(), data.GetIssues().ToString());

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto check = [&](const TString& query, const TString& expected, const TString& table = {}, ui64 reads = 0) {
            auto result = querySession.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << result.GetIssues().ToString());
            CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), query);
            if (!table.empty()) {
                AssertTableStats(result, table, {.ExpectedReads = reads});
            }
        };
        check("SELECT v FROM dst WHERE k IN (SELECT a FROM src) ORDER BY v",
              "[[[10u]];[[20u]]]", "/Root/dst", 2);
        // The lookup must still emit one row per match when no fetched columns are used.
        check("SELECT COUNT(*) FROM dst WHERE k IN (SELECT a FROM src)", "[[2u]]", "/Root/dst", 2);
        check("SELECT v FROM dst WHERE k IN (SELECT a FROM src WHERE b = 2u)", "[[[10u]]]", "/Root/dst", 1);
        check("SELECT v FROM dst WHERE k IN (SELECT a FROM empty_keys)", "[]", "/Root/dst", 0);
        // A probe on the first key returns every suffix, including NULL. Keep
        // the residual filter even when there is no fixed prefix before the key.
        check("SELECT v FROM pairs WHERE a IN (SELECT a FROM src) AND v >= 3u ORDER BY v",
              "[[[3u]];[[4u]];[[5u]]]", "/Root/pairs", 5);
        // A bounded read of a must not be widened to all values from src.
        check("SELECT v FROM pairs WHERE a IN (SELECT a FROM src) AND a >= 2ul ORDER BY v",
              "[[[3u]];[[4u]];[[5u]]]", "/Root/pairs", 3);
        check("SELECT p.v FROM pairs AS p WHERE EXISTS (SELECT 1 FROM src AS s WHERE p.b = s.b AND p.a = s.a) ORDER BY p.v",
              "[[[1u]];[[2u]];[[3u]]]", "/Root/pairs", 3);
        // A primary key lookup alone cannot enforce the extra equality on v.
        check("SELECT p.v FROM pairs AS p WHERE EXISTS (SELECT 1 FROM src AS s "
              "WHERE p.a = s.a AND p.b = s.b AND p.v = s.b) ORDER BY p.v", "[[[3u]]]");
        check("SELECT p.v FROM pairs AS p WHERE NOT EXISTS (SELECT 1 FROM src AS s WHERE p.a = s.a AND p.b = s.b) ORDER BY p.v",
              "[[[4u]];[[5u]];[[6u]]]");
        // The fixed prefix supplies pairs.a. Duplicate, null and overflowing src.a values
        // must not produce duplicate matches or probe the rows with b = NULL or b = 3.
        if (StreamLookup) {
            check("SELECT v FROM pairs WHERE a = 2ul AND b IN (SELECT a FROM src)",
                  "[[[4u]]]", "/Root/pairs", 1);
            check("SELECT v FROM pairs WHERE a = 2ul AND b IN (SELECT a FROM empty_keys)",
                  "[]", "/Root/pairs", 0);
        }

        // Streaming probes src by id. With streaming disabled, materialize the ids and probe dst.
        check("SELECT v FROM dst WHERE k IN (SELECT id FROM src) ORDER BY v",
              "[[[10u]];[[20u]];[[30u]]]", StreamLookup ? "/Root/src" : "/Root/dst", 3);
    }

    Y_UNIT_TEST(RepeatedKeysSkipUnmatchableLookups) {
        auto settings = StreamLookupSettings(/*streamLookup=*/true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(true);
        TKikimrRunner kikimr(settings);
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        AssertSuccessResult(session.ExecuteSchemeQuery(R"(
            CREATE TABLE probes (id Uint32 NOT NULL, x Int32, y Int32, z Int32, a Int64, b Uint64, PRIMARY KEY (id));
            CREATE TABLE tenants (tenant Int32, bucket Int32, seq Int32, tag Int32, PRIMARY KEY (tenant, bucket, seq));
        )").GetValueSync());
        AssertSuccessResult(session.ExecuteDataQuery(R"(
            REPLACE INTO probes (id, x, y, z, a, b) VALUES
                (1u, 1, 1, 1, 1l, 1ul), (2u, 2, 2, 3, 2l, 3ul), (3u, 3, 2, 2, 3l, 2ul), (4u, 2, NULL, 2, 2l, NULL);
            REPLACE INTO tenants (tenant, bucket, seq, tag) VALUES
                (1, 1, 10, 1), (1, 1, 11, 1), (2, 2, 20, 2), (3, 2, 30, 3);
        )", TTxControl::BeginTx().CommitTx()).GetValueSync());

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        const auto check = [&](TStringBuf clause, const TString& expected, ui64 reads) {
            const TString query = TStringBuilder() << "SELECT l.id FROM probes AS l " << clause << " ORDER BY l.id";
            const auto result = querySession.ExecuteQuery(query, NQuery::TTxControl::NoTx(),
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), query << "\n" << result.GetIssues().ToString());
            CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), query);
            AssertTableStats(result, "/Root/tenants", {.ExpectedReads = reads});
        };
        // Every possible probe for a disagreeing row exists. Only tenant 1 should be read.
        const TString leftRows = "[[1u];[1u];[2u];[3u];[4u]]";
        check("LEFT JOIN tenants AS r ON l.x = r.tenant AND l.y = r.tenant AND l.z = r.tenant", leftRows, 2);
        check("WHERE NOT EXISTS (SELECT 1 FROM tenants AS r WHERE l.x = r.tenant AND l.y = r.tenant AND l.z = r.tenant)",
              "[[2u];[3u];[4u]]", 2);
        check("LEFT JOIN tenants AS r ON l.a = r.tenant AND l.b = r.tenant", leftRows, 2);
        // The second component can suppress a probe even when the first one agrees.
        check("WHERE NOT EXISTS (SELECT 1 FROM tenants AS r "
              "WHERE l.x = r.tenant AND l.a = r.tenant AND l.y = r.bucket AND l.z = r.bucket)",
              "[[2u];[4u]]", 3);
        // Neither row with bucket 2 satisfies both equalities on the fixed prefix.
        check("LEFT JOIN (SELECT * FROM tenants WHERE tenant = 2) AS r "
              "ON l.x = r.tenant AND l.y = r.tenant AND l.z = r.bucket", "[[1u];[2u];[3u];[4u]]", 0);
        // Only probes 1 and 3 agree on the non-key column. The fetched tag still has to match.
        check("WHERE NOT EXISTS (SELECT 1 FROM tenants AS r WHERE l.x = r.tenant AND l.y = r.tag AND l.z = r.tag)",
              "[[2u];[3u];[4u]]", 3);
    }

    // A lookup key of another type than its key column is cast to the column type when the cast keeps equality: an
    // integer to another integer, Utf8 to String. A value out of the range of the column must find no row, as a hash join
    // finds none. Other types fall back to a map join since a shuffle by different key types could lose matches.
    // At level 3 a lookup chosen by the CBO can use checked casts only on repeated columns.
    Y_UNIT_TEST_TWIN(LookupJoinKeyTypes, CostBased) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(CostBased ? 4 : 3);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/l` (
                id  Int64 NOT NULL,
                k32 Int32,
                k64 Int64,
                other64 Int64 NOT NULL,
                kd  Double,
                ks  Utf8,
                ks2 Utf8,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/r64` (
                id Int64 NOT NULL,
                v  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/r32` (
                id Int32 NOT NULL,
                v  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/rs` (
                id String NOT NULL,
                v  Int64,
                PRIMARY KEY (id)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        // k64 of the last row is 2^32 + 2: a cast which wraps it around to Int32 would find the row 2 of r32
        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 id = 0; id < 10; ++id) {
                const i64 k64 = id == 9 ? (i64(1) << 32) + 2 : id * 2;
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .AddMember("k32").OptionalInt32(id * 2)
                    .AddMember("k64").OptionalInt64(k64)
                    .AddMember("other64").Int64(id == 9 ? k64 : id)
                    .AddMember("kd").OptionalDouble(id == 1 ? 2.5 : id * 2.0)
                    .AddMember("ks").OptionalUtf8(ToString(id * 2))
                    .AddMember("ks2").OptionalUtf8(ToString(id))
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/l", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        for (const TString table : {"r64", "r32", "rs"}) {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 id = 0; id < 10; ++id) {
                auto& row = rows.AddListItem().BeginStruct();
                if (table == "r64") {
                    row.AddMember("id").Int64(id);
                } else if (table == "r32") {
                    row.AddMember("id").Int32(id);
                } else {
                    row.AddMember("id").String(ToString(id));
                }
                row.AddMember("v").OptionalInt64(id + 100).EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/" + table, rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        enum class EPlan { Lookup, CastLookup, Broadcast };
        struct TCase {
            TString Name;
            TString Condition;
            TString RightTable;
            TString JoinKind;
            EPlan Plan;
            TString Expected;
        };
        const auto castPlan = CostBased ? EPlan::CastLookup : EPlan::Broadcast;
        const auto mixedResidualPlan = CostBased ? EPlan::Lookup : EPlan::Broadcast;
        const TString matched = R"([[0;[100]];[1;[102]];[2;[104]];[3;[106]];[4;[108]]])";
        const TVector<TCase> cases = {
            {"same type", "l.k64 = r.id", "r64", "JOIN", EPlan::Lookup, matched},
            {"Int32 to Int64", "l.k32 = r.id", "r64", "JOIN", castPlan, matched},
            {"Int64 to Int32, 2^32 + 2 out of range", "l.k64 = r.id", "r32", "JOIN", castPlan, matched},
            {"Int64 to Int32, left join", "l.k64 = r.id", "r32", "LEFT JOIN", castPlan,
             R"([[0;[100]];[1;[102]];[2;[104]];[3;[106]];[4;[108]];[5;#];[6;#];[7;#];[8;#];[9;#]])"},
            {"Utf8 to String", "l.ks = r.id", "rs", "JOIN", castPlan, matched},
            {"repeated Utf8 to String", "l.ks = r.id AND l.ks2 = r.id", "rs", "JOIN", EPlan::CastLookup, R"([[0;[100]]])"},
            {"Double to Int64", "l.kd = r.id", "r64", "JOIN", EPlan::Broadcast, R"([[0;[100]];[2;[104]];[3;[106]];[4;[108]]])"},
            {"exact key second", "l.k32 = r.id AND l.k64 = r.id", "r64", "JOIN", EPlan::Lookup, matched},
            {"exact key first", "l.k64 = r.id AND l.k32 = r.id", "r64", "JOIN", EPlan::Lookup, matched},
            {"second equality rejects a hit", "l.k32 = r.id AND l.id = r.id", "r32", "LEFT JOIN", EPlan::Lookup,
             R"([[0;[100]];[1;#];[2;#];[3;#];[4;#];[5;#];[6;#];[7;#];[8;#];[9;#]])"},
            {"no exact key", "l.id = r.id AND l.k64 = r.id", "r32", "JOIN", EPlan::CastLookup, R"([[0;[100]]])"},
            {"repeated keys agree out of Int32 range", "l.other64 = r.id AND l.k64 = r.id", "r32", "LEFT JOIN", EPlan::CastLookup,
             R"([[0;[100]];[1;#];[2;#];[3;#];[4;#];[5;#];[6;#];[7;#];[8;#];[9;#]])"},
            {"Double alongside a castable key", "l.kd = r.id AND l.k64 = r.id", "r32", "JOIN", EPlan::Broadcast,
             R"([[0;[100]];[2;[104]];[3;[106]];[4;[108]]])"},
            {"Double alongside an exact key", "l.k32 = r.id AND l.kd = r.id", "r32", "JOIN", EPlan::Broadcast,
             R"([[0;[100]];[2;[104]];[3;[106]];[4;[108]]])"},
            {"unrelated residual", "l.k64 = r.id AND l.k32 = r.v", "r64", "JOIN", mixedResidualPlan, "[]"},
            {"repeated probe and mixed residual", "l.k64 = r.id AND l.other64 = r.id AND l.k32 = r.v", "r64", "JOIN", mixedResidualPlan, "[]"},
            {"mixed probe and repeated residual", "l.k32 = r.id AND l.k64 = r.v AND l.other64 = r.v", "r64", "JOIN", castPlan, "[]"},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& c : cases) {
            // Over 5000 left rows, so only the cost decides, and a right side too large for a map join
            const TString query = TStringBuilder() << R"(
                PRAGMA ydb.OptimizerHints = 'Rows(l # 100000) Bytes(l # 2400000) Rows(r # 100000000) Bytes(r # 1600000000)';
                SELECT l.id, r.v
                FROM `/Root/l` AS l
                )" << c.JoinKind << " `/Root/" << c.RightTable << R"(` AS r
                  ON )" << c.Condition << R"(
                ORDER BY l.id;
            )";

            auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), c.Name << ": " << explained.GetIssues().ToString());
            const auto ast = TString{*explained.GetStats()->GetAst()};

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), c.Name << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), c.Expected, c.Name);

            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("KqpIndexLookupJoin"), c.Plan != EPlan::Broadcast, c.Name << "\n" << ast);
            UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("DqCnBroadcast"), c.Plan == EPlan::Broadcast, c.Name << "\n" << ast);
            if (c.Plan != EPlan::Broadcast) {
                UNIT_ASSERT_VALUES_EQUAL_C(ast.Contains("SafeCast"), c.Plan == EPlan::CastLookup, c.Name << "\n" << ast);
            }
        }
    }

    // From level 4 on the CBO chooses a lookup join only where the rewrite rule builds one. A lookup join the rewrite rule
    // gives up on runs as a shuffle join, which the CBO did not cost: a right side filter the lookup can not apply, a join
    // kind without lookup joins, IS NOT DISTINCT FROM keys, stream lookup joins off. Two join keys on one right column are
    // rewritten instead. Below level 4 the CBO chooses as before, so the levels can be compared.
    Y_UNIT_TEST_QUAD(LookupJoinChosenOnlyWhereRewritten, CostBased, StreamLookup) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(CostBased ? 4 : 3);
        appConfig.MutableTableServiceConfig()->SetEnableKqpDataQueryStreamIdxLookupJoin(StreamLookup);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/l` (
                id Int64 NOT NULL,
                k  Int64,
                a  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/r` (
                id Int64 NOT NULL,
                v  Int64,
                PRIMARY KEY (id)
            );

            CREATE TABLE `/Root/t` (
                x Int64 NOT NULL,
                PRIMARY KEY (x)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        // a equals k on the even rows only
        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 id = 0; id < 10; ++id) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .AddMember("k").OptionalInt64(id * 2)
                    .AddMember("a").OptionalInt64(id % 2 ? id * 2 + 1 : id * 2)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/l", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }
        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 id = 0; id < 10; ++id) {
                rows.AddListItem().BeginStruct()
                    .AddMember("id").Int64(id)
                    .AddMember("v").OptionalInt64(id + 100)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/r", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }
        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            rows.AddListItem().BeginStruct().AddMember("x").Int64(103).EndStruct();
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/t", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        struct TCase {
            TString Name;
            TString Query;
            TString Expected;
            // The rewrite rule builds a lookup join for the case
            bool Rewritable;
        };
        const TVector<TCase> cases = {
            // The subquery is computed before the join, so the filter applies to the fetched rows
            {"filter with a subquery on the right side, control",
             "SELECT l.id, r.v FROM `/Root/l` AS l JOIN `/Root/r` AS r ON l.k = r.id WHERE r.v > (SELECT MIN(x) FROM `/Root/t`) ORDER BY l.id;",
             R"([[2;[104]];[3;[106]];[4;[108]]])", true},
            {"full join",
             "SELECT COUNT(*), COUNT(l.id), COUNT(r.id) FROM `/Root/l` AS l FULL JOIN `/Root/r` AS r ON l.k = r.id;",
             R"([[15u;10u;10u]])", false},
            {"two join keys on one right column",
             "SELECT l.id, r.v FROM `/Root/l` AS l JOIN `/Root/r` AS r ON l.k = r.id AND l.a = r.id ORDER BY l.id;",
             R"([[0;[100]];[2;[104]];[4;[108]]])", true},
            {"same column once, control",
             "SELECT l.id, r.v FROM `/Root/l` AS l JOIN `/Root/r` AS r ON l.k = r.id ORDER BY l.id;",
             R"([[0;[100]];[1;[102]];[2;[104]];[3;[106]];[4;[108]]])", true},
        };

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        for (const auto& c : cases) {
            // Few left rows and a large right side, so a lookup join is the cheapest where it is possible
            const TString query = TStringBuilder()
                << "PRAGMA ydb.OptimizerHints = 'Rows(l # 10) Bytes(l # 240) Rows(r # 100000000) Bytes(r # 1600000000)';\n"
                << c.Query;

            auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), c.Name << ": " << result.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(FormatResultSetYson(result.GetResultSet(0)), c.Expected, c.Name);

            auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
            UNIT_ASSERT_C(explained.IsSuccess(), c.Name << ": " << explained.GetIssues().ToString());
            const auto ast = TString{*explained.GetStats()->GetAst()};
            const auto plan = TString{*explained.GetStats()->GetPlan()};

            // A join the CBO chose as a lookup join is named (Lookup) in the plan even when the rewrite rule gave up on it
            const bool chosen = plan.Contains("Join (Lookup)");
            const bool rewritten = ast.Contains("KqpIndexLookupJoin");
            Cerr << "[" << c.Name << "] level " << (CostBased ? 4 : 3) << ", stream lookup " << StreamLookup
                 << ": chosen " << chosen << ", rewritten " << rewritten << Endl;
            if (CostBased) {
                UNIT_ASSERT_VALUES_EQUAL_C(chosen, rewritten, c.Name << "\n" << plan << "\n" << ast);
                UNIT_ASSERT_VALUES_EQUAL_C(rewritten, c.Rewritable && StreamLookup, c.Name << "\n" << plan << "\n" << ast);
            }
        }
    }

    // The prefix of the primary key is predicted to one point, a = 2, but the extractor counts one per branch of the Or, two,
    // which is over the limit of a left join. The chooser has to take the next target, the prefix c = 1 of the index, instead
    // of giving up the lookup join.
    Y_UNIT_TEST(LookupJoinPrefixFallback) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        appConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(3);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto schemeResult = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/l` (
                k Int64 NOT NULL,
                PRIMARY KEY (k)
            );

            CREATE TABLE `/Root/r` (
                a Int64 NOT NULL,
                b Int64 NOT NULL,
                c Int64,
                v Int64,
                PRIMARY KEY (a, b)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (i64 k : {1, 2, 3}) {
                rows.AddListItem().BeginStruct().AddMember("k").Int64(k).EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/l", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [a, b, c, v] : TVector<std::tuple<i64, i64, i64, i64>>{{2, 1, 1, 10}, {2, 2, 1, 20}, {1, 1, 1, 30}, {2, 3, 0, 40}}) {
                rows.AddListItem().BeginStruct()
                    .AddMember("a").Int64(a)
                    .AddMember("b").Int64(b)
                    .AddMember("c").OptionalInt64(c)
                    .AddMember("v").OptionalInt64(v)
                    .EndStruct();
            }
            rows.EndList();
            auto upsertResult = db.BulkUpsert("/Root/r", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(upsertResult.IsSuccess(), upsertResult.GetIssues().ToString());
        }

        // Added after the rows, since BulkUpsert does not write to a table with a synchronous index
        schemeResult = session.ExecuteSchemeQuery("ALTER TABLE `/Root/r` ADD INDEX ix_cb GLOBAL ON (c, b) COVER (v);").GetValueSync();
        UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

        const TString query = R"(
            SELECT l.k, r.v
            FROM `/Root/l` AS l
            LEFT JOIN (SELECT b, v FROM `/Root/r` WHERE (a = 1 OR a = 2) AND a >= 2 AND c = 1) AS r
              ON l.k = r.b
            ORDER BY l.k;
        )";

        auto querySession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
        auto result = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), R"([[1;[10]];[2;[20]];[3;#]])");

        auto explained = querySession.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const auto ast = TString{*explained.GetStats()->GetAst()};

        UNIT_ASSERT_C(ast.Contains("KqpIndexLookupJoin"), ast);
        UNIT_ASSERT_C(!StreamLookupsInto(ast, "/Root/r/ix_cb/indexImplTable").empty(), ast);
    }

    Y_UNIT_TEST(LookupJoins_newRbo) {
        NKikimrConfig::TAppConfig appConfig;
        appConfig.MutableTableServiceConfig()->SetUseBlockHashJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        DisableRowTableDmlFallbacks(*appConfig.MutableTableServiceConfig());
        appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
        appConfig.MutableTableServiceConfig()->SetEnablePruneKeyColumns(true);
        appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
        appConfig.MutableTableServiceConfig()->SetEnableLookupJoinPointPrefixes(true);
        appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

        // FIXME: Remove these zero-statistics overrides once missing table statistics are handled properly.
        NKikimrKqp::TKqpSetting statistics;
        statistics.SetName("OptOverrideStatistics");
        statistics.SetValue(R"({
            "/Root/Table": {"n_rows": 0, "byte_size": 0},
            "/Root/Table/Index1_12/indexImplTable": {"n_rows": 0, "byte_size": 0},
            "/Root/Table/Index1_212/indexImplTable": {"n_rows": 0, "byte_size": 0},
            "/Root/Table2": {"n_rows": 0, "byte_size": 0},
            "/Root/Table2/Index2_21/indexImplTable": {"n_rows": 0, "byte_size": 0},
            "/Root/Table2/Index2_212/indexImplTable": {"n_rows": 0, "byte_size": 0}
        })");
        TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false).SetKqpSettings({statistics}));
        auto db = kikimr.GetTableClient();
        auto session = db.CreateSession().GetValueSync().GetSession();

        auto result = session.ExecuteSchemeQuery(R"(
            CREATE TABLE `/Root/Table` (
                Key Int32,
                SubKey1 Int32,
                SubKey2 String,
                Value1 String,
                Value2 String,
                PRIMARY KEY (Key, SubKey1, SubKey2)
            );

            CREATE TABLE `/Root/Table2` (
                Key Int32,
                SubKey1 Int32,
                SubKey2 String,
                Value1 String,
                Value2 String,
                PRIMARY KEY (Key, SubKey1, SubKey2)
            );
        )").GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

        auto upsert = [&](const char* table, const std::vector<std::tuple<i32, i32, TString, TString, TString>>& data) {
            NYdb::TValueBuilder rows;
            rows.BeginList();
            for (const auto& [key, subKey1, subKey2, value1, value2] : data) {
                rows.AddListItem().BeginStruct()
                    .AddMember("Key").OptionalInt32(key)
                    .AddMember("SubKey1").OptionalInt32(subKey1)
                    .AddMember("SubKey2").OptionalString(subKey2)
                    .AddMember("Value1").OptionalString(value1)
                    .AddMember("Value2").OptionalString(value2)
                    .EndStruct();
            }
            rows.EndList();
            auto r = db.BulkUpsert(table, rows.Build()).GetValueSync();
            UNIT_ASSERT_C(r.IsSuccess(), r.GetIssues().ToString());
        };

        upsert("/Root/Table", {{0, 0, "0", "1", "1"}, {0, 0, "1", "2", "2"}, {0, 1, "0", "3", "3"}, {0, 1, "1", "4", "4"},
                               {1, 0, "0", "5", "5"}, {1, 0, "1", "6", "6"}, {1, 1, "0", "7", "7"}, {1, 1, "1", "8", "8"}});

        upsert("/Root/Table2", {{0, 0, "0", "1", "1"}, {0, 0, "1", "2", "2"}, {0, 1, "0", "3", "3"}, {0, 1, "1", "4", "4"},
                                {1, 0, "0", "15", "15"}, {1, 0, "1", "16", "16"}, {1, 1, "0", "17", "17"}, {1, 1, "1", "18", "18"}});

        for (const auto& addIndex : {
                 "ALTER TABLE `/Root/Table` ADD INDEX Index1_12 GLOBAL ON (SubKey1, SubKey2);",
                 "ALTER TABLE `/Root/Table` ADD INDEX Index1_21 GLOBAL ON (SubKey2, Value1);",
                 "ALTER TABLE `/Root/Table` ADD INDEX Index1_212 GLOBAL ON (SubKey2) COVER (Value2);",
                 "ALTER TABLE `/Root/Table2` ADD INDEX Index2_12 GLOBAL ON (SubKey1, SubKey2);",
                 "ALTER TABLE `/Root/Table2` ADD INDEX Index2_21 GLOBAL ON (SubKey2, Value1);",
                 "ALTER TABLE `/Root/Table2` ADD INDEX Index2_212 GLOBAL ON (SubKey2) COVER (Value2);",
             }) {
            result = session.ExecuteSchemeQuery(addIndex).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }

        db = kikimr.GetTableClient();
        session = db.CreateSession().GetValueSync().GetSession();
        auto db2 = kikimr.GetQueryClient();
        auto session2 = db2.GetSession().GetValueSync().GetSession();

        std::vector<std::string> queries = {
            R"(
                -- MapJoin, PK left / PK right
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value1 = t2.Value1
                WHERE t1.Key = 0 AND t2.Key = 0
                ORDER BY t1.Value2, t2.Value2;
            )",
            R"(
                -- LookupJoin, PK left / Index21 right by the point prefix SubKey2 and Value1, stream lookup for Value2
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value1 = t2.Value1
                WHERE t1.SubKey1 = 0 AND t1.SubKey2 = "0" AND t2.Key = 0
                ORDER BY t1.Value2, t2.Value2;
            )",
            R"(
                -- MapJoin, PK left / Index21 right side stream lookup for Value2
                SELECT t1.Value2, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value2 = t2.Value2
                WHERE t1.Key = 0 AND t2.SubKey2 = "0"
                ORDER BY t1.Value2, t2.Value1;
            )",
            R"(
                -- MapJoin, Index212 left / Index212 right, no stream lookup needed
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Value2 = t2.Value2
                WHERE t1.SubKey2 = "1" AND t2.SubKey2 = "1"
                ORDER BY t1.Value2, t2.Value2;
            )",
            R"(
                -- LookupJoin, PK left / PK right (probe t2 by Key)
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Key = t2.Key
                WHERE t1.Key >= 0
                ORDER BY t1.Value1, t2.Value1;
            )",
            R"(
                -- LookupJoin, Index12 left / PK right (t1 via Index12 filter, probe t2 PK)              
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.Key = t2.Key
                WHERE t1.SubKey1 = 0 AND t1.SubKey2 = "0"
                ORDER BY t1.Value1, t2.Value1;
            )",
            R"(
                -- LookupJoin, PK left / Index21 right (probe t2 by SubKey2 and need t2.Value1)           
                SELECT t1.Value1, t2.Value1
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.SubKey2 = t2.SubKey2
                WHERE t1.Key = 1
                ORDER BY t1.Value1, t2.Value1;
            )",
            R"(
                -- LookupJoin, Index212 left / Index212 right             
                SELECT t1.Value2, t2.Value2
                FROM `/Root/Table` AS t1 INNER JOIN `/Root/Table2` AS t2 ON t1.SubKey2 = t2.SubKey2
                WHERE t1.SubKey2 >= "0"
                ORDER BY t1.Value2, t2.Value2;
            )",
        };

        std::vector<std::string> results = {
            R"([[["1"];["1"]];[["2"];["2"]];[["3"];["3"]];[["4"];["4"]]])",
            R"([[["1"];["1"]]])",
            R"([[["1"];["1"]];[["3"];["3"]]])",
            R"([[["2"];["2"]];[["4"];["4"]]])",
            R"([[["1"];["1"]];[["1"];["2"]];[["1"];["3"]];[["1"];["4"]];[["2"];["1"]];[["2"];["2"]];[["2"];["3"]];[["2"];["4"]];[["3"];["1"]];[["3"];["2"]];[["3"];["3"]];[["3"];["4"]];[["4"];["1"]];[["4"];["2"]];[["4"];["3"]];[["4"];["4"]];[["5"];["15"]];[["5"];["16"]];[["5"];["17"]];[["5"];["18"]];[["6"];["15"]];[["6"];["16"]];[["6"];["17"]];[["6"];["18"]];[["7"];["15"]];[["7"];["16"]];[["7"];["17"]];[["7"];["18"]];[["8"];["15"]];[["8"];["16"]];[["8"];["17"]];[["8"];["18"]]])",
            R"([[["1"];["1"]];[["1"];["2"]];[["1"];["3"]];[["1"];["4"]];[["5"];["15"]];[["5"];["16"]];[["5"];["17"]];[["5"];["18"]]])",
            R"([[["5"];["1"]];[["5"];["15"]];[["5"];["17"]];[["5"];["3"]];[["6"];["16"]];[["6"];["18"]];[["6"];["2"]];[["6"];["4"]];[["7"];["1"]];[["7"];["15"]];[["7"];["17"]];[["7"];["3"]];[["8"];["16"]];[["8"];["18"]];[["8"];["2"]];[["8"];["4"]]])",
            R"([[["1"];["1"]];[["1"];["15"]];[["1"];["17"]];[["1"];["3"]];[["2"];["16"]];[["2"];["18"]];[["2"];["2"]];[["2"];["4"]];[["3"];["1"]];[["3"];["15"]];[["3"];["17"]];[["3"];["3"]];[["4"];["16"]];[["4"];["18"]];[["4"];["2"]];[["4"];["4"]];[["5"];["1"]];[["5"];["15"]];[["5"];["17"]];[["5"];["3"]];[["6"];["16"]];[["6"];["18"]];[["6"];["2"]];[["6"];["4"]];[["7"];["1"]];[["7"];["15"]];[["7"];["17"]];[["7"];["3"]];[["8"];["16"]];[["8"];["18"]];[["8"];["2"]];[["8"];["4"]]])",
        };

        struct TCase {
            bool Lookup;
            TVector<TString> Impls;
        };
        const std::vector<TCase> cases = {
            {false, {}},
            {true,  {"Index1_21/indexImplTable"}},
            {false, {"Index2_21/indexImplTable"}},
            {false, {"Index1_212/indexImplTable", "Index2_212/indexImplTable"}},
            {true,  {}},
            {true,  {"Index1_12/indexImplTable"}},
            {true,  {"Index2_21/indexImplTable"}},
            {true,  {"Index1_212/indexImplTable", "Index2_212/indexImplTable"}},
        };

        const std::string header = "PRAGMA ydb.OptDisableAutoIndexSelection = \"false\";\n";
        for (ui32 i = 0; i < queries.size(); ++i) {
            const std::string query = header + queries[i];
            auto result = session.ExecuteDataQuery(query, TTxControl::BeginTx().CommitTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            //Cout << FormatResultSetYson(result.GetResultSet(0)) << Endl;
            UNIT_ASSERT_VALUES_EQUAL(FormatResultSetYson(result.GetResultSet(0)), results[i]);
            Cout << query << "\n";
            auto result2 = session2.ExecuteQuery(query,
                    NYdb::NQuery::TTxControl::NoTx(),
                    NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)
                ).ExtractValueSync();
            const auto plan = TString{*result2.GetStats()->GetPlan()};
            PrintPlan(plan, /*analyzeMode=*/false);
            const auto ast = TString{*result2.GetStats()->GetAst()};
            Cout << "Plan AST:\n" << ast;

            const bool lookupPlan = plan.Contains("InnerJoin (Lookup)") || plan.Contains("TableLookupJoin");
            if (cases[i].Lookup) {
                UNIT_ASSERT_C(lookupPlan, "query #" << i << " expected a lookup join, plan:\n" << plan);
            } else {
                UNIT_ASSERT_C(plan.Contains("InnerJoin (BlockHash)"),
                              "query #" << i << " expected a map join, plan:\n" << plan);
                UNIT_ASSERT_C(!lookupPlan, "query #" << i << " expected no lookup join, plan:\n" << plan);
            }

            if (cases[i].Impls.empty()) {
                UNIT_ASSERT_C(!ast.Contains("indexImplTable"), "query #" << i << " expected only main-table reads, ast:\n" << ast);
            } else {
                for (const auto& impl : cases[i].Impls) {
                    UNIT_ASSERT_C(ast.Contains(impl), "query #" << i << " expected " << impl << ", ast:\n" << ast);
                    UNIT_ASSERT_C(plan.Contains("indexImplTable"), "query #" << i << " expected an index read, plan:\n" << plan);
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(IndexLookupJoinChains, PhysicalStagePeephole) {
        const TString schema = R"(
            CREATE TABLE `/Root/t1` (
                a Int32,
                b Int32,
                c Int32,
                d String,
                e Int32,
                f Int64,
                PRIMARY KEY (a)
            );

            CREATE TABLE `/Root/t2` (
                a Int32,
                b String,
                c String,
                PRIMARY KEY (a)
            );

            CREATE TABLE `/Root/t3` (
                a Int32,
                b String,
                c String,
                d Int32,
                e Int32,
                PRIMARY KEY (a, b)
            );

            CREATE TABLE `/Root/t4` (
                a Int32,
                b String,
                PRIMARY KEY (a)
            );

            CREATE TABLE `/Root/t5` (
                a Int32,
                b Int32,
                c Int32,
                d String,
                PRIMARY KEY (a)
            );

            CREATE TABLE `/Root/t6` (
                a Int32 NOT NULL,
                b Int32 NOT NULL,
                PRIMARY KEY (a)
            );
        )";

        struct TCase {
            const char* Name;
            TString Query;
            // How many joins are expected to be executed as a stream lookup join.
            ui32 LookupJoins;
            // Set when the old optimizer cannot be used as a reference for the result.
            const char* ExpectedYson = nullptr;
        };

        // Wide rows (10 KB) make probing 100 rows by key cheaper than hashing the probed table
        // So the cost-based lookup join target keeps the lookups this test checks.
        const TVector<TCase> cases = {
            {"two lookups by primary key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t2.b AS t2b, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t2` AS t2 ON t1.b = t2.a
                    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
                ORDER BY a;
            )", 2},

            // The first join makes t1.b and t5.b interchangeable. Probing
            // t2.a with both would turn a single key into a repeated key.
            {"one lookup key after transitive closure", R"(
                PRAGMA ydb.OptimizerHints = 'JoinOrder((t1 t5) t2) Rows(t1 # 7) Bytes(t1 # 252) Rows(t5 # 3) Bytes(t5 # 108) Rows(t2 # 10000000) Bytes(t2 # 360000000)';
                SELECT t1.a AS first_id, t5.a AS second_id, t2.b AS t2b
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t5` AS t5 ON t1.b = t5.b
                    INNER JOIN `/Root/t2` AS t2 ON t5.b = t2.a
                ORDER BY first_id, second_id;
            )", 1},

            {"lookup probed by a column of a previous lookup", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c, t4.b AS t4b
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
                    INNER JOIN `/Root/t4` AS t4 ON t3.e = t4.a
                ORDER BY a;
            )", 2},

            {"three lookups, a filter and an aggregation", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t4.b AS t4b, COUNT(*) AS cnt, SUM(t1.e * t3.d) AS total
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t2` AS t2 ON t1.b = t2.a
                    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
                    INNER JOIN `/Root/t4` AS t4 ON t3.e = t4.a
                WHERE t2.c = "x"
                GROUP BY t4.b
                ORDER BY t4b;
            )", 3},

            {"left join chain keeps unmatched rows", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t2.b AS t2b, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    LEFT JOIN `/Root/t2` AS t2 ON t1.b = t2.a
                    LEFT JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
                ORDER BY a;
            )", 2},

            {"aggregation over an unmatched left join", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT COUNT(*) AS total, COUNT(t2.b) AS matched, SUM(t1.e) AS e
                FROM `/Root/t1` AS t1
                    LEFT JOIN `/Root/t2` AS t2 ON t1.b = t2.a;
            )", 1},

            {"key prefix lookup with several matches per key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, COUNT(*) AS cnt, SUM(t3.d) AS total
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a
                GROUP BY t1.a
                ORDER BY a;
            )", 1},

            {"predicate on the probed side", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a
                WHERE t3.d >= 20
                ORDER BY a, t3c;
            )", 1},

            {"self join by primary key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT x.a AS a, y.e AS e
                FROM `/Root/t1` AS x
                    INNER JOIN `/Root/t1` AS y ON x.b = y.a
                ORDER BY a;
            )", 1},

            {"point predicate ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.d = t3.b
                WHERE t3.a = 1
                ORDER BY a, t3c;
            )", 1},

            {"inner join over a subquery with a point predicate", R"(
                PRAGMA ydb.CostBasedOptimizationLevel='0';
                SELECT t1.a AS a, t3.b AS t3b
                FROM `/Root/t1` AS t1
                    INNER JOIN (SELECT a, b FROM `/Root/t3` WHERE a = 1) AS t3 ON t1.d = t3.b
                ORDER BY a, t3b;
            )", 1},

            // Point predicate is ok with 2 points for inner join.
            {"several point predicates ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.d = t3.b
                WHERE t3.a IN (1, 2)
                ORDER BY a, t3c;
            )", 1},

            {"null point predicate ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.d = t3.b
                WHERE t3.a IS NULL
                ORDER BY a, t3c;
            )", 1},

            {"point predicate on a join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.c = t3.a AND t1.d = t3.b
                WHERE t3.a = 1
                ORDER BY a, t3c;
            )", 1},

            {"left join with a point predicate ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    LEFT JOIN (SELECT * FROM `/Root/t3` WHERE a = 2) AS t3 ON t1.d = t3.b
                ORDER BY a, t3c;
            )", 1},

            // Here is a bug for old optimizer, we cannot use stream lookup join for point predicates > 1 with left joins.
            {"left join with several point predicates ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    LEFT JOIN (SELECT * FROM `/Root/t3` WHERE a IN (1, 2)) AS t3 ON t1.d = t3.b
                ORDER BY a, t3c;
            )", 0,
             R"([[[1];["p1a"]];[[1];["p2a"]];[[2];["p1b"]];[[3];["p1a"]];[[3];["p2a"]];[[4];["p1a"]];)"
             R"([[4];["p2a"]];[[5];["p1a"]];[[5];["p2a"]];[[6];["p1a"]];[[6];["p2a"]];[[7];["p1a"]];[[7];["p2a"]]])"},

            {"semi join from an in subplan", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.c IN (SELECT a FROM `/Root/t3`)
                ORDER BY a;
            )", 1},

            {"left only join from subselect", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.a NOT IN (SELECT a FROM `/Root/t2`)
                ORDER BY a;
            )", 0},

            // No optional keys.
            {"left only join on not null columns", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t6 # 100) Bytes(t6 # 1000000)';
                SELECT t6.a AS a
                FROM `/Root/t6` AS t6
                WHERE t6.a NOT IN (SELECT a FROM `/Root/t6` WHERE b = 2)
                ORDER BY a;
            )", 1},

            {"semi join with a filtered probed side", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.c IN (SELECT a FROM `/Root/t3` WHERE d >= 30)
                ORDER BY a;
            )", 1},

            {"left only join with a filtered probed side", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.a NOT IN (SELECT a FROM `/Root/t3` WHERE d >= 30 AND d <= 50)
                ORDER BY a;
            )", 0},

            {"semi join with a point predicate ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.d IN (SELECT b FROM `/Root/t3` WHERE a = 2)
                ORDER BY a;
            )", 1},

            {"left only join with a point predicate ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.d NOT IN (SELECT b FROM `/Root/t3` WHERE a = 2)
                ORDER BY a;
            )", 0},

            {"semi join with several point predicates ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.d IN (SELECT b FROM `/Root/t3` WHERE a IN (1, 2))
                ORDER BY a;
            )", 0,
             R"([[[1]];[[2]];[[3]];[[4]];[[5]];[[6]];[[7]]])"},

            {"left only join with several point predicates ahead of the join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a
                FROM `/Root/t1` AS t1
                WHERE t1.d NOT IN (SELECT b FROM `/Root/t3` WHERE a IN (1, 2))
                ORDER BY a;
            )", 0,
             R"([])"},

            {"join key is not a key prefix", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t3.c AS t3c
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t3` AS t3 ON t1.d = t3.b
                ORDER BY a, t3c;
            )", 0},

            // The key is cast to the type of the key column.
            {"join key types differ", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t2.b AS t2b
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t2` AS t2 ON t1.f = t2.a
                ORDER BY a;
            )", 1},

            {"inner join with two equalities on the same lookup column", R"(
                PRAGMA ydb.CostBasedOptimizationLevel = '0';
                SELECT t1.a AS a, t2.b AS t2b
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t2` AS t2 ON t1.b = t2.a AND t1.c = t2.a
                ORDER BY a;
            )", 1, R"([[[1];["n1"]];[[2];["n1"]];[[3];["n2"]]])"},

            {"left join with two equalities on the same lookup column", R"(
                PRAGMA ydb.CostBasedOptimizationLevel = '3';
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000) Rows(t2 # 10000000) Bytes(t2 # 360000000)';
                SELECT t1.a AS a, t2.b AS t2b
                FROM `/Root/t1` AS t1
                    LEFT JOIN `/Root/t2` AS t2 ON t1.b = t2.a AND t1.c = t2.a
                ORDER BY a;
            )", 1, R"([[[1];["n1"]];[[2];["n1"]];[[3];["n2"]];[[4];#];[[5];#];[[6];#];[[7];#]])"},

            {"inner join with a residual non-key join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t5.d AS t5d
                FROM `/Root/t1` AS t1
                    INNER JOIN `/Root/t5` AS t5 ON t1.b = t5.a AND t1.c = t5.b
                ORDER BY a, t5d;
            )", 1},

            {"left join with a residual non-key join key", R"(
                PRAGMA ydb.OptimizerHints = 'Rows(t1 # 100) Bytes(t1 # 1000000) Rows(t2 # 100) Bytes(t2 # 1000000) Rows(t3 # 100) Bytes(t3 # 1000000) Rows(t4 # 100) Bytes(t4 # 1000000) Rows(t5 # 100) Bytes(t5 # 1000000)';
                SELECT t1.a AS a, t5.d AS t5d
                FROM `/Root/t1` AS t1
                    LEFT JOIN `/Root/t5` AS t5 ON t1.b = t5.a AND t1.c = t5.b
                ORDER BY a, t5d;
            )", 1},
        };

        struct TQueryResult {
            TString Yson;
            TString Ast;
            TString Plan;
        };

        auto runQueries = [&](bool newRbo) {
            NKikimrConfig::TAppConfig appConfig;
            appConfig.MutableTableServiceConfig()->SetEnableNewRBO(newRbo);
            DisableRowTableDmlFallbacks(*appConfig.MutableTableServiceConfig());
            if (!PhysicalStagePeephole) {
                appConfig.MutableTableServiceConfig()->SetEnableNewRBOPhysicalStagePeephole(false);
            }
            appConfig.MutableTableServiceConfig()->SetDefaultCostBasedOptimizationLevel(4);
            appConfig.MutableTableServiceConfig()->SetEnablePruneKeyColumns(true);
            appConfig.MutableTableServiceConfig()->SetEnableAutoIndexSelectionForIndexLookupJoin(true);
            appConfig.MutableTableServiceConfig()->SetDefaultLangVer(NYql::GetMaxLangVersion());

            TKikimrRunner kikimr(NKqp::TKikimrSettings(appConfig).SetWithSampleTables(false));
            auto db = kikimr.GetTableClient();
            auto session = db.CreateSession().GetValueSync().GetSession();

            auto schemeResult = session.ExecuteSchemeQuery(schema).GetValueSync();
            UNIT_ASSERT_C(schemeResult.IsSuccess(), schemeResult.GetIssues().ToString());

            auto bulkUpsert = [&](const char* table, NYdb::TValueBuilder& rows) {
                auto result = db.BulkUpsert(table, rows.Build()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            };
            // For debugging.
            const bool enableAstDump = false;

            {
                NYdb::TValueBuilder rows;
                rows.BeginList();
                for (const auto& [a, b, c] : TVector<std::tuple<i32, TString, TString>>{
                         {1, "n1", "x"}, {2, "n2", "y"}, {3, "n3", "x"}}) {
                    rows.AddListItem().BeginStruct()
                        .AddMember("a").OptionalInt32(a)
                        .AddMember("b").OptionalString(b)
                        .AddMember("c").OptionalString(c)
                        .EndStruct();
                }
                rows.EndList();
                bulkUpsert("/Root/t2", rows);
            }

            {
                NYdb::TValueBuilder rows;
                rows.BeginList();
                for (const auto& [a, b] : TVector<std::tuple<i32, TString>>{{10, "s1"}, {20, "s2"}}) {
                    rows.AddListItem().BeginStruct()
                        .AddMember("a").OptionalInt32(a)
                        .AddMember("b").OptionalString(b)
                        .EndStruct();
                }
                rows.EndList();
                bulkUpsert("/Root/t4", rows);
            }

            {
                NYdb::TValueBuilder rows;
                rows.BeginList();
                for (const auto& [a, b, c, d] : TVector<std::tuple<i32, i32, i32, TString>>{
                         {1, 1, 10, "m1"}, {1, 2, 20, "m2"}, {2, 2, 30, "m3"}, {3, 4, 40, "m4"}}) {
                    rows.AddListItem().BeginStruct()
                        .AddMember("a").OptionalInt32(a)
                        .AddMember("b").OptionalInt32(b)
                        .AddMember("c").OptionalInt32(c)
                        .AddMember("d").OptionalString(d)
                        .EndStruct();
                }
                rows.EndList();
                bulkUpsert("/Root/t5", rows);
            }

            {
                NYdb::TValueBuilder rows;
                rows.BeginList();
                for (const auto& [a, b] : TVector<std::tuple<i32, i32>>{{1, 1}, {2, 1}, {3, 2}, {4, 2}}) {
                    rows.AddListItem().BeginStruct()
                        .AddMember("a").Int32(a)
                        .AddMember("b").Int32(b)
                        .EndStruct();
                }
                rows.EndList();
                bulkUpsert("/Root/t6", rows);
            }

            {
                NYdb::TValueBuilder rows;
                rows.BeginList();
                for (const auto& [a, b, c, d, e] : TVector<std::tuple<i32, TString, TString, i32, i32>>{
                         {1, "a", "p1a", 10, 10}, {1, "b", "p1b", 20, 20}, {2, "a", "p2a", 30, 10},
                         {3, "a", "p3a", 40, 20}, {4, "a", "p4a", 50, 99}}) {
                    rows.AddListItem().BeginStruct()
                        .AddMember("a").OptionalInt32(a)
                        .AddMember("b").OptionalString(b)
                        .AddMember("c").OptionalString(c)
                        .AddMember("d").OptionalInt32(d)
                        .AddMember("e").OptionalInt32(e)
                        .EndStruct();
                }
                rows.EndList();
                bulkUpsert("/Root/t3", rows);
            }

            {
                // A null in the first key column: a point predicate can select it, so the constant
                // cell of a lookup key prefix has to be allowed to hold a null.
                NYdb::TValueBuilder rows;
                rows.BeginList();
                rows.AddListItem().BeginStruct()
                    .AddMember("a").OptionalInt32(std::nullopt)
                    .AddMember("b").OptionalString("a")
                    .AddMember("c").OptionalString("pna")
                    .AddMember("d").OptionalInt32(60)
                    .AddMember("e").OptionalInt32(30)
                    .EndStruct();
                rows.EndList();
                bulkUpsert("/Root/t3", rows);
            }

            {
                NYdb::TValueBuilder rows;
                rows.BeginList();
                for (const auto& [a, b, c, d, e] :
                     TVector<std::tuple<i32, std::optional<i32>, std::optional<i32>, TString, i32>>{
                         {1, 1, 1, "a", 2},
                         {2, 1, 1, "b", 3},
                         {3, 2, 2, "a", 1},
                         {4, 3, 4, "a", 5},
                         {5, 9, 3, "a", 7},
                         {6, std::nullopt, 1, "a", 1},
                         {7, 2, std::nullopt, "a", 4}}) {
                    rows.AddListItem().BeginStruct()
                        .AddMember("a").OptionalInt32(a)
                        .AddMember("b").OptionalInt32(b)
                        .AddMember("c").OptionalInt32(c)
                        .AddMember("d").OptionalString(d)
                        .AddMember("e").OptionalInt32(e)
                        .AddMember("f").OptionalInt64(b ? std::optional<i64>(*b) : std::nullopt)
                        .EndStruct();
                }
                rows.EndList();
                bulkUpsert("/Root/t1", rows);
            }

            auto explainSession = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();

            TVector<TQueryResult> results;
            for (const auto& testCase : cases) {
                auto result = session.ExecuteDataQuery(testCase.Query, TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), testCase.Name << " (new RBO: " << newRbo << "): " << result.GetIssues().ToString());

                auto explained = explainSession.ExecuteQuery(testCase.Query, NYdb::NQuery::TTxControl::NoTx(),
                        NYdb::NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
                UNIT_ASSERT_C(explained.IsSuccess(), testCase.Name << ": " << explained.GetIssues().ToString());

                results.push_back({FormatResultSetYson(result.GetResultSet(0)), TString{*explained.GetStats()->GetAst()},
                                   TString{*explained.GetStats()->GetPlan()}});

                if (enableAstDump && newRbo && getenv("DUMP_AST") && TString(testCase.Name) == getenv("DUMP_AST")) {
                    Cout << "=== AST DUMP [" << testCase.Name << "] ===\n"
                         << *explained.GetStats()->GetAst() << "\n=== AST DUMP END ===\n";
                }
            }
            return results;
        };

        auto countOccurrences = [](const TString& text, TStringBuf needle) {
            ui32 count = 0;
            for (size_t pos = text.find(needle); pos != TString::npos; pos = text.find(needle, pos + needle.size())) {
                ++count;
            }
            return count;
        };

        const auto newRboResults = runQueries(/*newRbo=*/true);
        const auto yqlResults = runQueries(/*newRbo=*/false);
        UNIT_ASSERT_VALUES_EQUAL(newRboResults.size(), cases.size());
        UNIT_ASSERT_VALUES_EQUAL(yqlResults.size(), cases.size());

        for (size_t i = 0; i < cases.size(); ++i) {
            const auto& testCase = cases[i];
            const auto& newRbo = newRboResults[i];

            // Check that results are the same.
            if (testCase.ExpectedYson) {
                UNIT_ASSERT_VALUES_EQUAL_C(newRbo.Yson, TString(testCase.ExpectedYson), testCase.Name);
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(newRbo.Yson, yqlResults[i].Yson, testCase.Name);
            }

            const auto lookupJoins = countOccurrences(newRbo.Ast, "KqpIndexLookupJoin");
            UNIT_ASSERT_VALUES_EQUAL_C(lookupJoins, testCase.LookupJoins, testCase.Name << ", ast:\n" << newRbo.Ast);
            UNIT_ASSERT_VALUES_EQUAL_C(newRbo.Plan.Contains("TableLookupJoin"), testCase.LookupJoins != 0,
                testCase.Name << ", plan:\n" << newRbo.Plan);
        }
    }
}

} // namespace NKqp
} // namespace NKikimr
