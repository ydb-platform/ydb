#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/proto/accessor.h>
#include <library/cpp/json/json_reader.h>
#include <ydb/core/kqp/runtime/kqp_full_text_source.h>
#include <ydb/core/kqp/runtime/kqp_read_iterator_common.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/core/cms/console/events/console.h>
#include <ydb/core/kqp/common/simple/services.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/datashard/datashard_impl.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/tx/schemeshard/index/build_index.h>
#include <ydb/core/kqp/ut/indexes/fulltext/kqp_fulltext_ut_common.h>
#include <util/generic/array_ref.h>

namespace NKikimr::NKqp {

using namespace NYdb;
using namespace NYdb::NTable;

Y_UNIT_TEST_SUITE(KqpFulltextSearch) {

void DoValidateWildcardMatchQuery(NQuery::TQueryClient& db, const TString& query, const TString& expectedResult,
     const TString& likeResult = "", const TString& returnColumns = "`Key`, `Text`")
{
    {
        NYdb::NQuery::TExecuteQuerySettings querySettings;
        querySettings.ClientTimeout(TDuration::Minutes(1));
        TString sql = Sprintf(R"sql(
            SELECT %s FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%s", "Wildcard" as Mode)
            ORDER BY `Key`;
        )sql", returnColumns.c_str(), query.c_str());
        auto result = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(expectedResult, NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    for (bool utf8Parameter : {false, true}) {
        NYdb::NQuery::TExecuteQuerySettings querySettings;
        querySettings.ClientTimeout(TDuration::Minutes(1));
        TString sql = Sprintf(R"sql(
            DECLARE $target AS %s;
            SELECT %s FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, $target, "Wildcard" as Mode)
            ORDER BY `Key`;
        )sql", utf8Parameter ? "Utf8" : "String", returnColumns.c_str());

        NYdb::TParamsBuilder params;
        if (utf8Parameter) {
            params.AddParam("$target").Utf8(query).Build();
        } else {
            params.AddParam("$target").String(query).Build();
        }

        auto result = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(), params.Build(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, query << ": " << result.GetIssues().ToString());

        CompareYson(expectedResult, NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    for(bool caseSensitive : {false, true})
    {
        NYdb::NQuery::TExecuteQuerySettings querySettings;
        querySettings.ClientTimeout(TDuration::Minutes(1));
        TString sql = Sprintf(R"sql(
            SELECT %s FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE `Text` %s "%s"
            ORDER BY `Key`;
        )sql", returnColumns.c_str(), caseSensitive ? "LIKE" : "ILIKE", query.c_str());
        auto result = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        TString expected = (!caseSensitive || likeResult.empty()) ? expectedResult : likeResult;
        CompareYson(expected, NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

TString CondenseToYsonString(Ydb::TableStats::QueryStats& stats) {
    std::map<TString, std::pair<ui64, ui64>> statsMap;

    for(const auto& qp: stats.query_phases()) {
        for(const auto& ta : qp.table_access()) {
            std::pair<ui64, ui64>& readStat = statsMap[ta.name()];
            readStat.first += ta.reads().rows();
            readStat.second += ta.reads().bytes();
        }
    }

    TStringStream out;
    NYson::TYsonWriter writer(&out);

    writer.OnBeginList();

    for(const auto& [name, stat]: statsMap) {
        writer.OnListItem();

        writer.OnBeginList();

        writer.OnListItem();
        writer.OnStringScalar(name);

        writer.OnListItem();
        writer.OnUint64Scalar(stat.first);

        writer.OnListItem();
        writer.OnUint64Scalar(stat.second);

        writer.OnEndList();
    }

    writer.OnEndList();

    return out.Str();
}

Ydb::TableStats::QueryStats DoValidateRelevanceSingleQuery(TKikimrRunner& kikimr, NQuery::TQueryClient& db, const TString& relevanceQuery, std::vector<std::pair<ui64, double>> expectedResults) {
    // Get the actual relevance score
    auto settings = NYdb::NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic);
    auto result = kikimr.RunCall([&] { return db.ExecuteQuery(
        relevanceQuery, NYdb::NQuery::TTxControl::NoTx(), settings).ExtractValueSync(); });

    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 1, "Expected 1 result set");
    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_C(resultSet.RowsCount() == expectedResults.size(),
        "Expected " + std::to_string(expectedResults.size()) + " results for query: "
        + "Actual " + std::to_string(resultSet.RowsCount()) + "\n"
        + relevanceQuery);
    NYdb::TResultSetParser parser(resultSet);
    size_t idx = 0;
    while (parser.TryNextRow()) {
        ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
        double relevance = parser.ColumnParser("Relevance").GetDouble();

        UNIT_ASSERT_C(idx < expectedResults.size(),
            "More results than expected for query: \n" + relevanceQuery);

        auto expectedKey = expectedResults[idx].first;
        auto expectedRelevance = expectedResults[idx].second;

        UNIT_ASSERT_VALUES_EQUAL_C(key, expectedKey,
            "Key mismatch for query '" + relevanceQuery + "' at position " + std::to_string(idx) +
            ": expected " + std::to_string(expectedKey) + ", got " + std::to_string(key));

            // Allow small floating-point differences (similar to Lucene's 0.0001f tolerance)
        UNIT_ASSERT_C(std::abs(relevance - expectedRelevance) < 1e-4,
            "Relevance score mismatch for query '" + relevanceQuery + "' key " + std::to_string(key) +
            ": expected " + std::to_string(expectedRelevance) + ", got " + std::to_string(relevance));

        ++idx;
    }

    UNIT_ASSERT(result.GetStats());
    return NYdb::TProtoAccessor::GetProto(*result.GetStats());
}

void DoValidateRelevanceQuery(NQuery::TQueryClient& db, const TString& relevanceQuery, std::vector<std::pair<std::string, std::vector<std::pair<ui64, double>>>> cases, NYdb::TParamsBuilder params = {}) {
    for (const auto& [query, expectedResults] : cases) {
        // Get the actual relevance score
        auto result = db.ExecuteQuery(
            Sprintf(relevanceQuery.c_str(), query.c_str(), query.c_str()), NYdb::NQuery::TTxControl::NoTx(), params.Build()).ExtractValueSync();

        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetResultSets().size(), 1, "Expected 1 result set");
        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_C(resultSet.RowsCount() == expectedResults.size(),
            "Expected " + std::to_string(expectedResults.size()) + " results for query: " + query);

        NYdb::TResultSetParser parser(resultSet);
        size_t idx = 0;
        while (parser.TryNextRow()) {
            ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
            double relevance = parser.ColumnParser("Relevance").GetDouble();

            UNIT_ASSERT_C(idx < expectedResults.size(),
                "More results than expected for query: " + query);

            auto expectedKey = expectedResults[idx].first;
            auto expectedRelevance = expectedResults[idx].second;

            UNIT_ASSERT_VALUES_EQUAL_C(key, expectedKey,
                "Key mismatch for query '" + query + "' at position " + std::to_string(idx) +
                ": expected " + std::to_string(expectedKey) + ", got " + std::to_string(key));

            // Allow small floating-point differences (similar to Lucene's 0.0001f tolerance)
            UNIT_ASSERT_C(std::abs(relevance - expectedRelevance) < 1e-4,
                "Relevance score mismatch for query '" + query + "' key " + std::to_string(key) +
                ": expected " + std::to_string(expectedRelevance) + ", got " + std::to_string(relevance));

            ++idx;
        }
    }
};

void DropIndex(NQuery::TQueryClient& db) {
    TString query = R"sql(
        ALTER TABLE `/Root/Texts` DROP INDEX `fulltext_idx`;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

Y_UNIT_TEST(SelectWithAnalyzerPresets) {
    auto kikimr = Kikimr(false);
    auto db = kikimr.GetQueryClient();

    auto execute = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        return result;
    };

    execute(R"sql(
        CREATE TABLE `/Root/StandardTexts` (
            Key Uint64,
            Text String,
            PRIMARY KEY (Key),
            INDEX fulltext_idx GLOBAL USING fulltext_plain ON (Text) WITH (analyzer="standard")
        );
    )sql");
    execute(R"sql(
        UPSERT INTO `/Root/StandardTexts` (Key, Text) VALUES (1, "Quick brown fox"), (2, "Lazy dog");
    )sql");
    {
        auto result = execute(R"sql(
            SELECT Key FROM `/Root/StandardTexts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, "the FOX") ORDER BY Key;
        )sql");
        CompareYson("[[[1u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    execute(R"sql(
        CREATE TABLE `/Root/SnowballTexts` (
            Key Uint64,
            Text String,
            PRIMARY KEY (Key),
            INDEX fulltext_idx GLOBAL USING fulltext_plain ON (Text)
                WITH (analyzer="snowball", language="russian")
        );
    )sql");
    execute(R"sql(
        UPSERT INTO `/Root/SnowballTexts` (Key, Text) VALUES (1, "Машины едут"), (2, "Кошки спят");
    )sql");
    {
        auto result = execute(R"sql(
            SELECT Key FROM `/Root/SnowballTexts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, "и машина") ORDER BY Key;
        )sql");
        CompareYson("[[[1u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    execute(R"sql(
        CREATE TABLE `/Root/KeywordTexts` (
            Key Uint64,
            Text String,
            PRIMARY KEY (Key),
            INDEX fulltext_idx GLOBAL USING fulltext_plain ON (Text) WITH (analyzer="keyword")
        );
    )sql");
    execute(R"sql(
        UPSERT INTO `/Root/KeywordTexts` (Key, Text) VALUES (1, "Hello World"), (2, "Hello");
    )sql");
    {
        auto result = execute(R"sql(
            SELECT Key FROM `/Root/KeywordTexts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, "Hello World") ORDER BY Key;
        )sql");
        CompareYson("[[[1u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST_QUAD(SelectWithFulltextMatch, UTF8, EnableIndexStreamWrite) {
    auto kikimr = Kikimr(EnableIndexStreamWrite);
    auto db = kikimr.GetQueryClient();

    { // Create table with fulltext index
        TString query = Sprintf(R"sql(
            CREATE TABLE `/Root/Texts` (
                Key Uint64,
                Text %s,
                PRIMARY KEY (Key),
                INDEX fulltext_idx
                    GLOBAL USING fulltext_plain
                    ON (Text)
                    WITH (tokenizer=standard, use_filter_lowercase=true)
            );
        )sql", UTF8 ? "Utf8" : "String");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    { // Insert data with Russian text about machine learning
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (Key, Text) VALUES
                (1, "Машинное обучение - это важная область искусственного интеллекта"),
                (2, "Глубокое обучение является подмножеством машинного обучения"),
                (3, "Нейронные сети используются в машинном обучении"),
                (4, "Машинное обучение помогает решать сложные задачи"),
                (5, "Алгоритмы машинного обучения обрабатывают большие данные"),
                (6, "Обучение моделей требует много вычислительных ресурсов"),
                (7, "Машинное обучение применяется в различных областях"),
                (8, "Современные методы машинного обучения очень эффективны"),
                (9, "Исследования в области машинного обучения продолжаются"),
                (10, "Практическое применение машинного обучения растет"),
                (11, "Коты любят играть"),
                (12, "Собаки любят бегать")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    std::vector<std::pair<std::string, std::vector<ui64>>> searchingTerms = {
        {"машинное обучение", {1, 4, 7}},
        {"моделей", {6}},
        {"собаки любят ", {12}},
        {"коты любят", {11}},
        {"тигры", {}},
    };

    for(const auto& [term, expectedKeys] : searchingTerms) { // Query with WHERE clause using FulltextMatch UDF
        TString query = Sprintf(R"sql(
            SELECT Key, Text FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "%s")
            ORDER BY Key
        )sql", term.c_str());
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_C(resultSet.RowsCount() == expectedKeys.size(), "Expected " + std::to_string(expectedKeys.size()) + " rows with " + term + " content");

        // Verify that all returned rows actually contain the search term
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto bodyValue = UTF8 ? parser.ColumnParser("Text").GetOptionalUtf8() : parser.ColumnParser("Text").GetOptionalString();
            ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
            UNIT_ASSERT_C(bodyValue, "Text should not be null");
            Cerr << "Key: " << key << Endl;
            UNIT_ASSERT_C(
                IsIn(expectedKeys, key),
                "All returned rows should contain search term related text"
            );
        }
    }

    for(const auto& [term, expectedKeys] : searchingTerms) { // Query with WHERE clause using FulltextMatch UDF
        TString query = Sprintf(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "%s")
            ORDER BY Key
        )sql", term.c_str());
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_C(resultSet.RowsCount() == expectedKeys.size(), "Expected " + std::to_string(expectedKeys.size()) + " rows with " + term + " content");

        // Verify that all returned rows actually contain the search term
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
            Cerr << "Key: " << key << Endl;
            UNIT_ASSERT_C(
                IsIn(expectedKeys, key),
                "All returned rows should contain machine learning related text"
            );
        }
    }

    {
        TString query = Sprintf(R"sql(
            SELECT Key, Text FROM `/Root/Texts`
            WHERE FulltextMatch(Text, "машинное обучение")
        )sql");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchEmpty) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    CreateTexts(db);
    AddIndex(db);

    const auto querySettings = NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(10));

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "404 not found")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    UpsertSomeTexts(db);

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "404 not found")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    auto result = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, "");
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    UNIT_ASSERT(result.GetIssues().ToString().find("No search terms were extracted from the query") != std::string::npos);
}

// Regression: a cached fulltext query plan pins the index impl-table schema version at
// compile time. When that impl table's schema version advances (e.g. a build/finalize or
// a partitioning alter) WITHOUT the main table's version changing, the cached plan keeps
// requesting the old version and the datashard rejects the read with SCHEME_ERROR
// (surfaced to the client as ABORTED, "Read request aborted, status: SCHEME_ERROR").
//
// The session actor's cached-plan version check (TKqpQueryState::FillTables) only registers
// the fulltext MAIN table for a kFullTextSource read -- not the impl tables -- so it never
// detects the impl-table skew and never invalidates the stale plan. (A normal secondary
// index reads via kReadRangesSource, whose impl table IS registered, which is why the
// analogous multishard test YqWorksFineAfterAlterIndexTableDirectly passes.)
//
// Before the fix this test fails on the second execution (ABORTED); after registering the
// fulltext impl tables in FillTables it recompiles transparently and succeeds.
Y_UNIT_TEST(SelectAfterImplTableSchemaVersionBump) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    CreateTexts(db);
    UpsertTexts(db);
    AddIndex(db); // plain fulltext index "fulltext_idx" over Text -> posting "indexImplTable"

    const auto querySettings = NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(30));
    const TString sql = R"sql(
        SELECT `Key`, `Text`
        FROM `/Root/Texts` VIEW `fulltext_idx`
        WHERE FulltextMatch(`Text`, "cats")
        ORDER BY `Key`;
    )sql";

    // 1. Execute once to populate the compile cache; the plan now pins the current
    //    indexImplTable schema version.
    TString expected;
    {
        auto result = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        expected = NYdb::FormatResultSetYson(result.GetResultSet(0));
        UNIT_ASSERT_STRING_CONTAINS(expected, "Cats"); // sanity: the query actually matched rows
    }

    // 2. Bump ONLY the impl table's schema version, leaving the main table untouched.
    //    Regular users may alter an indexImplTable's PartitionConfig; the AlterTable
    //    increments the impl table's AlterVersion/TableSchemaVersion.
    {
        Tests::TClient& client = kikimr.GetTestClient();
        const TString scheme = R"(
            Name: "indexImplTable"
            PartitionConfig {
                PartitioningPolicy {
                    MinPartitionsCount: 1
                    SizeToSplit: 100500
                }
            }
        )";
        auto result = client.AlterTable("/Root/Texts/fulltext_idx", scheme, {});
        UNIT_ASSERT_VALUES_EQUAL_C(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK,
            result->Record.ShortDebugString());
    }

    // 3. Re-execute the same query. It hits the compile cache; the cached plan still pins
    //    the old impl-table version. The fulltext impl tables are not in the version-check
    //    set, so without the fix the stale plan is replayed and the read fails. With the fix
    //    the skew is detected, the query recompiles, and it succeeds with identical results.
    {
        auto result = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(expected, NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchUnsupportedQueries) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    CreateTexts(db);
    AddIndex(db, "fulltext_relevance");

    const auto querySettings = NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(10));

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "404 not found") OR Text = "404 not found"
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "FulltextMatch/FulltextScore node is not reachable by conjunctions.");
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "404 not found") AND Text = "404 not found"
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE NOT FulltextMatch(`Text`, "404 not found")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "FulltextMatch/FulltextScore node is not reachable by conjunctions.");
    }

    // temporary forbidden to use multiple fulltext match expressions in the same query.
    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "404 not found") AND FulltextScore(Text, "205 not found") > 0
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Multiple fulltext predicates in a single read are not supported.");
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "404 not found") AND FulltextMatch(Text, "205 not found")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(`Text`, "404 not found") > 0 AND FulltextScore(Text, "205 not found") > 0
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Multiple fulltext score predicates in a single read are not supported.");
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE Text = "404 not found"
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts`
            WHERE FulltextMatch(`Text`, "404 not found")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Fulltext index is not specified or unsupported predicate is used to access index");
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`, FulltextScore(`Text`, "404 not found") as Score
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(`Text`, "404 not found") > 0
            ORDER BY `Score` DESC;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`, FulltextScore(`Text`, "404 not found") as Score
            FROM `/Root/Texts` VIEW `fulltext_idx`
            ORDER BY `Score` DESC;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Score restriction is not found in the predicate. It's required to put FulltextScore() > 0 constraint in the where clause.");
    }
}


Y_UNIT_TEST(SelectWithFulltextMatchWithoutTextField) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    CreateTexts(db);
    UpsertSomeTexts(db);
    AddIndex(db);

    TString query = R"sql(
        SELECT `Key`
        FROM `/Root/Texts` VIEW `fulltext_idx`
        WHERE FulltextMatch(`Text`, "dogs")
        ORDER BY `Key`;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

Y_UNIT_TEST(SelectWithFulltextRelevanceB1FactorAndK1Factor) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    { // Create table with fulltext index
        TString query = Sprintf(R"sql(
            CREATE TABLE `/Root/Texts` (
                Key Uint64,
                Text String,
                PRIMARY KEY (Key)
            );
        )sql");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    { // Insert data with Russian text about machine learning
        TString query = Sprintf(R"sql(
            UPSERT INTO `/Root/Texts` (Key, Text) VALUES
                (1, "Машинное обучение - это важная область искусственного интеллекта"),
                (2, "Глубокое обучение является подмножеством машинного обучения"),
                (3, "Нейронные сети используются в машинном обучении"),
                (4, "Машинное обучение помогает решать сложные задачи"),
                (5, "Алгоритмы машинного обучения обрабатывают большие данные"),
                (6, "Обучение моделей требует много вычислительных ресурсов"),
                (7, "Машинное обучение применяется в различных областях"),
                (8, "Современные методы машинного обучения очень эффективны"),
                (9, "Исследования в области машинного обучения продолжаются"),
                (10, "Практическое применение машинного обучения растет"),
                (11, "Коты любят играть"),
                (12, "Собаки любят бегать")
        )sql");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = Sprintf(R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_relevance
                ON (Text)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        )sql");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, Text, FulltextScore(Text, "%s", 1.2 as B) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", 1.2 as B) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.464092448}, } } });

    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, Text, FulltextScore(Text, "%s", 1.0 as B) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", 1.0 as B) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.301624815}, } } });

    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, Text, FulltextScore(Text, "%s", 0.8 as B) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", 0.8 as B) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.159256269}, } } });

    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, Text, FulltextScore(Text, "%s", 0.75f as K1, 1.2f as B) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", 0.75f as K1, 1.2f as B) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.839970958}, } } });

    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, Text, FulltextScore(Text, "%s", 0.8 as K1, 1.0 as B) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", 0.8 as K1, 1.0 as B) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.65123871}, } } });

    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, Text, FulltextScore(Text, "%s", 0.9 as K1, 0.8 as B) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", 0.9 as K1, 0.8 as B) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.421362522}, } } });

    DoValidateRelevanceQuery(db,
        R"sql(
            DECLARE $bfactor as Double;
            DECLARE $k1factor as Double;
            SELECT Key, Text, FulltextScore(Text, "собаки любят", $bfactor as B, $k1factor as K1) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "собаки любят", $bfactor as B, $k1factor as K1) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.839970958}, } } },
        std::move(NYdb::TParamsBuilder().AddParam("$bfactor").Double(1.2).Build().AddParam("$k1factor").Double(0.75).Build()));

    DoValidateRelevanceQuery(db,
        R"sql(
            DECLARE $bfactor as Float;
            DECLARE $k1factor as Float;
            SELECT Key, Text, FulltextScore(Text, "собаки любят", $bfactor as B, $k1factor as K1) as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "собаки любят", $bfactor as B, $k1factor as K1) > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", { {"собаки любят ", { {12, 2.839970958}, } } },
        std::move(NYdb::TParamsBuilder().AddParam("$bfactor").Float(1.2f).Build().AddParam("$k1factor").Float(0.75f).Build()));

}

Y_UNIT_TEST_QUAD(SelectWithFulltextRelevance, UTF8, EnableIndexStreamWrite) {
    // If UTF8 is true, the column order produced by full text source
    // is the "Text", "_yql_fulltext_relevance"
    // If UTF8 is false, the column order produced by full text source
    // is the "_yql_fulltext_relevance", "text"
    auto kikimr = Kikimr(EnableIndexStreamWrite);
    auto db = kikimr.GetQueryClient();

    { // Create table with fulltext index. IndexId is a non-key, non-indexed
      // discriminator column used to validate that residual equality predicates
      // (e.g. `WHERE FulltextScore(...) > 0 AND IndexId = '...'`) compose with the
      // fulltext index path.
        TString query = Sprintf(R"sql(
            CREATE TABLE `/Root/Texts` (
                Key Uint64,
                IndexId String,
                %s %s,
                PRIMARY KEY (Key)
            );
        )sql", UTF8 ? "text" : "Text", UTF8 ? "Utf8" : "String");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    const TString idxA = "0a1f1a884eb711f1ad28e2ac35c6e12d";
    const TString idxB = "ffffffffffffffffffffffffffffffff";

    { // Insert data with Russian text about machine learning. Rows are partitioned
      // across two IndexIds so that every search term below has matches in both
      // groups for at least one term -- this lets the residual IndexId filter
      // actually narrow the result, not just compile.
        TString query = Sprintf(R"sql(
            UPSERT INTO `/Root/Texts` (Key, IndexId, %s) VALUES
                (1,  "%s", "Машинное обучение - это важная область искусственного интеллекта"),
                (2,  "%s", "Глубокое обучение является подмножеством машинного обучения"),
                (3,  "%s", "Нейронные сети используются в машинном обучении"),
                (4,  "%s", "Машинное обучение помогает решать сложные задачи"),
                (5,  "%s", "Алгоритмы машинного обучения обрабатывают большие данные"),
                (6,  "%s", "Обучение моделей требует много вычислительных ресурсов"),
                (7,  "%s", "Машинное обучение применяется в различных областях"),
                (8,  "%s", "Современные методы машинного обучения очень эффективны"),
                (9,  "%s", "Исследования в области машинного обучения продолжаются"),
                (10, "%s", "Практическое применение машинного обучения растет"),
                (11, "%s", "Коты любят играть"),
                (12, "%s", "Собаки любят бегать")
        )sql", UTF8 ? "text" : "Text",
            idxA.c_str(), idxA.c_str(), idxA.c_str(), idxA.c_str(),
            idxA.c_str(), idxA.c_str(),
            idxB.c_str(), idxB.c_str(), idxB.c_str(), idxB.c_str(),
            idxA.c_str(), idxB.c_str());
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    std::vector<std::pair<std::string, std::vector<ui64>>> searchingTerms = {
        {"машинное обучение", {1, 4, 7}},
        {"моделей", {6}},
        {"собаки любят ", {12}},
        {"коты любят", {11}}
    };

    // Per-IndexId partition of the expected keys above. idxA has keys 1-6,11;
    // idxB has keys 7-10,12. So "машинное обучение" (total {1,4,7}) splits as
    // idxA={1,4}, idxB={7}; "коты любят" (total {11}) is idxA-only; "собаки любят"
    // (total {12}) is idxB-only; "моделей" (total {6}) is idxA-only.
    std::vector<std::tuple<std::string, std::vector<ui64>, std::vector<ui64>>> searchingTermsByIndexId = {
        {"машинное обучение", /*idxA*/ {1, 4}, /*idxB*/ {7}},
        {"моделей",           /*idxA*/ {6},    /*idxB*/ {}},
        {"собаки любят ",     /*idxA*/ {},     /*idxB*/ {12}},
        {"коты любят",        /*idxA*/ {11},   /*idxB*/ {}},
    };

    {
        TString query = Sprintf(R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_relevance
                ON (%s)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        )sql", UTF8 ? "text" : "Text");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    for(const auto& [term, expectedKeys] : searchingTerms) { // Query with WHERE clause using FulltextMatch UDF
        TString query = Sprintf(R"sql(
            SELECT Key, %s, FulltextScore(%s, "%s") as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(%s, "%s") > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text", term.c_str(), UTF8 ? "text" : "Text", term.c_str());

        Cerr << "Query: " << query << Endl;

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_C(resultSet.RowsCount() == expectedKeys.size(), "Expected " + std::to_string(expectedKeys.size()) + " rows with " + term + " content" + " but got " + std::to_string(resultSet.RowsCount()));

        // Verify that all returned rows actually contain the search term
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto bodyValue = UTF8 ? parser.ColumnParser("text").GetOptionalUtf8() : parser.ColumnParser("Text").GetOptionalString();
            ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
            UNIT_ASSERT_C(bodyValue, "Body should not be null");
            Cerr << "Key: " << key << Endl;
            UNIT_ASSERT_C(
                IsIn(expectedKeys, key),
                "All returned rows should contain search term related text"
            );
        }
    }

    for(const auto& [term, expectedKeys] : searchingTerms) { // Query with WHERE clause using FulltextMatch UDF
        TString query = Sprintf(R"sql(
            SELECT Key, %s, FulltextScore(%s, "%s") as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(%s, "%s") > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text", term.c_str(), UTF8 ? "text" : "Text", term.c_str());

        Cerr << "Query: " << query << Endl;

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_C(resultSet.RowsCount() == expectedKeys.size(), "Expected " + std::to_string(expectedKeys.size()) + " rows with " + term + " content");

        // Verify that all returned rows actually contain the search term
        NYdb::TResultSetParser parser(resultSet);
        while (parser.TryNextRow()) {
            auto bodyValue = UTF8 ? parser.ColumnParser("text").GetOptionalUtf8() : parser.ColumnParser("Text").GetOptionalString();
            ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
            double relevance = parser.ColumnParser("Relevance").GetDouble();
            UNIT_ASSERT_C(bodyValue, "Body should not be null");
            Cerr << "Key: " << key << ", Relevance: " << relevance << Endl;
            UNIT_ASSERT_C(
                IsIn(expectedKeys, key),
                "All returned rows should contain search term related text"
            );
        }
    }

    {
        TString query = Sprintf(R"sql(
            DECLARE $query as String;
            SELECT Key, %s, FulltextScore(%s, $query) as relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(%s, $query) > 0
            ORDER BY relevance DESC
        )sql", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text");

        auto params = NYdb::TParamsBuilder();
        params
            .AddParam("$query")
                .String("машинное обучение")
                .Build();
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params.Build()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = Sprintf(R"sql(
            SELECT Key, %s FROM `/Root/Texts`
            WHERE FulltextScore(%s, "машинное обучение") > 0
            ORDER BY FulltextScore(%s, "машинное обучение") DESC
        )sql", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Fulltext index is not specified or unsupported predicate is used to access index");
    }

    // Residual non-fulltext equality predicate composes with FulltextScore > 0.
    // This regression-tests TFulltextQuery::Match column-identity guard:
    // before that guard, the planner misclassified `IndexId = '...'` as a second
    // fulltext predicate and rejected the query with "Multiple fulltext predicates
    // in a single read are not supported".
    for (const auto& [term, expectedA, expectedB] : searchingTermsByIndexId) {
        for (const auto& [indexId, expectedKeys] : {std::pair{idxA, expectedA}, std::pair{idxB, expectedB}}) {
            TString query = Sprintf(R"sql(
                SELECT Key, FulltextScore(%s, "%s") AS Relevance
                FROM `/Root/Texts` VIEW `fulltext_idx`
                WHERE FulltextScore(%s, "%s") > 0
                  AND IndexId = "%s"
                ORDER BY Relevance DESC
                LIMIT 10;
            )sql", UTF8 ? "text" : "Text", term.c_str(),
                  UTF8 ? "text" : "Text", term.c_str(),
                  indexId.c_str());
            Cerr << "Query (residual IndexId=" << indexId << ", term=" << term << "): " << query << Endl;

            auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

            auto resultSet = result.GetResultSet(0);
            UNIT_ASSERT_VALUES_EQUAL_C(resultSet.RowsCount(), expectedKeys.size(),
                "term '" + term + "' filtered to IndexId='" + indexId + "': expected " +
                std::to_string(expectedKeys.size()) + " rows, got " + std::to_string(resultSet.RowsCount()));

            NYdb::TResultSetParser parser(resultSet);
            while (parser.TryNextRow()) {
                ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
                UNIT_ASSERT_C(IsIn(expectedKeys, key),
                    "term '" + term + "' filtered to IndexId='" + indexId + "': unexpected key " +
                    std::to_string(key) + " (rows from the other IndexId leaked past the filter)");
            }
        }
    }

    { // IndexId that does not exist - must return nothing
        TString query = Sprintf(R"sql(
            SELECT Key, FulltextScore(%s, "машинное обучение") AS Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(%s, "машинное обучение") > 0
              AND IndexId = "no-such-index"
            ORDER BY Relevance DESC
            LIMIT 10;
        )sql", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 0);
    }

    { // Same shape, parameterized -- matches how applications issue the query.
        TString query = Sprintf(R"sql(
            DECLARE $q AS Utf8;
            DECLARE $index_id AS String;
            SELECT Key, FulltextScore(%s, $q) AS Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(%s, $q) > 0
              AND IndexId = $index_id
            ORDER BY Relevance DESC
            LIMIT 10;
        )sql", UTF8 ? "text" : "Text", UTF8 ? "text" : "Text");

        auto params = NYdb::TParamsBuilder()
            .AddParam("$q").Utf8("машинное обучение").Build()
            .AddParam("$index_id").String(idxA).Build()
            .Build();
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 2); // keys {1, 4} from idxA
    }
}

// Shared setup for prefixed-index tests: fulltext + prefix feature flags on.
static TKikimrRunner KikimrPrefix(bool compact) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableCompactFulltextIndex(compact);
    featureFlags.SetEnableFulltextIndexPrefix(true);
    featureFlags.SetEnableTableDatetime64(true);
    featureFlags.SetEnableUuidAsPrimaryKey(true);
    return Kikimr(std::move(featureFlags));
}

void DoTestLuceneRelevanceComparison(bool Compact, bool AfterBuild, bool Prefixed) {
    auto kikimr = Prefixed ? KikimrPrefix(Compact) : KikimrWithCompact(Compact);
    auto db = kikimr.GetQueryClient();

    // Create table with fulltext index using relevance layout
    TString createQuery = Sprintf(R"sql(
        CREATE TABLE `/Root/Texts` (
            Key Uint64,
            %s
            Text String,
            PRIMARY KEY (Key)
        );
    )sql", Prefixed ? "UserId Uint64," : "");
    auto result = db.ExecuteQuery(createQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto ins = [&]() {
        // Insert exact documents from Lucene test
        TString insertQuery = Prefixed
            ? R"sql(
                UPSERT INTO `/Root/Texts` (Key, UserId, Text) VALUES
                    (0, 100, "the quick brown fox jumps over the lazy dog"),
                    (1, 100, "quick quick fox"),
                    (2, 100, "lazy dog sleeps"),
                    (3, 100, "brown bear eats honey"),
                    (4, 100, "xylophone music is rare"),
                    (5, 200, "a slow brown fox is better than the quick dog"),
                    (6, 200, "the lazy sheep"),
                    (7, 300, "drop bear eats humans"),
                    (8, 400, "piano music")
            )sql"
            : R"sql(
                UPSERT INTO `/Root/Texts` (Key, Text) VALUES
                    (0, "the quick brown fox jumps over the lazy dog"),
                    (1, "quick quick fox"),
                    (2, "lazy dog sleeps"),
                    (3, "brown bear eats honey"),
                    (4, "xylophone music is rare")
            )sql";
        result = db.ExecuteQuery(insertQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    };

    auto createIdx = [&]() {
        // Add fulltext index with relevance
        TString indexQuery = Sprintf(R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_relevance
                ON (%sText)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        )sql", Prefixed ? "UserId, " : "");
        result = db.ExecuteQuery(indexQuery, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    };

    if (AfterBuild) {
        createIdx();
        ins();
    } else {
        ins();
        createIdx();
    }

    // Test queries with exact relevance scores from Lucene BM25
    std::vector<std::pair<std::string, std::vector<std::pair<ui64, double>>>> testCases = {
        {"quick fox", {
            {1, 1.0704575},  // doc1: "quick quick fox"
            {0, 0.5720391}   // doc0: "the quick brown fox jumps over the lazy dog"
        }},
        {"lazy dog", {
            {2, 0.92791617}, // doc2: "lazy dog sleeps"
            {0, 0.5720391}   // doc0: "the quick brown fox jumps over the lazy dog"
        }},
        {"brown fox", {
            {0, 0.5720391}, // doc0: "the quick brown fox jumps over the lazy dog"
            {1, 0.46395808}, // doc1: "quick quick fox"
            {3, 0.42037117}  // doc3: "brown bear eats honey"
        }},
        {"honey", {
            {3, 0.66565275}  // doc3: "brown bear eats honey"
        }},
        {"xylophone rare", {
            {4, 1.3313055}   // doc4: "xylophone music is rare"
        }}
    };

    auto pfx = [&](TString query) {
        if (Prefixed) {
            SubstGlobal(query, "WHERE FulltextScore", "WHERE UserId=100 AND FulltextScore");
        }
        return query;
    };

    DoValidateRelevanceQuery(db,
        pfx(R"sql(
            SELECT Key, FulltextScore(Text, "%s", "or" as DefaultOperator, "1" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", "or" as DefaultOperator, "1" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql"),
        testCases);

    DoValidateRelevanceQuery(db,
        pfx(R"sql(
            SELECT Key, FulltextScore(Text, "%s", "or" as DefaultOperator, "50%" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", "or" as DefaultOperator, "50%" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql"),
        testCases);

    DoValidateRelevanceQuery(db,
        pfx(R"sql(
            SELECT Key, FulltextScore(Text, "%s", "or" as DefaultOperator, "-1" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", "or" as DefaultOperator, "-1" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql"),
        testCases);

    DoValidateRelevanceQuery(db,
        pfx(R"sql(
            SELECT Key, FulltextScore(Text, "%s", "or" as DefaultOperator, "-100" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", "or" as DefaultOperator, "-100" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql"),
        testCases);

    std::vector<std::pair<std::string, std::vector<std::pair<ui64, double>>>> andTestCases = {
        {"quick fox", {
            {1, 1.0704575},  // doc1: "quick quick fox"
            {0, 0.5720391}   // doc0: "the quick brown fox jumps over the lazy dog"
        }},
        {"lazy dog", {
            {2, 0.92791617}, // doc2: "lazy dog sleeps"
            {0, 0.5720391}   // doc0: "the quick brown fox jumps over the lazy dog"
        }},
        {"brown fox", {
            {0, 0.5720391}  // doc3: "brown bear eats honey"
        }},
        {"honey", {
            {3, 0.66565275}  // doc3: "brown bear eats honey"
        }},
        {"xylophone rare", {
            {4, 1.3313055}   // doc4: "xylophone music is rare"
        }}
    };

    DoValidateRelevanceQuery(db,
        pfx(R"sql(
            SELECT Key, FulltextScore(Text, "%s", "and" as DefaultOperator) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", "and" as DefaultOperator) > 0
            ORDER BY Relevance DESC
        )sql"),
        andTestCases);

    DoValidateRelevanceQuery(db,
        pfx(R"sql(
            SELECT Key, FulltextScore(Text, "%s", "or" as DefaultOperator, "100" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", "or" as DefaultOperator, "100" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql"),
        andTestCases);

    {
        TString query = pfx(R"sql(
            SELECT Key, FulltextScore(Text, "quick fox", "and" as DefaultOperator, "1" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "quick fox", "and" as DefaultOperator, "1" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql");

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "MinimumShouldMatch is not supported for AND default operator");
    }

    {
        TString query = pfx(R"sql(
            SELECT Key, FulltextScore(Text, "quick fox", "some" as DefaultOperator, "1" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "quick fox", "some" as DefaultOperator, "1" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql");

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unsupported default operator: `some`. Should be `and` or `or`");
    }

    {
        TString query = pfx(R"sql(
            SELECT Key, FulltextScore(Text, "quick fox", "or" as DefaultOperator, "101%" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "quick fox", "or" as DefaultOperator, "101%" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql");

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "MinimumShouldMatch is incorrect. Invalid percentage: `101%`. Should be less than or equal to 100");
    }

    {
        TString query = pfx(R"sql(
            SELECT Key, FulltextScore(Text, "quick fox", "or" as DefaultOperator, "-1%" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "quick fox", "or" as DefaultOperator, "-1%" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql");

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "MinimumShouldMatch is incorrect. Invalid percentage: `-1%`. Should be positive");
    }

    {
        TString query = pfx(R"sql(
            SELECT Key, FulltextScore(Text, "quick fox", "or" as DefaultOperator, "0%" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "quick fox", "or" as DefaultOperator, "0%" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql");

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "MinimumShouldMatch is incorrect. Invalid percentage: `0%`. Should be positive");
    }

    {
        TString query = pfx(R"sql(
            SELECT Key, FulltextScore(Text, "quick fox", "or" as DefaultOperator, "non_numeric%" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "quick fox", "or" as DefaultOperator, "non_numeric%" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql");

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "MinimumShouldMatch is incorrect. Invalid percentage: `non_numeric%`. Should be a number");
    }

    {
        TString query = pfx(R"sql(
            SELECT Key, FulltextScore(Text, "quick fox", "or" as DefaultOperator, "non_numeric" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "quick fox", "or" as DefaultOperator, "non_numeric" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql");

        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        Cerr << "Result: " << result.GetIssues().ToString() << Endl;
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "MinimumShouldMatch is incorrect. Invalid value: `non_numeric`. Should be a number");
    }
}

Y_UNIT_TEST_QUAD(LuceneRelevanceComparison, Compact, AfterBuild) {
    DoTestLuceneRelevanceComparison(Compact, AfterBuild, false);
}

Y_UNIT_TEST_TWIN(LuceneRelevanceComparisonPrefixed, AfterBuild) {
    DoTestLuceneRelevanceComparison(true, AfterBuild, true);
}

// `+term` required-term syntax: every match must contain all `+` terms, and
// minimum_should_match applies to the remaining optional terms.
Y_UNIT_TEST(SelectWithFulltextRequiredTerms) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return r;
    };

    exec(R"sql(
        CREATE TABLE `/Root/Texts` (
            Key Uint64,
            Text String,
            PRIMARY KEY (Key)
        );
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES
            (0, "the quick brown fox jumps over the lazy dog"),
            (1, "quick quick fox"),
            (2, "lazy dog sleeps"),
            (3, "brown bear eats honey"),
            (4, "xylophone music is rare")
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Texts` ADD INDEX fulltext_plain
            GLOBAL USING fulltext_plain ON (Text)
            WITH (tokenizer=standard, use_filter_lowercase=true)
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Texts` ADD INDEX fulltext_rel
            GLOBAL USING fulltext_relevance ON (Text)
            WITH (tokenizer=standard, use_filter_lowercase=true)
    )sql");

    auto selectKeys = [&](const TString& index, const TString& wherePred) {
        TString query = Sprintf(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW `%s`
            WHERE %s
            ORDER BY Key;
        )sql", index.c_str(), wherePred.c_str());
        auto result = exec(query);
        TVector<ui64> keys;
        NYdb::TResultSetParser parser(result.GetResultSet(0));
        while (parser.TryNextRow()) {
            keys.push_back(*parser.ColumnParser("Key").GetOptionalUint64());
        }
        return keys;
    };

    struct TCase {
        TString Search;
        TString Options;
        TVector<ui64> Expected;
    };
    const TString orMsm1 = R"(, "or" as DefaultOperator, "1" as MinimumShouldMatch)";
    const TString orMsm2 = R"(, "or" as DefaultOperator, "2" as MinimumShouldMatch)";
    std::vector<TCase> cases = {
        // All required -> behaves as strict AND (brown AND fox).
        {"+brown +fox", orMsm1, {0}},
        // Required quick + at least one optional (fox).
        {"+quick fox", orMsm1, {0, 1}},
        // Required honey, optional quick: the only honey doc has no quick -> empty.
        {"+honey quick", orMsm1, {}},
        // Required brown + at least one of {lazy, honey}.
        {"+brown lazy honey", orMsm1, {0, 3}},
        // Required brown AND lazy + at least one optional (dog).
        {"+brown +lazy dog", orMsm1, {0}},
        // Required quick + at least 1 of {fox, brown}.
        {"+quick fox brown", orMsm1, {0, 1}},
        // Required quick + at least 2 of {fox, brown} -> only doc0 has both.
        {"+quick fox brown", orMsm2, {0}},
    };

    for (const auto& c : cases) {
        const TString plainPred = Sprintf(R"(FulltextMatch(Text, "%s"%s))", c.Search.c_str(), c.Options.c_str());
        UNIT_ASSERT_VALUES_EQUAL_C(selectKeys("fulltext_plain", plainPred), c.Expected,
            "plain match mismatch for query: " + c.Search + c.Options);

        const TString relPred = Sprintf(R"(FulltextScore(Text, "%s"%s) > 0)", c.Search.c_str(), c.Options.c_str());
        UNIT_ASSERT_VALUES_EQUAL_C(selectKeys("fulltext_rel", relPred), c.Expected,
            "relevance match mismatch for query: " + c.Search + c.Options);
    }
}

// `+term` relevance scoring. BM25 sums over the matched query tokens regardless of
// whether a term was required or optional, so a `+` query yields the same per-document
// scores as the plain OR query over the same tokens -- only the matched set is narrowed
// by the required terms. The scores below are the hand-verified Lucene BM25 values reused
// from LuceneRelevanceComparison (same documents, same standard+lowercase analyzer).
Y_UNIT_TEST(SelectWithFulltextRequiredTermsRelevance) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };

    exec(R"sql(
        CREATE TABLE `/Root/Texts` (
            Key Uint64,
            Text String,
            PRIMARY KEY (Key)
        );
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES
            (0, "the quick brown fox jumps over the lazy dog"),
            (1, "quick quick fox"),
            (2, "lazy dog sleeps"),
            (3, "brown bear eats honey"),
            (4, "xylophone music is rare")
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_relevance ON (Text)
            WITH (tokenizer=standard, use_filter_lowercase=true)
    )sql");

    std::vector<std::pair<std::string, std::vector<std::pair<ui64, double>>>> testCases = {
        // Required quick + optional fox -> docs with quick AND fox; scores over {quick,fox}.
        {"+quick fox", {
            {1, 1.0704575},  // "quick quick fox"
            {0, 0.5720391}   // "the quick brown fox ..."
        }},
        // Required/optional order does not affect matching or scoring.
        {"+fox quick", {
            {1, 1.0704575},
            {0, 0.5720391}
        }},
        // Required brown narrows OR("brown fox")={0,1,3} to the one doc that also has the
        // optional fox; its BM25 score over {brown,fox} is unchanged from the OR query.
        {"+brown fox", {
            {0, 0.5720391}
        }},
        // Both terms required -> same single doc, same score.
        {"+brown +fox", {
            {0, 0.5720391}
        }},
        // Required lazy + optional dog -> both lazy docs also have dog; scores over {lazy,dog}.
        {"+lazy dog", {
            {2, 0.92791617}, // "lazy dog sleeps"
            {0, 0.5720391}   // "the quick brown fox ... lazy dog"
        }},
        // Single required term (no optionals) -> strict AND on honey.
        {"+honey", {
            {3, 0.66565275}
        }},
        // Required xylophone + optional rare.
        {"+xylophone rare", {
            {4, 1.3313055}
        }},
    };

    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s", "or" as DefaultOperator, "1" as MinimumShouldMatch) as Relevance
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "%s", "or" as DefaultOperator, "1" as MinimumShouldMatch) > 0
            ORDER BY Relevance DESC
        )sql",
        testCases);
}

Y_UNIT_TEST_TWIN(SelectWithFulltextMatchAndSnowball, Compact) {
    auto kikimr = KikimrWithCompact(Compact);
    auto db = kikimr.GetQueryClient();

    CreateTexts(db);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (1, "LLMs often hallucinate"),
                (2, "code with erasure"),
                (3, "hallucinated once upon a time"),
                (4, "you float like a feather"),
                (5, "quantization of floating point number")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    AddIndexSnowball(db, "english", "fulltext_plain");

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "hallucination")
            ORDER BY `Key`;

            SELECT `Key`, `Text`
            FROM `/Root/Texts`
            WHERE String::Contains(`Text`, "hallucination")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[1u];["LLMs often hallucinate"]];
            [[3u];["hallucinated once upon a time"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "erasure coding")
            ORDER BY `Key`;

            SELECT `Key`, `Text`
            FROM `/Root/Texts`
            WHERE String::Contains(`Text`, "erasure coding")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[2u];["code with erasure"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "float")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[4u];["you float like a feather"]];
            [[5u];["quantization of floating point number"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    DropIndex(db);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (1, "С учетом поляризации")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    AddIndexSnowball(db, "russian", "fulltext_plain");

    {
        TString query = R"sql(
            SELECT `Key`, `Text`
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "поляризация")
            ORDER BY `Key`;

            SELECT `Key`, `Text`
            FROM `/Root/Texts`
            WHERE String::Contains(`Text`, "поляризация")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[1u];["С учетом поляризации"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchAndNgramWildcardSingleStar) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);
    UpsertSomeTexts(db);
    AddIndexNGram(db, 4, 6);

    {
        TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%") -- Default Keywords mode: no terms, no scan fallback.
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST_QUAD(SelectWithFulltextMatchAndNgram, Edge, Covered) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "Arena Allocation"),
                (1, "Area Renaissance"),
                (2, "Werner Heisenberg"),
                (3, "Bern city"),
                (4, "lusedaedae"),
                (5, "lusedaeda"),
                (100, ""),
                (101, NULL)
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    AddIndexNGram(db, 3, 3, false, Edge, Covered);

    DoValidateWildcardMatchQuery(db, "% renaissance%", R"([
        [[1u];["Area Renaissance"]]
    ])", "[]");

    DoValidateWildcardMatchQuery(db, "Werner Heisenberg", R"([
        [[2u];["Werner Heisenberg"]]
    ])");

    DoValidateWildcardMatchQuery(db, "% renaissance%", R"([
        [[1u]]
    ])", "[]", "`Key`");

    DoValidateWildcardMatchQuery(db, "Werner Heisenberg", R"([
        [[2u]]
    ])", "", "`Key`");

    DoValidateWildcardMatchQuery(db, "% renaissance%", R"([
        [[1u]]
    ])", "[]", "`Key`");

    // {are, ren, ena} can be found separately in "Area Renaissance" but it's not correct result
    DoValidateWildcardMatchQuery(db, "arena %", R"([
        [[0u];["Arena Allocation"]]
    ])", "[]");

    // {ber, ern} can be found separately in "Werner Heisenberg" but it's not correct result
    DoValidateWildcardMatchQuery(db, "bern %", R"([
        [[3u];["Bern city"]]
    ])", "[]");

    // N-gram sets are the same: {lus, use, sed, eda, dae, aed}. Wont work without postfilter
    DoValidateWildcardMatchQuery(db, "lusedaedae", R"([
        [[4u];["lusedaedae"]]
    ])");

    DoValidateWildcardMatchQuery(db, "lusedaeda", R"([
        [[5u];["lusedaeda"]]
    ])");
}

void DoSelectWithFulltextMatchAndNgramWildcard(bool relevance, bool edge, bool covered) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "Arena Allocation"),
                (1, "Area Renaissance"),
                (2, "Werner Heisenberg"),
                (3, "Bern city"),
                (4, "aedaedalus"),
                (5, "edaedalus"),
                (6, "машинное обучение"),
                (7, "машинное масло"),
                (8, "котомор"),
                (9, "морекот"),
                (100, ""),
                (101, NULL)
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    AddIndexNGram(db, 3, 5, relevance, edge, covered);

    DoValidateWildcardMatchQuery(db, "aren%", R"([
        [[0u];["Arena Allocation"]]
    ])", "[]");

    DoValidateWildcardMatchQuery(db, "wer%ner %berg", R"([
        [[2u];["Werner Heisenberg"]]
    ])", "[]");

    DoValidateWildcardMatchQuery(db, "edaeda%", R"([
        [[5u];["edaedalus"]]
    ])");

    DoValidateWildcardMatchQuery(db, "маш% обу%ние", R"([
        [[6u];["машинное обучение"]]
    ])");

    DoValidateWildcardMatchQuery(db, "мор%кот", R"([
        [[9u];["морекот"]]
    ])");

    if (!edge)
    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%lloc%")
            ORDER BY `Key`;
        )sql";
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(R"([
            [[0u];["Arena Allocation"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST_QUAD(SelectWithFulltextMatchAndNgramWildcard, Edge, Covered) {
    DoSelectWithFulltextMatchAndNgramWildcard(false, Edge, Covered);
}

Y_UNIT_TEST_QUAD(SelectWithRelevanceContainsAndNgramWildcard, Edge, Covered) {
    DoSelectWithFulltextMatchAndNgramWildcard(true, Edge, Covered);
}

Y_UNIT_TEST(SelectWithFulltextMatchAndNgramWildcardSpecialCharacters) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "simple li[a-zne"),
                (1, "l[i]ne"),
                (2, "{}n$321 ^...&-"),
                (3, "[a-z]+ f[i]ne (foo)?ba[rz] ([^2-5]+|.{3})$")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        const TString query = R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (Text)
                WITH (
                    tokenizer=whitespace,
                    use_filter_lowercase=true,
                    use_filter_ngram=true,
                    filter_ngram_min_length=3,
                    filter_ngram_max_length=3
                );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%[a-%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%[^2-5]%})$")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%[i]%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "{}n$3%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "([^2-5]+|.{3})$")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "^...%")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[0u];["simple li[a-zne"]];
            [[3u];["[a-z]+ f[i]ne (foo)?ba[rz] ([^2-5]+|.{3})$"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([
            [[3u];["[a-z]+ f[i]ne (foo)?ba[rz] ([^2-5]+|.{3})$"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
        CompareYson(R"([
            [[1u];["l[i]ne"]];
            [[3u];["[a-z]+ f[i]ne (foo)?ba[rz] ([^2-5]+|.{3})$"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(2)));
        CompareYson(R"([
            [[2u];["{}n$321 ^...&-"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(3)));
        CompareYson(R"([
            [[3u];["[a-z]+ f[i]ne (foo)?ba[rz] ([^2-5]+|.{3})$"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(4)));
        CompareYson(R"([
            [[2u];["{}n$321 ^...&-"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(5)));
    }
}

struct TFulltextLikeCase {
    const char* Expression;
    const char* Pattern;
    const char* Expected;
    const char* Operator = "LIKE";
};

TParams FulltextPatternParams(const std::string& pattern, bool utf8 = false) {
    auto builder = TParamsBuilder();
    auto& value = builder.AddParam("$pattern");
    if (utf8) {
        value.Utf8(pattern).Build();
    } else {
        value.String(pattern).Build();
    }
    return builder.Build();
}

void CheckFulltextScoreWithStringPredicates(NQuery::TQueryClient& db, bool utf8) {
    const TString score = "FulltextScore(Text, 'abc def')";
    const auto baseline = db.ExecuteQuery(Sprintf(R"sql(
        SELECT Key, %s AS Relevance FROM `/Root/Texts` VIEW fulltext_idx
        WHERE %s > 0 ORDER BY Key;
    )sql", score.c_str(), score.c_str()), NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(baseline.GetStatus(), EStatus::SUCCESS, baseline.GetIssues().ToString());
    std::map<ui64, double> scores;
    TResultSetParser baselineParser(baseline.GetResultSet(0));
    while (baselineParser.TryNextRow()) {
        scores.emplace(*baselineParser.ColumnParser("Key").GetOptionalUint64(),
            baselineParser.ColumnParser("Relevance").GetDouble());
    }

    struct TCase {
        const char* Predicate;
        const char* Pattern;
        std::vector<ui64> Keys;
    };
    const TCase cases[] = {
        {"Text LIKE '%' || $pattern || '%'", "abc%def", {0, 1, 2, 3, 5, 6, 8}},
        {"StartsWith(Text, String::AsciiToLower($pattern))", "ABC", {0, 1, 2, 3, 8}},
        {"Text = Substring(CAST($pattern AS String), 1)", "xabc%def", {0}},
    };
    for (const auto& test : cases) {
        const auto params = FulltextPatternParams(test.Pattern, utf8);
        for (const bool scoreFirst : {false, true}) {
            const TString scorePredicate = score + " > 0";
            const auto query = Sprintf(R"sql(
                DECLARE $pattern AS %s;
                SELECT Key, %s AS Relevance FROM `/Root/Texts` VIEW fulltext_idx
                WHERE %s AND %s ORDER BY Key;
            )sql", utf8 ? "Utf8" : "String", score.c_str(),
                scoreFirst ? scorePredicate.c_str() : test.Predicate,
                scoreFirst ? test.Predicate : scorePredicate.c_str());
            const auto filtered = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(filtered.GetStatus(), EStatus::SUCCESS, query << filtered.GetIssues().ToString());
            UNIT_ASSERT_VALUES_EQUAL(filtered.GetResultSet(0).RowsCount(), test.Keys.size());
            TResultSetParser parser(filtered.GetResultSet(0));
            size_t row = 0;
            while (parser.TryNextRow()) {
                const ui64 key = *parser.ColumnParser("Key").GetOptionalUint64();
                UNIT_ASSERT_VALUES_EQUAL(key, test.Keys[row++]);
                UNIT_ASSERT_C(std::abs(parser.ColumnParser("Relevance").GetDouble() - scores.at(key)) < 1e-8, query);
            }
        }
    }
}

void DoSelectWithFulltextLike(bool relevance, bool utf8, TConstArrayRef<TFulltextLikeCase> cases,
    bool checkInvalidExpressions = false)
{
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, utf8);

    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "abc%def"),
            (1, "abc_def"),
            (2, "abc!def"),
            (3, "abcXdef"),
            (4, "Abc%def"),
            (5, "prefix abc%def suffix"),
            (6, "prefix abcXdef suffix"),
            (7, NULL),
            (8, "abc?def"),
            (9, "abc%"),
            (10, "ab_cd"),
            (11, "ab%cd"),
            (12, "ΛΟΓΟΣ"), (13, "λογος"), (14, "λογοσ"),
            (15, "ſtone"), (16, "Stone"), (17, "stone"),
            (18, "морекот"), (19, "МОРЕКОТ"), (20, "морекод");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    AddIndexNGram(db, 3, 3, relevance, false, false, "whitespace");
    for (const auto& test : cases) {
        const auto params = FulltextPatternParams(test.Pattern, utf8);

        const TString query = Sprintf(R"sql(
            DECLARE $pattern AS %s;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Text %s %s ORDER BY Key;
        )sql", utf8 ? "Utf8" : "String", test.Operator, test.Expression);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            query << " pattern: " << test.Pattern << ": " << result.GetIssues().ToString());
        CompareYson(test.Expected, FormatResultSetYson(result.GetResultSet(0)));
    }

    if (!checkInvalidExpressions) {
        return;
    }

    for (const auto& [escape, pattern] : {
            std::pair{"%", "abc%def"}, std::pair{"_", "abc_def"}}) {
        const auto params = FulltextPatternParams(pattern, utf8);
        for (const auto* view : {"PRIMARY KEY", "fulltext_idx"}) {
            const auto query = Sprintf(R"sql(
                DECLARE $pattern AS %s;
                $rx = Udf(Re2::PatternFromLike)($pattern, '%s');
                SELECT Key FROM `/Root/Texts` VIEW %s
                WHERE Re2::Match($rx, Re2::Options(true AS CaseSensitive))(Text) ORDER BY Key;
            )sql", utf8 ? "Utf8" : "String", escape, view);
            const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson("[[[0u]];[[1u]];[[2u]];[[3u]];[[8u]]]", FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    const auto params = TParamsBuilder().AddParam("$pattern").String("abc%def").Build().Build();
    for (const auto* expression : {
            "Coalesce(Text, '') || '%'",
            "Coalesce(Text, '')",
            "If(Key = 0u, $pattern, 'abcXdef')",
            "If(Random(1) < 0.5, $pattern, 'abcXdef')",
            "WithSideEffectsMode($pattern, 'General')"}) {
        const auto query = Sprintf(R"sql(
            DECLARE $pattern AS String;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Text LIKE %s;
        )sql", expression);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unsupported predicate is used to access index");
    }

    if (relevance) {
        CheckFulltextScoreWithStringPredicates(db, utf8);
        const auto result = db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextScore(Text, Coalesce(Text, '')) > 0;
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unsupported predicate is used to access index");
    }
}

Y_UNIT_TEST_QUAD(SelectWithFulltextLikeEscape, RELEVANCE, UTF8) {
    const TFulltextLikeCase cases[] = {
        {"$pattern ESCAPE '!'", "abc!%def", "[[[0u]]]"},
        {"$pattern ESCAPE '!'", "abc!_def", "[[[1u]]]"},
        {"$pattern ESCAPE '!'", "abc!!def", "[[[2u]]]"},
        {"$pattern ESCAPE '!'", "abc!Xdef", "[[[3u]]]"},
        {"$pattern ESCAPE '!'", "ab!_cd", "[[[10u]]]"},
        {"$pattern ESCAPE '!'", "ab!%cd", "[[[11u]]]"},
        {"$pattern ESCAPE '!'", "%abc!%def%", "[[[0u]];[[5u]]]"},
        {"$pattern ESCAPE '?'", "abc?%def", "[[[0u]]]"},
        {"$pattern ESCAPE '?'", "abc??def", "[[[8u]]]"},
        {"'ab!_cd' ESCAPE '!'", "", "[[[10u]]]"},
        {"'ab!%cd' ESCAPE '!'", "", "[[[11u]]]"},
        {"'ab!%cd%' ESCAPE '!'", "", "[[[11u]]]"},
        {"'%ab!%cd' ESCAPE '!'", "", "[[[11u]]]"},
        {"'%ab!%cd%' ESCAPE '!'", "", "[[[11u]]]"},
        {"$pattern ESCAPE '!' AND Text LIKE 'abc_def'", "abc!%def", "[[[0u]]]"},
        {"$pattern ESCAPE '!' AND Text LIKE 'abcXde_'", "abc!%def", "[]"},
    };
    DoSelectWithFulltextLike(RELEVANCE, UTF8, cases);
}

Y_UNIT_TEST_QUAD(SelectWithFulltextLikeExpressions, RELEVANCE, UTF8) {
    const TFulltextLikeCase cases[] = {
        {"'%' || $pattern || '%'", "abc%def", "[[[0u]];[[1u]];[[2u]];[[3u]];[[5u]];[[6u]];[[8u]]]"},
        {"'%' || $pattern || '%'", "abc_def", "[[[0u]];[[1u]];[[2u]];[[3u]];[[5u]];[[6u]];[[8u]]]"},
        {"'%' || $pattern || '%'", "abcXdef", "[[[3u]];[[6u]]]"},
        {"'%' || $pattern || '%'", "Abc%def", "[[[4u]]]"},
        {"'%' || $pattern || '%' ESCAPE '!'", "abc!%def", "[[[0u]];[[5u]]]"},
        {"'%' || $pattern || '%' ESCAPE '!'", "abc!_def", "[[[1u]]]"},
        {"'%' || $pattern || '%' ESCAPE '!'", "abc!!def", "[[[2u]]]"},
        {"'%' || $pattern || '%' ESCAPE '!'", "abc!", "[[[9u]]]"},
        {"String::AsciiToLower($pattern)", "ABC%DEF", "[[[0u]];[[1u]];[[2u]];[[3u]];[[8u]]]"},
        {"String::AsciiToLower($pattern) ESCAPE '!'", "ABC!%DEF", "[[[0u]]]"},
        {"(CASE WHEN $pattern != '' THEN $pattern ELSE 'abcXdef' END)",
            "abc%def", "[[[0u]];[[1u]];[[2u]];[[3u]];[[8u]]]"},
        {"(CASE WHEN $pattern != '' THEN $pattern ELSE 'abcXdef' END) ESCAPE '!'",
            "abc!%def", "[[[0u]]]"},
        {"Substring(CAST($pattern AS String), 1)", "xabc%def", "[[[0u]];[[1u]];[[2u]];[[3u]];[[8u]]]"},
        {"Substring(CAST($pattern AS String), 1) ESCAPE '!'", "xabc!%def", "[[[0u]]]"},
        {"CAST($pattern AS String)", "abc%def", "[[[0u]];[[1u]];[[2u]];[[3u]];[[8u]]]"},
        {"CAST($pattern AS String) ESCAPE '!'", "abc!%def", "[[[0u]]]"},
        {"Just($pattern)", "abc%def", "[[[0u]]]", "="},
        {"Just('abc%def')", "", "[[[0u]]]", "="},
        {"$pattern", "%λογος%", "[[[13u]]]", "ILIKE"},
        {"$pattern", "%λογοσ%", "[[[12u]];[[14u]]]", "ILIKE"},
        {"$pattern ESCAPE '!'", "%λογο!ς%", "[[[13u]]]", "ILIKE"},
        {"'%' || $pattern || '%'", "λογος", "[[[13u]]]", "ILIKE"},
        {"$pattern", "%stone%", "[[[16u]];[[17u]]]", "ILIKE"},
        {"$pattern", "%ſtone%", "[[[15u]]]", "ILIKE"},
        {"$pattern", "мор%кот", "[[[18u]];[[19u]]]", "ILIKE"},
        {"If(CurrentUtcTimestamp() >= Timestamp('1970-01-01T00:00:00Z'), $pattern, 'abcXdef')",
            "abc%def", "[[[0u]];[[1u]];[[2u]];[[3u]];[[8u]]]"},
    };
    DoSelectWithFulltextLike(RELEVANCE, UTF8, cases, true);
}

Y_UNIT_TEST(SelectWithFulltextLikeMultisegmentUtf8Literal) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);

    const auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES
            (0, "обучение"u),
            (1, "переобучение"u),
            (2, "нениеобуч"u),
            (3, "ОБУЧЕНИЕ"u);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    AddIndexNGram(db);

    const auto result = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE Text LIKE "%обуч%ние%"u ORDER BY Key;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE Text ILIKE "%обуч%ние%"u ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[[0u]];[[1u]]]", FormatResultSetYson(result.GetResultSet(0)));
    CompareYson("[[[0u]];[[1u]];[[3u]]]", FormatResultSetYson(result.GetResultSet(1)));
}

Y_UNIT_TEST_TWIN(SelectWithFulltextLikeEscapedEdgeNgram, UTF8) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, UTF8);

    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "%abc"), (1, "_abc"), (2, "xabc"), (3, "abc"), (4, "x%abc");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    AddIndexNGram(db, 3, 3, false, true, false, "whitespace");

    const TString query = Sprintf(R"sql(
        DECLARE $pattern AS %s;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!' ORDER BY Key;
    )sql", UTF8 ? "Utf8" : "String");
    for (const auto& [pattern, expected] : {
            std::pair{"!%abc", "[[[0u]]]"}, std::pair{"!_abc", "[[[1u]]]"}}) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), FulltextPatternParams(pattern, UTF8)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
            pattern << ": " << result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }

    auto literal = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE 'x!%abc' ESCAPE '!' ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(literal.GetStatus(), EStatus::SUCCESS, literal.GetIssues().ToString());
    CompareYson("[[[4u]]]", FormatResultSetYson(literal.GetResultSet(0)));
}

Y_UNIT_TEST(SelectWithFulltextLikeEscapeStopwords) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);

    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "foo _ the cats"), (1, "foo X the cats"), (2, "foo there");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Stopwords = true});

    for (const auto& [pattern, expected] : {
            std::pair{"foo !_%the cats", "[[[0u]]]"},
            std::pair{"%the% cats", "[[[0u]];[[1u]]]"}}) {
        const auto params = TParamsBuilder().AddParam("$pattern").String(pattern).Build().Build();
        auto result = db.ExecuteQuery(R"sql(
            DECLARE $pattern AS String;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Text LIKE $pattern ESCAPE '!' ORDER BY Key;
        )sql", NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }
    const auto params = TParamsBuilder().AddParam("$pattern").String("%her%").Build().Build();
    const auto partial = db.ExecuteQuery(R"sql(
        DECLARE $pattern AS String;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!' ORDER BY Key;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!' AND Text LIKE 'foo %' ESCAPE '!' ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(partial.GetStatus(), EStatus::SUCCESS, partial.GetIssues().ToString());
    CompareYson("[[[2u]]]", FormatResultSetYson(partial.GetResultSet(0)));
    CompareYson("[[[2u]]]", FormatResultSetYson(partial.GetResultSet(1)));
    const auto wildcard = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, '%her%', 'Wildcard' AS Mode) ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(wildcard.GetStatus(), EStatus::SUCCESS, wildcard.GetIssues().ToString());
    CompareYson("[[[2u]]]", FormatResultSetYson(wildcard.GetResultSet(0)));
}

Y_UNIT_TEST(SelectWithFulltextLikeLengthFilter) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    const auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "cat food"), (1, "cat longword"), (2, "cats food");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.MinTokenLength = 4});

    const auto exact = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE Text = 'cat food';
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(exact.GetStatus(), EStatus::SUCCESS, exact.GetIssues().ToString());
    CompareYson("[[[0u]]]", FormatResultSetYson(exact.GetResultSet(0)));
    const auto partial = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE Text LIKE 'cat%' ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(partial.GetStatus(), EStatus::SUCCESS, partial.GetIssues().ToString());
    CompareYson("[[[0u]];[[1u]];[[2u]]]", FormatResultSetYson(partial.GetResultSet(0)));
    const auto wildcard = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, 'cat%', 'Wildcard' AS Mode) ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(wildcard.GetStatus(), EStatus::SUCCESS, wildcard.GetIssues().ToString());
    CompareYson("[[[0u]];[[1u]];[[2u]]]", FormatResultSetYson(wildcard.GetResultSet(0)));
}

Y_UNIT_TEST(SelectWithFulltextLikeResidualPredicates) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    const auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "Hello"), (1, "hello"), (2, "other"), (3, NULL);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndexNGram(db, 3, 3, false, false, false, "standard", {.Lowercase = false});

    struct TCase {
        const char* Predicate;
        const char* Pattern;
        const char* Expected;
    };
    const TCase cases[] = {
        {"Text ILIKE $pattern", "%hello%", nullptr},
        {"Coalesce(If(Data IS NULL, NULL, Text LIKE $pattern), TRUE)", "%other%", nullptr},
        {"Coalesce(Text LIKE $pattern, TRUE)", "%ello%", "[[[0u]];[[1u]]]"},
        {"$record.Text LIKE $pattern", "%other%", nullptr},
        {"StartsWith(YQL::FlatMap(Text, ($x) -> (Just(YQL::ToString(Length($x))))), $pattern)", "5", nullptr},
    };
    for (const auto& [predicate, pattern, expected] : cases) {
        const auto params = TParamsBuilder()
            .AddParam("$pattern").String(pattern).Build()
            .AddParam("$record").BeginStruct().AddMember("Text").String("other").EndStruct().Build()
            .Build();
        const auto query = Sprintf(R"sql(
            DECLARE $pattern AS String;
            DECLARE $record AS Struct<Text: String>;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE %s ORDER BY Key;
        )sql", predicate);
        const auto standalone = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        if (expected) {
            UNIT_ASSERT_VALUES_EQUAL_C(standalone.GetStatus(), EStatus::SUCCESS, standalone.GetIssues().ToString());
            CompareYson(expected, FormatResultSetYson(standalone.GetResultSet(0)));
        } else {
            UNIT_ASSERT_VALUES_EQUAL_C(standalone.GetStatus(), EStatus::BAD_REQUEST, standalone.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(standalone.GetIssues().ToString(), "Unsupported predicate is used to access index");
        }

        for (const bool predicateFirst : {false, true}) {
            const char* match = "FulltextMatch(Text, 'Hello')";
            const auto filteredQuery = Sprintf(R"sql(
                DECLARE $pattern AS String;
                DECLARE $record AS Struct<Text: String>;
                SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
                WHERE %s AND %s ORDER BY Key;
            )sql", predicateFirst ? predicate : match, predicateFirst ? match : predicate);
            const auto filtered = db.ExecuteQuery(filteredQuery, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(filtered.GetStatus(), EStatus::SUCCESS, filtered.GetIssues().ToString());
            CompareYson("[[[0u]]]", FormatResultSetYson(filtered.GetResultSet(0)));
        }
    }

    const auto wildcard = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, '%ell%', 'Wildcard' AS Mode) ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(wildcard.GetStatus(), EStatus::SUCCESS, wildcard.GetIssues().ToString());
    CompareYson("[[[0u]];[[1u]]]", FormatResultSetYson(wildcard.GetResultSet(0)));
}

Y_UNIT_TEST(SelectWithFulltextLikeBinaryEscape) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    const auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "abc\x00def"), (1, "abcdef"), (2, "abc\\def"), (3, "abc\\!def"),
            (4, "abc"), (5, "abc!");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace");

    struct TCase {
        const char* Escape;
        std::string Pattern;
        const char* Expected;
    };
    const TCase cases[] = {
        {"'\\x00'", std::string("abc\0def", 7), "[[[0u]]]"},
        {"'!'", "abc!!", "[[[5u]]]"},
        {"'!'", "abc!", "[[[4u]]]"},
        {"'!'", "missing!", "[]"},
    };
    for (const auto& test : cases) {
        const auto params = TParamsBuilder().AddParam("$pattern").String(test.Pattern).Build().Build();
        for (const auto* view : {"PRIMARY KEY", "fulltext_idx"}) {
            const auto query = Sprintf(R"sql(
                DECLARE $pattern AS String;
                SELECT Key FROM `/Root/Texts` VIEW %s
                WHERE Text LIKE $pattern ESCAPE %s ORDER BY Key;
            )sql", view, test.Escape);
            const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
            CompareYson(test.Expected, FormatResultSetYson(result.GetResultSet(0)));
        }
    }

    const auto escapedParams = FulltextPatternParams(R"(abc!\!def)");
    const auto escaped = db.ExecuteQuery(R"sql(
        DECLARE $pattern AS String;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!';
    )sql", NYdb::NQuery::TTxControl::NoTx(), escapedParams,
        NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(escaped.GetStatus(), EStatus::SUCCESS, escaped.GetIssues().ToString());
    CompareYson("[[[3u]]]", FormatResultSetYson(escaped.GetResultSet(0)));
    AssertTableStats(escaped, "/Root/Texts", {.ExpectedReads = 1});
    for (const bool matchFirst : {false, true}) {
        const char* match = "FulltextMatch(Text, 'abc')";
        const char* like = "Text LIKE $pattern ESCAPE '!'";
        const auto query = Sprintf(R"sql(
            DECLARE $pattern AS String;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE %s AND %s ORDER BY Key;
        )sql", matchFirst ? match : like, matchFirst ? like : match);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), escapedParams).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[3u]]]", FormatResultSetYson(result.GetResultSet(0)));
    }
    for (const auto* view : {"PRIMARY KEY", "fulltext_idx"}) {
        const auto query = Sprintf(R"sql(
            DECLARE $pattern AS String;
            $rx = Udf(Re2::PatternFromLike)($pattern, @@\@@);
            SELECT Key FROM `/Root/Texts` VIEW %s
            WHERE Re2::Match($rx, Re2::Options(true AS CaseSensitive))(Text) ORDER BY Key;
        )sql", view);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            FulltextPatternParams(R"(abc\_def)")).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[3u]]]", FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextLikeEscapeStandardEdgeNgram) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);

    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "ax#abc%def"), (1, "ax#abcXdef"), (2, "_\u3000abc def");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    AddIndexNGram(db, 3, 3, false, true);
    const TString query = R"sql(
        DECLARE $pattern AS String;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!' ORDER BY Key;
    )sql";
    for (const auto& [pattern, expected] : {
            std::pair{"a%#abc!%def", "[[[0u]]]"}, std::pair{"%\u3000abc def", "[[[2u]]]"}}) {
        const auto params = TParamsBuilder().AddParam("$pattern").String(pattern).Build().Build();
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextLikeEscapeStandardNgram) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "カ_abc"), (1, "、_abc"), (2, "x_abc"), (3, "zabc"), (4, "abc"),
            (5, "x\u200Dカ_abc"), (6, "x\u200Dカタカナ"), (7, "カ\u0345_abc");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndexNGram(db);

    const auto params = TParamsBuilder().AddParam("$pattern").String("%!_abc%").Build().Build();
    const auto result = db.ExecuteQuery(R"sql(
        DECLARE $pattern AS String;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!' ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[[0u]];[[1u]];[[2u]];[[5u]];[[7u]]]", FormatResultSetYson(result.GetResultSet(0)));

    const auto wildcard = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, '%_abc%', 'Wildcard' AS Mode) ORDER BY Key;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, '%カタカナ%', 'Wildcard' AS Mode) ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(wildcard.GetStatus(), EStatus::SUCCESS, wildcard.GetIssues().ToString());
    CompareYson("[[[0u]];[[1u]];[[2u]];[[3u]];[[5u]];[[7u]]]", FormatResultSetYson(wildcard.GetResultSet(0)));
    CompareYson("[[[6u]]]", FormatResultSetYson(wildcard.GetResultSet(1)));

    const auto modeParams = TParamsBuilder().AddParam("$mode").String("Wildcard").Build().Build();
    for (const auto* mode : {"$mode", "String::AsciiToLower($mode)", "'Wildcard'u", "Just('Wildcard')", "'Keywords'u"}) {
        const auto query = Sprintf(R"sql(
            DECLARE $mode AS String;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, '%%_abc%%', %s AS Mode);
        )sql", mode);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), modeParams).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unsupported predicate is used to access index");
    }
}

Y_UNIT_TEST(SelectWithFulltextLikeWhitespaceEdgeNgram) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "x +abcdef"), (1, "x abcdef"), (2, "x +abcother"), (3, "x abcdef cats");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndexNGram(db, 3, 3, false, true, false, "whitespace");

    for (const auto* expression : {"$pattern", "'%' || $pattern || '%'", "'x +abc%'"}) {
        const auto query = Sprintf(R"sql(
            DECLARE $pattern AS String;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Text LIKE %s ORDER BY Key;
        )sql", expression);
        const auto params = TParamsBuilder().AddParam("$pattern").String("x +abc%").Build().Build();
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[0u]];[[2u]]]", FormatResultSetYson(result.GetResultSet(0)));
    }
    for (const bool wildcardFirst : {false, true}) {
        const char* wildcard = "FulltextMatch(Text, 'x abc%', 'Wildcard' AS Mode)";
        const char* keywords = "FulltextMatch(Text, '+cats')";
        const auto query = Sprintf(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE %s AND %s ORDER BY Key;
        )sql", wildcardFirst ? wildcard : keywords, wildcardFirst ? keywords : wildcard);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[3u]]]", FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextLikeMultipleWildcardKeywordNgram) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    const auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "abcXdef"), (1, "abc"), (2, "def"), (3, "abc Xdef");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndexNGram(db, 1, 1, false, false, false, "keyword");

    const auto result = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, '%abc%', 'Wildcard' AS Mode)
            AND FulltextMatch(Text, '%def%', 'Wildcard' AS Mode) ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[[0u]];[[3u]]]", FormatResultSetYson(result.GetResultSet(0)));
    const auto keywords = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, 'abc') AND FulltextMatch(Text, 'def');
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(keywords.GetStatus(), EStatus::BAD_REQUEST, keywords.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(keywords.GetIssues().ToString(),
        "Multiple fulltext match predicates with the keyword tokenizer are not supported");
}

Y_UNIT_TEST_TWIN(SelectWithFulltextLikeConjunctionOperator, RELEVANCE) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "foo bazxyz"), (1, "bar bazxyz"), (2, "bazxyz"),
            (3, "foo bar bazxyz"), (4, "foo bar other"),
            (5, "foo bar qux bazxyz"), (6, "qux bazxyz"),
            (7, "Достоевский"), (8, "пушкинский"), (9, "российский"), (10, "достоевский");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndexNGram(db, 3, 3, RELEVANCE);

    struct TCase {
        const char* Pattern;
        const char* Minimum;
        const char* Expected;
    };
    const TCase cases[] = {
        {"%bazxyz%", "1", "[[[0u]];[[1u]];[[3u]];[[5u]];[[6u]]]"},
        {"%bazxyz%", "75%", "[[[3u]];[[5u]]]"},
        {"%bazxyz%", "100%", "[[[5u]]]"},
        {"%foo%", "1", "[[[0u]];[[3u]];[[4u]];[[5u]]]"},
        {"%foo%", "50%", "[[[0u]];[[3u]];[[4u]];[[5u]]]"},
    };
    for (const auto* like : {"Text LIKE $pattern", "Text LIKE $pattern ESCAPE '!'"}) {
        for (const bool likeFirst : {false, true}) {
            for (const auto& [pattern, minimum, expected] : cases) {
                const TString match = Sprintf(
                    "FulltextMatch(Text, 'foo bar qux', 'or' AS DefaultOperator, '%s' AS MinimumShouldMatch)", minimum);
                const TString query = Sprintf(R"sql(
                    DECLARE $pattern AS String;
                    SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
                    WHERE %s AND %s ORDER BY Key;
                )sql", likeFirst ? like : match.c_str(), likeFirst ? match.c_str() : like);
                const auto params = TParamsBuilder().AddParam("$pattern").String(pattern).Build().Build();
                const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, query << result.GetIssues().ToString());
                CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    }

    struct TWildcardCase {
        const char* Wildcard;
        const char* Predicate;
        const char* Pattern;
        const char* Expected;
        const char* SecondWildcard = nullptr;
    };
    const TWildcardCase wildcardCases[] = {
        {"%oo%", "Text LIKE $pattern", "%foo%", "[[[0u]];[[3u]];[[4u]];[[5u]]]"},
        {"%oo%", "Text LIKE '%' || $pattern || '%'", "foo", "[[[0u]];[[3u]];[[4u]];[[5u]]]"},
        {"%foo%", "Text LIKE $pattern", "%bazxyz%", "[[[0u]];[[3u]];[[5u]]]"},
        {"%oo%", "Text LIKE $pattern", "%foo%", "[[[3u]];[[4u]];[[5u]]]", "%ar%"},
    };
    for (const auto& test : wildcardCases) {
        const auto params = FulltextPatternParams(test.Pattern);
        for (const bool wildcardFirst : {false, true}) {
            for (const bool useIndex : {false, true}) {
                TString wildcard = useIndex
                    ? Sprintf("FulltextMatch(Text, '%s', 'Wildcard' AS Mode)", test.Wildcard)
                    : Sprintf("Text ILIKE '%s'", test.Wildcard);
                if (test.SecondWildcard) {
                    wildcard += useIndex
                        ? Sprintf(" AND FulltextMatch(Text, '%s', 'Wildcard' AS Mode)", test.SecondWildcard)
                        : Sprintf(" AND Text ILIKE '%s'", test.SecondWildcard);
                }
                const auto query = Sprintf(R"sql(
                    DECLARE $pattern AS String;
                    SELECT Key FROM `/Root/Texts` VIEW %s
                    WHERE %s AND %s ORDER BY Key;
                )sql", useIndex ? "fulltext_idx" : "PRIMARY KEY",
                    wildcardFirst ? wildcard.c_str() : test.Predicate,
                    wildcardFirst ? test.Predicate : wildcard.c_str());
                const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, query << result.GetIssues().ToString());
                CompareYson(test.Expected, FormatResultSetYson(result.GetResultSet(0)));
            }
        }
    }
    for (const bool wildcardFirst : {false, true}) {
        const char* wildcard = "FulltextMatch(Text, '%oo%', 'Wildcard' AS Mode, 'invalid' AS DefaultOperator)";
        const char* like = "Text LIKE '%foo%'";
        const auto query = Sprintf(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE %s AND %s;
        )sql", wildcardFirst ? wildcard : like, wildcardFirst ? like : wildcard);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unsupported default operator: `invalid`");
    }

    auto checkReads = [&](const char* predicate, const char* expected, ui64 expectedReads) {
        const auto query = Sprintf(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE %s ORDER BY Key;
        )sql", predicate);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
        UNIT_ASSERT(result.GetStats());
        ui64 mainRowsRead = 0;
        for (const auto& phase : TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == "/Root/Texts") {
                    mainRowsRead += access.reads().rows();
                }
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(mainRowsRead, expectedReads);
    };
    checkReads("Text ILIKE '%foo%' AND Text LIKE '%bazxyz%'", "[[[0u]];[[3u]];[[5u]]]", 3);
    checkReads("FulltextMatch(Text, '%foo%', 'Wildcard' AS Mode) AND Text LIKE '%bazxyz%'", "[[[0u]];[[3u]];[[5u]]]", 3);
    checkReads("FulltextMatch(Text, '%достоевский%', 'Wildcard' AS Mode)", "[[[7u]];[[10u]]]", 2);

    const auto unnamed = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, 'foo') AND FulltextMatch(Text, 'bar') ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(unnamed.GetStatus(), EStatus::SUCCESS, unnamed.GetIssues().ToString());
    CompareYson("[[[3u]];[[4u]];[[5u]]]", FormatResultSetYson(unnamed.GetResultSet(0)));
    for (const auto* named : {
            "FulltextMatch(Text, 'foo', 'or' AS DefaultOperator)",
            "FulltextMatch(Text, 'foo bar', 'or' AS DefaultOperator, '1' AS MinimumShouldMatch)"}) {
        for (const bool namedFirst : {false, true}) {
            const char* plain = "FulltextMatch(Text, 'bar')";
            const auto query = Sprintf(R"sql(
                SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE %s AND %s;
            )sql", namedFirst ? named : plain, namedFirst ? plain : named);
            const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
                "Multiple fulltext match predicates with named options are not supported");
        }
    }
}

Y_UNIT_TEST(SelectWithFulltextLikeWithoutNgrams) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "abcdef"), (1, "xabc def"), (2, "abc def"), (3, "Σ"), (4, "σ"), (5, "ς"),
            (6, "Достоевский Толстой"), (7, "Новости спорта"), (8, "ДОСТОЕВСКИЙ ТОЛСТОЙ"),
            (9, "Достоевский"), (10, "Толстой");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    auto validate = [&](const char* pattern, const char* expected, const char* op = "LIKE") {
        for (const auto* escape : {"", " ESCAPE '!'"}) {
            const auto query = Sprintf(R"sql(
                DECLARE $pattern AS String;
                SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
                WHERE Text %s $pattern%s ORDER BY Key;
            )sql", op, escape);
            const auto params = TParamsBuilder().AddParam("$pattern").String(pattern).Build().Build();
            const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            if (expected) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
                CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)));
                if (TStringBuf(op) == "ILIKE") {
                    TString primaryQuery = query;
                    SubstGlobal(primaryQuery, "VIEW fulltext_idx", "VIEW PRIMARY KEY");
                    const auto primary = db.ExecuteQuery(primaryQuery, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
                    UNIT_ASSERT_VALUES_EQUAL_C(primary.GetStatus(), EStatus::SUCCESS, primary.GetIssues().ToString());
                    CompareYson(expected, FormatResultSetYson(primary.GetResultSet(0)));
                }
            } else {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "No search terms were extracted");
            }
        }
    };
    AddIndex(db);
    validate("%abc def", "[[[1u]];[[2u]]]");
    validate("%abc def%", nullptr);
    validate("Достоевский Толстой", "[[[6u]];[[8u]]]", "ILIKE");
    validate("Новости спорта", "[[[7u]]]", "ILIKE");
    const auto literal = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text ILIKE 'Достоевский Толстой' ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(literal.GetStatus(), EStatus::SUCCESS, literal.GetIssues().ToString());
    CompareYson("[[[6u]];[[8u]]]", FormatResultSetYson(literal.GetResultSet(0)));
    DropIndex(db);
    AddIndex(db, "fulltext_plain", "keyword");
    validate("abc%", nullptr);
    for (const auto* view : {"PRIMARY KEY", "fulltext_idx"}) {
        const auto query = Sprintf(R"sql(
            DECLARE $pattern AS String;
            SELECT Key FROM `/Root/Texts` VIEW %s
            WHERE Text ILIKE $pattern AND Text LIKE $pattern ORDER BY Key;
        )sql", view);
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(),
            FulltextPatternParams("σ")).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[4u]]]", FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextLikeEscapedKeyword) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
            (0, "abc%def"), (1, "abcXdef"), (2, "abc def"),
            (3, "abc%def suffix"), (4, "abc% def"), (5, NULL);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    AddIndex(db, "fulltext_plain", "keyword");

    auto params = TParamsBuilder()
        .AddParam("$pattern").String("abc!%def").Build()
        .AddParam("$other").String("abc?%def").Build()
        .AddParam("$spaced").String("abc!% def").Build()
        .Build();
    auto result = db.ExecuteQuery(R"sql(
        DECLARE $pattern AS String;
        DECLARE $other AS String;
        DECLARE $spaced AS String;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!' ORDER BY Key;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $pattern ESCAPE '!' AND Text LIKE $other ESCAPE '?' ORDER BY Key;
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text LIKE $spaced ESCAPE '!' ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[[0u]]]", FormatResultSetYson(result.GetResultSet(0)));
    CompareYson("[[[0u]]]", FormatResultSetYson(result.GetResultSet(1)));
    CompareYson("[[[4u]]]", FormatResultSetYson(result.GetResultSet(2)));
}

Y_UNIT_TEST(ImbalanceNgrams) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    kikimr.GetTestServer().GetRuntime()->SetLogPriority(NKikimrServices::KQP_COMPUTE, NActors::NLog::PRI_DEBUG);

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (1, "Users/Ab"),
                (2, "Users/Ann"),
                (3, "Users/Britt"),
                (4, "Users/Jack"),
                (5, "Users/Joe"),
                (6, "Users/Henry"),
                (7, "Users/Pete"),
                (8, "Users/Zoe"),
                (9, "Users/John"),
                (10, "Users/James"),
                (11, "Users/Lewis")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        const TString query = R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_relevance
                ON (Text)
                WITH (
                    tokenizer=whitespace,
                    use_filter_lowercase=true,
                    use_filter_ngram=true,
                    filter_ngram_min_length=3,
                    filter_ngram_max_length=3
                );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        // Check that imbalanced ngram filtering doesn't break the result
        TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%Users/Br%")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[3u];["Users/Britt"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchAndNgramWildcardBoundaries) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "Arena"),
                (1, "Area"),
                (2, "Werner"),
                (3, "Bern"),
                (4, "rea"),
                (5, "b")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    AddIndexNGram(db, 4, 6);

    {
        TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "aren%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "werner%")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[0u];["Arena"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([
            [[2u];["Werner"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
    }

    // Default Keywords mode has no terms below the analyzer's minimum length.
    for (const TString& q : {"are%", "%rea", "b"}) {
        const TString query = std::format(R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "{}")
            ORDER BY `Key`;
        )sql", q.c_str());
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    // Explicit Wildcard mode scans instead, while LIKE remains case-sensitive.
    DoValidateWildcardMatchQuery(db, "are%", R"([[[0u];["Arena"]];[[1u];["Area"]]])", "[]");
}

Y_UNIT_TEST(SelectWithFulltextMatchAndNgramWildcardUtf8Size) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    {
        const TString query = R"sql(
            CREATE TABLE `/Root/Texts` (
                Key Uint64,
                Text Utf8,
                PRIMARY KEY (Key)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "👾🧪 experiment 4️⃣②፳"),
                (1, "🙈 🎶 4️⃣"),
                (2, "سنة جديدة سعيدة!"),
                (3, "Gleðilegt Nýtt Ár!"),
                (4, "新年快乐！"),
                (5, "꫞"),
                (6, "﷽ that's one character")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        const TString query = R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (Text)
                WITH (
                    tokenizer=whitespace,
                    use_filter_lowercase=true,
                    use_filter_ngram=true,
                    filter_ngram_min_length=2,  -- measured in Unicode codepoints, not UTF-8 bytes
                    filter_ngram_max_length=5
                );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    // Each query is one codepoint: Keywords mode yields no terms and does not scan.
    for (const TString& q : {"🙈", "🎶", "4", "꫞", "﷽"}) {
        const TString query = std::format(R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "{}")
            ORDER BY `Key`;
        )sql", q.c_str());
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    DoValidateWildcardMatchQuery(db, "%4️⃣", R"([
        [[1u];["🙈 🎶 4️⃣"]]
    ])");

    DropIndex(db);

    {
        const TString query = R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (Text)
                WITH (
                    tokenizer=whitespace,
                    use_filter_lowercase=true,
                    use_filter_ngram=true,
                    filter_ngram_min_length=1,
                    filter_ngram_max_length=5
                );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%🧪% %②፳")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "🙈 🎶 4️⃣")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%4%") -- 4️⃣ is grapheme cluster with first rune "4"
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%Ár!")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%年%！")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "꫞")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "﷽%")
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[0u];["👾🧪 experiment 4️⃣②፳"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([
            [[1u];["🙈 🎶 4️⃣"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
        CompareYson(R"([
            [[0u];["👾🧪 experiment 4️⃣②፳"]];
            [[1u];["🙈 🎶 4️⃣"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(2)));
        CompareYson(R"([
            [[3u];["Gleðilegt Nýtt Ár!"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(3)));
        CompareYson(R"([
            [[4u];["新年快乐！"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(4)));
        CompareYson(R"([
            [[5u];["꫞"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(5)));
        CompareYson(R"([
            [[6u];["﷽ that's one character"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(6)));
    }
}

Y_UNIT_TEST_QUAD(SelectWithFulltextMatchAndNgramWildcardUnicode, RELEVANCE, UTF8) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db, UTF8);

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "abc023"),
                (1, "◌̧◌̇◌̣"),
                (2, "﷽‎؈ۻ"),
                (3, "异体字異體字"),
                (4, "ä̸̱b̴̪͛"),
                (5, "😢🐶🐕🐈"),
                (6, "4️⃣🐕‍🦺🐈‍⬛"),
                (7, "👨‍👩‍👧‍👦🇦🇨")

        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        const TString query = std::format(R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING {0}
                ON (Text)
                WITH (
                    tokenizer=whitespace,
                    use_filter_lowercase=true,
                    use_filter_ngram=true,
                    filter_ngram_min_length=2,
                    filter_ngram_max_length=2
                );
        )sql", RELEVANCE ? "fulltext_relevance" : "fulltext_plain");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%bc0%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%◌̇%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%؈ۻ")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%字異體%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "ä̸̱%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%🐶🐕%")
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%🐕‍🦺%")  -- despite it looks like single character it is not: it's 🐕 with modifiers
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "👨\u200D👩%")  -- 👨‍👩‍👧‍👦 is combination of 👨, 👩, 👧 and 👦
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[0u];["abc023"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([
            [[1u];["◌̧◌̇◌̣"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
        CompareYson(R"([
            [[2u];["﷽‎؈ۻ"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(2)));
        CompareYson(R"([
            [[3u];["异体字異體字"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(3)));
        CompareYson(R"([
            [[4u];["ä̸̱b̴̪͛"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(4)));
        CompareYson(R"([
            [[5u];["😢🐶🐕🐈"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(5)));
        CompareYson(R"([
            [[6u];["4️⃣🐕‍🦺🐈‍⬛"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(6)));
        CompareYson(R"([
            [[7u];["👨‍👩‍👧‍👦🇦🇨"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(7)));
    }

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%🐶%")  -- Keywords mode: no terms, no scan fallback.
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchAndEdgeNgramWildcard) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);

    {
        const TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "aaaaabbcd efg"),
                (1, "123456+789=")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    AddIndexNGram(db, 1, 5, false, true);

    DoValidateWildcardMatchQuery(db, "aaaaabbcd efg", R"([
        [[0u];["aaaaabbcd efg"]]
    ])");
    DoValidateWildcardMatchQuery(db, "aaaaab%", R"([
        [[0u];["aaaaabbcd efg"]]
    ])");
    DoValidateWildcardMatchQuery(db, "aa%bc%", R"([
        [[0u];["aaaaabbcd efg"]]
    ])");

    DoValidateWildcardMatchQuery(db, "ef", R"([
    ])");

    DoValidateWildcardMatchQuery(db, "12%6+7%9=", R"([
        [[1u];["123456+789="]]
    ])");

    DoValidateWildcardMatchQuery(db, "123450+789=", R"([
    ])");

    DoValidateWildcardMatchQuery(db, "123%", R"([
        [[1u];["123456+789="]]
    ])");

    DoValidateWildcardMatchQuery(db, "1", R"([
    ])");


    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%ef%")
            ORDER BY `Key`;
        )sql";
        const auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchAndNgramWildcardVariableSize) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db);

    {
        const TString query = R"sql(
            UPSERT INTO `/Root/Texts` (`Key`, `Text`) VALUES
                (0, "Arena Allocation"),
                (1, "Area Renaissance"),
                (2, "Werner Heisenberg"),
                (3, "Bern city"),
                (4, "lusedaedae"),
                (5, "lusedaeda"),
                (100, ""),
                (101, NULL)
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    AddIndexNGram(db, 2, 2);

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "are% %llo%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "ber%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "lu%aed%", "Wildcard" as Mode)
            ORDER BY `Key`;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        CompareYson(R"([
            [[0u];["Arena Allocation"]];
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([
            [[3u];["Bern city"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
        CompareYson(R"([
            [[4u];["lusedaedae"]];
            [[5u];["lusedaeda"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(2)));
    }

    DropIndex(db);
    AddIndexNGram(db, 4, 4);

    auto singleRetryQuery = [&](auto& db, const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        if (result.GetStatus() != EStatus::SUCCESS) {
            result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        }
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        return result;
    };

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "area %rena%", "Wildcard" as Mode)
            ORDER BY `Key`;
        )sql";

        auto result = singleRetryQuery(db, query);
        CompareYson(R"([
            [[1u];["Area Renaissance"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "ber%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "lu%aed%", "Wildcard" as Mode)
            ORDER BY `Key`;
        )sql";
        auto result = singleRetryQuery(db, query);
        CompareYson(R"([[[3u];["Bern city"]]])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([[[4u];["lusedaedae"]];[[5u];["lusedaeda"]]])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
    }

    DropIndex(db);
    AddIndexNGram(db, 2, 4);

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "are% %ena%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "ber%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "lu%aed%", "Wildcard" as Mode)
            ORDER BY `Key`;
        )sql";
        auto result = singleRetryQuery(db, query);

        CompareYson(R"([
            [[1u];["Area Renaissance"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([
            [[3u];["Bern city"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
        CompareYson(R"([
            [[4u];["lusedaedae"]];
            [[5u];["lusedaeda"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(2)));
    }

    DropIndex(db);
    AddIndexNGram(db, 3, 5);

    {
        const TString query = R"sql(
            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "are% %ena%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "ber%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "lu% aed%", "Wildcard" as Mode)
            ORDER BY `Key`;

            SELECT `Key`, `Text` FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "lu%aed%", "Wildcard" as Mode)
            ORDER BY `Key`;
        )sql";
        auto result = singleRetryQuery(db, query);

        CompareYson(R"([
            [[1u];["Area Renaissance"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(R"([
            [[3u];["Bern city"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(1)));
        CompareYson(R"([])", NYdb::FormatResultSetYson(result.GetResultSet(2)));
        CompareYson(R"([
            [[4u];["lusedaedae"]];
            [[5u];["lusedaeda"]]
        ])", NYdb::FormatResultSetYson(result.GetResultSet(3)));
    }
}

Y_UNIT_TEST_QUAD(SelectWithFulltextMatchShorterThanMinNgram, RELEVANCE, UTF8) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();

    NYdb::NQuery::TExecuteQuerySettings querySettings;
    querySettings.ClientTimeout(TDuration::Minutes(1));

    CreateTexts(db, UTF8);
    UpsertTexts(db);

    {
        const TString query = std::format(R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING {0}
                ON (Text)
                WITH (
                    tokenizer=standard,
                    use_filter_lowercase=true,
                    use_filter_ngram=true,
                    filter_ngram_min_length=3,
                    filter_ngram_max_length=3
                );
        )sql", RELEVANCE ? "fulltext_relevance" : "fulltext_plain");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        // Keywords is the default mode, even when the argument contains wildcard characters.
        const TString query = std::format(R"sql(
            SELECT *
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "at");

            SELECT *
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(`Text`, "%at%");
        )sql");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
        CompareYson("[]", NYdb::FormatResultSetYson(result.GetResultSet(1)));
    }
}

namespace {

NKikimrConfig::TFeatureFlags CompactRegexFlags() {
    NKikimrConfig::TFeatureFlags flags;
    flags.SetEnableFulltextIndex(true);
    flags.SetEnableCompactFulltextIndex(true);
    flags.SetEnableFulltextRegex(true);
    return flags;
}

// Runs a query and asserts success.
void ExecOk(NQuery::TQueryClient& db, const TString& query) {
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

} // namespace

Y_UNIT_TEST(RegexNgramSearch) {
    auto flags = CompactRegexFlags();
    flags.SetEnableFulltextIndexPrefix(true);
    auto kikimr = Kikimr(std::move(flags));
    auto db = kikimr.GetQueryClient();
    const auto create = db.ExecuteQuery(R"(
        CREATE TABLE `/Root/Texts` (Key Uint64, Text Utf8, Data Utf8, Severity Int32, PRIMARY KEY (Key));
    )", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
    const auto seed = db.ExecuteQuery(R"(
        UPSERT INTO `/Root/Texts` (Key, Text, Data, Severity) VALUES
            (1, "tim ime meo eou out", "a", 1), (2, "timeout", "b", 0), (3, "refused", "a", 1),
            (4, "timeout/refused", "b", 1), (5, "x socket", "a", 0), (6, NULL, "a", 0),
            (7, "tim out ref sed", "a", 0), (8, "éclair ก๑ab", "a", 0);
    )", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(seed.IsSuccess(), seed.GetIssues().ToString());
    AddIndexNGram(db);

    const auto execute = [&](TStringBuf view, TStringBuf predicate, const std::string& pattern, bool limit = false) {
        const auto sql = TStringBuilder() << "DECLARE $p AS String; SELECT Key FROM `/Root/Texts` VIEW "
            << view << " WHERE " << predicate << " ORDER BY Key" << (limit ? " LIMIT 1;" : ";");
        const auto params = TParamsBuilder().AddParam("$p").String(pattern).Build().Build();
        return db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params,
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
    };
    const TString postingTable = TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable;
    for (const auto predicate : {"Text REGEXP $p", "Text RLIKE $p", "Text MATCH $p",
                                 "FulltextMatch(Text, $p, 'Regex' AS Mode)"}) {
        const char* primary = TStringBuf(predicate) == "Text MATCH $p" ? "Text MATCH $p" : "Text REGEXP $p";
        for (const std::string& pattern : {"timeout|refused", "timeout|x", "(timeout|x).*socket", "absent|missing",
                                           "^timeout$", "écl", "๑ab", "(?i)TIMEOUT", "\\xA9clair", "", "[", "timeout|refused"}) {
            const auto result = execute("fulltext_idx", predicate, pattern);
            const auto expected = execute("PRIMARY KEY", primary, pattern);
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected.GetStatus(), result.GetIssues().ToString());
            if (pattern == "[" && !expected.IsSuccess()) {
                continue;
            }
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            CompareYson(FormatResultSetYson(expected.GetResultSet(0)), FormatResultSetYson(result.GetResultSet(0)), TString(pattern));
            if (pattern == "timeout|refused") {
                // The gram collision at key 1 is checked, and the overlap at key 4 is read once.
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 4});
            } else if (pattern == "timeout|x") {
                UNIT_ASSERT(TProtoAccessor::GetProto(*result.GetStats()).compilation().from_cache());
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 8});
                AssertTableStats(result, postingTable, {.ExpectedReads = 0});
            } else if (pattern == "(?i)TIMEOUT") {
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 3});
            } else if (pattern == "(timeout|x).*socket" || pattern == "\\xA9clair") {
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 1});
            } else if (pattern == "absent|missing") {
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 0});
            }
        }
        const auto first = execute("fulltext_idx", predicate, "timeout|refused", true);
        UNIT_ASSERT_C(first.IsSuccess(), first.GetIssues().ToString());
        CompareYson("[[[2u]]]", FormatResultSetYson(first.GetResultSet(0)));
    }

    const auto invalid = execute("fulltext_idx", "FulltextMatch(Text, $p, 'Regex' AS Mode, 'Or' AS DefaultOperator)", "timeout");
    UNIT_ASSERT(!invalid.IsSuccess());
    UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Regex mode accepts no other named options");

    for (const auto predicate : {"Text REGEXP $p AND Severity > 0", "Text LIKE '%refused%' AND Severity > 0"}) {
        const auto positive = execute("fulltext_idx", predicate, "timeout|refused");
        UNIT_ASSERT_C(positive.IsSuccess(), positive.GetIssues().ToString());
        CompareYson("[[[3u]];[[4u]]]", FormatResultSetYson(positive.GetResultSet(0)));
    }

    const auto unwrap = "Unwrap(Text, 'missing text') REGEXP $p";
    const auto primary = execute("PRIMARY KEY", unwrap, "timeout");
    UNIT_ASSERT(!primary.IsSuccess());
    for (const auto predicate : {unwrap, "FulltextMatch(Unwrap(Text, 'missing text'), $p, 'Regex' AS Mode)"}) {
        const auto result = execute("fulltext_idx", predicate, "timeout");
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), primary.GetStatus(), result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "missing text");
    }

    const auto both = execute("fulltext_idx", "Text REGEXP $p AND FulltextMatch(Text, 'socket|refused', 'Regex' AS Mode)",
        "timeout|refused");
    UNIT_ASSERT_C(both.IsSuccess(), both.GetIssues().ToString());
    CompareYson("[[[3u]];[[4u]]]", FormatResultSetYson(both.GetResultSet(0)));
    AssertTableStats(both, "/Root/Texts", {.ExpectedReads = 2});

    const auto add = db.ExecuteQuery(R"(
        ALTER TABLE `/Root/Texts` ADD INDEX by_data GLOBAL USING fulltext_plain ON (Data, Text)
        WITH (tokenizer=whitespace, use_filter_ngram=true, filter_ngram_min_length=3, filter_ngram_max_length=3);
    )", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(add.IsSuccess(), add.GetIssues().ToString());
    const auto prefixed = execute("by_data", "Data = 'b' AND Text REGEXP $p", "timeout|refused");
    UNIT_ASSERT_C(prefixed.IsSuccess(), prefixed.GetIssues().ToString());
    CompareYson("[[[2u]];[[4u]]]", FormatResultSetYson(prefixed.GetResultSet(0)));
    AssertTableStats(prefixed, "/Root/Texts", {.ExpectedReads = 2});

    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    const auto explain = session.ExplainDataQuery(
        "SELECT Key FROM Texts VIEW by_data WHERE Data = 'b' AND Text REGEXP 'timeout|refused'").ExtractValueSync();
    UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
    NJson::TJsonValue plan;
    NJson::ReadJsonTree(explain.GetPlan(), &plan, true);
    const auto read = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
    UNIT_ASSERT_VALUES_EQUAL(read["RegexPostingFilters"].GetArraySafe().size(), 1);
}

Y_UNIT_TEST(CompactExactRegexPosting) {
    auto kikimr = Kikimr(CompactRegexFlags());
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    const auto execute = [&](const TString& sql) {
        return db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
    };
    ExecOk(db, R"(
        UPSERT INTO `/Root/Texts` (Key, Text, Data) VALUES
            (1, 'foo', 'yes'), (2, 'xfoo', 'no'), (3, 'FOO', 'no'), (4, 'fo', 'no'),
            (5, NULL, 'no'), (6, 'foox', NULL), (7, 'foo oob', 'yes'), (8, 'foob', 'no'), (9, 'oob ERR12345', 'no');
    )");
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});

    const auto check = [&](TStringBuf predicate, const TString& expected, ui64 reads,
                           TStringBuf select = "COUNT(*)", TStringBuf order = "") {
        const auto result = execute(TStringBuilder() << "SELECT " << select << " FROM `/Root/Texts` VIEW fulltext_idx WHERE "
            << predicate << " " << order);
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), TString(predicate));
        AssertTableStats(result, "/Root/Texts", {.ExpectedReads = reads});
    };
    check("Text REGEXP 'foo'", "[[5u]]", 0);
    check("Text REGEXP 'foo|oob'", "[[6u]]", 0);
    check("Text REGEXP 'foo|oob' AND Text REGEXP 'xfo'", "[[1u]]", 0);
    check("Text REGEXP 'foo|foob'", "[[5u]]", 0);
    check("Text RLIKE 'foo'", "[[[1u]];[[2u]];[[6u]];[[7u]];[[8u]]]", 0, "Key", "ORDER BY Key");
    check("FulltextMatch(Text, 'foo', 'Regex' AS Mode)", "[[5u]]", 0);
    check("Text REGEXP 'foo' AND Data = 'yes'", "[[2u]]", 5);

    const auto rowPattern = execute("SELECT Key FROM Texts VIEW fulltext_idx "
        "WHERE FulltextMatch(Text, COALESCE(Text, ''u), 'Regex' AS Mode)");
    UNIT_ASSERT_VALUES_EQUAL_C(rowPattern.GetStatus(), EStatus::BAD_REQUEST, rowPattern.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(rowPattern.GetIssues().ToString(), "Unsupported index access");

    const auto structPattern = db.ExecuteQuery("DECLARE $s AS Struct<p: Utf8>; SELECT COUNT(*) FROM Texts VIEW fulltext_idx "
        "WHERE FulltextMatch(Text, $s.p, 'Regex' AS Mode)", NQuery::TTxControl::NoTx(),
        TParamsBuilder().AddParam("$s").BeginStruct().AddMember("p").Utf8("foo").EndStruct().Build().Build()).ExtractValueSync();
    UNIT_ASSERT_C(structPattern.IsSuccess(), structPattern.GetIssues().ToString());
    CompareYson("[[5u]]", FormatResultSetYson(structPattern.GetResultSet(0)));

    for (const auto* where : {"", " WHERE Text REGEXP 'oob'"}) {
        const auto project = [&](TStringBuf view, TStringBuf expr) {
            return execute(TStringBuilder() << "SELECT Key, " << expr << " AS hit FROM Texts VIEW "
                << view << where << " ORDER BY Key");
        };
        const auto primary = project("PRIMARY KEY", "Text REGEXP 'foo'");
        UNIT_ASSERT_C(primary.IsSuccess(), primary.GetIssues().ToString());
        for (const auto* expr : {"Text REGEXP 'foo'", "FulltextMatch(Text, 'foo', 'Regex' AS Mode)"}) {
            const auto indexed = project("fulltext_idx", expr);
            UNIT_ASSERT_C(indexed.IsSuccess(), indexed.GetIssues().ToString());
            CompareYson(FormatResultSetYson(primary.GetResultSet(0)), FormatResultSetYson(indexed.GetResultSet(0)));
        }
    }

    for (const auto* keyFilter : {"", "Key = 1 AND ", "Key = 999 AND "}) {
        for (const auto* regex : {"Text REGEXP $p", "FulltextMatch(Text, $p, 'Regex' AS Mode)"}) {
            const auto sql = TStringBuilder() << "DECLARE $op AS String; DECLARE $p AS Utf8; SELECT Key FROM Texts VIEW fulltext_idx WHERE "
                << keyFilter << regex << " AND FulltextMatch(Text, '%', 'Wildcard' AS Mode, $op AS DefaultOperator) LIMIT 1";
            for (const auto* pattern : {"foo", "x|y"}) {
                const auto params = TParamsBuilder().AddParam("$op").String("invalid").Build().AddParam("$p").Utf8(pattern).Build().Build();
                const auto invalid = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params).ExtractValueSync();
                UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST, invalid.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Unsupported default operator: `invalid`. Should be `and` or `or`");
            }
        }
    }
    check("Key = 1 AND Text REGEXP 'foo' AND FulltextMatch(Text, '%foo%', 'Wildcard' AS Mode, 'and' AS DefaultOperator)",
        "[[[1u]]]", 1, "Key");
    const auto point = db.ExecuteQuery("DECLARE $op AS String; SELECT Key FROM Texts VIEW fulltext_idx WHERE Key = 1 "
        "AND Text REGEXP 'foo' AND FulltextMatch(Text, '%foo%', 'Wildcard' AS Mode, $op AS DefaultOperator)",
        NQuery::TTxControl::NoTx(), TParamsBuilder().AddParam("$op").String("AND").Build().Build(),
        NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full)).ExtractValueSync();
    UNIT_ASSERT_C(point.IsSuccess(), point.GetIssues().ToString());
    CompareYson("[[[1u]]]", FormatResultSetYson(point.GetResultSet(0)));
    AssertTableStats(point, "/Root/Texts", {.ExpectedReads = 1});
    AssertTableStats(point, "/Root/Texts/fulltext_idx/indexImplTable", {.ExpectedReads = 0});
    UNIT_ASSERT(point.GetStats() && point.GetStats()->GetPlan());
    NJson::TJsonValue pointPlan;
    NJson::ReadJsonTree(*point.GetStats()->GetPlan(), &pointPlan, true);
    UNIT_ASSERT(!FindPlanNodeByKv(pointPlan, "Name", "ReadFullTextIndex").IsDefined());

    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    for (const auto* predicate : {"Text REGEXP 'foo'", "FulltextMatch(Text, '+foo')"}) {
        const auto explain = session.ExplainDataQuery(TStringBuilder()
            << "SELECT COUNT(*) FROM Texts VIEW fulltext_idx WHERE " << predicate).ExtractValueSync();
        UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(explain.GetPlan(), &plan, true);
        const auto read = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
        UNIT_ASSERT_VALUES_EQUAL_C(read["SearchTerms"].GetStringSafe(), "foo", predicate);
    }

    const auto guarded = execute(R"(
        $guarded = ($text, $guard) -> (Coalesce(YQL::Map($guard, ($unused) -> ($text REGEXP 'foo')), false));
        SELECT COUNT(*) FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text REGEXP 'foo' AND $guarded(Text, Data);
    )");
    UNIT_ASSERT_C(guarded.IsSuccess(), guarded.GetIssues().ToString());
    CompareYson("[[4u]]", FormatResultSetYson(guarded.GetResultSet(0)));
    AssertTableStats(guarded, "/Root/Texts", {.ExpectedReads = 5});
    check("Text MATCH 'foo'", "[[1u]]", 5);
    check("Text REGEXP '^foo$'", "[[1u]]", 5);
    check("Text REGEXP 'foob'", "[[1u]]", 2);
    check("Text REGEXP 'fo'", "[[6u]]", 9);
    check("FulltextMatch(Text, 'oob') AND Text REGEXP 'foo'", "[[2u]]", 3);

    const auto checkParam = [&](const char* pattern, const TString& expected, ui64 reads,
            TStringBuf predicate = "Text REGEXP $p", TStringBuf select = "COUNT(*)") {
        const auto params = TParamsBuilder().AddParam("$p").Utf8(pattern).Build().Build();
        const auto sql = TStringBuilder() << "DECLARE $p AS Utf8; SELECT " << select << " FROM Texts VIEW fulltext_idx WHERE " << predicate;
        const auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params,
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic))
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), pattern);
        AssertTableStats(result, "/Root/Texts", {.ExpectedReads = reads});
    };
    checkParam("foo", "[[5u]]", 0);
    checkParam("foo|oob", "[[6u]]", 0);
    checkParam("fo", "[[5u]]", 0, "Text REGEXP ($p || 'o'u)");
    checkParam("foo", "[[2u]]", 5, "Text REGEXP $p AND Data = 'yes'");
    checkParam("foo", "[[4u]]", 5, "Text REGEXP $p AND Text NOT LIKE 'x%'");
    checkParam("^foo", "[[4u]]", 5);
    checkParam("foo|oob", "[[6u]]", 0, "FulltextMatch(Text, $p, 'Regex' AS Mode)");
    checkParam("foo", "[[1u]]", 5, "Text MATCH $p");
    checkParam("foo", "[[[\"xfoo\"]]]", 5, "Text REGEXP $p", "MAX(Text)");
    checkParam("foo+", "[[5u]]", 5);
    checkParam("fo{2,4}", "[[5u]]", 5);
    checkParam("(?i)err12345", "[[1u]]", 1);
    checkParam(R"(f\Boo)", "[[5u]]", 5);
    checkParam(R"(f\boo)", "[[0u]]", 5);

    const auto unwrap = execute("SELECT COUNT(*) FROM `/Root/Texts` VIEW fulltext_idx "
        "WHERE FulltextMatch(Unwrap(Text, 'missing text'), 'foo', 'Regex' AS Mode)");
    UNIT_ASSERT(!unwrap.IsSuccess());
    UNIT_ASSERT_STRING_CONTAINS(unwrap.GetIssues().ToString(), "missing text");

    DropIndex(db);
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = true});
    check("Text REGEXP 'foo'", "[[5u]]", 6);

    DropIndex(db);
    AddIndexNGram(db, 2, 2, false, false, false, "whitespace", {.Lowercase = false});
    check("Text REGEXP 'fo'", "[[6u]]", 0);
    check("Text REGEXP 'foo'", "[[5u]]", 5);
}

Y_UNIT_TEST(CompactExactRegexConjunctionProbe) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    Y_DEFER { NDataShard::gFulltextMaxSegment = oldMaxSegment; };
    NDataShard::gFulltextMaxSegment = 128;

    auto kikimr = Kikimr(CompactRegexFlags());
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    ExecOk(db, R"sql(
        $tail = ListMap(ListFromRange(3ul, 8195ul), ($k) -> (AsStruct($k AS Key, "foo"u AS Text, "no"u AS Data)));
        UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($tail);
        UPSERT INTO `/Root/Texts` (Key, Text, Data) VALUES
            (1, "bar"u, "no"u), (2, "foo bar"u, "no"u);
    )sql");
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});

    const auto execute = [&](const TString& sql) {
        auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(),
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };
    const TString postingTable = TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable;
    const auto postingRows = [&](const auto& result) {
        ui64 rows = 0;
        for (const auto& phase : TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == postingTable) {
                    rows += access.reads().rows();
                }
            }
        }
        return rows;
    };

    const auto fullFoo = execute(R"sql(
        SELECT COUNT(*) FROM `/Root/Texts` VIEW fulltext_idx WHERE Text REGEXP 'foo';
    )sql");
    const auto both = execute(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE Text REGEXP 'foo' AND Text REGEXP 'bar' ORDER BY Key;
    )sql");

    CompareYson("[[[2u]]]", FormatResultSetYson(both.GetResultSet(0)));
    // Probe emits the two "bar" candidates; the foo regex postfilter rejects key 1.
    AssertTableStats(both, "/Root/Texts", {.ExpectedReads = 2});
    UNIT_ASSERT_GT(postingRows(both), 0);
    UNIT_ASSERT_LT(postingRows(both), postingRows(fullFoo));
}

Y_UNIT_TEST_TWIN(FulltextWildcardCaseSensitiveProbe, Compact) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    Y_DEFER { NDataShard::gFulltextMaxSegment = oldMaxSegment; };
    NDataShard::gFulltextMaxSegment = 128;

    auto kikimr = KikimrWithCompact(Compact);
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    ExecOk(db, R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text, Data) VALUES
            (1, "FOO bar"u, "no"u), (2, "foo bar"u, "no"u);
    )sql");
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});

    const auto query = [&]() {
        auto result = db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, '%foo%bar%', 'Wildcard' AS Mode) ORDER BY Key;
        )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };

    CompareYson("[[[2u]]]", FormatResultSetYson(query().GetResultSet(0)));

    ExecOk(db, R"sql(
        $tail = ListMap(ListFromRange(3ul, 8195ul), ($k) -> (AsStruct($k AS Key, "foo"u AS Text, "no"u AS Data)));
        UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($tail);
    )sql");
    CompareYson("[[[2u]]]", FormatResultSetYson(query().GetResultSet(0)));
}

Y_UNIT_TEST(FulltextRejectsAllowProbeArgument) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    ExecOk(db, R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES (1, "bar"), (2, "foo bar");
    )sql");
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});

    for (const auto* value : {"false", "true"}) {
        auto result = db.ExecuteQuery(Sprintf(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, 'foo bar', 'and' AS DefaultOperator, %s AS AllowProbe);
        )sql", value), NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unsupported index access");
    }
}

Y_UNIT_TEST(CompactRegexPostingWindowWithOnlineUpdates) {
    const auto oldSegment = NDataShard::gFulltextMaxSegment;
    const auto oldRead = GetDefaultReadSettings();
    const auto oldAck = GetDefaultReadAckSettings();
    Y_DEFER {
        NDataShard::gFulltextMaxSegment = oldSegment;
        SetDefaultReadSettings(oldRead->Record);
        SetDefaultReadAckSettings(oldAck->Record);
    };
    NDataShard::gFulltextMaxSegment = 1;

    auto settings = TKikimrSettings().SetFeatureFlags(CompactRegexFlags()).SetUseRealThreads(false);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
    TKikimrRunner kikimr(settings);
    auto db = kikimr.GetQueryClient();
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    kikimr.RunCall([&] {
        CreateTexts(db, true);
        ExecOk(db, R"sql(
            UPSERT INTO `/Root/Texts` (Key, Text) VALUES (1, "foo"), (2, "foo"), (3, "foo"), (4, "food");
        )sql");
        AddIndexNGram(db);
        ExecOk(db, R"sql(
            UPSERT INTO `/Root/Texts` (Key, Text) VALUES (2, "bar"), (5, "foo");
        )sql");
    });
    const auto posting = DescribeTable(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(),
        TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable).GetPathDescription();
    UNIT_ASSERT_VALUES_EQUAL(posting.GetTablePartitions().size(), 1);
    for (ui32 bytes : {32_KB, 1_MB}) {
        // Each static segment and online delta gets a separate response.
        SetDefaultIteratorQuotaSettings(1, bytes);
        TActorId source;
        ui64 readId = 0;
        ui32 initialBytes = 0;
        TVector<ui32> ackBytes;
        auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
            const auto* forward = ev->Get();
            if (forward->TabletId != posting.GetTablePartitions(0).GetDatashardId()) {
                return;
            }
            const auto* message = forward->Ev.Get();
            if (message->Type() == TEvDataShard::TEvRead::EventType) {
                const auto& read = static_cast<const TEvDataShard::TEvRead*>(message)->Record;
                if (read.GetTableId().GetTableId() == posting.GetSelf().GetPathId()) {
                    UNIT_ASSERT(!source);
                    source = ev->Sender;
                    readId = read.GetReadId();
                    initialBytes = read.GetMaxBytes();
                }
            } else if (message->Type() == TEvDataShard::TEvReadAck::EventType && ev->Sender == source) {
                const auto& ack = static_cast<const TEvDataShard::TEvReadAck*>(message)->Record;
                if (ack.GetReadId() == readId) {
                    ackBytes.push_back(ack.GetMaxBytes());
                }
            }
        });
        const auto result = kikimr.RunCall([&] {
            return db.ExecuteQuery(R"sql(
                SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE Text REGEXP '^foo$' ORDER BY Key LIMIT 4;
            )sql", NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic))
                .ExtractValueSync();
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson("[[[1u]];[[3u]];[[5u]]]", FormatResultSetYson(result.GetResultSet(0)));
        // The postings include "food" and exclude key 2 after the online removal.
        AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 4});
        UNIT_ASSERT_VALUES_EQUAL(initialBytes, std::min<ui32>(bytes, 64_KB));
        UNIT_ASSERT(!ackBytes.empty());
        for (const auto ack : ackBytes) {
            UNIT_ASSERT_VALUES_EQUAL(ack, bytes);
        }
    }
}

Y_UNIT_TEST(CompactProbeFirstAckBounded) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    const auto oldRead = GetDefaultReadSettings();
    const auto oldAck = GetDefaultReadAckSettings();
    Y_DEFER {
        NDataShard::gFulltextMaxSegment = oldMaxSegment;
        SetDefaultReadSettings(oldRead->Record);
        SetDefaultReadAckSettings(oldAck->Record);
    };
    NDataShard::gFulltextMaxSegment = 128;

    auto settings = TKikimrSettings().SetFeatureFlags(CompactRegexFlags()).SetUseRealThreads(false);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
    TKikimrRunner kikimr(settings);
    auto db = kikimr.GetQueryClient();
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    kikimr.RunCall([&] {
        CreateTexts(db, true);
        ExecOk(db, R"sql(
            $rows = ListMap(ListFromRange(1ul, 8193ul), ($k) -> (AsStruct($k AS Key, "foo bar"u AS Text)));
            UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($rows);
        )sql");
        AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});
    });
    const auto posting = DescribeTable(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(),
        TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable).GetPathDescription();
    UNIT_ASSERT_VALUES_EQUAL(posting.GetTablePartitions().size(), 1);
    SetDefaultIteratorQuotaSettings(32767, 1_MB);

    TActorId source;
    THashMap<ui64, TVector<ui32>> ackBytes;
    TVector<ui32> initialBytes;
    auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
        const auto* forward = ev->Get();
        if (forward->TabletId != posting.GetTablePartitions(0).GetDatashardId()) {
            return;
        }
        const auto* message = forward->Ev.Get();
        if (message->Type() == TEvDataShard::TEvRead::EventType) {
            const auto& read = static_cast<const TEvDataShard::TEvRead*>(message)->Record;
            if (read.GetTableId().GetTableId() == posting.GetSelf().GetPathId()) {
                if (!source) {
                    source = ev->Sender;
                }
                initialBytes.push_back(read.GetMaxBytes());
                ackBytes[read.GetReadId()];
            }
        } else if (message->Type() == TEvDataShard::TEvReadAck::EventType && ev->Sender == source) {
            const auto& ack = static_cast<const TEvDataShard::TEvReadAck*>(message)->Record;
            if (auto it = ackBytes.find(ack.GetReadId()); it != ackBytes.end()) {
                it->second.push_back(ack.GetMaxBytes());
            }
        }
    });
    const auto result = kikimr.RunCall([&] {
        return db.ExecuteQuery(R"sql(
            SELECT COUNT(*) FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Text REGEXP 'foo' AND Text REGEXP 'bar';
        )sql", NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic))
            .ExtractValueSync();
    });
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CompareYson("[[8192u]]", FormatResultSetYson(result.GetResultSet(0)));
    UNIT_ASSERT(!initialBytes.empty());
    for (ui32 bytes : initialBytes) {
        UNIT_ASSERT_VALUES_EQUAL(bytes, 4_KB);
    }
    bool sawAck = false;
    for (const auto& [readId, acks] : ackBytes) {
        if (acks.empty()) {
            continue;
        }
        sawAck = true;
        // The first refill stays within the old 64 KiB initial regex window.
        UNIT_ASSERT_VALUES_EQUAL(acks.front(), 64_KB);
    }
    UNIT_ASSERT(sawAck);
}

Y_UNIT_TEST(CompactRegexRarePostingCandidates) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    Y_DEFER { NDataShard::gFulltextMaxSegment = oldMaxSegment; };
    NDataShard::gFulltextMaxSegment = 256;
    auto kikimr = Kikimr(CompactRegexFlags());
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    ExecOk(db, R"sql(
        $rows = ListMap(ListFromRange(1ul, 8193ul), ($k) -> (AsStruct($k AS Key,
            IF($k <= 1400ul, "mnU nUV "u, "abc bcd cde def efg fgh ghi hij ijk jkl klm lmn "u)
            || CASE
                WHEN $k = 5ul THEN "mnQ nQX"u
                WHEN $k IN (7ul, 8192ul) THEN "abcdefghijklmnQX"u
                WHEN $k = 8191ul THEN "abcdefghijklmnUV"u
                ELSE ""u
            END AS Text)));
        UPSERT INTO Texts SELECT * FROM AS_TABLE($rows);
    )sql");
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});
    ExecOk(db, R"sql(
        DELETE FROM Texts WHERE Key = 7ul;
        UPSERT INTO Texts (Key, Text) VALUES (8200ul, "abcdefghijklmnQX");
    )sql");

    const auto check = [&](const char* pattern, const TString& expected, ui64 reads) {
        const auto params = TParamsBuilder().AddParam("$p").Utf8(pattern).Build().Build();
        const auto result = db.ExecuteQuery(R"sql(
            DECLARE $p AS Utf8;
            SELECT Key FROM Texts VIEW fulltext_idx WHERE Text REGEXP $p ORDER BY Key;
        )sql", NQuery::TTxControl::NoTx(), params, NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic))
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), pattern);
        AssertTableStats(result, "/Root/Texts", {.ExpectedReads = reads});
    };
    // Key 5 passes both rare postings but fails the regex. Key 7 was deleted and 8200 was inserted online.
    check("abcdefghijklmnQX", "[[[8192u]];[[8200u]]]", 3);
    // After exhausting the probe budget, the full intersection must still find the later match.
    check("abcdefghijklmnUV", "[[[8191u]]]", FulltextProbeCandidateBudget + 1);
    check("abcdefghijklmnZZ", "[]", 0);
}

Y_UNIT_TEST(CompactPostingIntersectionAndAlternation) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    const auto oldRead = GetDefaultReadSettings();
    const auto oldAck = GetDefaultReadAckSettings();
    Y_DEFER {
        NDataShard::gFulltextMaxSegment = oldMaxSegment;
        SetDefaultReadSettings(oldRead->Record);
        SetDefaultReadAckSettings(oldAck->Record);
    };
    NDataShard::gFulltextMaxSegment = 2;
    auto kikimr = Kikimr(CompactRegexFlags());
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    ExecOk(db, R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES
            (1, "cobalt"), (2, "amber"), (3, "cobalt amber"), (4, "cob oba bal alt");
        $tail = ListMap(ListFromRange(5ul, 133ul), ($key) -> (
            AsStruct($key AS Key, IF($key IN (121ul, 122ul), "cob zen"u, "cob"u) AS Text)));
        UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($tail);
    )sql");
    AddIndexNGram(db);
    SetDefaultIteratorQuotaSettings(1, 1024);

    const auto query = [&](const std::string& pattern, TStringBuf op = "REGEXP") {
        const auto params = TParamsBuilder().AddParam("$p").String(pattern).Build().Build();
        const TString sql = TStringBuilder() << "DECLARE $p AS String; SELECT Key FROM Texts VIEW fulltext_idx WHERE Text "
            << op << " $p ORDER BY Key;";
        auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params, NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic))
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };
    const auto postingRows = [&](const auto& result) {
        const TString postingTable = TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable;
        ui64 rows = 0;
        for (const auto& phase : TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == postingTable) {
                    rows += access.reads().rows();
                }
            }
        }
        return rows;
    };
    const auto common = query("cob");
    UNIT_ASSERT_VALUES_EQUAL(common.GetResultSet(0).RowsCount(), 131);
    UNIT_ASSERT_GT(postingRows(common), 5);

    // A missing or short required gram ends a LIKE intersection before its long "cob" posting.
    const auto missingAnd = query("%cob%qzx%", "LIKE");
    UNIT_ASSERT_VALUES_EQUAL(missingAnd.GetResultSet(0).RowsCount(), 0);
    UNIT_ASSERT_LE(postingRows(missingAnd), 1);
    const auto shortAnd = query("%cob%alt%", "LIKE");
    CompareYson("[[[1u]];[[3u]];[[4u]]]", FormatResultSetYson(shortAnd.GetResultSet(0)));
    // Each gram needs two segments through key 4, plus a possible final read.
    UNIT_ASSERT_LE(postingRows(shortAnd), 5);

    const auto alternatives = query("cobalt|amber");
    CompareYson("[[[1u]];[[2u]];[[3u]]]", FormatResultSetYson(alternatives.GetResultSet(0)));
    // Both branches match key 3, while key 4 reaches the source-text check and fails it.
    AssertTableStats(alternatives, "/Root/Texts", {.ExpectedReads = 4});
    UNIT_ASSERT_GT(postingRows(alternatives), 0);
    UNIT_ASSERT_LT(postingRows(alternatives), postingRows(common));
    const auto shared = query("cobalt|cobweb");
    CompareYson("[[[1u]];[[3u]]]", FormatResultSetYson(shared.GetResultSet(0)));

    // The cobalt branch runs out near the start. Only zen is needed for the late matches.
    const auto lateAlternative = query("cobalt|zen");
    CompareYson("[[[1u]];[[3u]];[[121u]];[[122u]]]", FormatResultSetYson(lateAlternative.GetResultSet(0)));
    UNIT_ASSERT_LT(postingRows(lateAlternative), postingRows(common) / 2);

    const auto absent = query("cob.*(?:qzx|xyz)");
    UNIT_ASSERT_VALUES_EQUAL(absent.GetResultSet(0).RowsCount(), 0);
    AssertTableStats(absent, "/Root/Texts", {.ExpectedReads = 0});
    UNIT_ASSERT_LT(postingRows(absent), postingRows(common));
    const auto late = query("cob.*(?:qzx|zen)");
    CompareYson("[[[121u]];[[122u]]]", FormatResultSetYson(late.GetResultSet(0)));
}

Y_UNIT_TEST(CompactPostingIntersection) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    const auto oldRead = GetDefaultReadSettings();
    const auto oldAck = GetDefaultReadAckSettings();
    Y_DEFER {
        NDataShard::gFulltextMaxSegment = oldMaxSegment;
        SetDefaultReadSettings(oldRead->Record);
        SetDefaultReadAckSettings(oldAck->Record);
    };
    NDataShard::gFulltextMaxSegment = 2;
    auto kikimr = KikimrWithCompact(true);
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES
            (1, "cobalt"), (2, "amber"), (3, "cobalt amber"), (4, "cob oba bal alt");
        $tail = ListMap(ListFromRange(5ul, 133ul), ($key) -> (
            AsStruct($key AS Key, "cob"u AS Text)));
        UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($tail);
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(upsert.IsSuccess(), upsert.GetIssues().ToString());
    AddIndexNGram(db);
    SetDefaultIteratorQuotaSettings(1, 1024);

    const auto query = [&](const std::string& pattern) {
        auto result = db.ExecuteQuery(R"sql(
            DECLARE $pattern AS String;
            SELECT Key FROM Texts VIEW fulltext_idx WHERE Text LIKE $pattern ORDER BY Key;
        )sql", NQuery::TTxControl::NoTx(), FulltextPatternParams(pattern), NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic))
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };
    const auto postingRows = [](const auto& result) {
        const TString postingTable = TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable;
        ui64 rows = 0;
        for (const auto& phase : TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == postingTable) {
                    rows += access.reads().rows();
                }
            }
        }
        return rows;
    };
    const auto common = query("%cob%");
    UNIT_ASSERT_VALUES_EQUAL(common.GetResultSet(0).RowsCount(), 131);
    UNIT_ASSERT_GT(postingRows(common), 5);

    // A missing or short required gram ends a LIKE intersection before its long "cob" posting.
    const auto missingAnd = query("%cob%qzx%");
    UNIT_ASSERT_VALUES_EQUAL(missingAnd.GetResultSet(0).RowsCount(), 0);
    UNIT_ASSERT_LE(postingRows(missingAnd), 1);
    const auto shortAnd = query("%cob%alt%");
    CompareYson("[[[1u]];[[3u]];[[4u]]]", FormatResultSetYson(shortAnd.GetResultSet(0)));
    // Each gram needs two segments through key 4, plus a possible final read.
    UNIT_ASSERT_LE(postingRows(shortAnd), 5);
}

Y_UNIT_TEST_TWIN(FulltextLikeNgramProbe, Compact) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    Y_DEFER { NDataShard::gFulltextMaxSegment = oldMaxSegment; };
    NDataShard::gFulltextMaxSegment = 128;
    auto kikimr = KikimrWithCompact(Compact);
    auto db = kikimr.GetQueryClient();
    ExecOk(db, R"sql(
        CREATE TABLE refs (
            name Utf8,
            commit String,
            PRIMARY KEY (name)
        );
    )sql");
    ExecOk(db, R"sql(
        $rows = ListMap(ListFromRange(0ul, 8192ul), ($k) -> (AsStruct(
            "refs/releases/"u || IF($k < 600ul, "s!x"u, ""u) || CAST($k AS Utf8) AS name,
            "common" AS commit
        )));
        UPSERT INTO refs SELECT * FROM AS_TABLE($rows);
        UPSERT INTO refs (name, commit) VALUES
            ("topic/releases.1"u, "one"),
            ("topic/releases.2"u, "two"),
            ("topic/releases/notes.txt"u, "split"),
            ("topic/notes.txt"u, "unrelated");
    )sql");
    ExecOk(db, R"sql(
        ALTER TABLE refs ADD INDEX name_index
            GLOBAL USING fulltext_plain ON (name)
            WITH (
                tokenizer=keyword,
                use_filter_lowercase=true,
                use_filter_ngram=true,
                filter_ngram_min_length=3,
                filter_ngram_max_length=3
            );
    )sql");

    const auto postingTable = TStringBuilder() << "/Root/refs/name_index/" << NTableIndex::ImplTable;
    const auto query = [&](ui64 limit) {
        const auto params = TParamsBuilder().AddParam("$limit").Uint64(limit).Build().Build();
        auto result = db.ExecuteQuery(R"sql(
            DECLARE $limit AS Uint64;
            SELECT name, commit FROM (
                SELECT name, commit FROM refs VIEW name_index
                WHERE name LIKE "%releases.%"
                LIMIT $limit
            ) ORDER BY name;
        )sql", NQuery::TTxControl::NoTx(), params, NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic))
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return result;
    };
    const auto postingBytes = [&](const auto& result) {
        ui64 bytes = 0;
        for (const auto& phase : TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == postingTable) {
                    bytes += access.reads().bytes();
                }
            }
        }
        return bytes;
    };

    for (ui64 limit : {10ul, 100ul}) {
        const auto result = query(limit);
        CompareYson(R"([
            [["topic/releases.1"];["one"]];
            [["topic/releases.2"];["two"]]
        ])", FormatResultSetYson(result.GetResultSet(0)));
        // Common gram postings must not be intersected; the rare "es." posting is enough.
        UNIT_ASSERT_LT(postingBytes(result), 256_KB);
    }
}

Y_UNIT_TEST(CompactRegexIndependentBranches) {
    const auto oldSegment = NDataShard::gFulltextMaxSegment;
    const auto oldRead = GetDefaultReadSettings();
    const auto oldAck = GetDefaultReadAckSettings();
    Y_DEFER {
        NDataShard::gFulltextMaxSegment = oldSegment;
        SetDefaultReadSettings(oldRead->Record);
        SetDefaultReadAckSettings(oldAck->Record);
    };
    NDataShard::gFulltextMaxSegment = 1;

    auto settings = TKikimrSettings().SetFeatureFlags(CompactRegexFlags()).SetUseRealThreads(false);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
    TKikimrRunner kikimr(settings);
    auto db = kikimr.GetQueryClient();
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    kikimr.RunCall([&] {
        CreateTexts(db, true);
        ExecOk(db, R"sql(
            UPSERT INTO `/Root/Texts` (Key, Text) VALUES
                (1, "aaa ccc"), (2, "aaa eee"), (3, "aaa ccc ddd"), (4, "aaa eee fff");
        )sql");
        AddIndexNGram(db);
    });
    SetDefaultIteratorQuotaSettings(1, 1024);
    const auto shards = GetTableShards(&kikimr.GetTestServer(), runtime.AllocateEdgeActor(),
        TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable);
    UNIT_ASSERT_VALUES_EQUAL(shards.size(), 1);
    ui32 cancels = 0;
    NActors::TBlockEvents<TEvPipeCache::TEvForward> acks(runtime, [&](const auto& ev) {
        const auto* forward = ev->Get();
        if (forward->TabletId != shards.front()) {
            return false;
        }
        cancels += forward->Ev->Type() == TEvDataShard::TEvReadCancel::EventType;
        return forward->Ev->Type() == TEvDataShard::TEvReadAck::EventType;
    });
    auto future = kikimr.RunInThreadPool([&] {
        return db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Text REGEXP 'aaa.*bbb|ccc.*ddd|eee.*fff' ORDER BY Key;
        )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    });
    runtime.WaitFor("first posting ACK", [&] { return !acks.empty() || future.HasValue(); }, TDuration::Minutes(1));
    // Drain queued first segments while neither live branch can receive its second segment.
    runtime.DispatchEvents({}, TInstant::Zero());
    const auto pending = acks.size();
    acks.Stop().Unblock();
    const auto result = runtime.WaitFuture(future);
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CompareYson("[[[3u]];[[4u]]]", FormatResultSetYson(result.GetResultSet(0)));
    UNIT_ASSERT_VALUES_EQUAL(cancels, 1u); // Missing bbb closes aaa immediately.
    UNIT_ASSERT_VALUES_EQUAL(pending, 2u); // Both ccc and eee need another segment.
}

Y_UNIT_TEST_TWIN(RegexOnLegacyFulltextIndex, Relevance) {
    auto flags = CompactRegexFlags();
    flags.SetEnableCompactFulltextIndex(false);
    auto kikimr = Kikimr(std::move(flags));
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    ExecOk(db, R"(
        UPSERT INTO Texts (Key, Text) VALUES (1, "fox"), (2, "dog"), (3, "fox dog"), (4, "dog fox"), (5, "x"), (6, NULL);
    )");
    AddIndexNGram(db, 3, 3, Relevance, false, false, "whitespace", {.Lowercase = false});

    const auto run = [&](TStringBuf view, TStringBuf select, TStringBuf where, const char* pattern) {
        const auto sql = TStringBuilder() << "DECLARE $p AS Utf8; SELECT " << select
            << " FROM Texts VIEW " << view << ' ' << where << " ORDER BY Key";
        const auto params = TParamsBuilder().AddParam("$p").Utf8(pattern).Build().Build();
        const auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return FormatResultSetYson(result.GetResultSet(0));
    };
    for (const auto* pattern : {"fox|dog", "fox.*dog", "fox|x"}) {
        const auto expected = run("PRIMARY KEY", "Key", "WHERE Text REGEXP $p", pattern);
        for (const auto* where : {"WHERE Text REGEXP $p", "WHERE FulltextMatch(Text, $p, 'Regex' AS Mode)"}) {
            CompareYson(expected, run("fulltext_idx", "Key", where, pattern));
        }
    }
    const auto projected = run("PRIMARY KEY", "Key, Text REGEXP $p AS hit", "", "fox");
    CompareYson(projected, run("fulltext_idx", "Key, FulltextMatch(Text, $p, 'Regex' AS Mode) AS hit", "", "fox"));
    CompareYson("[[[2u]];[[3u]];[[4u]]]", run("fulltext_idx", "Key", "WHERE Text LIKE '%dog%' AND Text REGEXP $p", "fox|dog"));

    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    for (const auto* predicate : {"Text REGEXP 'fox|dog'", "FulltextMatch(Text, 'fox|dog', 'Regex' AS Mode)"}) {
        const auto explain = session.ExplainDataQuery(TStringBuilder()
            << "SELECT Key FROM Texts VIEW fulltext_idx WHERE " << predicate).ExtractValueSync();
        UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(explain.GetPlan(), &plan, true);
        const auto read = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
        UNIT_ASSERT_VALUES_EQUAL(read["SearchTerms"].GetStringSafe(), "dog, fox");
        UNIT_ASSERT_VALUES_EQUAL(read["RegexPostingFilters"][0]["AnyOf"].GetArraySafe().size(), 2);
    }
}

Y_UNIT_TEST_TWIN(RegexModeValidation, Enabled) {
    auto flags = CompactRegexFlags();
    flags.SetEnableFulltextRegex(Enabled);
    auto kikimr = Kikimr(std::move(flags));
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    UpsertSomeTexts(db);
    AddIndexNGram(db, 3, 3, true, true);

    const auto execute = [&](TStringBuf predicate) {
        const auto sql = TStringBuilder() << "DECLARE $p AS Utf8; SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE "
            << predicate;
        const auto params = TParamsBuilder().AddParam("$p").Utf8(" foxes").Build().Build();
        return db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params,
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
    };
    const auto reject = [&](TStringBuf predicate, const char* issue) {
        const auto result = execute(predicate);
        UNIT_ASSERT(!result.IsSuccess());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), issue);
    };
    const auto match = "FulltextMatch(Text, $p, 'Regex' AS Mode)";
    if (!Enabled) {
        reject(match, "Regex mode is disabled");
        reject("FulltextMatch(Text, $p, 'Regex'u AS Mode)", "Regex mode is disabled");
        reject("Text REGEXP $p", "Unsupported index access");
        return;
    }

    // The leading space guarantees a token boundary for the edge n-gram index.
    const auto result = execute("Text REGEXP $p");
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CompareYson("[[[200u]]]", FormatResultSetYson(result.GetResultSet(0)));
    AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 1});
    reject("FulltextScore(Text, $p, 'Regex' AS Mode) > 0", "FulltextScore does not support Regex mode");

    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    const auto explain = session.ExplainDataQuery(
        "SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE Text REGEXP ' foxes| dogs';").ExtractValueSync();
    UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
    NJson::TJsonValue plan;
    NJson::ReadJsonTree(explain.GetPlan(), &plan, true);
    const auto read = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
    UNIT_ASSERT_VALUES_EQUAL(read["SearchTerms"].GetStringSafe(), "dog, fox");
    const auto& alternatives = read["RegexPostingFilters"][0]["AnyOf"].GetArraySafe();
    UNIT_ASSERT_VALUES_EQUAL(alternatives.size(), 2);
    UNIT_ASSERT(alternatives[0] != alternatives[1]);
    for (const auto& term : alternatives) {
        UNIT_ASSERT(term.GetStringSafe() == "dog" || term.GetStringSafe() == "fox");
    }

    DropIndex(db);
    AddIndex(db);
    reject(match, "requires an n-gram index");
    reject("Text REGEXP $p", "Regex index search requires an n-gram index");
    const auto residual = execute("FulltextMatch(Text, 'love') AND Text REGEXP $p");
    UNIT_ASSERT_C(residual.IsSuccess(), residual.GetIssues().ToString());
    CompareYson("[[[200u]]]", FormatResultSetYson(residual.GetResultSet(0)));
}

Y_UNIT_TEST_TWIN(RegexNgramBinaryString, Compact) {
    auto flags = CompactRegexFlags();
    flags.SetEnableCompactFulltextIndex(Compact);
    auto kikimr = Kikimr(std::move(flags));
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    const auto insert = [&](ui64 key, const char* text) {
        const auto params = TParamsBuilder().AddParam("$key").Uint64(key).Build()
            .AddParam("$text").String(text).Build().Build();
        const auto result = db.ExecuteQuery("DECLARE $key AS Uint64; DECLARE $text AS String; "
            "UPSERT INTO `/Root/Texts` (Key, Text) VALUES ($key, $text);",
            NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    };
    insert(1, "timeout\xff");
    AddIndexNGram(db);
    insert(2, "timeout\xff");
    insert(3, "timeout");
    const auto execute = [&](TStringBuf predicate, TStringBuf bindings = {}) {
        const auto sql = TStringBuilder() << "DECLARE $p AS String; " << bindings << " SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE "
            << predicate << " ORDER BY Key";
        const auto params = TParamsBuilder().AddParam("$p").String("timeout|refused").Build().Build();
        return db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params,
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
    };
    // A cast on the pattern or on an unused lambda argument leaves the matched bytes untouched.
    for (const auto& raw : {execute("Text REGEXP Unwrap(CAST($p AS Utf8))"),
            execute("$matchRaw(Text)", "$matchRaw = ($raw) -> (Coalesce(YQL::Map(Just(CAST($raw AS Utf8)), "
                "($unused) -> ($raw REGEXP $p)), false));")}) {
        UNIT_ASSERT_C(raw.IsSuccess(), raw.GetIssues().ToString());
        CompareYson("[[[1u]];[[2u]];[[3u]]]", FormatResultSetYson(raw.GetResultSet(0)));
    }

    for (const auto predicate : {"CAST(Text AS Utf8) REGEXP 'timeout'",
            "FulltextMatch(CAST(Text AS Utf8), 'timeout', 'Regex' AS Mode)"}) {
        const auto cast = execute(predicate);
        UNIT_ASSERT_C(cast.IsSuccess(), cast.GetIssues().ToString());
        CompareYson("[[[3u]]]", FormatResultSetYson(cast.GetResultSet(0)));
        AssertTableStats(cast, "/Root/Texts", {.ExpectedReads = 1});
    }
    const auto unwrap = execute("Unwrap(CAST(Text AS Utf8), 'invalid text') REGEXP 'timeout'");
    UNIT_ASSERT(!unwrap.IsSuccess());
    UNIT_ASSERT_STRING_CONTAINS(unwrap.GetIssues().ToString(), "invalid text");

    const auto invalid = execute("Key = 99 AND Text REGEXP $p "
        "AND FulltextMatch(Text, '%', 'Wildcard' AS Mode, 'invalid' AS DefaultOperator)");
    UNIT_ASSERT_VALUES_EQUAL_C(invalid.GetStatus(), EStatus::BAD_REQUEST, invalid.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(invalid.GetIssues().ToString(), "Unsupported default operator");

    for (const auto* column : {"Text", "CAST(Text AS Utf8)"}) {
        const auto checkMinimum = [&](const char* regex, const char* wildcard, const char* op, const char* minimum,
                                      ui64 key, const char* error) {
            const auto sql = TStringBuilder() << "DECLARE $minimum AS String; SELECT Key FROM Texts VIEW fulltext_idx WHERE Key = "
                << key << "ul AND " << column << " REGEXP '" << regex << "' AND FulltextMatch(Text, '" << wildcard
                << "', 'Wildcard' AS Mode, '" << op << "' AS DefaultOperator, $minimum AS MinimumShouldMatch)";
            const auto params = TParamsBuilder().AddParam("$minimum").String(minimum).Build().Build();
            const auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params).ExtractValueSync();
            if (error) {
                UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, sql << ": " << result.GetIssues().ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), error);
            } else {
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                CompareYson("[[[3u]]]", FormatResultSetYson(result.GetResultSet(0)));
            }
        };
        checkMinimum("timeout", "%timeout%", "and", "1", 3, "MinimumShouldMatch is not supported for AND");
        checkMinimum("timeout", "%", "or", "bad", 99, "MinimumShouldMatch is incorrect. Invalid value: `bad`");
        checkMinimum("t", "%timeout%", "and", "1", 3, "MinimumShouldMatch is not supported for AND");
        checkMinimum("t", "%t%", "and", "1", 3, nullptr);
        checkMinimum("timeout", "%timeout%", "or", "1", 3, nullptr);
    }

    const auto explain = db.ExecuteQuery(R"(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE Text REGEXP "timeout";
    )", NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().ExecMode(NQuery::EExecMode::Explain)).ExtractValueSync();
    UNIT_ASSERT_C(explain.IsSuccess(), explain.GetIssues().ToString());
    UNIT_ASSERT(explain.GetStats() && explain.GetStats()->GetPlan());
    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*explain.GetStats()->GetPlan(), &plan, true);
    UNIT_ASSERT(FindPlanNodeByKv(plan, "IndexSelectionInfo",
        "fulltext_idx: fallback because String values can contain invalid UTF-8 without index postings").IsDefined());
}

Y_UNIT_TEST(CompactRegexPrimaryKeyRange) {
    auto flags = CompactRegexFlags();
    flags.SetEnableFulltextIndexPrefix(true);
    auto kikimr = Kikimr(std::move(flags));
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    ExecOk(db, R"(
        UPSERT INTO Texts (Key, Text) VALUES (1, "foo"), (2, "food"), (3, "other"), (4, "foo"), (5, "bar");
    )");
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});
    const auto check = [&](TStringBuf predicate, ui64 id, const TString& expected, ui64 reads, bool primary) {
        const auto sql = TStringBuilder() << "DECLARE $id AS Uint64; DECLARE $p AS Utf8; "
            << "SELECT COUNT(*) FROM Texts VIEW fulltext_idx WHERE " << predicate;
        const auto params = TParamsBuilder().AddParam("$id").Uint64(id).Build().AddParam("$p").Utf8("foo+").Build().Build();
        const auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params,
            NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), TString(predicate));
        AssertTableStats(result, "/Root/Texts", {.ExpectedReads = reads});
        if (primary) {
            AssertTableStats(result, "/Root/Texts/fulltext_idx/indexImplTable", {.ExpectedReads = 0});
        }
    };
    check("Key = $id AND Text REGEXP $p", 2, "[[1u]]", 1, true);
    check("Key = $id AND Text REGEXP $p", 6, "[[0u]]", 0, true);
    check("Key = $id AND Text REGEXP 'foo'", 3, "[[0u]]", 1, true);
    check("Key = $id AND FulltextMatch(Text, 'foo', 'Regex' AS Mode)", 3, "[[0u]]", 1, true);
    check("Key IN (1ul, $id, 3ul, 99ul, 1ul) AND Text REGEXP $p", 4, "[[2u]]", 3, true);
    check("Key IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16) AND Text REGEXP $p", 1, "[[3u]]", 5, true);
    check("Key IN (1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17) AND Text REGEXP $p", 1, "[[3u]]", 3, false);
    check("Key BETWEEN $id AND ($id + 3ul) AND Text REGEXP $p", 1, "[[3u]]", 4, true);
    check("Key BETWEEN $id AND ($id + 3ul) AND Text REGEXP $p", Max<ui64>() - 1, "[[0u]]", 0, true);
    check("Key BETWEEN $id AND ($id + 500ul) AND Text REGEXP $p", 1, "[[3u]]", 3, false);

    ExecOk(db, "DROP TABLE Texts");
    ExecOk(db, "CREATE TABLE Texts (Key Uint64, Scope Utf8, Text Utf8, PRIMARY KEY(Scope, Key))");
    ExecOk(db, R"(
        UPSERT INTO Texts (Scope, Key, Text) VALUES ("a", 1, "foo"), ("a", 2, "foo"), ("b", 1, "foo");
    )");
    ExecOk(db, R"(
        ALTER TABLE Texts ADD INDEX fulltext_idx GLOBAL USING fulltext_plain ON (Scope, Text)
            WITH (tokenizer=whitespace, use_filter_ngram=true, filter_ngram_min_length=3, filter_ngram_max_length=3);
    )");
    check("Scope = 'a' AND Key = $id AND Text REGEXP $p", 1, "[[1u]]", 1, true);
    check("Scope = 'a' AND Key IN (1ul, 2ul, 99ul) AND Text REGEXP $p", 1, "[[2u]]", 2, true);

    ExecOk(db, "DROP TABLE Texts");
    ExecOk(db, "CREATE TABLE Texts (Key Int64, Text Utf8, PRIMARY KEY(Key))");
    ExecOk(db, R"(
        UPSERT INTO Texts (Key, Text) VALUES (-3l, "foo"), (-2l, "foo"), (-1l, "food"), (0l, "other"), (1l, "bar");
    )");
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});
    check("Key BETWEEN -2l AND 1l AND Text REGEXP $p", 0, "[[2u]]", 4, true);
    check("Key <= 1l AND Text REGEXP $p", 0, "[[3u]]", 3, false);
}

Y_UNIT_TEST(CompactRegexPrimaryPointsRespectRangeLimit) {
    auto settings = TKikimrSettings().SetFeatureFlags(CompactRegexFlags());
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    settings.AppConfig.MutableTableServiceConfig()->SetExtractPredicateRangesLimit(1);
    TKikimrRunner kikimr(settings);
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    UpsertTexts(db);
    AddIndexNGram(db);
    const auto result = db.ExecuteQuery(R"(
        SELECT COUNT(*) FROM Texts VIEW fulltext_idx WHERE Key IN (100ul, 300ul) AND Text REGEXP 'chase';
    )", NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    CompareYson("[[1u]]", FormatResultSetYson(result.GetResultSet(0)));
    AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 2});
}

Y_UNIT_TEST(NgramScanFallback) {
    auto kikimr = KikimrWithCompact(true);
    auto db = kikimr.GetQueryClient();
    CreateTexts(db, true);
    UpsertTexts(db);
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES
            (0, NULL), (1, ""), (2, "unrelated Arc!\\yt"), (500, "ab"), (600, "é");
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    const auto settings = NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic);
    const auto execute = [&](const TString& view, const TString& predicate, const std::string& pattern, bool explain = false) {
        const TString query = std::format(R"sql(
            DECLARE $pattern AS String;
            SELECT Key FROM `/Root/Texts` VIEW {} WHERE {} ORDER BY Key;
        )sql", view.c_str(), predicate.c_str());
        const auto params = TParamsBuilder().AddParam("$pattern").String(pattern).Build().Build();
        auto querySettings = settings;
        querySettings.ExecMode(explain ? NQuery::EExecMode::Explain : NQuery::EExecMode::Execute);
        auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(), params, querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT(result.GetStats());
        return result;
    };
    const auto explain = [&](const TString& predicate, const std::string& pattern) {
        const auto result = execute("fulltext_idx", predicate, pattern, true);
        UNIT_ASSERT(result.GetStats()->GetPlan());
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
        return plan;
    };
    const TString wildcard = "FulltextMatch(Text, $pattern, \"Wildcard\" AS Mode)";
    const TString fallbackInfo = "fulltext_idx: fallback when analyzer extracts no search terms";
    const TString postingTable = TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable;
    const auto assertPostingReads = [&](const auto& result) {
        ui64 postingReads = 0;
        const auto& stats = TProtoAccessor::GetProto(*result.GetStats());
        for (const auto& phase : stats.query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == postingTable) {
                    postingReads += access.reads().rows();
                }
            }
        }
        UNIT_ASSERT_GT(postingReads, 0);
    };

    for (bool edge : {false, true}) {
        AddIndexNGram(db, 3, 3, false, edge);
        bool first = true;
        // Reuse one cached query while switching between scan and index reads.
        for (const std::string& pattern : {"%at%", "cat%", "%é%", "missing%", "%a%b%", "%", "", "%at%"}) {
            const auto result = execute("fulltext_idx", wildcard, pattern);
            const auto primary = execute("PRIMARY KEY", "Text ILIKE $pattern", pattern);
            CompareYson(FormatResultSetYson(primary.GetResultSet(0)), FormatResultSetYson(result.GetResultSet(0)), TString(pattern));
            const auto& stats = TProtoAccessor::GetProto(*result.GetStats());
            if (!first) {
                UNIT_ASSERT(stats.compilation().from_cache());
            }
            first = false;
            if (pattern == "%at%") {
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 9});
                AssertTableStats(result, postingTable, {.ExpectedReads = 0});
            } else if (pattern == "cat%") {
                // Three candidates are looked up, then the prefix postfilter rejects key 200.
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 3});
                assertPostingReads(result);
            } else if (pattern == "missing%") {
                // Indexable, but no hits: any main-table rows would come from an unwanted scan.
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 0});
            }
        }

        if (!edge) {
            // A doubled escape before a literal backslash must not trigger the scan fallback.
            const TString predicate = "Text ILIKE $pattern ESCAPE '!'";
            const auto checkEscaped = [&](const std::string& pattern, const TString& expected, ui64 reads) {
                const auto result = execute("fulltext_idx", predicate, pattern);
                const auto primary = execute("PRIMARY KEY", predicate, pattern);
                CompareYson(expected, FormatResultSetYson(primary.GetResultSet(0)), TString(pattern));
                CompareYson(expected, FormatResultSetYson(result.GetResultSet(0)), TString(pattern));
                AssertTableStats(result, "/Root/Texts", {.ExpectedReads = reads});
                if (reads) {
                    assertPostingReads(result);
                }
            };
            checkEscaped(R"(%releases!!\yt%)", "[]", 0);
            checkEscaped(R"(%arc!!\yt%)", "[[[2u]]]", 1);
        }

        const auto plan = explain(wildcard, "cat%");
        UNIT_ASSERT(FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex").IsDefined());
        const auto fallback = FindPlanNodeByKv(plan, "IndexSelectionInfo", fallbackInfo);
        UNIT_ASSERT(fallback.IsDefined());
        UNIT_ASSERT_VALUES_EQUAL(fallback["Name"].GetStringSafe(), "TableFullScan");
        const auto table = FindPlanNodeByKv(plan["tables"], "name", "/Root/Texts");
        const auto lookup = FindPlanNodeByKv(table["reads"], "type", "Lookup");
        UNIT_ASSERT(lookup.IsDefined());
        UNIT_ASSERT_VALUES_EQUAL(lookup["lookup_by"].GetArraySafe().size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(lookup["lookup_by"][0].GetStringSafe(), "Key");
        UNIT_ASSERT(FindPlanNodeByKv(table["reads"], "type", "FullScan").IsDefined());

        const TString keywords = "FulltextMatch(Text, $pattern)";
        const auto keyOnly = execute("fulltext_idx", keywords, "cats");
        CompareYson("[[[100u]];[[200u]];[[300u]]]", FormatResultSetYson(keyOnly.GetResultSet(0)));
        AssertTableStats(keyOnly, "/Root/Texts", {.ExpectedReads = 0});
        const auto keyPlan = explain(keywords, "cats");
        UNIT_ASSERT(FindPlanNodeByKv(keyPlan, "Name", "ReadFullTextIndex").IsDefined());
        UNIT_ASSERT(!FindPlanNodeByKv(keyPlan["tables"], "name", "/Root/Texts").IsDefined());

        const TString pointPredicate = "Key = 200 AND " + wildcard;
        const auto point = execute("fulltext_idx", pointPredicate, "%at%");
        CompareYson("[[[200u]]]", FormatResultSetYson(point.GetResultSet(0)));
        AssertTableStats(point, "/Root/Texts", {.ExpectedReads = 1});
        const auto pointPlan = explain(pointPredicate, "%at%");
        const auto bounded = FindPlanNodeByKv(pointPlan, "IndexSelectionInfo", fallbackInfo);
        UNIT_ASSERT(bounded.IsDefined());
        UNIT_ASSERT_VALUES_EQUAL(bounded["Name"].GetStringSafe(), "TableRangeScan");
        UNIT_ASSERT_VALUES_EQUAL(bounded["ReadRangesKeys"][0].GetStringSafe(), "Key");
        const auto noPoint = execute("fulltext_idx", pointPredicate, "missing%");
        CompareYson("[]", FormatResultSetYson(noPoint.GetResultSet(0)));
        AssertTableStats(noPoint, "/Root/Texts", {.ExpectedReads = 0});

        const auto points = execute("fulltext_idx",
            "Key IN (100, 200) AND FulltextMatch(Text, $pattern, \"Wildcard\" AS Mode)", "%at%");
        CompareYson("[[[100u]];[[200u]]]", FormatResultSetYson(points.GetResultSet(0)));
        AssertTableStats(points, "/Root/Texts", {.ExpectedReads = 2});

        // Multiple predicates: scan if neither has terms; otherwise use the index and postfilter both.
        for (const std::string& pattern : {"%at%", "%cats%"}) {
            const auto result = execute("fulltext_idx",
                wildcard + " AND FulltextMatch(Text, \"%do%\", \"Wildcard\" AS Mode)", pattern);
            const auto primary = execute("PRIMARY KEY", "Text ILIKE $pattern AND Text ILIKE \"%do%\"", pattern);
            CompareYson(FormatResultSetYson(primary.GetResultSet(0)), FormatResultSetYson(result.GetResultSet(0)));
        }
        // Keywords cannot be rechecked on table rows, so mixing modes must not enable a scan.
        const auto mixed = execute("fulltext_idx", keywords + " AND FulltextMatch(Text, \"%do%\", \"Wildcard\" AS Mode)", "%at%");
        CompareYson("[]", FormatResultSetYson(mixed.GetResultSet(0)));
        AssertTableStats(mixed, "/Root/Texts", {.ExpectedReads = 0});

        for (const auto& [predicate, pattern] : std::vector<std::pair<TString, std::string>>{
                {"Text LIKE $pattern", "%é%"}, {"Text ILIKE $pattern", "%AT%"},
                {"StartsWith(Text, $pattern)", "a"}, {"EndsWith(Text, $pattern)", "b"},
                {"YQL::StringContains(Text, $pattern)", "é"}, {"Text = $pattern", "ab"}}) {
            const auto result = execute("fulltext_idx", predicate, pattern);
            const auto primary = execute("PRIMARY KEY", predicate, pattern);
            CompareYson(FormatResultSetYson(primary.GetResultSet(0)), FormatResultSetYson(result.GetResultSet(0)), predicate);
        }

        // The matching row follows non-matching rows; LIMIT must apply after filtering.
        auto limited = db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, "%é%", "Wildcard" AS Mode) LIMIT 1;
        )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(limited.GetStatus(), EStatus::SUCCESS, limited.GetIssues().ToString());
        CompareYson("[[[600u]]]", FormatResultSetYson(limited.GetResultSet(0)));
        DropIndex(db);
    }
}

Y_UNIT_TEST_TWIN(OrderedPrimaryKeyLimit, Compact) {
    const auto oldSegment = NDataShard::gFulltextMaxSegment;
    const auto oldQuota = gFulltextPostingReadMaxBytesWithLimit;
    Y_DEFER {
        NDataShard::gFulltextMaxSegment = oldSegment;
        gFulltextPostingReadMaxBytesWithLimit = oldQuota;
    };
    NDataShard::gFulltextMaxSegment = 1;
    gFulltextPostingReadMaxBytesWithLimit = 128;

    auto flags = CompactRegexFlags();
    flags.SetEnableCompactFulltextIndex(Compact);
    auto settings = TKikimrSettings().SetFeatureFlags(flags).SetUseRealThreads(false);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
    TKikimrRunner kikimr(settings);
    auto db = kikimr.GetQueryClient();
    auto& server = kikimr.GetTestServer();
    auto& runtime = *server.GetRuntime();
    kikimr.RunCall([&] {
        ExecOk(db, R"sql(
            CREATE TABLE `/Root/Texts` (Key Uint64, Text Utf8, Visible Bool, PRIMARY KEY (Key))
            WITH (PARTITION_AT_KEYS = (2, 3));
        )sql");
        ExecOk(db, R"sql(
            UPSERT INTO `/Root/Texts` (Key, Text, Visible) VALUES
                (1, "cob oba bal alt", true), (2, "cobalt", true), (3, "cobalt", false), (4, "cobalt", true);
            $tail = ListMap(ListFromRange(5ul, 1029ul), ($key) -> (
                AsStruct($key AS Key, "cobalt"u AS Text, true AS Visible)
            ));
            UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($tail);
        )sql");
        AddIndexNGram(db, 3, 3, false, false, false, "whitespace", {.Lowercase = false});
    });

    const auto query = [&](TStringBuf view, TStringBuf predicate, TStringBuf pattern) {
        const auto sql = TStringBuilder() << "DECLARE $p AS Utf8; DECLARE $n AS Uint64; "
            << "SELECT Key FROM `/Root/Texts` VIEW " << view
            << " WHERE " << predicate << " AND Visible ORDER BY Key LIMIT $n;";
        const auto params = TParamsBuilder().AddParam("$p").Utf8(TString(pattern)).Build().AddParam("$n").Uint64(2).Build().Build();
        return kikimr.RunInThreadPool([&, sql = TString(sql), params] {
            auto result = db.ExecuteQuery(sql, NQuery::TTxControl::NoTx(), params,
                NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic)).ExtractValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            return result;
        });
    };
    const TString postingTable = TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable;
    // Key 2 matches on its own shard. Deliver key 3 first and keep key 2's response
    // until the source has had a chance to request more candidates.
    const auto shards = GetTableShards(&server, runtime.AllocateEdgeActor(), "/Root/Texts");
    UNIT_ASSERT_VALUES_EQUAL(shards.size(), 3);
    TActorId source;
    ui64 lowerRead = 0, higherRead = 0, higherKeys = 0;
    bool higherReady = false;
    auto requests = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
        const auto& forward = *ev->Get();
        if (forward.Ev->Type() == TEvDataShard::TEvRead::EventType &&
            (forward.TabletId == shards[1] || forward.TabletId == shards[2])) {
            source = ev->Sender;
            const auto& read = *static_cast<const TEvDataShard::TEvRead*>(forward.Ev.Get());
            if (forward.TabletId == shards[1]) {
                lowerRead = read.Record.GetReadId();
            } else {
                higherRead = read.Record.GetReadId();
                higherKeys += read.Keys.size();
            }
        }
    });
    NActors::TBlockEvents<TEvDataShard::TEvReadResult> delayed(runtime, [&](const auto& ev) {
        if (ev->Recipient != source) {
            return false;
        }
        const auto& msg = *ev->Get();
        if (msg.Record.GetReadId() == higherRead) {
            higherReady = true;
        }
        return msg.Record.GetReadId() == lowerRead;
    });
    auto pending = query("fulltext_idx", "Text REGEXP $p", "cobalt");
    runtime.WaitFor("higher key returned while key 2 is delayed",
        [&] { return !delayed.empty() && higherReady; }, TDuration::Minutes(1));
    // Drain the events triggered by key 3 without advancing the simulated clock.
    runtime.DispatchEvents({}, TInstant::Zero());
    UNIT_ASSERT_VALUES_EQUAL(higherKeys, 1u);
    delayed.Stop().Unblock();
    requests.Remove();
    const auto result = runtime.WaitFuture(pending);
    const auto primary = runtime.WaitFuture(query("PRIMARY KEY", "Text REGEXP $p", "cobalt"));
    CompareYson("[[[2u]];[[4u]]]", FormatResultSetYson(primary.GetResultSet(0)));
    const auto checkLimited = [&](const auto& result) {
        CompareYson(FormatResultSetYson(primary.GetResultSet(0)), FormatResultSetYson(result.GetResultSet(0)));

        ui64 sourceReads = 0;
        ui64 postingReads = 0;
        for (const auto& phase : TProtoAccessor::GetProto(*result.GetStats()).query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == "/Root/Texts") {
                    sourceReads += access.reads().rows();
                } else if (access.name() == postingTable) {
                    postingReads += access.reads().rows();
                }
            }
        }
        UNIT_ASSERT_GT(postingReads, 0);
        // Four candidates suffice. Allow one extra batch of lookups across shards.
        UNIT_ASSERT_LE(sourceReads, 8u);
        if (Compact) {
            // Each of the four trigrams has over 1,000 one-document segments.
            UNIT_ASSERT_LE(postingReads, 64u);
        }
    };
    checkLimited(result);
    checkLimited(runtime.WaitFuture(query("fulltext_idx", "Text LIKE $p", "%cobalt%")));

    const auto exact = kikimr.RunCall([&] {
        return db.ExecuteQuery("SELECT Key, Visible FROM `/Root/Texts` VIEW fulltext_idx "
            "WHERE Text REGEXP 'cob' ORDER BY Key LIMIT 2;", NQuery::TTxControl::NoTx()).ExtractValueSync();
    });
    UNIT_ASSERT_C(exact.IsSuccess(), exact.GetIssues().ToString());
    CompareYson("[[[1u];[%true]];[[2u];[%true]]]", FormatResultSetYson(exact.GetResultSet(0)));

    const auto fallback = runtime.WaitFuture(query("fulltext_idx", "Text REGEXP $p", "b"));
    CompareYson("[[[1u]];[[2u]]]", FormatResultSetYson(fallback.GetResultSet(0)));
    AssertTableStats(fallback, postingTable, {.ExpectedReads = 0});

    kikimr.RunCall([&] {
        DropIndex(db);
        AddIndex(db);
    });
    checkLimited(runtime.WaitFuture(query("fulltext_idx", "FulltextMatch(Text, $p)", "cobalt")));
}

Y_UNIT_TEST(FullTextLegacyMainTableCoverage) {
    auto kikimr = KikimrWithCompact(true, false);
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.GetQueryClient();
    auto tableClient = kikimr.GetTableClient();
    kikimr.RunCall([&] {
        CreateTexts(db, true);
        UpsertTexts(db);
        AddIndexNGram(db);
        return true;
    });

    for (bool wildcard : {false, true}) {
        size_t clearedSources = 0;
        const auto observer = runtime.AddObserver<TEvKqpNode::TEvStartKqpTasksRequest>([&](auto& ev) {
            for (auto& task : *ev->Get()->Record.MutableTasks()) {
                for (auto& input : *task.MutableInputs()) {
                    if (!input.HasSource()) {
                        continue;
                    }
                    auto* packed = input.MutableSource()->MutableSettings();
                    NKikimrKqp::TKqpFullTextSourceSettings settings;
                    if (packed->UnpackTo(&settings) && settings.HasMainTableCovered()) {
                        ++clearedSources;
                        settings.ClearMainTableCovered(); // Emulate settings from an older saved graph.
                        packed->PackFrom(settings);
                    }
                }
            }
        });
        const TString predicate = wildcard
            ? "FulltextMatch(Text, \"cat%\", \"Wildcard\" AS Mode)"
            : "FulltextMatch(Text, \"cats\")";
        const auto result = kikimr.RunCall([&] {
            // Scan queries send settings through the node service observed above.
            auto it = tableClient.StreamExecuteScanQuery(TStringBuilder()
                << "SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE " << predicate << " ORDER BY Key;",
                TStreamExecScanQuerySettings().CollectQueryStats(ECollectQueryStatsMode::Basic)).GetValueSync();
            UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
            return CollectStreamResult(it);
        });
        UNIT_ASSERT_GT(clearedSources, 0);
        CompareYson(wildcard ? "[[[100u]];[[300u]]]" : "[[[100u]];[[200u]];[[300u]]]", result.ResultSetYson);
        UNIT_ASSERT(result.QueryStats);
        AssertTableStats(*result.QueryStats, "/Root/Texts", {.ExpectedReads = wildcard ? 3u : 0u});
    }
}

Y_UNIT_TEST(PrefixedNgramScanFallback) {
    auto kikimr = KikimrPrefix(true);
    auto db = kikimr.GetQueryClient();
    for (const TString primaryKey : {"Key", "Data, Key"}) {
        auto create = db.ExecuteQuery(std::format(R"sql(
            CREATE TABLE `/Root/Texts` (
                Data String, Key Uint64, Text String, PRIMARY KEY ({})
            );
        )sql", primaryKey.c_str()), NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
        UpsertTexts(db);
        auto add = db.ExecuteQuery(R"sql(
            ALTER TABLE `/Root/Texts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain ON (Data, Text)
                WITH (tokenizer=standard, use_filter_lowercase=true,
                    use_filter_ngram=true, filter_ngram_min_length=3, filter_ngram_max_length=3);
        )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(add.GetStatus(), EStatus::SUCCESS, add.GetIssues().ToString());

        const auto params = TParamsBuilder().AddParam("$prefix").String("dogs data").Build()
            .AddParam("$pattern").String("%at%").Build().Build();
        const auto settings = NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full);
        auto result = db.ExecuteQuery(R"sql(
            DECLARE $prefix AS String;
            DECLARE $pattern AS String;
            SELECT Key, Text AS Suggestion FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Data = $prefix AND FulltextMatch(Text, $pattern, "Wildcard" AS Mode);
            SELECT Key, Text AS Suggestion FROM `/Root/Texts` VIEW PRIMARY KEY
            WHERE Data = $prefix AND Text ILIKE $pattern;
        )sql", NQuery::TTxControl::NoTx(), params, settings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[200u];[\"Dogs chase small cats.\"]]]", FormatResultSetYson(result.GetResultSet(0)));
        CompareYson(FormatResultSetYson(result.GetResultSet(1)), FormatResultSetYson(result.GetResultSet(0)));
        // Restoring the Data prefix predicate must not expose it in the projected result.
        const auto& columns = result.GetResultSet(0).GetColumnsMeta();
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 2);
        UNIT_ASSERT(columns == result.GetResultSet(1).GetColumnsMeta());
        UNIT_ASSERT(result.GetStats() && result.GetStats()->GetPlan());
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(*result.GetStats()->GetPlan(), &plan, true);
        const auto fallback = FindPlanNodeByKv(plan, "IndexSelectionInfo",
            "fulltext_idx: fallback when analyzer extracts no search terms");
        UNIT_ASSERT(fallback.IsDefined());
        UNIT_ASSERT_VALUES_EQUAL(fallback["Name"].GetStringSafe(),
            primaryKey == "Key" ? "TableFullScan" : "TableRangeScan");
        if (primaryKey != "Key") {
            // The prefix range bounds both reads to one row; the other schema needs the prefix filter.
            AssertTableStats(result, "/Root/Texts", {.ExpectedReads = 2});
            UNIT_ASSERT_VALUES_EQUAL(fallback["ReadRangesKeys"][0].GetStringSafe(), "Data");
        }
        auto drop = db.ExecuteQuery("DROP TABLE `/Root/Texts`;", NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(drop.GetStatus(), EStatus::SUCCESS, drop.GetIssues().ToString());
    }
}

Y_UNIT_TEST(SubstringSuggest) {
    auto kikimr = KikimrWithCompact(true);
    auto db = kikimr.GetQueryClient();

    auto create = db.ExecuteQuery(R"sql(
        CREATE TABLE `/Root/Texts` (
            Text String NOT NULL,
            Key Uint64,
            Data String,
            PRIMARY KEY (Text)
        );
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
    UpsertTexts(db);
    // Exact matches, including values too short to appear in the n-gram index.
    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Texts` (Key, Text) VALUES
            (500, "Cat"), (600, "Ca"), (700, "C");
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    AddIndexNGram(db);

    const std::vector<std::pair<std::string, TString>> cases = {
        {"Cat", "[[[500u]];[[100u]];[[300u]];[[200u]]]"}, // Exact, prefixes, substring.
        {"Ca", "[[[600u]];[[100u]];[[300u]];[[500u]];[[200u]]]"}, // Short target also finds substrings.
        {"C", "[[[700u]];[[100u]];[[300u]];[[500u]];[[600u]]]"},
        {"ats", "[[[100u]];[[200u]];[[300u]]]"}, // Substrings only.
        {"at", "[[[100u]];[[200u]];[[300u]];[[500u]]]"},
        {"missing", "[]"},
    };
    const TString query = R"sql(
        DECLARE $target AS String;
        DECLARE $pattern AS String;

        -- Exact strings precede their extensions in primary-key order.
        -- Each branch supplies at most five rows before deduplication and ranking.
        SELECT Key FROM (
            (SELECT Key, Text FROM `/Root/Texts`
             WHERE StartsWith(Text, $target)
             ORDER BY Text LIMIT 5)
            UNION
            (SELECT Key, Text FROM `/Root/Texts` VIEW fulltext_idx
             WHERE FulltextMatch(Text, $pattern, "Wildcard" AS Mode)
             LIMIT 5)
        )
        ORDER BY Text = $target DESC, StartsWith(Text, $target) DESC, Key
        LIMIT 5;
    )sql";
    for (const auto& [target, expected] : cases) {
        const auto params = NYdb::TParamsBuilder()
            .AddParam("$target").String(target).Build()
            .AddParam("$pattern").String("%" + target + "%").Build()
            .Build();
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(expected, NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SubstringSuggestRefs) {
    auto kikimr = KikimrWithCompact(true);
    auto db = kikimr.GetQueryClient();

    auto create = db.ExecuteQuery(R"sql(
        CREATE TABLE refs (
            name Utf8,
            commit String,
            changed_timestamp Uint64,
            generation Uint64,
            `default` Bool,
            PRIMARY KEY (name)
        );
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

    auto upsert = db.ExecuteQuery(R"sql(
        UPSERT INTO refs (name, commit, changed_timestamp, generation, `default`) VALUES
            (NULL, "null-key", 9u, 0u, false),
            ("topic/fix_1"u, "a", 10u, 1u, false),
            ("fix_1/z"u, "b", 11u, 2u, false),
            ("feature/prefix_1"u, "c", 12u, 3u, false),
            ("fix_1/a"u, "d", 13u, 4u, false),
            ("fix_1"u, "e", 14u, 5u, true),
            ("topic/fix-1"u, "f", 15u, 6u, false),
            ("topic/FIX_1"u, "g", 16u, 7u, false),
            ("topic/100%"u, "h", 17u, 8u, false),
            ("topic/100x"u, "i", 18u, 9u, false),
            ("topic/é!_%"u, "j", 19u, 10u, false),
            ("topic/é!XY"u, "k", 20u, 11u, false),
            ("topic/ёж/я"u, "l", 21u, 12u, false),
            ("topic/null-metadata"u, NULL, NULL, NULL, NULL),
            ("topic/abcdefghijklmnopqrstu"u, "m", 22u, 13u, false),
            -- Both 20-character grams occur, in reverse order on either side of the slash.
            ("topic/bcdefghijklmnopqrstu/abcdefghijklmnopqrst"u, "n", 23u, 14u, false);

        UPSERT INTO refs (name) VALUES
            ("!"u), ("!!"u), ("!_%/tail"u), ("%"u), ("%/tail"u), ("_"u), ("_/tail"u),
            ("sym%tag"u), ("sym%tag/v2"u), ("topic/sym%tag"u),
            ("sym_tag"u), ("sym_tag/v2"u), ("topic/sym_tag"u),
            ("sym!tag"u), ("sym!tag/v2"u), ("topic/sym!tag"u),
            ("topic/symtag"u), ("topic/symXtag"u), ("topic/symXYZtag"u),
            ("topic/!%tag"u), ("topic/sym!!_%%tag"u), ("topic/sym!!XYYtag"u);

        -- These 64 rows sort before every gate%key, gate_key, x%q and x_q match.
        -- All pass the four LIKE patterns and fail all four literal checks.
        $lookalikes = ListMap(ListFromRange(0u, 64u), ($i) -> (
            AsStruct(("a/"u || CAST($i AS Utf8) || "/gateXkey/xXq"u) AS name)
        ));
        UPSERT INTO refs SELECT * FROM AS_TABLE($lookalikes);
        UPSERT INTO refs (name) VALUES
            ("gate%key"u), ("gate%key/next"u), ("x%q/prefix"u),
            ("z3/gate%key/x%q"u), ("z1/gate%key/x%q"u), ("z2/gate%key/x%q"u),
            ("z2/gate_key/x_q"u), ("z1/gate_key/x_q"u);
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());

    auto add = db.ExecuteQuery(R"sql(
        ALTER TABLE refs ADD INDEX name_index GLOBAL USING fulltext_plain ON (name)
        WITH (tokenizer=keyword, use_filter_ngram=true,
              filter_ngram_min_length=3, filter_ngram_max_length=20);
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(add.GetStatus(), EStatus::SUCCESS, add.GetIssues().ToString());

    const TString query = R"__(
        $prefixes = (
            SELECT name, commit, changed_timestamp, generation, `default`
            FROM refs
            WHERE StartsWith(name, $target)
            ORDER BY name
            LIMIT $limit
        );
        -- Reuse these rows for the prefix results and the remaining-slot count.
        $prefixRows = (SELECT AGGREGATE_LIST(TableRow()) FROM $prefixes) ?? [];

        SELECT name, commit, changed_timestamp, generation, `default`
        FROM (
            SELECT p.*, 1 AS rank
            FROM AS_TABLE($prefixRows) AS p

            UNION ALL

            SELECT name, commit, changed_timestamp, generation, `default`, 2 AS rank
            FROM refs
            WHERE name IN (
                -- LIKE supplies index candidates. A positive FIND offset is a literal, non-prefix match.
                SELECT name
                FROM refs VIEW name_index
                WHERE (
                    name LIKE ('%'u || $target || '%'u) AND
                    FIND(name, $target) > 0
                )
                ORDER BY name
                LIMIT $limit - ListLength($prefixRows)
            )
        )
        ORDER BY rank, name
        LIMIT $limit;
    )__";

    const TString referenceQuery = R"sql(
        SELECT name, commit, changed_timestamp, generation, `default`
        FROM refs VIEW PRIMARY KEY
        WHERE String::Contains(name, $target)
        ORDER BY StartsWith(name, $target) DESC, name
        LIMIT $limit;
    )sql";

    struct TCase {
        const char* Target;
        ui64 Limit;
        std::vector<std::string> Names;
        ui64 ExpectedBaseReads;
        // Upper bound when prefixes fill the limit and can cancel the posting reads.
        ui64 ExpectedIndexTableReads;
    };
    // A fallback scans the 110 keys in name order until it fills the remaining slots or reaches the end.
    // In this compact index each search term present in the fixture fits in one posting row.
    const TCase cases[] = {
        {"fix_1", 0, {}, 0, 1},
        {"fix_1", 1, {"fix_1"}, 1, 1},
        {"fix_1", 2, {"fix_1", "fix_1/a"}, 2, 1},
        {"fix_1", 3, {"fix_1", "fix_1/a", "fix_1/z"}, 3, 1},
        {"fix_1", 4, {"fix_1", "fix_1/a", "fix_1/z", "feature/prefix_1"}, 4, 1},
        {"fix_1", 10, {"fix_1", "fix_1/a", "fix_1/z", "feature/prefix_1", "topic/fix_1"}, 5, 1},
        {"ix_1", 1, {"feature/prefix_1"}, 74, 0},
        {"100%", 10, {"topic/100%"}, 1, 1},
        {"0%", 10, {"topic/100%"}, 111, 0},
        {"%", 3, {"%", "%/tail", "!_%/tail"}, 7, 0},
        {"_", 3, {"_", "_/tail", "!_%/tail"}, 7, 0},
        {"!", 4, {"!", "!!", "!_%/tail", "sym!tag"}, 83, 0},
        // Each target has an exact match, a prefix and an interior match.
        // The wildcard lookalikes also pass LIKE for the first two targets.
        {"sym%tag", 10, {"sym%tag", "sym%tag/v2", "topic/sym%tag"}, 3, 2},
        {"sym_tag", 10, {"sym_tag", "sym_tag/v2", "topic/sym_tag"}, 3, 2},
        {"sym!tag", 10, {"sym!tag", "sym!tag/v2", "topic/sym!tag"}, 3, 1},
        {"%tag", 10, {"sym%tag", "sym%tag/v2", "topic/!%tag", "topic/sym!!_%%tag", "topic/sym%tag"}, 5, 1},
        {"_tag", 10, {"sym_tag", "sym_tag/v2", "topic/sym_tag"}, 3, 1},
        {"!tag", 10, {"sym!tag", "sym!tag/v2", "topic/sym!tag"}, 3, 1},
        {"!!", 10, {"!!", "topic/sym!!XYYtag", "topic/sym!!_%%tag"}, 113, 0},
        {"%%", 10, {"topic/sym!!_%%tag"}, 111, 0},
        {"__", 10, {}, 110, 0},
        {"!%", 10, {"topic/!%tag"}, 111, 0},
        {"!_%", 10, {"!_%/tail", "topic/sym!!_%%tag", "topic/é!_%"}, 113, 0},
        {"%_", 10, {}, 110, 0},
        {"!!_%%tag", 10, {"topic/sym!!_%%tag"}, 1, 1},
        {R"(\_)", 10, {}, 110, 0},
        {"é!_%", 10, {"topic/é!_%"}, 111, 0},
        {"ёж", 10, {"topic/ёж/я"}, 111, 0},
        {"ёж/", 10, {"topic/ёж/я"}, 1, 1},
        {"abcdefghijklmnopqrstu", 10, {"topic/abcdefghijklmnopqrstu"}, 1, 2},
        {"topic/null", 1, {"topic/null-metadata"}, 1, 1},
        {"null-metadata", 1, {"topic/null-metadata"}, 1, 1},
        {"", 2, {"!", "!!"}, 2, 0},
        {"missing", 10, {}, 0, 0},
        // The n-gram index supplies the gate candidates. Only winning rows need payload reads.
        {"gate_key", 1, {"z1/gate_key/x_q"}, 1, 2},
        {"gate_key", 2, {"z1/gate_key/x_q", "z2/gate_key/x_q"}, 2, 2},
        {"gate%key", 2, {"gate%key", "gate%key/next"}, 2, 2},
        {"gate%key", 3, {"gate%key", "gate%key/next", "z1/gate%key/x%q"}, 3, 2},
        {"gate%key", 4, {"gate%key", "gate%key/next", "z1/gate%key/x%q", "z2/gate%key/x%q"}, 4, 2},
        // With no three-character literal run, the same LIMIT boundaries exercise the scan fallback.
        {"x_q", 1, {"z1/gate_key/x_q"}, 108, 0},
        {"x_q", 2, {"z1/gate_key/x_q", "z2/gate_key/x_q"}, 111, 0},
        {"x%q", 1, {"x%q/prefix"}, 1, 0},
        {"x%q", 2, {"x%q/prefix", "z1/gate%key/x%q"}, 108, 0},
        {"x%q", 3, {"x%q/prefix", "z1/gate%key/x%q", "z2/gate%key/x%q"}, 111, 0},
        {"x%q", 5, {"x%q/prefix", "z1/gate%key/x%q", "z2/gate%key/x%q", "z3/gate%key/x%q"}, 114, 0},
    };
    for (const auto& test : cases) {
        const auto params = TParamsBuilder()
            .AddParam("$target").Utf8(test.Target).Build()
            .AddParam("$limit").Uint64(test.Limit).Build()
            .Build();
        const auto settings = NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Basic);
        auto result = db.ExecuteQuery(query, NQuery::TTxControl::NoTx(), params, settings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        UNIT_ASSERT_C(!HasIssue(result.GetIssues(), NYql::TIssuesIds::YQL_S_EXPRESSIONS_CALL), result.GetIssues().ToString());
        const auto& stats = TProtoAccessor::GetProto(*result.GetStats());
        AssertTableStats(stats, "/Root/refs", {.ExpectedReads = test.ExpectedBaseReads});
        ui64 indexTableReads = 0;
        for (const auto& phase : stats.query_phases()) {
            for (const auto& access : phase.table_access()) {
                if (access.name() == "/Root/refs/name_index/indexImplTable") {
                    indexTableReads += access.reads().rows();
                }
            }
        }
        const bool prefixesFillLimit = test.Names.size() == test.Limit &&
            (test.Names.empty() || test.Names.back().starts_with(test.Target));
        UNIT_ASSERT_C(prefixesFillLimit ? indexTableReads <= test.ExpectedIndexTableReads
                                        : indexTableReads == test.ExpectedIndexTableReads,
            "target=" << test.Target << ", limit=" << test.Limit << ", posting rows read=" << indexTableReads
                << ", expected " << (prefixesFillLimit ? "at most " : "") << test.ExpectedIndexTableReads);

        auto reference = db.ExecuteQuery(referenceQuery, NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(reference.GetStatus(), EStatus::SUCCESS, reference.GetIssues().ToString());
        const auto expectedRows = reference.GetResultSet(0);
        const auto actualRows = result.GetResultSet(0);
        UNIT_ASSERT_C(actualRows.GetColumnsMeta() == expectedRows.GetColumnsMeta(), test.Target);
        CompareYson(FormatResultSetYson(expectedRows), FormatResultSetYson(actualRows), test.Target);

        std::vector<std::string> names;
        TResultSetParser parser(actualRows);
        while (parser.TryNextRow()) {
            names.push_back(parser.ColumnParser("name").GetOptionalUtf8().value());
        }
        UNIT_ASSERT_VALUES_EQUAL_C(names, test.Names, "target=" << test.Target << ", limit=" << test.Limit);
    }
}

Y_UNIT_TEST(FulltextMatchReadBatches) {
    const auto oldMaxSegment = NDataShard::gFulltextMaxSegment;
    const auto oldRead = GetDefaultReadSettings();
    const auto oldAck = GetDefaultReadAckSettings();
    Y_DEFER {
        NDataShard::gFulltextMaxSegment = oldMaxSegment;
        SetDefaultReadSettings(oldRead->Record);
        SetDefaultReadAckSettings(oldAck->Record);
    };
    NDataShard::gFulltextMaxSegment = 512;

    auto kikimr = KikimrWithCompact(true, false);
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.GetQueryClient();
    kikimr.RunCall([&] {
        CreateTexts(db);
        auto upsert = db.ExecuteQuery(R"sql(
            $rows = ListMap(ListFromRange(1ul, 2001ul), ($key) -> (
                AsStruct($key AS Key, "Cats crowd" AS Text)
            ));
            UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($rows);
            UPSERT INTO `/Root/Texts` (Key, Text) VALUES (3000, "Cats  crowd");
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
        AddIndexNGram(db);
    });
    SetDefaultIteratorQuotaSettings(1, 1024);

    const auto sender = runtime.AllocateEdgeActor();
    const auto mainShards = GetTableShards(&kikimr.GetTestServer(), sender, "/Root/Texts");
    const auto postingShards = GetTableShards(&kikimr.GetTestServer(), sender,
        TStringBuilder() << "/Root/Texts/fulltext_idx/" << NTableIndex::ImplTable);
    UNIT_ASSERT_VALUES_EQUAL(mainShards.size(), 1);
    UNIT_ASSERT_VALUES_EQUAL(postingShards.size(), 1);
    ui32 postingAcks = 0;
    ui32 postingReads = 0;
    ui32 postingCancels = 0;
    auto observer = runtime.AddObserver<TEvPipeCache::TEvForward>([&](auto& ev) {
        const auto* forward = ev->Get();
        if (forward->TabletId == postingShards.front()) {
            postingAcks += forward->Ev->Type() == TEvDataShard::TEvReadAck::EventType;
            postingReads += forward->Ev->Type() == TEvDataShard::TEvRead::EventType;
            postingCancels += forward->Ev->Type() == TEvDataShard::TEvReadCancel::EventType;
        }
    });
    NActors::TBlockEvents<TEvPipeCache::TEvForward> blockedReads(runtime, [&](const auto& ev) {
        const auto* forward = ev->Get();
        return forward->TabletId == mainShards.front() && forward->Ev->Type() == TEvDataShard::TEvRead::EventType;
    });

    // Check a complete read, LIMIT, and a match after 2,000 false positives.
    auto future = kikimr.RunInThreadPool([&] {
        return db.ExecuteQuery(R"sql(
            SELECT COUNT(*) FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, "%Cats%", "Wildcard" AS Mode);
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, "%Cats%", "Wildcard" AS Mode)
            LIMIT 5;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE FulltextMatch(Text, "%Cats  crowd%", "Wildcard" AS Mode)
            LIMIT 5;
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    });
    runtime.WaitFor("fulltext main-table read blocked", [&] { return !blockedReads.empty(); });
    runtime.SimulateSleep(TDuration::MilliSeconds(100));
    // Buffered candidates must pause posting reads until the lookups can complete.
    UNIT_ASSERT_VALUES_EQUAL(postingAcks, 0);

    // Retrying a posting read must also wait until the buffered candidates are consumed.
    const ui32 readsBeforeRetry = postingReads;
    runtime.Send(IEventHandle::Create(blockedReads.front()->Sender, sender,
        NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(postingShards.front(), true)));
    runtime.SimulateSleep(TDuration::MilliSeconds(100));
    UNIT_ASSERT_VALUES_EQUAL(postingReads, readsBeforeRetry);
    UNIT_ASSERT_VALUES_EQUAL(postingAcks, 0);
    UNIT_ASSERT(postingCancels > 0);

    blockedReads.Stop().Unblock();
    auto result = runtime.WaitFuture(future);
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[2001u]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(1).RowsCount(), 5);
    CompareYson("[[[3000u]]]", NYdb::FormatResultSetYson(result.GetResultSet(2)));
    UNIT_ASSERT(postingAcks > 0);
}

Y_UNIT_TEST(FulltextRelevanceTopKReadBatches) {
    const auto oldRead = GetDefaultReadSettings();
    const auto oldAck = GetDefaultReadAckSettings();
    Y_DEFER {
        SetDefaultReadSettings(oldRead->Record);
        SetDefaultReadAckSettings(oldAck->Record);
    };

    auto kikimr = KikimrWithCompact(true);
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    UpsertTexts(db);
    AddIndex(db, "fulltext_relevance");
    SetDefaultIteratorQuotaSettings(1, 1024);

    // The best-scoring document arrives in a later document-length batch.
    auto result = db.ExecuteQuery(R"sql(
        SELECT Key, FulltextScore(Text, "cats") AS Relevance
        FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextScore(Text, "cats") > 0
        ORDER BY Relevance DESC LIMIT 1;
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(result.GetResultSet(0).RowsCount(), 1);
    TResultSetParser parser(result.GetResultSet(0));
    UNIT_ASSERT(parser.TryNextRow());
    UNIT_ASSERT_VALUES_EQUAL(*parser.ColumnParser("Key").GetOptionalUint64(), 300);

    // Ordering by key must honor DESC and take precedence over a projected score.
    const auto byKey = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, "cats") ORDER BY Key DESC LIMIT 1;
        SELECT Key, FulltextScore(Text, "cats") AS Relevance FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextScore(Text, "cats") > 0 ORDER BY Key LIMIT 1;
    )sql", NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(byKey.IsSuccess(), byKey.GetIssues().ToString());
    CompareYson("[[[300u]]]", FormatResultSetYson(byKey.GetResultSet(0)));
    TResultSetParser scored(byKey.GetResultSet(1));
    UNIT_ASSERT(scored.TryNextRow());
    UNIT_ASSERT_VALUES_EQUAL(*scored.ColumnParser("Key").GetOptionalUint64(), 100);
    UNIT_ASSERT_GT(scored.ColumnParser("Relevance").GetDouble(), 0.0);
    UNIT_ASSERT(!scored.TryNextRow());
}

Y_UNIT_TEST(FulltextMatchReadBatchesRowId) {
    auto kikimr = KikimrWithCompact(true);
    auto db = kikimr.GetQueryClient();
    auto create = db.ExecuteQuery(R"sql(
        CREATE TABLE `/Root/Texts` (Key String NOT NULL, Text String, PRIMARY KEY (Key));
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());
    auto upsert = db.ExecuteQuery(R"sql(
        $rows = ListMap(ListFromRange(1ul, 1201ul), ($key) -> (
            AsStruct(CAST($key AS String) AS Key,
                IF($key % 3ul = 0ul, "Cats dogs", IF($key % 3ul = 1ul, "Cats", "Dogs foxes")) AS Text)
        ));
        UPSERT INTO `/Root/Texts` SELECT * FROM AS_TABLE($rows);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(upsert.GetStatus(), EStatus::SUCCESS, upsert.GetIssues().ToString());
    AddIndex(db);

    // Resume the default merge and row-ID resolution, with and without main-table reads.
    auto result = db.ExecuteQuery(R"sql(
        SELECT COUNT(*), COUNT(DISTINCT Key), COUNT(DISTINCT Text) FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, "cats dogs foxes", "Or" AS DefaultOperator);
        SELECT COUNT(*), COUNT(DISTINCT Key) FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, "cats dogs foxes", "Or" AS DefaultOperator, "2" AS MinimumShouldMatch);
        SELECT COUNT(*), COUNT(DISTINCT Key) FROM `/Root/Texts` VIEW fulltext_idx
        WHERE FulltextMatch(Text, "+cats dogs foxes", "Or" AS DefaultOperator, "1" AS MinimumShouldMatch);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[1200u;1200u;3u]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    CompareYson("[[800u;800u]]", NYdb::FormatResultSetYson(result.GetResultSet(1)));
    CompareYson("[[400u;400u]]", NYdb::FormatResultSetYson(result.GetResultSet(2)));
}

Y_UNIT_TEST(ExplainFulltextLike) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    AddIndexNGram(db, 3, 3, false, false, false, "whitespace");
    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();

    struct TCase {
        const char* Operator;
        const char* Pattern;
        const char* Query;
    };
    const TCase cases[] = {
        {"LIKE", "'%abc!%def%'", "CONTAINS(\"abc%def\")"},
        {"LIKE", "$p", "LIKE($p ESCAPE \"!\")"},
        {"ILIKE", "$p", "ILIKE($p ESCAPE \"!\")"},
    };
    for (const auto& test : cases) {
        const TString query = Sprintf(R"sql(
            DECLARE $p AS String;
            SELECT Key FROM `/Root/Texts` VIEW fulltext_idx
            WHERE Text %s %s ESCAPE '!';
        )sql", test.Operator, test.Pattern);
        const auto result = session.ExplainDataQuery(query).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        const auto read = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
        UNIT_ASSERT(read.IsDefined());
        const auto& properties = read.GetMapSafe();
        UNIT_ASSERT(properties.contains("Query"));
        UNIT_ASSERT_VALUES_EQUAL(properties.at("Query").GetStringSafe(), test.Query);
        if (TStringBuf(test.Pattern) != "$p") {
            UNIT_ASSERT(properties.contains("SearchTerms"));
            UNIT_ASSERT_STRING_CONTAINS(properties.at("SearchTerms").GetStringSafe(), "bc%");
            UNIT_ASSERT_STRING_CONTAINS(properties.at("SearchTerms").GetStringSafe(), "c%d");
        }
    }
}

Y_UNIT_TEST(ExplainFulltextIndexLongUTF8) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    UpsertSomeTexts(db);
    AddIndex(db);

    auto tableClient = kikimr.GetTableClient();
    auto session = tableClient.CreateSession().GetValueSync().GetSession();

    for (int prefix = 0; prefix < 2; prefix++) {
        TString query = Sprintf(R"sql(
            SELECT Key, Text
            FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "%sтетрагидропиранилциклопентилтетрагидропиридопиридиновые")
        )sql", prefix ? "_" : "");
        auto result = session.ExplainDataQuery(query).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        Cerr << result.GetPlan() << Endl;

        NJson::TJsonValue plan;
        NJson::ReadJsonTree(result.GetPlan(), &plan, true);
        UNIT_ASSERT(ValidatePlanNodeIds(plan));

        // Verify ReadFullTextIndex operator is present
        auto readFullTextIndex = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
        UNIT_ASSERT(readFullTextIndex.IsDefined());

        // Verify operator properties
        const auto& opProps = readFullTextIndex.GetMapSafe();
        UNIT_ASSERT(opProps.contains("Table"));
        UNIT_ASSERT(opProps.contains("Index"));
        UNIT_ASSERT(opProps.contains("Columns"));
        UNIT_ASSERT_VALUES_EQUAL(opProps.at("Index").GetStringSafe(), "fulltext_idx");

        // Verify correct UTF-8 truncation (at odd and even positions)
        auto expected = prefix
            ? "\"_тетрагидропиранилциклопентилтетрагидропиридопир ...\""
            : "\"тетрагидропиранилциклопентилтетрагидропиридопири ...\"";
        UNIT_ASSERT_VALUES_EQUAL(opProps.at("Query").GetStringSafe(), expected);
    }
}

Y_UNIT_TEST(ExplainFulltextIndexRelevance) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    UpsertSomeTexts(db);
    AddIndex(db, "fulltext_relevance");

    auto tableClient = kikimr.GetTableClient();
    auto session = tableClient.CreateSession().GetValueSync().GetSession();

    TString query = R"sql(
        SELECT Key, Text, FulltextScore(Text, "cats") as Relevance
        FROM `/Root/Texts` VIEW `fulltext_idx`
        WHERE FulltextScore(Text, "cats") > 0
        ORDER BY Relevance DESC
    )sql";
    auto result = session.ExplainDataQuery(query).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    Cerr << result.GetPlan() << Endl;

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(result.GetPlan(), &plan, true);
    UNIT_ASSERT(ValidatePlanNodeIds(plan));

    // Verify ReadFullTextIndex operator is present
    auto readFullTextIndex = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
    UNIT_ASSERT(readFullTextIndex.IsDefined());

    // Verify operator properties
    const auto& opProps = readFullTextIndex.GetMapSafe();
    UNIT_ASSERT(opProps.contains("Table"));
    UNIT_ASSERT(opProps.contains("Index"));
    UNIT_ASSERT(opProps.contains("Columns"));
    UNIT_ASSERT_VALUES_EQUAL(opProps.at("Index").GetStringSafe(), "fulltext_idx");
}

Y_UNIT_TEST(ExplainFulltextIndexScanQuery) {
    auto kikimr = Kikimr();
    auto db = kikimr.GetQueryClient();
    CreateTexts(db);
    UpsertSomeTexts(db);
    AddIndex(db);

    auto tableClient = kikimr.GetTableClient();
    TStreamExecScanQuerySettings querySettings;
    querySettings.Explain(true);

    TString query = R"sql(
        SELECT Key, Text
        FROM `/Root/Texts` VIEW `fulltext_idx`
        WHERE FulltextMatch(Text, "cats")
    )sql";
    auto it = tableClient.StreamExecuteScanQuery(query, querySettings).GetValueSync();
    auto res = CollectStreamResult(it);
    UNIT_ASSERT_C(it.IsSuccess(), it.GetIssues().ToString());
    UNIT_ASSERT(res.PlanJson);

    Cerr << *res.PlanJson << Endl;

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*res.PlanJson, &plan, true);
    UNIT_ASSERT(ValidatePlanNodeIds(plan));

    // Verify ReadFullTextIndex operator is present
    auto readFullTextIndex = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
    UNIT_ASSERT(readFullTextIndex.IsDefined());

    // Verify operator properties
    const auto& opProps = readFullTextIndex.GetMapSafe();
    UNIT_ASSERT(opProps.contains("Table"));
    UNIT_ASSERT(opProps.contains("Index"));
    UNIT_ASSERT(opProps.contains("Columns"));
    UNIT_ASSERT_VALUES_EQUAL(opProps.at("Index").GetStringSafe(), "fulltext_idx");
}

Y_UNIT_TEST(ScanQueryRetainsFulltextIndexSnapshot) {
    auto kikimr = KikimrWithCompact(true, false);
    auto& server = kikimr.GetTestServer();
    auto& runtime = *server.GetRuntime();
    auto& config = runtime.GetAppData(0).DataShardConfig;
    config.SetKeepSnapshotTimeout(1000);
    config.SetCleanupSnapshotPeriod(100);

    auto db = kikimr.GetQueryClient();
    const auto execute = [&](const TString& query) {
        const auto result = runtime.WaitFuture(db.ExecuteQuery(query, NQuery::TTxControl::NoTx()));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    };
    execute(R"sql(CREATE TABLE `/Root/Texts` (Key Utf8 NOT NULL, Text Utf8, PRIMARY KEY (Key));)sql");
    execute(R"sql(UPSERT INTO `/Root/Texts` (Key, Text) VALUES ("old"u, "cats"u), ("other"u, "dogs"u);)sql");
    kikimr.RunCall([&] { AddIndex(db, "fulltext_relevance"); });

    const auto sender = runtime.AllocateEdgeActor();
    const auto makeShard = [&](ui64 shardId) {
        auto* shard = dynamic_cast<NDataShard::TDataShard*>(runtime.FindActor(ResolveTablet(runtime, shardId)));
        UNIT_ASSERT(shard);
        return shard;
    };
    const auto postingShards = GetTableShards(&server, sender, "/Root/Texts/fulltext_idx/indexImplTable");
    UNIT_ASSERT_VALUES_EQUAL(postingShards.size(), 1u);
    const auto* posting = makeShard(postingShards.front());

    // The unique index over __ydb_row_id is uniformly partitioned, so look up the shard that
    // actually stores the row id of the document the query reads.
    ui64 oldRowId = 0;
    {
        auto result = runtime.WaitFuture(db.ExecuteQuery(
            R"sql(SELECT __ydb_row_id FROM `/Root/Texts` WHERE Key = "old"u;)sql",
            NQuery::TTxControl::NoTx()));
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);
        TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        oldRowId = parser.ColumnParser("__ydb_row_id").GetUint64();
    }
    const auto rowIdShards = GetTableShards(&server, sender, "/Root/Texts/__ydb_unique_row_id/indexImplTable");
    UNIT_ASSERT(!rowIdShards.empty());
    const size_t rowIdPart = (static_cast<unsigned __int128>(oldRowId) * rowIdShards.size()) >> 64;
    UNIT_ASSERT_LT(rowIdPart, rowIdShards.size());
    const auto* rowIds = makeShard(rowIdShards[rowIdPart]);
    NActors::TBlockEvents<TEvPipeCache::TEvForward> blocked(runtime, [&](const auto& ev) {
        const auto* forward = ev->Get();
        return forward->TabletId == posting->TabletID() && forward->Ev->Type() == TEvDataShard::TEvRead::EventType;
    });

    auto tableClient = kikimr.GetTableClient();
    auto scan = tableClient.StreamExecuteScanQuery(R"sql(
        SELECT Key FROM `/Root/Texts` VIEW fulltext_idx WHERE FulltextScore(Text, "cats") > 0;
    )sql");
    runtime.WaitFor("fulltext posting read", [&] { return !blocked.empty(); }, TDuration::Seconds(30));
    blocked.Stop();
    const auto* read = static_cast<const TEvDataShard::TEvRead*>(blocked.front()->Get()->Ev.Get());
    const auto& snapshot = read->Record.GetSnapshot();
    const TRowVersion version(snapshot.GetStep(), snapshot.GetTxId());
    UNIT_ASSERT(version);

    // Both shards must read the deleted document after ordinary MVCC history has expired.
    execute(R"sql(DELETE FROM `/Root/Texts` WHERE Key = "old"u;)sql");
    runtime.WaitFor("index shard MVCC cleanup", [&] {
        return posting->GetSnapshotManager().GetLowWatermark() > version &&
               rowIds->GetSnapshotManager().GetLowWatermark() > version;
    }, TDuration::Seconds(30));
    blocked.Unblock();

    auto it = runtime.WaitFuture(scan);
    CompareYson(R"([["old"]])", kikimr.RunCall([&] { return StreamResultToYson(it); }));
}

// Test that fulltext queries handle delivery problems gracefully
// This uses the observer pattern to inject delivery problems
Y_UNIT_TEST_QUAD(FullTextDeliveryProblem, LimitRowsPerRequest, EnableIndexStreamWrite) {
    // Test that fulltext query succeeds even if delivery problem happens
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);

    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.SetDomainRoot(KikimrDefaultUtDomainRoot);
    settings.SetUseRealThreads(false);
    if (LimitRowsPerRequest) {
        settings.AppConfig.MutableTableServiceConfig()->MutableIteratorReadQuotaSettings()->SetMaxRows(1);
        settings.AppConfig.MutableTableServiceConfig()->MutableIteratorReadQuotaSettings()->SetMaxBytes(1024);
    }
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

    Y_DEFER {
        SetDefaultIteratorQuotaSettings(32767, 5_MB);
    };

    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

    TKikimrRunner kikimr(settings);
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.GetQueryClient();

    const bool compact = kikimr.GetTestServer().GetRuntime()->GetAppData(0).FeatureFlags.GetEnableCompactFulltextIndex();

    // Create table with fulltext index using RunCall to properly handle fake threads
    kikimr.RunCall([&]() { CreateTexts(db); return true; });
    kikimr.RunCall([&]() { UpsertTexts(db); return true; });
    kikimr.RunCall([&]() { AddIndex(db, "fulltext_relevance"); return true; });

    auto sender = runtime.AllocateEdgeActor();

    using namespace NTableIndex;
    using namespace NTableIndex::NFulltext;

    // Get shards for the index posting table
    auto docsShards = GetTableShards(&kikimr.GetTestServer(), sender, JoinSeq('/', TVector<TString>{"/Root/Texts/fulltext_idx", DocsTable}));
    auto implShards = GetTableShards(&kikimr.GetTestServer(), sender, JoinSeq('/', TVector<TString>{"/Root/Texts/fulltext_idx", ImplTable}));
    auto dictShards = GetTableShards(&kikimr.GetTestServer(), sender, JoinSeq('/', TVector<TString>{"/Root/Texts/fulltext_idx", DictTable}));
    auto statsShards = GetTableShards(&kikimr.GetTestServer(), sender, JoinSeq('/', TVector<TString>{"/Root/Texts/fulltext_idx", StatsTable}));
    auto mainShards = GetTableShards(&kikimr.GetTestServer(), sender, "/Root/Texts");


    THashMap<ui64, int> shardSet;
    UNIT_ASSERT(!docsShards.empty());
    UNIT_ASSERT(!implShards.empty());
    UNIT_ASSERT(compact || !dictShards.empty());
    UNIT_ASSERT(!statsShards.empty());
    UNIT_ASSERT(!mainShards.empty());

    for (auto shard : implShards) {
        shardSet[shard] = 0;
    }
    for (auto shard : dictShards) {
        shardSet[shard] = 0;
    }
    for (auto shard : statsShards) {
        shardSet[shard] = 0;
    }
    for (auto shard : mainShards) {
        shardSet[shard] = 0;
    }

    for (auto shard : docsShards) {
        shardSet[shard] = 0;
    }

    int readCount = 0;
    int deliveryProblemSent = 0;

    // Set up observer to inject delivery problem on first TEvForward with TEvRead to our shards
    auto observer = [&](TAutoPtr<NActors::IEventHandle>& ev) -> TTestActorRuntimeBase::EEventAction {
        bool drop = false;
        if (ev->GetTypeRewrite() == NKikimr::TEvPipeCache::TEvForward::EventType) {
            auto* forward = ev->Get<NKikimr::TEvPipeCache::TEvForward>();
            // Check if this is a TEvRead going to one of our shards
            if (forward->Ev->Type() == NKikimr::TEvDataShard::TEvRead::EventType &&
                shardSet.contains(forward->TabletId)) {
                int& cnt = shardSet[forward->TabletId];

                Cerr << "Observed TEvRead #" << readCount << " to shard " << forward->TabletId
                     << ", sender: " << ev->Sender << Endl;

                readCount++;
                if ((cnt & 1) == 0) {
                    Cerr << "Injecting delivery problem for shard " << forward->TabletId
                         << " to actor " << ev->Sender << Endl;
                    runtime.Send(NActors::IEventHandle::Create(ev->Sender, sender,
                        NActors::NewEvent<NKikimr::TEvPipeCache::TEvDeliveryProblem>(forward->TabletId, true)));
                    deliveryProblemSent++;
                    drop = true;
                }
                cnt++;
            }
        }
        if (drop) {
            return TTestActorRuntimeBase::EEventAction::DROP;
        }
        return TTestActorRuntimeBase::EEventAction::PROCESS;
    };
    runtime.SetObserverFunc(observer);

    // Execute fulltext query using RunCall pattern
    auto result = kikimr.RunCall([&]() {
        TString query = R"sql(
            SELECT Key, Text, FulltextScore(Text, "cats") as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "cats") > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql";
        return db.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx()).ExtractValueSync();
    });

    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    // Verify we got results
    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT(resultSet.RowsCount() == 3);

    // Verify the delivery problem was actually sent
    UNIT_ASSERT(deliveryProblemSent > 0);
    Cerr << "Test completed successfully, total reads observed: " << readCount << Endl;
}

Y_UNIT_TEST_QUAD(FullTextReadResultStatusRetry, LimitRowsPerRequest, EnableIndexStreamWrite) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);

    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.SetDomainRoot(KikimrDefaultUtDomainRoot);
    settings.SetUseRealThreads(false);
    if (LimitRowsPerRequest) {
        settings.AppConfig.MutableTableServiceConfig()->MutableIteratorReadQuotaSettings()->SetMaxRows(1);
        settings.AppConfig.MutableTableServiceConfig()->MutableIteratorReadQuotaSettings()->SetMaxBytes(1024);
    }
    settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(EnableIndexStreamWrite);

    Y_DEFER {
        SetDefaultIteratorQuotaSettings(32767, 5_MB);
    };

    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

    TKikimrRunner kikimr(settings);
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.GetQueryClient();

    kikimr.RunCall([&]() { CreateTexts(db); return true; });
    kikimr.RunCall([&]() { UpsertTexts(db); return true; });
    kikimr.RunCall([&]() { AddIndex(db, "fulltext_relevance"); return true; });

    int errorsInjected = 0;
    int errorsToInject = 6;

    auto observer = [&](TAutoPtr<NActors::IEventHandle>& ev) -> TTestActorRuntimeBase::EEventAction {
        if (ev->GetTypeRewrite() == NKikimr::TEvDataShard::TEvReadResult::EventType) {
            auto* msg = ev->Get<NKikimr::TEvDataShard::TEvReadResult>();
            if (msg->Record.GetStatus().GetCode() == Ydb::StatusIds::SUCCESS) {
                Ydb::StatusIds::StatusCode errorCode;
                switch (errorsInjected % 3) {
                    case 0: errorCode = Ydb::StatusIds::OVERLOADED; break;
                    case 1: errorCode = Ydb::StatusIds::INTERNAL_ERROR; break;
                    default: errorCode = Ydb::StatusIds::NOT_FOUND; break;
                }
                if (errorsInjected < errorsToInject) {
                    Cerr << "Injecting " << Ydb::StatusIds::StatusCode_Name(errorCode)
                         << " for ReadId=" << msg->Record.GetReadId() << Endl;
                    msg->Record.MutableStatus()->SetCode(errorCode);
                    msg->Record.ClearArrowBatch();
                    msg->Record.ClearCellVec();
                    msg->Record.SetRowCount(0);
                    msg->Record.SetFinished(false);
                    errorsInjected++;
                }
            }
        }
        return TTestActorRuntimeBase::EEventAction::PROCESS;
    };
    runtime.SetObserverFunc(observer);

    const TString query = R"sql(
        SELECT Key, Text, FulltextScore(Text, "cats") as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
        WHERE FulltextScore(Text, "cats") > 0
        ORDER BY Relevance DESC
        LIMIT 10
    )sql";
    auto result = kikimr.RunCall([&]() {
        return db.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
    });

    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT(resultSet.RowsCount() == 3);

    UNIT_ASSERT(errorsInjected > 0);
    Cerr << "Test completed successfully, errors injected: " << errorsInjected << Endl;

    // Replacing the last read on a shard must not reset its retry budget.
    errorsInjected = 0;
    errorsToInject = static_cast<int>(MaxShardRetries() + 2);
    auto exhausted = kikimr.RunCall([&]() {
        return db.ExecuteQuery(query, NYdb::NQuery::TTxControl::BeginTx().CommitTx(), NoRetryExecuteQuerySettings()).ExtractValueSync();
    });
    UNIT_ASSERT_VALUES_UNEQUAL(exhausted.GetStatus(), EStatus::SUCCESS);
    UNIT_ASSERT_C(exhausted.GetIssues().ToString().find("Max retries") != std::string::npos, exhausted.GetIssues().ToString());
}

Y_UNIT_TEST_TWIN(FullTextReadResultStatusAbort, BadRequest) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);

    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.SetDomainRoot(KikimrDefaultUtDomainRoot);
    settings.SetUseRealThreads(false);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

    TKikimrRunner kikimr(settings);
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.GetQueryClient();

    kikimr.RunCall([&]() { CreateTexts(db); return true; });
    kikimr.RunCall([&]() { UpsertTexts(db); return true; });
    kikimr.RunCall([&]() { AddIndex(db, "fulltext_relevance"); return true; });

    bool errorInjected = false;

    auto observer = [&](TAutoPtr<NActors::IEventHandle>& ev) -> TTestActorRuntimeBase::EEventAction {
        if (ev->GetTypeRewrite() == NKikimr::TEvDataShard::TEvReadResult::EventType) {
            auto* msg = ev->Get<NKikimr::TEvDataShard::TEvReadResult>();
            if (!errorInjected && msg->Record.GetStatus().GetCode() == Ydb::StatusIds::SUCCESS) {
                if (BadRequest) {
                    NDataShard::SetStatusError(msg->Record, Ydb::StatusIds::BAD_REQUEST, "Full-text read lost snapshot");
                } else {
                    msg->Record.MutableStatus()->SetCode(Ydb::StatusIds::BAD_SESSION);
                }
                msg->Record.ClearArrowBatch();
                msg->Record.ClearCellVec();
                msg->Record.SetRowCount(0);
                msg->Record.SetFinished(false);
                errorInjected = true;
            }
        }
        return TTestActorRuntimeBase::EEventAction::PROCESS;
    };
    runtime.SetObserverFunc(observer);

    auto result = kikimr.RunCall([&]() {
        TString query = R"sql(
            SELECT Key, Text, FulltextScore(Text, "cats") as Relevance FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "cats") > 0
            ORDER BY Relevance DESC
            LIMIT 10
        )sql";
        return db.ExecuteQuery(
            query,
            NYdb::NQuery::TTxControl::BeginTx().CommitTx(),
            NoRetryExecuteQuerySettings()).ExtractValueSync();
    });

    UNIT_ASSERT(errorInjected);
    const auto expected = BadRequest ? EStatus::BAD_REQUEST : EStatus::ABORTED;
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, result.GetIssues().ToString());
    if (BadRequest) {
        // Check the FullText wrapper to rule out an error injected into a different reader.
        UNIT_ASSERT_C(HasIssue(result.GetIssues(), NYql::TIssuesIds::KIKIMR_BAD_REQUEST, [](const auto& issue) {
            return issue.GetMessage().find("Read request failed while reading table") != std::string::npos;
        }), result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Full-text read lost snapshot");
    }
}

Y_UNIT_TEST_TWIN(FullTextReadResultStatusRetryL2, LimitRowsPerRequest) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);

    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.SetDomainRoot(KikimrDefaultUtDomainRoot);
    settings.SetUseRealThreads(false);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);

    if (LimitRowsPerRequest) {
        settings.AppConfig.MutableTableServiceConfig()->MutableIteratorReadQuotaSettings()->SetMaxRows(1);
        settings.AppConfig.MutableTableServiceConfig()->MutableIteratorReadQuotaSettings()->SetMaxBytes(1024);
    }

    Y_DEFER {
        SetDefaultIteratorQuotaSettings(32767, 5_MB);
    };

    TKikimrRunner kikimr(settings);
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/Articles` (
                Key Uint64,
                Text String,
                PRIMARY KEY (Key)
            );
        )sql";
        auto result = kikimr.RunCall([&] { return db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync(); });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Articles` (Key, Text) VALUES
                (1,  "the quick brown fox"),
                (2,  "the lazy dog sleeps"),
                (3,  "the cat sat on the mat"),
                (4,  "the rain in spain"),
                (5,  "the sun is shining"),
                (6,  "the moon is bright"),
                (7,  "the stars are beautiful"),
                (8,  "the world is vast"),
                (9,  "the ocean is deep"),
                (10, "the mountain is tall"),
                (11, "the river flows fast"),
                (12, "the forest is dense"),
                (13, "quantum computing is revolutionary and fast developing"),
                (14, "the quantum realm is fascinating"),
                (15, "the sky is blue")
        )sql";
        auto result = kikimr.RunCall([&]{ return db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync(); });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            ALTER TABLE `/Root/Articles` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_relevance
                ON (Text)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        )sql";
        auto result = kikimr.RunCall([&] { return db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync(); });
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    int errorsInjected = 0;

    auto observer = [&](TAutoPtr<NActors::IEventHandle>& ev) -> TTestActorRuntimeBase::EEventAction {
        if (ev->GetTypeRewrite() == NKikimr::TEvDataShard::TEvReadResult::EventType) {
            auto* msg = ev->Get<NKikimr::TEvDataShard::TEvReadResult>();
            if (msg->Record.GetStatus().GetCode() == Ydb::StatusIds::SUCCESS) {
                Ydb::StatusIds::StatusCode errorCode;
                switch (errorsInjected % 3) {
                    case 0: errorCode = Ydb::StatusIds::OVERLOADED; break;
                    case 1: errorCode = Ydb::StatusIds::INTERNAL_ERROR; break;
                    default: errorCode = Ydb::StatusIds::NOT_FOUND; break;
                }
                if (errorsInjected < 6) {
                    Cerr << "Injecting " << Ydb::StatusIds::StatusCode_Name(errorCode)
                         << " for ReadId=" << msg->Record.GetReadId() << Endl;
                    msg->Record.MutableStatus()->SetCode(errorCode);
                    msg->Record.ClearArrowBatch();
                    msg->Record.ClearCellVec();
                    msg->Record.SetRowCount(0);
                    msg->Record.SetFinished(false);
                    errorsInjected++;
                }
            }
        }
        return TTestActorRuntimeBase::EEventAction::PROCESS;
    };
    runtime.SetObserverFunc(observer);

    {
        auto stats = DoValidateRelevanceSingleQuery(kikimr, db, R"sql(
            SELECT Key, FulltextScore(Text, "the quantum") as Relevance
            FROM `/Root/Articles` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "the quantum") > 0
            ORDER BY Relevance DESC
            LIMIT 100
        )sql", { { 14, 0.841570 } });
    }

    UNIT_ASSERT(errorsInjected > 0);
    Cerr << "L2 test completed successfully, errors injected: " << errorsInjected << Endl;

    errorsInjected = 0;

    {
        auto stats = DoValidateRelevanceSingleQuery(kikimr, db, R"sql(
            SELECT Key, FulltextScore(Text, "the fast river") as Relevance
            FROM `/Root/Articles` VIEW `fulltext_idx`
            WHERE FulltextScore(Text, "the fast river") > 0
            ORDER BY Relevance DESC
            LIMIT 100
        )sql", { {11, 2.040364 } });
    }

    UNIT_ASSERT(errorsInjected > 0);
    Cerr << "L2 three-word test completed, errors injected: " << errorsInjected << Endl;
}

Y_UNIT_TEST(ExplainHybridFulltextVectorQuery) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    TKikimrRunner kikimr(settings);

    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/test_table` (
                `id` Uint64,
                `col_a` Utf8,
                `col_b` Utf8,
                `col_c` Utf8,
                `col_d` Utf8,
                `body` Utf8,
                `embedding` String,
                `meta` JsonDocument,
                INDEX `ft_idx` GLOBAL USING fulltext_relevance
                    ON (`body`)
                    WITH (tokenizer = standard, language = russian, use_filter_lowercase = TRUE, use_filter_snowball = TRUE),
                INDEX `vec_idx` GLOBAL USING vector_kmeans_tree
                    ON (`embedding`)
                    WITH (distance = cosine, vector_type = 'float', vector_dimension = 256, clusters = 300, levels = 2),
                PRIMARY KEY (`id`)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    TString hybridQuery = R"sql(
        $K = 10;
        $KVec = 50;
        $KFt  = 50;
        $Bm25Boost = 0.20;
        $QueryText = "hello world";

        $TargetEmbedding = (
            SELECT embedding
            FROM `/Root/test_table`
            WHERE id = 42
            LIMIT 1
        );

        $VecTop = (
            SELECT id, Knn::CosineDistance(embedding, $TargetEmbedding) AS cosine
            FROM `/Root/test_table` VIEW vec_idx
            ORDER BY cosine
            LIMIT $KVec
        );

        $FtTop = (
            SELECT
                id,
                FullTextScore(body, $QueryText, "And" as Mode) AS bm25
            FROM `/Root/test_table` VIEW ft_idx
            WHERE FullTextScore(body, $QueryText, "And" as Mode) > 0
            ORDER BY bm25 DESC
            LIMIT $KFt
        );

        $Merged = (
            SELECT
                id,
                COALESCE(MAX(cosine), 0.0) AS cosine,
                COALESCE(MAX(bm25), 0.0) AS bm25
            FROM (
                SELECT id, cosine, CAST(NULL AS Double) AS bm25 FROM $VecTop
                UNION ALL
                SELECT id, CAST(NULL AS Double) AS cosine, bm25 FROM $FtTop
            )
            GROUP BY id
        );

        SELECT
            a.id,
            a.body,
            m.bm25 AS bm25,
            (m.cosine - $Bm25Boost * m.bm25 / 10) AS score
        FROM $Merged AS m
        JOIN `/Root/test_table` AS a USING (id)
        ORDER BY score
        LIMIT $K;
    )sql";

    auto explainSettings = NYdb::NQuery::TExecuteQuerySettings()
        .ExecMode(NYdb::NQuery::EExecMode::Explain);

    auto result = db.ExecuteQuery(hybridQuery, NYdb::NQuery::TTxControl::NoTx(), explainSettings).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    UNIT_ASSERT(result.GetStats());
    auto planOpt = result.GetStats()->GetPlan();
    UNIT_ASSERT(planOpt.has_value());
    Cerr << *planOpt << Endl;

    NJson::TJsonValue plan;
    NJson::ReadJsonTree(*planOpt, &plan, true);

    auto readFullTextIndex = FindPlanNodeByKv(plan, "Name", "ReadFullTextIndex");
    UNIT_ASSERT_C(readFullTextIndex.IsDefined(), "ReadFullTextIndex node not found in plan");

    auto itemsLimit = FindPlanNodeByKv(readFullTextIndex, "ItemsLimit", "\"50\"");
    UNIT_ASSERT_C(itemsLimit.IsDefined(), "Pushed limit (ItemsLimit) not found on ReadFullTextIndex node");
}

// __ydb_row_id opt-in: tests for fulltext search over a table with non-integer PK,
// using a __ydb_row_id Uint64 NOT NULL column plus a unique secondary index on __ydb_row_id.
// The runtime actor must resolve __ydb_row_id -> PK via the unique index before reading the main table.

namespace {

TKikimrRunner KikimrRowIdOptIn() {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableCompactFulltextIndex(false);
    featureFlags.SetEnableUniqConstraint(true);
    // EnableAddUniqueIndex gates `ALTER TABLE ADD INDEX ... GLOBAL UNIQUE`. The unique index over
    // __ydb_row_id is added after the table exists, so this flag must be on.
    featureFlags.SetEnableAddUniqueIndex(true);
    // Gates using __ydb_row_id as doc_id for fulltext indexes over a non-integer PK.
    featureFlags.SetEnableFulltextIndexRowId(true);
    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.AppConfig.MutableTableServiceConfig()
        ->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    return TKikimrRunner(settings);
}

TKikimrRunner KikimrRowIdOptInCompact() {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableCompactFulltextIndex(true);
    featureFlags.SetEnableUniqConstraint(true);
    featureFlags.SetEnableAddUniqueIndex(true);
    featureFlags.SetEnableFulltextIndexRowId(true);
    auto settings = TKikimrSettings().SetFeatureFlags(featureFlags);
    settings.AppConfig.MutableTableServiceConfig()
        ->SetBackportMode(NKikimrConfig::TTableServiceConfig_EBackportMode_All);
    return TKikimrRunner(settings);
}

void CreateRowIdTable(NQuery::TQueryClient& db) {
    TString query = R"sql(
        CREATE TABLE `/Root/RowIdTexts` (
            Pk Utf8 NOT NULL,
            Text Utf8,
            Data Utf8,
            __ydb_row_id Uint64 NOT NULL,
            PRIMARY KEY (Pk)
        );
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

void AddUniqueRowIdIndex(NQuery::TQueryClient& db) {
    TString query = R"sql(
        ALTER TABLE `/Root/RowIdTexts` ADD INDEX uniq_rowid GLOBAL UNIQUE ON (__ydb_row_id);
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

// __ydb_row_id is generated by YDB and must never be written by the user, so the data
// is seeded without it. The caller must create the fulltext index first so the
// _seq___ydb_row_id sequence is provisioned before these rows are inserted.
void UpsertRowIdData(NQuery::TQueryClient& db) {
    TString query = R"sql(
        UPSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
            ("pk-100"u, "cats love cats"u,         "cats data"u),
            ("pk-200"u, "dogs chase small cats"u,  "dogs data"u),
            ("pk-300"u, "foxes love dogs"u,        "foxes data"u),
            ("pk-400"u, "small birds"u,            "birds data"u);
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

void AddFulltextIndexPlain(NQuery::TQueryClient& db) {
    TString query = R"sql(
        ALTER TABLE `/Root/RowIdTexts` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_plain
            ON (Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

void AddFulltextIndexRelevance(NQuery::TQueryClient& db) {
    TString query = R"sql(
        ALTER TABLE `/Root/RowIdTexts` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_relevance
            ON (Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
}

} // anonymous namespace

Y_UNIT_TEST(SelectWithFulltextMatch_RowIdOptIn_Plain) {
    // End-to-end: a table keyed by string PK plus __ydb_row_id Uint64 NOT NULL and a unique secondary
    // index on __ydb_row_id must support fulltext search. The runtime must resolve __ydb_row_id -> PK before
    // reading the main table and surface the original PK + text to the caller.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);
    UpsertRowIdData(db);

    // Query exactly one term that matches three rows (100, 200, 300) and not the fourth (400).
    TString query = R"sql(
        SELECT Pk, Text FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
        WHERE FulltextMatch(Text, "cats")
        ORDER BY Pk;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);

    NYdb::TResultSetParser parser(resultSet);
    THashSet<TString> seenPks;
    while (parser.TryNextRow()) {
        // Pk is Utf8 NOT NULL — Primitive, not Optional.
        seenPks.emplace(TString{parser.ColumnParser("Pk").GetUtf8()});
    }
    UNIT_ASSERT(seenPks.contains("pk-100"));
    UNIT_ASSERT(seenPks.contains("pk-200"));
    UNIT_ASSERT(!seenPks.contains("pk-300"));
    UNIT_ASSERT(!seenPks.contains("pk-400"));
}

// Regression: in rowid mode the cached fulltext plan also pins the schema version of the
// unique secondary index impl table used to resolve __ydb_row_id -> PK. That table is not
// part of the fulltext index's own impl tables, so registering only Table + IndexTables in
// TKqpQueryState::FillTables left it out of the cached-plan version check: bumping its
// schema version alone (e.g. an ALTER of uniq_rowid/indexImplTable) kept replaying the
// stale plan, whose reads the datashard rejects with SCHEME_ERROR.
Y_UNIT_TEST(SelectAfterUniqueIndexImplTableSchemaVersionBump) {
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);
    UpsertRowIdData(db);

    const auto querySettings = NYdb::NQuery::TExecuteQuerySettings().ClientTimeout(TDuration::Seconds(30));
    const TString sql = R"sql(
        SELECT Pk, Text FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
        WHERE FulltextMatch(Text, "cats")
        ORDER BY Pk;
    )sql";

    // 1. Execute once to populate the compile cache; the plan now pins the current
    //    uniq_rowid/indexImplTable schema version.
    TString expected;
    {
        auto result = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        expected = NYdb::FormatResultSetYson(result.GetResultSet(0));
        UNIT_ASSERT_STRING_CONTAINS(expected, "pk-100"); // sanity: the query actually matched rows
    }

    // 2. Bump ONLY the unique index impl table's schema version, leaving the main table and
    //    the fulltext index impl tables untouched.
    {
        Tests::TClient& client = kikimr.GetTestClient();
        const TString scheme = R"(
            Name: "indexImplTable"
            PartitionConfig {
                PartitioningPolicy {
                    MinPartitionsCount: 1
                    SizeToSplit: 100500
                }
            }
        )";
        auto result = client.AlterTable("/Root/RowIdTexts/uniq_rowid", scheme, {});
        UNIT_ASSERT_VALUES_EQUAL_C(result->Record.GetStatus(), NMsgBusProxy::MSTATUS_OK,
            result->Record.ShortDebugString());
    }

    // 3. Re-execute the same query. It hits the compile cache; with the unique impl table in
    //    the version-check set the skew is detected, the query recompiles transparently and
    //    returns the same rows.
    {
        auto result = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(), querySettings).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson(expected, NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextMatch_RowIdOptIn_CompactAutoProvision) {
    // Custom-PK table with NO pre-created __ydb_row_id infrastructure: building a compact fulltext
    // index must auto-provision the __ydb_row_id column + unique index, then build + serve in rowid mode.
    auto kikimr = KikimrRowIdOptInCompact();
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/RowIdTexts` (
                Pk Utf8 NOT NULL,
                Text Utf8,
                Data Utf8,
                PRIMARY KEY (Pk)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            UPSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
                ("pk-100"u, "cats love cats"u,         "cats data"u),
                ("pk-200"u, "dogs chase small cats"u,  "dogs data"u),
                ("pk-300"u, "foxes love dogs"u,        "foxes data"u),
                ("pk-400"u, "small birds"u,            "birds data"u);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    AddFulltextIndexPlain(db); // compact + auto-provisions __ydb_row_id and uniq__ydb_row_id

    TString query = R"sql(
        SELECT Pk FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
        WHERE FulltextMatch(Text, "cats")
        ORDER BY Pk;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
    NYdb::TResultSetParser parser(resultSet);
    THashSet<TString> seenPks;
    while (parser.TryNextRow()) {
        seenPks.emplace(TString{parser.ColumnParser("Pk").GetUtf8()});
    }
    UNIT_ASSERT(seenPks.contains("pk-100"));
    UNIT_ASSERT(seenPks.contains("pk-200"));
}

Y_UNIT_TEST(SelectWithFulltextMatch_RowIdOptIn_CompactStringPk) {
    // Compact rowid mode over a String (non-Utf8) primary key: the unique-index resolve must round-trip
    // the seq -> __ydb_row_id -> String PK correctly.
    auto kikimr = KikimrRowIdOptInCompact();
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/RowIdTexts` (
                Pk String NOT NULL,
                Text Utf8,
                Data Utf8,
                PRIMARY KEY (Pk)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            UPSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
                ("pk-100", "cats love cats"u,        "cats data"u),
                ("pk-200", "dogs chase small cats"u, "dogs data"u),
                ("pk-300", "foxes love dogs"u,       "foxes data"u),
                ("pk-400", "small birds"u,           "birds data"u);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    AddFulltextIndexPlain(db); // compact + auto-provisions __ydb_row_id and uniq__ydb_row_id

    TString query = R"sql(
        SELECT Pk FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
        WHERE FulltextMatch(Text, "cats")
        ORDER BY Pk;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
    NYdb::TResultSetParser parser(resultSet);
    THashSet<TString> seenPks;
    while (parser.TryNextRow()) {
        seenPks.emplace(TString{parser.ColumnParser("Pk").GetString()});
    }
    UNIT_ASSERT(seenPks.contains("pk-100"));
    UNIT_ASSERT(seenPks.contains("pk-200"));
}

Y_UNIT_TEST(SelectWithFulltextMatch_RowIdOptIn_CompactCompositePk) {
    // Compact rowid mode over a composite (Uint64, Utf8) primary key: the unique-index resolve must
    // return all PK cells, so the reconstructed row_id has to map back to the full composite key.
    auto kikimr = KikimrRowIdOptInCompact();
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/RowIdTexts` (
                Region Uint64 NOT NULL,
                Id Utf8 NOT NULL,
                Text Utf8,
                Data Utf8,
                PRIMARY KEY (Region, Id)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            UPSERT INTO `/Root/RowIdTexts` (Region, Id, Text, Data) VALUES
                (1u, "a"u, "cats love cats"u,        "cats data"u),
                (1u, "b"u, "dogs chase small cats"u, "dogs data"u),
                (2u, "c"u, "foxes love dogs"u,       "foxes data"u),
                (2u, "d"u, "small birds"u,           "birds data"u);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    AddFulltextIndexPlain(db); // compact + auto-provisions __ydb_row_id and uniq__ydb_row_id

    TString query = R"sql(
        SELECT Region, Id FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
        WHERE FulltextMatch(Text, "cats")
        ORDER BY Region, Id;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
    NYdb::TResultSetParser parser(resultSet);
    THashSet<TString> seenKeys;
    while (parser.TryNextRow()) {
        seenKeys.emplace(TStringBuilder() << parser.ColumnParser("Region").GetUint64()
            << "/" << TString{parser.ColumnParser("Id").GetUtf8()});
    }
    UNIT_ASSERT(seenKeys.contains("1/a"));
    UNIT_ASSERT(seenKeys.contains("1/b"));
}

Y_UNIT_TEST(SelectWithFulltextMatch_RowIdOptIn_CoverColumn) {
    // A projection of a COVER column returns the expected rows in row-ID mode.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);

    {
        TString query = R"sql(
            ALTER TABLE `/Root/RowIdTexts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (Text) COVER (Data)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    UpsertRowIdData(db);

    // This checks result correctness, not whether document or row-ID lookups are skipped.
    TString query = R"sql(
        SELECT Data FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
        WHERE FulltextMatch(Text, "cats")
        ORDER BY Data;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
}

Y_UNIT_TEST(SelectWithFulltextRelevance_RowIdOptIn_TopK) {
    // Relevance variant with ORDER BY score LIMIT N must work over __ydb_row_id opt-in. Once the TopK
    // is selected the runtime resolves __ydb_row_id -> PK only for the final N rows.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexRelevance(db);
    UpsertRowIdData(db);

    TString query = R"sql(
        SELECT Pk, Text, FulltextScore(Text, "cats") as Relevance
        FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
        WHERE FulltextScore(Text, "cats") > 0
        ORDER BY Relevance DESC
        LIMIT 5;
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);

    NYdb::TResultSetParser parser(resultSet);
    double prev = std::numeric_limits<double>::infinity();
    while (parser.TryNextRow()) {
        double rel = parser.ColumnParser("Relevance").GetDouble();
        UNIT_ASSERT_C(rel <= prev + 1e-9, "Relevance must be descending");
        prev = rel;
        // Pk is Utf8 NOT NULL — Primitive, not Optional.
        TString pk{parser.ColumnParser("Pk").GetUtf8()};
        UNIT_ASSERT_C(pk.StartsWith("pk-"), "Resolved PK must look like a main-table PK");
    }
}

Y_UNIT_TEST(InsertWithFulltextRowIdSequenceBitReversed) {
    // When __ydb_row_id is fed from the auto-bound sequence on a table with a fulltext UseRowIdAsDocId
    // index, the sequencer actor must bit-reverse the monotonic sequence value before placing it
    // in the row. This keeps consecutive INSERTs from concentrating on the same posting impl-shard.
    // We verify the salting by inserting a few rows without specifying __ydb_row_id and asserting that
    // adjacent rows do not get adjacent __ydb_row_id values (the hallmark of bit-reversal).
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);

    {
        TString query = R"sql(
            INSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
                ("pk-a"u, "alpha alpha"u, "data a"u),
                ("pk-b"u, "beta beta"u,   "data b"u),
                ("pk-c"u, "gamma gamma"u, "data c"u),
                ("pk-d"u, "delta delta"u, "data d"u);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            SELECT Pk, __ydb_row_id FROM `/Root/RowIdTexts` ORDER BY Pk;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);

        NYdb::TResultSetParser parser(resultSet);
        TVector<ui64> rowIds;
        while (parser.TryNextRow()) {
            rowIds.push_back(parser.ColumnParser("__ydb_row_id").GetUint64());
        }
        for (size_t i = 0; i < rowIds.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(rowIds[i],
                NKikimr::NTableIndex::NFulltext::RowIdFromSeq(i + 1),
                "Expected bit-reversed __ydb_row_id for seq " << (i + 1) << ", got " << rowIds[i]);
        }
    }

    {
        // The smallest primary key must win even though its posting comes last.
        TString query = R"sql(
            SELECT Pk FROM `/Root/RowIdTexts` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "alpha beta", "Or" AS DefaultOperator)
            ORDER BY Pk LIMIT 1;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);
        NYdb::TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(TString{parser.ColumnParser("Pk").GetUtf8()}, "pk-a");
    }
}

Y_UNIT_TEST(InsertWithFulltextRowIdSequenceBitReversedCompact) {
    // Same as InsertWithFulltextRowIdSequenceBitReversed, but with the compact fulltext index
    // (EIndexTypeGlobalFulltextCompact). __ydb_row_id must be bit-reversed regardless of index kind.
    auto kikimr = KikimrRowIdOptInCompact();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);

    {
        TString query = R"sql(
            INSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
                ("pk-a"u, "alpha alpha"u, "data a"u),
                ("pk-b"u, "beta beta"u,   "data b"u),
                ("pk-c"u, "gamma gamma"u, "data c"u),
                ("pk-d"u, "delta delta"u, "data d"u);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            SELECT Pk, __ydb_row_id FROM `/Root/RowIdTexts` ORDER BY Pk;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);

        NYdb::TResultSetParser parser(resultSet);
        TVector<ui64> rowIds;
        while (parser.TryNextRow()) {
            rowIds.push_back(parser.ColumnParser("__ydb_row_id").GetUint64());
        }
        for (size_t i = 0; i < rowIds.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(rowIds[i],
                NKikimr::NTableIndex::NFulltext::RowIdFromSeq(i + 1),
                "Expected bit-reversed __ydb_row_id for seq " << (i + 1) << ", got " << rowIds[i]);
        }
    }
}

Y_UNIT_TEST(InsertWithFulltextRowIdSequenceBitReversedAfterDropIndex) {
    // __ydb_row_id is generated as bit-reversed by column name, even when the table has no
    // fulltext/JSON index anymore (e.g. after the index was dropped or its build was cancelled).
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);

    auto exec = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    };

    exec(R"sql(
        INSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
            ("pk-a"u, "alpha alpha"u, "data a"u),
            ("pk-b"u, "beta beta"u,   "data b"u);
    )sql");

    exec(R"sql(
        ALTER TABLE `/Root/RowIdTexts` DROP INDEX `fulltext_idx`;
    )sql");

    exec(R"sql(
        INSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
            ("pk-c"u, "gamma gamma"u, "data c"u),
            ("pk-d"u, "delta delta"u, "data d"u);
    )sql");

    auto result = db.ExecuteQuery(R"sql(
        SELECT Pk, __ydb_row_id FROM `/Root/RowIdTexts` ORDER BY Pk;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

    auto resultSet = result.GetResultSet(0);
    UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);

    NYdb::TResultSetParser parser(resultSet);
    TVector<ui64> rowIds;
    while (parser.TryNextRow()) {
        rowIds.push_back(parser.ColumnParser("__ydb_row_id").GetUint64());
    }
    for (size_t i = 0; i < rowIds.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL_C(rowIds[i],
            NKikimr::NTableIndex::NFulltext::RowIdFromSeq(i + 1),
            "Expected bit-reversed __ydb_row_id for seq " << (i + 1) << ", got " << rowIds[i]);
    }
}

Y_UNIT_TEST(WriteExplicitRowIdRejected) {
    // __ydb_row_id is generated by YDB only. Any DML that names it explicitly must be rejected
    // up-front (INSERT / UPSERT / REPLACE / UPDATE), so its value can never be user-controlled.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);

    auto assertRejected = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            "Column __ydb_row_id is generated server-side and cannot be set explicitly");
    };

    assertRejected(R"sql( INSERT INTO `/Root/RowIdTexts` (Pk, Text, __ydb_row_id) VALUES ("pk-a"u, "cats"u, 100); )sql");
    assertRejected(R"sql( UPSERT INTO `/Root/RowIdTexts` (Pk, Text, __ydb_row_id) VALUES ("pk-a"u, "cats"u, 100); )sql");
    assertRejected(R"sql( REPLACE INTO `/Root/RowIdTexts` (Pk, Text, __ydb_row_id) VALUES ("pk-a"u, "cats"u, 100); )sql");

    // Seed a row legitimately (no __ydb_row_id), then try to set the generated column through both
    // UPDATE forms: SET ... WHERE (KiUpdateTable) and ON (cols) VALUES (KiWriteTable / UpdateOn).
    UpsertRowIdData(db);
    assertRejected(R"sql( UPDATE `/Root/RowIdTexts` SET __ydb_row_id = 100 WHERE Pk = "pk-100"u; )sql");
    assertRejected(R"sql( UPDATE `/Root/RowIdTexts` ON (Pk, __ydb_row_id) VALUES ("pk-100"u, 100); )sql");
}

Y_UNIT_TEST(RowIdHiddenFromSelectStarButExplicitlySelectable) {
    // __ydb_row_id is a system column: SELECT * must not surface it, but selecting it by name must
    // still work (and return the stored values).
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);
    UpsertRowIdData(db);

    {
        // SELECT * must expose only the user-visible columns, never __ydb_row_id.
        auto result = db.ExecuteQuery(
            "SELECT * FROM `/Root/RowIdTexts` ORDER BY Pk;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        const auto& columns = resultSet.GetColumnsMeta();
        for (const auto& col : columns) {
            UNIT_ASSERT_C(col.Name != "__ydb_row_id",
                "SELECT * leaked the __ydb_row_id system column");
        }
        // Only the three user columns must be present.
        UNIT_ASSERT_VALUES_EQUAL(columns.size(), 3);
    }

    {
        // Explicitly naming the system column must keep working and return the stored values.
        auto result = db.ExecuteQuery(
            "SELECT Pk, __ydb_row_id FROM `/Root/RowIdTexts` ORDER BY __ydb_row_id;",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);
        NYdb::TResultSetParser parser(resultSet);
        // __ydb_row_id is system-generated (sequence + bit-reversal), so the exact value is
        // opaque; just assert each row carries a distinct, non-zero generated id.
        THashSet<ui64> seen;
        while (parser.TryNextRow()) {
            ui64 rowId = parser.ColumnParser("__ydb_row_id").GetUint64();
            UNIT_ASSERT_C(rowId != 0, "system-generated __ydb_row_id must be non-zero");
            UNIT_ASSERT_C(seen.insert(rowId).second, "system-generated __ydb_row_id must be unique");
        }
    }
}

Y_UNIT_TEST(AlterTableAddRowIdAutoBindsSequence) {
    // ALTER TABLE t ADD COLUMN __ydb_row_id Uint64 NOT NULL on a table without a sequence default
    // must be accepted: schemeshard creates a sequence, the column-build scan backfills every
    // existing row from that sequence, and each value is bit-reversed for hot-shard mitigation.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/Articles` (
                Pk Utf8 NOT NULL,
                Text Utf8,
                PRIMARY KEY (Pk)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Articles` (Pk, Text) VALUES
                ("pk-a"u, "alpha alpha"u),
                ("pk-b"u, "beta beta"u),
                ("pk-c"u, "gamma gamma"u),
                ("pk-d"u, "delta delta"u);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        // Without an explicit DEFAULT this would normally fail with "Cannot add not null column
        // without default value". The autobind for __ydb_row_id Uint64 NOT NULL must accept it.
        TString query = R"sql(
            ALTER TABLE `/Root/Articles` ADD COLUMN __ydb_row_id Uint64 NOT NULL;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            SELECT Pk, __ydb_row_id FROM `/Root/Articles` ORDER BY Pk;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());

        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 4);

        NYdb::TResultSetParser parser(resultSet);
        TVector<ui64> rowIds;
        while (parser.TryNextRow()) {
            rowIds.push_back(parser.ColumnParser("__ydb_row_id").GetUint64());
        }
        // Bit-reversal of small monotonic counter values produces values dominated by the high
        // bits — plain 1,2,3,4 would all land below 1<<60, the salted versions land above it.
        for (ui64 v : rowIds) {
            UNIT_ASSERT_C(v > (ui64{1} << 60),
                "Backfilled __ydb_row_id must be bit-reversed; saw raw value " << v);
        }
        std::sort(rowIds.begin(), rowIds.end());
        for (size_t i = 1; i < rowIds.size(); ++i) {
            UNIT_ASSERT_C(rowIds[i] != rowIds[i - 1],
                "Backfilled __ydb_row_id values must be unique across rows");
        }
    }

    {
        // The unique index + fulltext index over the now-populated __ydb_row_id column must work.
        TString query = R"sql(
            ALTER TABLE `/Root/Articles` ADD INDEX uniq_rowid GLOBAL UNIQUE ON (__ydb_row_id);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            ALTER TABLE `/Root/Articles` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (Text)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            SELECT Pk FROM `/Root/Articles` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "alpha")
            ORDER BY Pk;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);
        NYdb::TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(TString{parser.ColumnParser("Pk").GetUtf8()}, "pk-a");
    }
}

Y_UNIT_TEST(AddFulltextIndexAutoProvisionsRowId) {
    // End-to-end: adding a fulltext index to a table with a custom (Utf8) PK and NO __ydb_row_id column /
    // unique index must auto-provision both transparently, backfill existing rows, and serve search.
    // A second fulltext index must reuse the same __ydb_row_id + unique index.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/AutoTexts` (
                Pk Utf8 NOT NULL,
                Text Utf8,
                Data Utf8,
                PRIMARY KEY (Pk)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            UPSERT INTO `/Root/AutoTexts` (Pk, Text, Data) VALUES
                ("pk-100"u, "cats love cats"u,        "cats data"u),
                ("pk-200"u, "dogs chase small cats"u, "dogs data"u),
                ("pk-300"u, "foxes love dogs"u,       "foxes data"u),
                ("pk-400"u, "small birds"u,           "birds data"u);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        // No manual __ydb_row_id column / unique index - this single statement auto-provisions both.
        TString query = R"sql(
            ALTER TABLE `/Root/AutoTexts` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (Text)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        // Backfilled rows are searchable and resolve back to their original PK.
        TString query = R"sql(
            SELECT Pk FROM `/Root/AutoTexts` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "cats")
            ORDER BY Pk;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 2);
        NYdb::TResultSetParser parser(resultSet);
        THashSet<TString> seenPks;
        while (parser.TryNextRow()) {
            seenPks.emplace(TString{parser.ColumnParser("Pk").GetUtf8()});
        }
        UNIT_ASSERT(seenPks.contains("pk-100"));
        UNIT_ASSERT(seenPks.contains("pk-200"));
    }
    {
        // A second fulltext index reuses the existing __ydb_row_id + unique index.
        TString query = R"sql(
            ALTER TABLE `/Root/AutoTexts` ADD INDEX fulltext_data_idx
                GLOBAL USING fulltext_plain
                ON (Data)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            SELECT Pk FROM `/Root/AutoTexts` VIEW `fulltext_data_idx`
            WHERE FulltextMatch(Data, "foxes")
            ORDER BY Pk;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        auto resultSet = result.GetResultSet(0);
        UNIT_ASSERT_VALUES_EQUAL(resultSet.RowsCount(), 1);
        NYdb::TResultSetParser parser(resultSet);
        UNIT_ASSERT(parser.TryNextRow());
        UNIT_ASSERT_VALUES_EQUAL(TString{parser.ColumnParser("Pk").GetUtf8()}, "pk-300");
    }
}

void UpdateFulltextPrefixFlag(TKikimrRunner& kikimr, bool enabled) {
    auto& runtime = *kikimr.GetTestServer().GetRuntime();
    const auto edge = runtime.AllocateEdgeActor();

    NKikimrConfig::TAppConfig config;
    auto* flags = config.MutableFeatureFlags();
    flags->SetEnableFulltextIndex(true);
    flags->SetEnableFulltextIndexPrefix(enabled);
    flags->SetEnableTableDatetime64(true);
    flags->SetEnableUuidAsPrimaryKey(true);
    config.MutableTableServiceConfig()->SetBackportMode(
        NKikimrConfig::TTableServiceConfig_EBackportMode_All);

    // FeatureFlagsConfigurator updates AppData before subscribers consume the same snapshot.
    runtime.GetAppData().UpdateRuntimeFlags(*flags);
    for (const auto& service : {
            MakeKqpProxyID(runtime.GetNodeId()),
            MakeKqpCompileServiceID(runtime.GetNodeId())}) {
        auto request = MakeHolder<NConsole::TEvConsole::TEvConfigNotificationRequest>();
        *request->Record.MutableConfig() = config;
        runtime.Send(service, edge, request.Release());
        auto response = runtime.GrabEdgeEvent<NConsole::TEvConsole::TEvConfigNotificationResponse>(
            edge, TDuration::Seconds(10));
        UNIT_ASSERT_C(response, "KQP service must acknowledge fulltext-prefix flag update");
    }

}

Y_UNIT_TEST_QUAD(SelectWithFulltextMatchPrefixed, Compact, KeyPart) {
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();

    { // Create table with a prefixed fulltext index ON (UserId, Text)
        TString query = Sprintf(R"sql(
            CREATE TABLE `/Root/Docs` (
                Key Uint64,
                UserId Uint64,
                Text Utf8,
                PRIMARY KEY (%s),
                INDEX fulltext_idx
                    GLOBAL USING fulltext_plain
                    ON (UserId, Text)
                    WITH (tokenizer=standard, use_filter_lowercase=true)
            );
        )sql", KeyPart ? "UserId, Key" : "Key");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    { // Same words appear across different users
        TString query = R"sql(
            UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
                (1, 100, "cats love to play"),
                (2, 100, "dogs love to run"),
                (3, 200, "cats love milk"),
                (4, 200, "birds love to fly")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    auto selectKeys = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    };

    { // user 100 sees only its own "cats" document, not user 200's
        CompareYson("[[[1u]]]", selectKeys(R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql"));
    }
    { // user 200 sees only its own "cats" document
        CompareYson("[[[3u]]]", selectKeys(R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql"));
    }
    { // "love" is isolated per prefix as well
        CompareYson("[[[1u]];[[2u]]]", selectKeys(R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextMatch(Text, "love") ORDER BY Key;
        )sql"));
        CompareYson("[[[3u]];[[4u]]]", selectKeys(R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextMatch(Text, "love") ORDER BY Key;
        )sql"));
    }

    { // prefix value passed as a parameter
        TString query = R"sql(
            DECLARE $uid AS Uint64;
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = $uid AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql";
        auto params = NYdb::TParamsBuilder().AddParam("$uid").Uint64(200).Build().Build();
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[3u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }

    { // missing equality on the prefix column => the index cannot be used
        TString query = R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "cats") ORDER BY Key;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::BAD_REQUEST, result.GetIssues().ToString());
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchPrefixedStructParameter) {
    auto kikimr = KikimrPrefix(false);
    auto db = kikimr.GetQueryClient();

    auto execute = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    };

    execute(R"sql(
        CREATE TABLE `/Root/Docs` (
            Key Uint64,
            UserId Uint64,
            Text Utf8,
            PRIMARY KEY (Key),
            INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (UserId, Text)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        );
    )sql");
    execute(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
            (1, 100, "cats love to play"),
            (2, 100, "dogs love to run"),
            (3, 200, "cats love milk");
    )sql");

    const auto params = NYdb::TParamsBuilder()
        .AddParam("$filter")
            .BeginStruct()
                .AddMember("A").Uint64(42)
                .AddMember("UserId").Uint64(200)
            .EndStruct()
            .Build()
        .Build();
    const auto result = db.ExecuteQuery(R"sql(
        DECLARE $filter AS Struct<A: Uint64, UserId: Uint64>;

        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = $filter.UserId AND FulltextMatch(Text, "cats")
        ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();

    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[[3u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
}

Y_UNIT_TEST(CreatePrefixedFulltextIndexDisabled) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndexPrefix(false);
    auto kikimr = Kikimr(std::move(featureFlags));
    auto db = kikimr.GetQueryClient();

    TString query = R"sql(
        CREATE TABLE `/Root/Docs` (
            Key Uint64,
            UserId Uint64,
            Text Utf8,
            PRIMARY KEY (Key),
            INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (UserId, Text)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        );
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(result.GetStatus() != EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Prefixed fulltext/json index support is disabled");
}

Y_UNIT_TEST(PrefixedIndexSurvivesRuntimeFlagToggle) {
    auto kikimr = KikimrPrefix(false);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    };
    exec(R"sql(
        CREATE TABLE `/Root/FlagDocs` (
            Key Uint64, UserId Uint64, Text Utf8, PRIMARY KEY (Key)
        );
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/FlagDocs` (Key, UserId, Text) VALUES
            (1, 10, "cats before toggle"),
            (3, 10, "cats delete me");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/FlagDocs` ADD INDEX idx_before
            GLOBAL USING fulltext_plain ON (UserId, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    UpdateFulltextPrefixFlag(kikimr, false);

    // The gate controls creation only. Existing reads, maintenance writes and DROP remain valid.
    exec(R"sql(
        SELECT Key FROM `/Root/FlagDocs` VIEW idx_before
        WHERE UserId = 10 AND FulltextMatch(Text, "cats") ORDER BY Key;
    )sql");
    exec(R"sql(
        INSERT INTO `/Root/FlagDocs` (Key, UserId, Text) VALUES (2, 10, "cats while disabled");
        UPDATE `/Root/FlagDocs` SET Text = "dogs after update" WHERE Key = 1;
        DELETE FROM `/Root/FlagDocs` WHERE Key = 3;
    )sql");
    {
        auto result = db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/FlagDocs` VIEW idx_before
            WHERE UserId = 10 AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[2u]]]", FormatResultSetYson(result.GetResultSet(0)));
    }
    {
        auto result = db.ExecuteQuery(R"sql(
            ALTER TABLE `/Root/FlagDocs` ADD INDEX idx_disabled
                GLOBAL USING fulltext_plain ON (UserId, Text)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(!result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(),
            "Prefixed fulltext/json index support is disabled");
    }
    exec(R"sql(ALTER TABLE `/Root/FlagDocs` DROP INDEX idx_before;)sql");

    UpdateFulltextPrefixFlag(kikimr, true);
    exec(R"sql(
        ALTER TABLE `/Root/FlagDocs` ADD INDEX idx_after
            GLOBAL USING fulltext_plain ON (UserId, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");
    auto result = db.ExecuteQuery(R"sql(
        SELECT Key FROM `/Root/FlagDocs` VIEW idx_after
        WHERE UserId = 10 AND FulltextMatch(Text, "cats") ORDER BY Key;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    CompareYson("[[[2u]]]", FormatResultSetYson(result.GetResultSet(0)));
}

Y_UNIT_TEST(CreatePrefixedFulltextIndexOnPrimaryKey) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableFulltextIndexPrefix(true);
    auto kikimr = Kikimr(std::move(featureFlags));
    auto db = kikimr.GetQueryClient();

    // A prefix column must not be a primary key (doc-id) column.
    TString query = R"sql(
        CREATE TABLE `/Root/Docs` (
            Key Uint64,
            Text Utf8,
            PRIMARY KEY (Key),
            INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (Key, Text)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        );
    )sql";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_C(result.GetStatus() != EStatus::SUCCESS, result.GetIssues().ToString());
    UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "index prefix must not contain all primary key columns");
}

Y_UNIT_TEST(SelectWithFulltextRelevancePrefixed) {
    auto kikimr = KikimrPrefix(true);
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/Docs` (
                Key Uint64,
                UserId Uint64,
                Text Utf8,
                PRIMARY KEY (Key)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = R"sql(
            UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
                (1, 100, "cats love to play"),
                (2, 100, "dogs love to run"),
                (3, 200, "cats love milk"),
                (4, 200, "birds love to fly")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    {
        TString query = Sprintf(R"sql(
            ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_relevance
                ON (UserId, Text)
                WITH (tokenizer=standard, use_filter_lowercase=true)
        )sql");
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    { // relevance query is isolated to the requested prefix
        TString query = R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextScore(Text, "cats") > 0
            ORDER BY Key;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[3u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST(SelectWithFulltextMatchMultiPrefixReversedOrder) {
    // Two prefix columns; the WHERE equality predicates are written in the opposite order to the
    // index key columns. The prefix cells must still be assembled in index order [Region, UserId],
    // otherwise the posting-table read key is wrong and matches are missed. Uses the relevance index
    // so the equality predicates are extracted from the lambda (in predicate traversal order), which
    // is exactly the path that needs the reorder.
    auto kikimr = KikimrPrefix(true);
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/Docs` (
                Key Uint64,
                Region Uint64,
                UserId Uint64,
                Text Utf8,
                PRIMARY KEY (Key),
                INDEX fulltext_idx
                    GLOBAL USING fulltext_relevance
                    ON (Region, UserId, Text)
                    WITH (tokenizer=standard, use_filter_lowercase=true)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            UPSERT INTO `/Root/Docs` (Key, Region, UserId, Text) VALUES
                (1, 10, 100, "cats love to play"),
                (2, 10, 200, "cats love milk"),
                (3, 20, 100, "cats hate water")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }

    auto selectKeys = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    };

    // Predicate order (UserId, Region) is reversed vs index order (Region, UserId).
    CompareYson("[[[1u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND Region = 10 AND FulltextScore(Text, "cats") > 0 ORDER BY Key;
    )sql"));
    // (Region=20, UserId=100) must be isolated from (Region=10, UserId=100).
    CompareYson("[[[3u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND Region = 20 AND FulltextScore(Text, "cats") > 0 ORDER BY Key;
    )sql"));
    // Same prefix, different doc.
    CompareYson("[[[2u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Region = 10 AND UserId = 200 AND FulltextScore(Text, "cats") > 0 ORDER BY Key;
    )sql"));
}

Y_UNIT_TEST(SelectWithFulltextMatchPrefixedBuild) {
    // Exercises the index-build scan path (ALTER ADD INDEX over populated data) with prefix columns.
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableFulltextIndexPrefix(true);
    auto kikimr = Kikimr(std::move(featureFlags));
    auto db = kikimr.GetQueryClient();

    {
        TString query = R"sql(
            CREATE TABLE `/Root/Docs` (
                Key Uint64,
                UserId Uint64,
                Text Utf8,
                PRIMARY KEY (Key)
            );
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
                (1, 100, "cats love to play"),
                (2, 100, "dogs love to run"),
                (3, 200, "cats love milk"),
                (4, 200, "birds love to fly")
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
                GLOBAL USING fulltext_plain
                ON (UserId, Text)
                WITH (tokenizer=standard, use_filter_lowercase=true);
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    }
    {
        TString query = R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[3u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
    {
        TString query = R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextMatch(Text, "love") ORDER BY Key;
        )sql";
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
        CompareYson("[[[1u]];[[2u]]]", NYdb::FormatResultSetYson(result.GetResultSet(0)));
    }
}

Y_UNIT_TEST_TWIN(SelectWithFulltextMatchPrefixedIncrementalInserts, Compact) {
    // Per-prefix isolation after build, then online write maintenance for a prefixed plain index:
    // rows added after the index exists are indexed under their own prefix, including a prefix value
    // that did not exist before. Compact indexes are build-only (no online writes), so the compact
    // twin runs the shared build+read part and skips the incremental-write part.
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    // Build via ALTER ADD INDEX so the same path covers both the plain and compact formats.
    exec(R"sql(
        CREATE TABLE `/Root/Docs` (Key Uint64, UserId Uint64, Text Utf8, PRIMARY KEY (Key));
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
            (1, 100, "cats love to play"),
            (2, 100, "dogs love to run"),
            (3, 200, "cats love milk");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_plain ON (UserId, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    // Baseline per-prefix isolation.
    CompareYson("[[[1u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[3u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));

    // Compact indexes have no online write maintenance; the incremental-write part is plain-only.
    if (Compact) {
        return;
    }

    // Incremental inserts: a new doc under an existing prefix (100), and a brand-new prefix (300).
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
            (4, 100, "cats sleep all day"),
            (5, 300, "cats can fly");
    )sql");

    // The new doc joins user 100's "cats" results...
    CompareYson("[[[1u]];[[4u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    // ...user 200 is untouched...
    CompareYson("[[[3u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    // ...and the new prefix is searchable in isolation.
    CompareYson("[[[5u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 300 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 300 AND FulltextMatch(Text, "dogs") ORDER BY Key;)sql"));
}

Y_UNIT_TEST_TWIN(SelectWithFulltextMatchPrefixedDeleteAndReplace, Compact) {
    // Online delete and overwrite maintenance for a prefixed plain index: removing a row and changing
    // a row's text must update the per-prefix posting (the prefix-aware delete-keys path). Compact is
    // build-only, so the compact twin runs the shared build+read part and skips the writes.
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    exec(R"sql(
        CREATE TABLE `/Root/Docs` (Key Uint64, UserId Uint64, Text Utf8, PRIMARY KEY (Key));
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
            (1, 100, "cats love to play"),
            (2, 100, "cats sleep all day"),
            (3, 200, "cats love milk");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_plain ON (UserId, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    CompareYson("[[[1u]];[[2u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));

    // Compact indexes have no online write maintenance; the delete/overwrite part is plain-only.
    if (Compact) {
        return;
    }

    // Delete one of user 100's docs; user 200 is unaffected.
    exec(R"sql(DELETE FROM `/Root/Docs` WHERE Key = 1;)sql");
    CompareYson("[[[2u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[3u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));

    // Overwrite the remaining user 100 doc with new text: its old tokens disappear, new ones appear.
    exec(R"sql(UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES (2, 100, "birds sing softly");)sql");
    CompareYson("[]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[2u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "birds") ORDER BY Key;)sql"));
    // User 200 still isolated and intact.
    CompareYson("[[[3u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
}

Y_UNIT_TEST_TWIN(SelectWithFulltextMatchPrefixedStringPrefixInt64DocId, Compact) {
    // Variable-width (Utf8) prefix column over an Int64 doc-id primary key. Fulltext indexes require
    // a single integer primary key, so "complex key" coverage here means a non-default doc-id type
    // (Int64) combined with a variable-length prefix cell, plus incremental inserts (plain only).
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectIds = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    exec(R"sql(
        CREATE TABLE `/Root/Docs` (Id Int64, Tenant Utf8, Text Utf8, PRIMARY KEY (Id));
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Id, Tenant, Text) VALUES
            (1, "red",  "cats love to play"),
            (2, "red",  "dogs love to run"),
            (3, "blue", "cats love milk"),
            (4, "red",  "cats can fly");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_plain ON (Tenant, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    // Variable-width prefix isolation across tenants (doc-id is Int64).
    CompareYson("[[[1]];[[4]]]", selectIds(R"sql(
        SELECT Id FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "red" AND FulltextMatch(Text, "cats") ORDER BY Id;)sql"));
    CompareYson("[[[3]]]", selectIds(R"sql(
        SELECT Id FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "blue" AND FulltextMatch(Text, "cats") ORDER BY Id;)sql"));
    CompareYson("[[[2]]]", selectIds(R"sql(
        SELECT Id FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "red" AND FulltextMatch(Text, "dogs") ORDER BY Id;)sql"));

    // Compact indexes have no online write maintenance; the incremental-write part is plain-only.
    if (Compact) {
        return;
    }

    // Incremental insert keeps the variable-width prefix grouping correct.
    exec(R"sql(UPSERT INTO `/Root/Docs` (Id, Tenant, Text) VALUES (5, "red", "cats sing");)sql");
    CompareYson("[[[1]];[[4]];[[5]]]", selectIds(R"sql(
        SELECT Id FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "red" AND FulltextMatch(Text, "cats") ORDER BY Id;)sql"));
}

Y_UNIT_TEST_TWIN(SelectWithFulltextMatchPrefixedMultiColumnTyped, Compact) {
    // Two prefix columns of mixed types (Utf8 + Uint64). Verifies positional serialization regardless
    // of predicate order, the missing-equality rejection, and (plain only) incremental inserts. The
    // compact twin also exercises the build/compaction pipeline grouping per (prefix..., token) with
    // more than one prefix cell.
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    exec(R"sql(
        CREATE TABLE `/Root/Docs` (Key Uint64, Tenant Utf8, UserId Uint64, Text Utf8, PRIMARY KEY (Key));
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, Tenant, UserId, Text) VALUES
            (1, "acme",   100, "cats love to play"),
            (2, "acme",   100, "dogs love to run"),
            (3, "acme",   200, "cats love milk"),
            (4, "globex", 100, "cats can fly"),
            (5, NULL,      100, "cats with no tenant");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_plain ON (Tenant, UserId, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    CompareYson("[[[1u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "acme" AND UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[3u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "acme" AND UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[4u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "globex" AND UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));

    // Predicate order must not matter (bindings are reordered to index key order).
    CompareYson("[[[1u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND Tenant = "acme" AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));

    // A prefix with all but one equality supplied cannot use the index.
    {
        auto r = db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE Tenant = "acme" AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::BAD_REQUEST, r.GetIssues().ToString());
    }

    // NULL is a valid stored prefix value, but IS NULL is not an equality binding supported by
    // explicit fulltext index access yet. Building the index must still tolerate the row and the
    // query must fail clearly instead of scanning an incorrectly bounded posting range.
    {
        auto r = db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE Tenant IS NULL AND UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::BAD_REQUEST, r.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(r.GetIssues().ToString(), "requires an equality predicate");
    }

    // Range predicates do not identify one prefix group and therefore cannot be used for a
    // prefixed fulltext lookup, even when all other prefix columns are fixed by equality.
    {
        auto r = db.ExecuteQuery(R"sql(
            SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE Tenant = "acme" AND UserId >= 100 AND FulltextMatch(Text, "cats") ORDER BY Key;
        )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::BAD_REQUEST, r.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(r.GetIssues().ToString(), "requires an equality predicate");
    }

    // Compact indexes have no online write maintenance; the incremental-write part is plain-only.
    if (Compact) {
        return;
    }

    // Incremental insert under an existing (Tenant, UserId) pair.
    exec(R"sql(UPSERT INTO `/Root/Docs` (Key, Tenant, UserId, Text)
                   VALUES (5, "acme", 100, "cats sing");)sql");
    CompareYson("[[[1u]];[[5u]]]", selectKeys(R"sql(
        SELECT Key FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "acme" AND UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
}

Y_UNIT_TEST_TWIN(SelectWithFulltextMatchPrefixedKeyTypeBoundaries, Compact) {
    // Prefix cells are serialized as part of the posting-table key. Exercise every broad key-type
    // family used by prefixed indexes, including values whose byte representation is easy to get
    // wrong (signed minima, unsigned maxima, empty/long strings and non-ASCII Utf8). The same
    // ALTER ADD INDEX build and equality lookup oracle is used for legacy and compact postings.
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();

    struct TCase {
        TString Name;
        TString Type;
        TVector<TString> Values;
    };

    const TString longValue(1024, 'x');
    const TVector<TCase> cases = {
        {"Int8", "Int8", {"CAST(\"-128\" AS Int8)", "CAST(\"127\" AS Int8)"}},
        {"Uint8", "Uint8", {"CAST(\"0\" AS Uint8)", "CAST(\"255\" AS Uint8)"}},
        {"Int16", "Int16", {"CAST(\"-32768\" AS Int16)", "CAST(\"32767\" AS Int16)"}},
        {"Uint16", "Uint16", {"CAST(\"0\" AS Uint16)", "CAST(\"65535\" AS Uint16)"}},
        {"Int32", "Int32", {"CAST(\"-2147483648\" AS Int32)", "CAST(\"2147483647\" AS Int32)"}},
        {"Int64", "Int64", {"CAST(\"-9223372036854775808\" AS Int64)", "CAST(\"9223372036854775807\" AS Int64)"}},
        {"Uint32", "Uint32", {"CAST(\"0\" AS Uint32)", "CAST(\"4294967295\" AS Uint32)"}},
        {"Uint64", "Uint64", {"CAST(\"0\" AS Uint64)", "CAST(\"18446744073709551615\" AS Uint64)"}},
        {"Bool", "Bool", {"false", "true"}},
        {"Date", "Date", {"Date(\"1970-01-01\")", "Date(\"2105-12-31\")"}},
        {"Datetime", "Datetime", {"Datetime(\"1970-01-01T00:00:00Z\")", "Datetime(\"2105-12-31T23:59:59Z\")"}},
        {"Timestamp", "Timestamp", {"Timestamp(\"1970-01-01T00:00:00.000000Z\")", "Timestamp(\"2105-12-31T23:59:59.999999Z\")"}},
        {"Interval", "Interval", {"Interval(\"P1D\")", "Interval(\"P365D\")"}},
        {"Date32", "Date32", {"Date32(\"-9999-01-01\")", "Date32(\"9999-12-31\")"}},
        {"Datetime64", "Datetime64", {"Datetime64(\"-9999-01-01T00:00:00Z\")", "Datetime64(\"9999-12-31T23:59:59Z\")"}},
        {"Timestamp64", "Timestamp64", {"Timestamp64(\"-9999-01-01T00:00:00.000000Z\")", "Timestamp64(\"9999-12-31T23:59:59.999999Z\")"}},
        {"Interval64", "Interval64", {"Interval64(\"P1D\")", "Interval64(\"P10000D\")"}},
        {"Utf8", "Utf8", {"Utf8(\"\")", "Utf8(\"Москва-日本-🙂\")", TStringBuilder() << "Utf8(\"" << longValue << "\")"}},
        {"String", "String", {"\"\"", "\"Москва-日本-🙂\"", TStringBuilder() << "\"" << longValue << "\""}},
        {"Decimal", "Decimal(22, 9)", {"CAST(\"-9999999999999.123456789\" AS Decimal(22, 9))", "CAST(\"9999999999999.123456789\" AS Decimal(22, 9))"}},
        {"DyNumber", "DyNumber", {"DyNumber(\"-1e100\")", "DyNumber(\"1e100\")"}},
        {"Uuid", "Uuid", {"Uuid(\"00000000-0000-0000-0000-000000000000\")", "Uuid(\"ffffffff-ffff-ffff-ffff-ffffffffffff\")"}},
    };

    auto exec = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    };

    for (const auto& testCase : cases) {
        const TString table = TStringBuilder() << "/Root/Prefix" << testCase.Name << (Compact ? "Compact" : "Plain");
        exec(TStringBuilder() << "CREATE TABLE `" << table << "` ("
            << "Key Uint64, Prefix " << testCase.Type << ", Text Utf8, PRIMARY KEY (Key));");

        TStringBuilder upsert;
        upsert << "UPSERT INTO `" << table << "` (Key, Prefix, Text) VALUES ";
        for (size_t i = 0; i < testCase.Values.size(); ++i) {
            if (i) {
                upsert << ", ";
            }
            upsert << "(" << (i + 1) << ", " << testCase.Values[i] << ", \"cats boundary\")";
        }
        // A different token under the first prefix guards against an accidentally unbounded lookup.
        upsert << ", (100, " << testCase.Values.front() << ", \"dogs boundary\");";
        exec(upsert);

        exec(TStringBuilder() << "ALTER TABLE `" << table << "` ADD INDEX fulltext_idx "
            << "GLOBAL USING fulltext_plain ON (Prefix, Text) "
            << "WITH (tokenizer=standard, use_filter_lowercase=true);");

        for (size_t i = 0; i < testCase.Values.size(); ++i) {
            const TString query = TStringBuilder() << "SELECT Key FROM `" << table << "` VIEW `fulltext_idx` "
                << "WHERE Prefix = " << testCase.Values[i]
                << " AND FulltextMatch(Text, \"cats\") ORDER BY Key;";
            auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS,
                testCase.Name << ": " << result.GetIssues().ToString());
            CompareYson(TStringBuilder() << "[[[" << (i + 1) << "u]]]",
                NYdb::FormatResultSetYson(result.GetResultSet(0)));
        }
    }
}

Y_UNIT_TEST(PrefixedRejectsNonKeyTypes) {
    auto kikimr = KikimrPrefix(false);
    auto db = kikimr.GetQueryClient();

    // Keep this list aligned with the native (non-PG) exclusions in IsAllowedKeyType().
    for (const TString& type : {
            TString("Float"), TString("Double"), TString("Yson"), TString("Json"), TString("JsonDocument")}) {
        const TString table = TStringBuilder() << "/Root/BadPrefix" << type;
        auto create = db.ExecuteQuery(TStringBuilder() << "CREATE TABLE `" << table << "` ("
            << "Key Uint64, Prefix " << type << ", Text Utf8, PRIMARY KEY (Key));",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(create.GetStatus(), EStatus::SUCCESS, create.GetIssues().ToString());

        auto add = db.ExecuteQuery(TStringBuilder() << "ALTER TABLE `" << table << "` ADD INDEX fulltext_idx "
            << "GLOBAL USING fulltext_plain ON (Prefix, Text) "
            << "WITH (tokenizer=standard, use_filter_lowercase=true);",
            NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_C(!add.IsSuccess(), type << ": " << add.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS_C(add.GetIssues().ToString(), "wrong key type", type);
    }
}

Y_UNIT_TEST_TWIN(PrefixedOneTwoThreeColumnsParameterizedOracle, Compact) {
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& query) {
        auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    };
    exec(R"sql(
        CREATE TABLE `/Root/PrefixArity` (
            Key Uint64,
            P1 Int16,
            P2 Utf8,
            P3 Uint8,
            Text Utf8,
            PRIMARY KEY (Key)
        );
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/PrefixArity` (Key, P1, P2, P3, Text) VALUES
            (1, 7, "blue", 3, "cats exact one"),
            (2, 7, "blue", 4, "cats exact two"),
            (3, 7, "red",  3, "cats exact three"),
            (4, 8, "blue", 3, "cats exact four"),
            (5, 7, "blue", 3, "dogs control");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/PrefixArity` ADD INDEX idx1
            GLOBAL USING fulltext_plain ON (P1, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/PrefixArity` ADD INDEX idx2
            GLOBAL USING fulltext_plain ON (P1, P2, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/PrefixArity` ADD INDEX idx3
            GLOBAL USING fulltext_plain ON (P1, P2, P3, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    auto params = TParamsBuilder()
        .AddParam("$p1").Int16(7).Build()
        .AddParam("$p2").Utf8("blue").Build()
        .AddParam("$p3").Uint8(3).Build()
        .Build();
    auto compareWithPrimary = [&](const TString& indexed, const TString& primary) {
        auto indexResult = db.ExecuteQuery(indexed, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(indexResult.GetStatus(), EStatus::SUCCESS, indexResult.GetIssues().ToString());
        auto primaryResult = db.ExecuteQuery(primary, NYdb::NQuery::TTxControl::NoTx(), params).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(primaryResult.GetStatus(), EStatus::SUCCESS, primaryResult.GetIssues().ToString());
        CompareYson(FormatResultSetYson(primaryResult.GetResultSet(0)),
            FormatResultSetYson(indexResult.GetResultSet(0)));
    };

    // Parameter declarations and predicates are intentionally in reverse prefix order.
    compareWithPrimary(R"sql(
        DECLARE $p3 AS Uint8; DECLARE $p2 AS Utf8; DECLARE $p1 AS Int16;
        SELECT Key FROM `/Root/PrefixArity` VIEW idx1
        WHERE P1 = $p1 AND FulltextMatch(Text, "cats") ORDER BY Key;
    )sql", R"sql(
        DECLARE $p3 AS Uint8; DECLARE $p2 AS Utf8; DECLARE $p1 AS Int16;
        SELECT Key FROM `/Root/PrefixArity` VIEW PRIMARY KEY
        WHERE P1 = $p1 AND Text LIKE "%cats%" ORDER BY Key;
    )sql");
    compareWithPrimary(R"sql(
        DECLARE $p3 AS Uint8; DECLARE $p2 AS Utf8; DECLARE $p1 AS Int16;
        SELECT Key FROM `/Root/PrefixArity` VIEW idx2
        WHERE P2 = $p2 AND P1 = $p1 AND FulltextMatch(Text, "cats") ORDER BY Key;
    )sql", R"sql(
        DECLARE $p3 AS Uint8; DECLARE $p2 AS Utf8; DECLARE $p1 AS Int16;
        SELECT Key FROM `/Root/PrefixArity` VIEW PRIMARY KEY
        WHERE P2 = $p2 AND P1 = $p1 AND Text LIKE "%cats%" ORDER BY Key;
    )sql");
    compareWithPrimary(R"sql(
        DECLARE $p3 AS Uint8; DECLARE $p2 AS Utf8; DECLARE $p1 AS Int16;
        SELECT Key FROM `/Root/PrefixArity` VIEW idx3
        WHERE P3 = $p3 AND P2 = $p2 AND P1 = $p1
            AND FulltextMatch(Text, "cats") ORDER BY Key;
    )sql", R"sql(
        DECLARE $p3 AS Uint8; DECLARE $p2 AS Utf8; DECLARE $p1 AS Int16;
        SELECT Key FROM `/Root/PrefixArity` VIEW PRIMARY KEY
        WHERE P3 = $p3 AND P2 = $p2 AND P1 = $p1
            AND Text LIKE "%cats%" ORDER BY Key;
    )sql");
}

Y_UNIT_TEST(SelectWithFulltextRelevancePrefixedPerPrefixStats) {
    // Prefixed relevance index: BM25 statistics (DocCount, SumDocLength, document frequency) must be
    // aggregated per prefix, not corpus-globally. The same document text under two prefixes scores
    // differently because each prefix is its own corpus. Built via ALTER ADD INDEX so the plain and
    // compact (delta-segment) formats share the same build path (compact has no online write maintenance).
    auto kikimr = KikimrPrefix(true);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };

    exec(R"sql(
        CREATE TABLE `/Root/Docs` (Key Uint64, UserId Uint64, Text Utf8, PRIMARY KEY (Key));
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
            (1, 100, "cats"),
            (2, 100, "dogs run"),
            (3, 200, "cats");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_relevance ON (UserId, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    // Prefix 100 corpus: N=2, SumDocLength=1+2=3, avgdl=1.5, df("cats")=1.
    //   IDF = ln((2-1+0.5)/(1+0.5)+1) = ln(2); doc 1 |d|=1, tf=1
    //   score = ln(2) * 1/(1 + 1.2*(1-0.75+0.75*1/1.5)) = 0.36481431
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {{1, 0.36481431}}}});

    // Prefix 200 corpus: N=1, SumDocLength=1, avgdl=1.0, df("cats")=1.
    //   IDF = ln((1-1+0.5)/(1+0.5)+1) = ln(4/3); doc 3 |d|=1, tf=1
    //   score = ln(4/3) * 1/(1 + 1.2*(1-0.75+0.75*1/1.0)) = 0.13076458
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {{3, 0.13076458}}}});

    // A term present only in one prefix must not leak into another prefix's results.
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"dogs", {}}});
}

Y_UNIT_TEST_TWIN(SelectWithFulltextRelevancePrefixedWriteMaintenance, KeyPart) {
    // Online write maintenance for a prefixed relevance index must keep the per-prefix BM25 statistics
    // (DocCount / SumDocLength) in sync. INSERT / UPDATE / DELETE on one prefix change that prefix's
    // scores while other prefixes stay isolated. Plain format only: compact relevance is build-only.
    auto kikimr = KikimrPrefix(true);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };

    exec(Sprintf(R"sql(
        CREATE TABLE `/Root/Docs` (
            Key Uint64,
            UserId Uint64,
            Text Utf8,
            PRIMARY KEY (%s)
        );
    )sql", KeyPart ? "UserId, Key" : "Key"));
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES
            (1, 100, "cats"),
            (3, 200, "cats");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_relevance ON (UserId, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    // Baseline: one "cats" doc per prefix. N=1, SumDocLength=1, avgdl=1, df("cats")=1.
    //   IDF = ln(4/3); score = ln(4/3) * 1/(1 + 1.2) = 0.13076458
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {{1, 0.13076458}}}});
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {{3, 0.13076458}}}});

    // INSERT a second doc into prefix 100: N goes 1 -> 2, so "cats" idf changes, and "dogs" appears.
    exec(R"sql(INSERT INTO `/Root/Docs` (Key, UserId, Text) VALUES (2, 100, "dogs");)sql");
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {{1, 0.31506690}}}});  // IDF = ln(2); score = ln(2) / 2.2
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"dogs", {{2, 0.31506690}}}});
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {{3, 0.13076458}}}});  // prefix 200 untouched

    // UPDATE doc 1's text: "cats" is dropped, "birds" appears; prefix stats stay N=2.
    exec(R"sql(UPDATE `/Root/Docs` SET Text = "birds" WHERE Key = 1;)sql");
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {}}});
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"birds", {{1, 0.31506690}}}});

    // DELETE doc 1: prefix 100 loses its "birds" doc; prefix 200 stays intact.
    exec(R"sql(DELETE FROM `/Root/Docs` WHERE Key = 1;)sql");
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 100 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"birds", {}}});
    DoValidateRelevanceQuery(db,
        R"sql(
            SELECT Key, FulltextScore(Text, "%s") as Relevance FROM `/Root/Docs` VIEW `fulltext_idx`
            WHERE UserId = 200 AND FulltextScore(Text, "%s") > 0
            ORDER BY Relevance DESC
        )sql",
        {{"cats", {{3, 0.13076458}}}});
}

// Creates an integer-PK table with an inline prefixed fulltext index (online write maintenance path),
// seeded with one row per user. Used by the INSERT/UPSERT/UPDATE/REPLACE tests below.
static void SetupPrefixedDocs(NYdb::NQuery::TQueryClient& db, bool covered = false) {
    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    exec(R"sql(
        CREATE TABLE `/Root/Docs` (
            Key Uint64,
            UserId Uint64,
            Text Utf8,
            Data Utf8,
            PRIMARY KEY (Key)
        );
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text, Data) VALUES
            (1, 100, "cats love to play", "play data"),
            (2, 200, "cats love milk", "milk data");
    )sql");
    exec(Sprintf(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx GLOBAL USING %s
        ON (UserId, Text) %s
        WITH (tokenizer=standard, use_filter_lowercase=true)
    )sql", covered ? "fulltext_relevance" : "fulltext_plain", covered ? "COVER (Data)" : ""));
}

void DoTestPrefixedInsert(bool Compact, bool Covered) {
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedDocs(db, Covered);

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    exec(R"sql(INSERT INTO `/Root/Docs` (Key, UserId, Text, Data) VALUES (3, 100, "cats are fast", "fast data");)sql");

    // The new row joins user 100's "cats" results; user 200 stays isolated.
    CompareYson("[[[1u];[\"play data\"]];[[3u];[\"fast data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[2u];[\"milk data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    if (Covered) {
        CompareYson("[[[1u];[\"play data\"]];[[2u];[\"milk data\"]];[[3u];[\"fast data\"]]]", selectKeys(R"sql(
            SELECT Key, Data FROM `/Root/Docs/fulltext_idx/indexImplDocsTable`
            ORDER BY Key;)sql"));
    }
}

Y_UNIT_TEST(PrefixedInsert) {
    DoTestPrefixedInsert(false, false);
}

Y_UNIT_TEST(PrefixedInsertCompact) {
    DoTestPrefixedInsert(true, false);
}

Y_UNIT_TEST(PrefixedInsertCovered) {
    DoTestPrefixedInsert(true, true);
}

void DoTestPrefixedUpsert(bool Compact, bool Covered) {
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedDocs(db, Covered);

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    // Insert a new row (3) and move existing row 1 from prefix 100 to prefix 300 while changing
    // its tokens. Maintenance must delete postings under the old prefix and add them under the new.
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text, Data) VALUES
            (3, 100, "cats sleep all day", "sleep data"),
            (1, 300, "birds sing softly", "sing data");
    )sql");

    // Row 1's old prefix/token posting is gone; row 3 is added under 100; user 200 is untouched.
    CompareYson("[[[3u];[\"sleep data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "birds") ORDER BY Key;)sql"));
    CompareYson("[[[1u];[\"sing data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 300 AND FulltextMatch(Text, "birds") ORDER BY Key;)sql"));
    CompareYson("[]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 300 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[2u];[\"milk data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    if (Covered) {
        CompareYson("[[[1u];[\"sing data\"]];[[2u];[\"milk data\"]];[[3u];[\"sleep data\"]]]", selectKeys(R"sql(
            SELECT Key, Data FROM `/Root/Docs/fulltext_idx/indexImplDocsTable`
            ORDER BY Key;)sql"));
    }
}

Y_UNIT_TEST(PrefixedUpsert) {
    DoTestPrefixedUpsert(false, false);
}

Y_UNIT_TEST(PrefixedUpsertCompact) {
    DoTestPrefixedUpsert(true, false);
}

Y_UNIT_TEST(PrefixedUpsertCovered) {
    DoTestPrefixedUpsert(true, true);
}

void DoTestPrefixedUpdate(bool Compact, bool Covered) {
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedDocs(db, Covered);

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    // Move an existing row between prefix groups and change its text in the same UPDATE. The index
    // must use the old prefix for deletes and the new prefix for inserted postings.
    exec(R"sql(UPDATE `/Root/Docs` SET UserId = 300, Text = "birds sing softly" WHERE Key = 1;)sql");

    // Change only the covered column of another row
    exec(R"sql(UPDATE `/Root/Docs` SET Data = "love data" WHERE Key = 2;)sql");

    CompareYson("[]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "birds") ORDER BY Key;)sql"));
    CompareYson("[[[1u];[\"play data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 300 AND FulltextMatch(Text, "birds") ORDER BY Key;)sql"));
    CompareYson("[[[2u];[\"love data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    if (Covered) {
        CompareYson("[[[1u];[\"play data\"]];[[2u];[\"love data\"]]]", selectKeys(R"sql(
            SELECT Key, Data FROM `/Root/Docs/fulltext_idx/indexImplDocsTable`
            ORDER BY Key;)sql"));
    }
}

Y_UNIT_TEST(PrefixedUpdate) {
    DoTestPrefixedUpdate(false, false);
}

Y_UNIT_TEST(PrefixedUpdateCompact) {
    DoTestPrefixedUpdate(true, false);
}

Y_UNIT_TEST(PrefixedUpdateCovered) {
    DoTestPrefixedUpdate(true, true);
}

void DoTestPrefixedReplace(bool Compact, bool Covered) {
    auto kikimr = KikimrPrefix(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedDocs(db, Covered);

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    // REPLACE rewrites the whole row: existing row 1 gets new tokens, a new row 3 is added.
    exec(R"sql(
        REPLACE INTO `/Root/Docs` (Key, UserId, Text, Data) VALUES
            (1, 100, "birds sing softly", "sing data"),
            (3, 100, "cats are fast", "fast data");
    )sql");

    CompareYson("[[[3u];[\"fast data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    CompareYson("[[[1u];[\"sing data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 100 AND FulltextMatch(Text, "birds") ORDER BY Key;)sql"));
    CompareYson("[[[2u];[\"milk data\"]]]", selectKeys(R"sql(
        SELECT Key, Data FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE UserId = 200 AND FulltextMatch(Text, "cats") ORDER BY Key;)sql"));
    if (Covered) {
        CompareYson("[[[1u];[\"sing data\"]];[[2u];[\"milk data\"]];[[3u];[\"fast data\"]]]", selectKeys(R"sql(
            SELECT Key, Data FROM `/Root/Docs/fulltext_idx/indexImplDocsTable`
            ORDER BY Key;)sql"));
    }
}

Y_UNIT_TEST(PrefixedReplace) {
    DoTestPrefixedReplace(false, false);
}

Y_UNIT_TEST(PrefixedReplaceCompact) {
    DoTestPrefixedReplace(true, false);
}

Y_UNIT_TEST(PrefixedReplaceCovered) {
    DoTestPrefixedReplace(true, true);
}

Y_UNIT_TEST(PrefixedRelevanceStatsEmptyDoc) {
    auto kikimr = KikimrPrefix(true);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    auto selectKeys = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        return NYdb::FormatResultSetYson(r.GetResultSet(0));
    };

    exec(R"sql(
        CREATE TABLE `/Root/Docs` (
            Key Uint64,
            UserId Uint64,
            Text Utf8,
            Data Utf8,
            PRIMARY KEY (Key)
        );
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Key, UserId, Text, Data) VALUES
            (1, 100, "cats love to play", "play data"),
            (2, 100, "", "empty doc data"),
            (3, 200, "cats love milk", "milk data");
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx GLOBAL USING fulltext_relevance
        ON (UserId, Text)
        WITH (tokenizer=standard, use_filter_lowercase=true)
    )sql");

    CompareYson("[[[100u];2u;4u]]", selectKeys(R"sql(
        SELECT * FROM `/Root/Docs/fulltext_idx/indexImplStatsTable` WHERE UserId = 100
    )sql"));

    exec(R"sql(UPDATE `/Root/Docs` SET Text="cat" WHERE Key=1;)sql");

    CompareYson("[[[100u];2u;1u]]", selectKeys(R"sql(
        SELECT * FROM `/Root/Docs/fulltext_idx/indexImplStatsTable` WHERE UserId = 100
    )sql"));

    exec(R"sql(DELETE FROM `/Root/Docs` WHERE Key=2;)sql");

    CompareYson("[[[100u];1u;1u]]", selectKeys(R"sql(
        SELECT * FROM `/Root/Docs/fulltext_idx/indexImplStatsTable` WHERE UserId = 100
    )sql"));
}

// Feature flags for a prefixed fulltext index whose doc-id is an auto-provisioned __ydb_row_id.
static TKikimrRunner KikimrPrefixRowId(bool compact = false) {
    NKikimrConfig::TFeatureFlags featureFlags;
    featureFlags.SetEnableFulltextIndex(true);
    featureFlags.SetEnableFulltextIndexPrefix(true);
    featureFlags.SetEnableUniqConstraint(true);
    featureFlags.SetEnableAddUniqueIndex(true);
    featureFlags.SetEnableCompactFulltextIndex(compact);
    return Kikimr(std::move(featureFlags));
}

Y_UNIT_TEST_TWIN(SelectWithFulltextMatchPrefixedRowIdComplexKey, Compact) {
    // Prefixed fulltext index over a table with a COMPLEX (multi-column, non-integer) primary key.
    // Fulltext requires a single integer doc-id; for such a PK, adding the index auto-provisions a
    // __ydb_row_id (Uint64 NOT NULL) doc-id column + unique secondary index, backfills existing rows,
    // and builds the posting [prefix..., token, __ydb_row_id]. __ydb_row_id is never named by the
    // user; the runtime resolves it back to (Org, Pk) before reading the main table.
    auto kikimr = KikimrPrefixRowId(Compact);
    auto db = kikimr.GetQueryClient();

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    // Returns the matched Pk values (Utf8 NOT NULL) sorted and comma-joined for stable comparison.
    auto matchedPks = [&](const TString& q) -> TString {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
        TVector<TString> pks;
        NYdb::TResultSetParser parser(r.GetResultSet(0));
        while (parser.TryNextRow()) {
            pks.push_back(TString{parser.ColumnParser("Pk").GetUtf8()});
        }
        Sort(pks);
        TString out;
        for (const auto& p : pks) {
            if (out) { out += ","; }
            out += p;
        }
        return out;
    };

    exec(R"sql(
        CREATE TABLE `/Root/Docs` (
            Org Utf8 NOT NULL,
            Pk Utf8 NOT NULL,
            Tenant Utf8,
            Text Utf8,
            PRIMARY KEY (Org, Pk)
        );
    )sql");
    // No __ydb_row_id column is declared and none is provided below — it is auto-generated.
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Org, Pk, Tenant, Text) VALUES
            ("acme"u,   "a1"u, "red"u,  "cats love to play"u),
            ("acme"u,   "a2"u, "red"u,  "dogs love to run"u),
            ("acme"u,   "a3"u, "blue"u, "cats love milk"u),
            ("globex"u, "g1"u, "red"u,  "cats can fly"u);
    )sql");
    // Adding the prefixed fulltext index auto-provisions __ydb_row_id + its unique index and backfills.
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_plain ON (Tenant, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");

    // Per-tenant isolation, with the original (complex) Pk surfaced via __ydb_row_id resolution.
    UNIT_ASSERT_VALUES_EQUAL("a1,g1", matchedPks(R"sql(
        SELECT Pk FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "red" AND FulltextMatch(Text, "cats");)sql"));
    UNIT_ASSERT_VALUES_EQUAL("a3", matchedPks(R"sql(
        SELECT Pk FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "blue" AND FulltextMatch(Text, "cats");)sql"));
    UNIT_ASSERT_VALUES_EQUAL("a2", matchedPks(R"sql(
        SELECT Pk FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "red" AND FulltextMatch(Text, "dogs");)sql"));
}

// Builds a table with a complex (multi-column, non-integer) primary key and a prefixed fulltext index
// over (Tenant, Text). The PK is not a single integer, so adding the index auto-provisions a
// __ydb_row_id doc-id. Seeds one row via the build path (which works); the write-operation tests below
// then exercise online write maintenance against the already-existing index.
static void SetupPrefixedRowIdDocs(NYdb::NQuery::TQueryClient& db) {
    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    exec(R"sql(
        CREATE TABLE `/Root/Docs` (
            Org Utf8 NOT NULL,
            Pk Utf8 NOT NULL,
            Tenant Utf8,
            Text Utf8,
            PRIMARY KEY (Org, Pk)
        );
    )sql");
    exec(R"sql(
        UPSERT INTO `/Root/Docs` (Org, Pk, Tenant, Text) VALUES
            ("acme"u, "a1"u, "red"u, "cats love to play"u);
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` ADD INDEX fulltext_idx
            GLOBAL USING fulltext_plain ON (Tenant, Text)
            WITH (tokenizer=standard, use_filter_lowercase=true);
    )sql");
}

// INSERT works for a prefixed __ydb_row_id fulltext index: a brand-new row has no prior __ydb_row_id,
// so the value comes straight from the sequence default and the index is maintained correctly.
// UPSERT/REPLACE/UPDATE (below) reconcile an existing row's __ydb_row_id; write maintenance threads the
// stored doc-id (and the prefix columns) into the index input set, so the index stays consistent.

Y_UNIT_TEST_TWIN(PrefixedRowIdInsertSupported, Compact) {
    auto kikimr = KikimrPrefixRowId(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedRowIdDocs(db);

    auto insert = db.ExecuteQuery(R"sql(
        INSERT INTO `/Root/Docs` (Org, Pk, Tenant, Text) VALUES ("acme"u, "a2"u, "red"u, "cats are fast"u);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(insert.GetStatus(), EStatus::SUCCESS, insert.GetIssues().ToString());

    // The newly inserted row is indexed and resolvable back to its (complex) PK via __ydb_row_id.
    auto select = db.ExecuteQuery(R"sql(
        SELECT Pk FROM `/Root/Docs` VIEW `fulltext_idx`
        WHERE Tenant = "red" AND FulltextMatch(Text, "cats") ORDER BY Pk;
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(select.GetStatus(), EStatus::SUCCESS, select.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL("[[\"a1\"];[\"a2\"]]", NYdb::FormatResultSetYson(select.GetResultSet(0)));
}

// Check dropping _row_id column
Y_UNIT_TEST_TWIN(DropRowIdColumn, Compact) {
    auto kikimr = KikimrPrefixRowId(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedRowIdDocs(db);

    auto exec = [&](const TString& q) {
        auto r = db.ExecuteQuery(q, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    };
    exec(R"sql(
        INSERT INTO `/Root/Docs` (Org, Pk, Tenant, Text) VALUES ("acme"u, "a2"u, "red"u, "cats are fast"u);
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` DROP INDEX `fulltext_idx`
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` DROP INDEX `__ydb_unique_row_id`
    )sql");
    exec(R"sql(
        ALTER TABLE `/Root/Docs` DROP COLUMN `__ydb_row_id`
    )sql");
}

// UPSERT/REPLACE/UPDATE on a prefixed __ydb_row_id fulltext index reconcile an existing row's
// __ydb_row_id, which write maintenance now threads into the index input set alongside the prefix
// columns. The seeded row a1 uses Tenant "red"; searches below are scoped to that prefix.
namespace {
TString PrefixedRowIdSearch(NYdb::NQuery::TQueryClient& db, const TString& tenant, const TString& term) {
    TString query = TStringBuilder() <<
        "SELECT Pk FROM `/Root/Docs` VIEW `fulltext_idx` "
        "WHERE Tenant = \"" << tenant << "\" AND FulltextMatch(Text, \"" << term << "\") ORDER BY Pk;";
    auto r = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    NYdb::TResultSetParser parser(r.GetResultSet(0));
    TVector<TString> pks;
    while (parser.TryNextRow()) {
        pks.push_back(TString{parser.ColumnParser("Pk").GetUtf8()});
    }
    return JoinSeq(",", pks);
}
}

Y_UNIT_TEST_TWIN(PrefixedRowIdUpsertSupported, Compact) {
    auto kikimr = KikimrPrefixRowId(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedRowIdDocs(db);

    // UPSERT a brand-new row: fresh doc-id from the sequence, indexed under its prefix.
    auto r = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Docs` (Org, Pk, Tenant, Text) VALUES ("acme"u, "a2"u, "red"u, "cats are fast"u);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(PrefixedRowIdSearch(db, "red", "cats"), "a1,a2");

    // UPSERT the existing seeded row with new text: doc-id reused, old postings replaced.
    r = db.ExecuteQuery(R"sql(
        UPSERT INTO `/Root/Docs` (Org, Pk, Tenant, Text) VALUES ("acme"u, "a1"u, "red"u, "dogs sleep"u);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(PrefixedRowIdSearch(db, "red", "cats"), "a2");
    UNIT_ASSERT_VALUES_EQUAL(PrefixedRowIdSearch(db, "red", "dogs"), "a1");
}

Y_UNIT_TEST_TWIN(PrefixedRowIdReplaceSupported, Compact) {
    auto kikimr = KikimrPrefixRowId(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedRowIdDocs(db);

    auto r = db.ExecuteQuery(R"sql(
        REPLACE INTO `/Root/Docs` (Org, Pk, Tenant, Text) VALUES ("acme"u, "a1"u, "red"u, "owls hoot"u);
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(PrefixedRowIdSearch(db, "red", "cats"), "");
    UNIT_ASSERT_VALUES_EQUAL(PrefixedRowIdSearch(db, "red", "owls"), "a1");
}

Y_UNIT_TEST_TWIN(PrefixedRowIdUpdateSupported, Compact) {
    auto kikimr = KikimrPrefixRowId(Compact);
    auto db = kikimr.GetQueryClient();
    SetupPrefixedRowIdDocs(db);

    // Update the indexed text column of the seeded row: in-place maintenance, doc-id stable.
    auto r = db.ExecuteQuery(R"sql(
        UPDATE `/Root/Docs` SET Text = "dogs run" WHERE Org = "acme" AND Pk = "a1";
    )sql", NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(r.GetStatus(), EStatus::SUCCESS, r.GetIssues().ToString());
    UNIT_ASSERT_VALUES_EQUAL(PrefixedRowIdSearch(db, "red", "cats"), "");
    UNIT_ASSERT_VALUES_EQUAL(PrefixedRowIdSearch(db, "red", "dogs"), "a1");
}

namespace {

// Fulltext search by a single term, returns the matched PKs sorted+joined for easy comparison.
TString SearchPks(NQuery::TQueryClient& db, const TString& term) {
    TString query = TStringBuilder() <<
        "SELECT Pk FROM `/Root/RowIdTexts` VIEW `fulltext_idx` "
        "WHERE FulltextMatch(Text, \"" << term << "\") ORDER BY Pk;";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    NYdb::TResultSetParser parser(result.GetResultSet(0));
    TVector<TString> pks;
    while (parser.TryNextRow()) {
        pks.push_back(TString{parser.ColumnParser("Pk").GetUtf8()});
    }
    return JoinSeq(",", pks);
}

// Reads the stored __ydb_row_id of a single row by PK.
ui64 RowIdOf(NQuery::TQueryClient& db, const TString& pk) {
    TString query = TStringBuilder() <<
        "SELECT __ydb_row_id FROM `/Root/RowIdTexts` WHERE Pk = \"" << pk << "\"u;";
    auto result = db.ExecuteQuery(query, NYdb::NQuery::TTxControl::NoTx()).ExtractValueSync();
    UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), EStatus::SUCCESS, result.GetIssues().ToString());
    NYdb::TResultSetParser parser(result.GetResultSet(0));
    UNIT_ASSERT(parser.TryNextRow());
    return parser.ColumnParser("__ydb_row_id").GetUint64();
}

}

Y_UNIT_TEST(DmlMaintainsFulltextRowIdIndex_Plain) {
    // UPSERT/UPDATE/REPLACE/DELETE on a table whose fulltext index uses __ydb_row_id as its doc-id
    // must maintain the inverted index. __ydb_row_id is generated server-side and must stay stable
    // across in-place updates so old postings are replaced (not orphaned) and reads keep resolving.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexPlain(db);

    // Seed via INSERT (the rowid INSERT path already works).
    ExecOk(db, R"sql(
        INSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
            ("pk-1"u, "cats love cats"u,  "d1"u),
            ("pk-2"u, "dogs chase cats"u, "d2"u),
            ("pk-3"u, "small birds"u,     "d3"u);
    )sql");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "pk-1,pk-2");

    // UPSERT an existing row with new text: old tokens gone, new tokens found, doc-id unchanged.
    const ui64 id1 = RowIdOf(db, "pk-1");
    ExecOk(db, R"sql( UPSERT INTO `/Root/RowIdTexts` (Pk, Text) VALUES ("pk-1"u, "foxes only"u); )sql");
    UNIT_ASSERT_VALUES_EQUAL_C(RowIdOf(db, "pk-1"), id1, "UPSERT must keep a stable __ydb_row_id");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "pk-2");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "foxes"), "pk-1");

    // UPSERT a brand-new row: gets a fresh doc-id and is searchable.
    ExecOk(db, R"sql( UPSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES ("pk-4"u, "cats again"u, "d4"u); )sql");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "pk-2,pk-4");

    // UPDATE ... SET Text: in-place, doc-id stable, postings swapped.
    const ui64 id2 = RowIdOf(db, "pk-2");
    ExecOk(db, R"sql( UPDATE `/Root/RowIdTexts` SET Text = "wolves" WHERE Pk = "pk-2"u; )sql");
    UNIT_ASSERT_VALUES_EQUAL_C(RowIdOf(db, "pk-2"), id2, "UPDATE must keep a stable __ydb_row_id");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "pk-4");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "wolves"), "pk-2");

    // REPLACE an existing row: row fully replaced, old postings removed.
    ExecOk(db, R"sql( REPLACE INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES ("pk-4"u, "owls hoot"u, "d4"u); )sql");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "owls"), "pk-4");

    // DELETE: postings removed.
    ExecOk(db, R"sql( DELETE FROM `/Root/RowIdTexts` WHERE Pk = "pk-1"u; )sql");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "foxes"), "");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "owls"), "pk-4");
}

Y_UNIT_TEST(DmlMaintainsFulltextRowIdIndex_Relevance) {
    // Same as the plain case but on a relevance index, which additionally maintains the per-doc
    // length (docs table) and corpus stats keyed by __ydb_row_id. In particular UPDATE must source
    // the stored doc-id from the table lookup when building doc rows.
    auto kikimr = KikimrRowIdOptIn();
    auto db = kikimr.GetQueryClient();

    CreateRowIdTable(db);
    AddUniqueRowIdIndex(db);
    AddFulltextIndexRelevance(db);

    ExecOk(db, R"sql(
        INSERT INTO `/Root/RowIdTexts` (Pk, Text, Data) VALUES
            ("pk-1"u, "cats love cats"u,  "d1"u),
            ("pk-2"u, "dogs chase cats"u, "d2"u),
            ("pk-3"u, "small birds"u,     "d3"u);
    )sql");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "pk-1,pk-2");

    // UPSERT existing row, doc-id stable, postings + docs/stats updated.
    const ui64 id1 = RowIdOf(db, "pk-1");
    ExecOk(db, R"sql( UPSERT INTO `/Root/RowIdTexts` (Pk, Text) VALUES ("pk-1"u, "foxes only"u); )sql");
    UNIT_ASSERT_VALUES_EQUAL(RowIdOf(db, "pk-1"), id1);
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "pk-2");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "foxes"), "pk-1");

    // UPDATE in place.
    ExecOk(db, R"sql( UPDATE `/Root/RowIdTexts` SET Text = "wolves howl" WHERE Pk = "pk-2"u; )sql");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "cats"), "");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "wolves"), "pk-2");

    // DELETE removes postings + doc row.
    ExecOk(db, R"sql( DELETE FROM `/Root/RowIdTexts` WHERE Pk = "pk-1"u; )sql");
    UNIT_ASSERT_VALUES_EQUAL(SearchPks(db, "foxes"), "");
}

}

} // namespace NKikimr::NKqp
