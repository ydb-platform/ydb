#include <ydb/public/lib/ydb_cli/dump/util/query_references.h>
#include <ydb/public/lib/ydb_cli/dump/util/query_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/streaming_query_utils.h>
#include <ydb/public/lib/ydb_cli/dump/util/view_utils.h>

#include <library/cpp/testing/unittest/registar.h>
#include <util/string/builder.h>
#include <util/string/split.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/v1/translation/sql_query.h>

namespace NYdb::NDump {

Y_UNIT_TEST_SUITE(QueryReferences) {
    using namespace NQueryReferences;

    Y_UNIT_TEST(CollectLocalTablesAndExternalCluster) {
        const TString sql = R"(
            $rows = SELECT * FROM `src/\x69n`;
            PRAGMA TablePathPrefix('db', '/db/src');
            USE `src/ds`;
            SELECT * FROM `/db/src/remote`;
            INSERT INTO db.`src/out` SELECT * FROM $rows;
        )";
        NSQLv1Generated::TRule_sql_query ast;
        NYql::TIssues issues;
        TQueryTokens query;
        UNIT_ASSERT_C(query.Parse(sql, ast, issues), issues.ToString());

        const auto refs = CollectReferences(query, ast, /* collectPaths */ true, "query", issues);
        UNIT_ASSERT_C(refs && issues.Empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(refs->Tables.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(refs->Tables[0].Path, "src/in");
        UNIT_ASSERT_VALUES_EQUAL(query.Tokens.at(refs->Tables[0].TokenIndex).Content, R"(`src/\x69n`)");
        UNIT_ASSERT_VALUES_EQUAL(refs->Tables[1].Path, "src/out");
        UNIT_ASSERT(!refs->HasComputedTable);
        UNIT_ASSERT(refs->UsesExternalCluster);
        UNIT_ASSERT_VALUES_EQUAL(refs->Clusters.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(refs->Clusters.front().Path, "src/ds");
        UNIT_ASSERT_VALUES_EQUAL(refs->Prefixes.size(), 1);
        UNIT_ASSERT(refs->Prefixes.front().Scope == EPrefixScope::Cluster);
        UNIT_ASSERT_VALUES_EQUAL(refs->Prefixes.front().Path, "/db/src");
    }

    Y_UNIT_TEST(BackupChecksComputedReferencesWithoutCollectingPaths) {
        const TString sql = "$path = 'src/in'; SELECT * FROM $path; USE `src/ds`; SELECT * FROM db.`src/t`;";
        NSQLv1Generated::TRule_sql_query ast;
        NYql::TIssues issues;
        TQueryTokens query;
        UNIT_ASSERT_C(query.Parse(sql, ast, issues), issues.ToString());

        const auto refs = CollectReferences(query, ast, /* collectPaths */ false, "query", issues);
        UNIT_ASSERT_C(refs, issues.ToString());
        UNIT_ASSERT(refs->HasComputedTable);
        UNIT_ASSERT(refs->UsesExternalCluster);
        UNIT_ASSERT(refs->Tables.empty());
        UNIT_ASSERT(refs->Clusters.empty());
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        UNIT_ASSERT(issues.back().Severity == NYql::TSeverityIds::S_WARNING);
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Check computed reference \"$path\"");
    }

    Y_UNIT_TEST(CollectCteScopePerPhysicalTable) {
        const TString sql = R"(
            WITH `dst/t` AS (SELECT * FROM `src/t`)
            SELECT * FROM `dst/t` JOIN `src/t` ON true;
            SELECT * FROM `src/t`;
        )";
        NSQLv1Generated::TRule_sql_query ast;
        NYql::TIssues issues;
        TQueryTokens query;
        UNIT_ASSERT_C(query.Parse(sql, ast, issues), issues.ToString());

        const auto refs = CollectReferences(query, ast, /* collectPaths */ true, "query", issues);
        UNIT_ASSERT_C(refs && issues.Empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(refs->Tables.size(), 3);
        UNIT_ASSERT(!refs->IsVisibleCte(refs->Tables[0].VisibleCte, "dst/t"));
        UNIT_ASSERT(refs->IsVisibleCte(refs->Tables[1].VisibleCte, "dst/t"));
        UNIT_ASSERT(!refs->IsVisibleCte(refs->Tables[2].VisibleCte, "dst/t"));
    }

    Y_UNIT_TEST(QualifyOnlyRelocatedNamesThatCollideWithCtes) {
        TQueryReferences refs;
        refs.CteBindings = { { "dst/t", std::nullopt } };
        refs.Tables = { { 1, "src/t", 0 }, { 2, "src/t", std::nullopt } };
        NYql::TIssues issues;
        const auto edits = RelocateReferences(refs, "/db", "/db/src", "/db", "/db/dst", "query", issues);
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT(!edits.ImplicitPrefix);
        UNIT_ASSERT_VALUES_EQUAL(edits.Identifiers.size(), 2);
        UNIT_ASSERT_VALUES_EQUAL(edits.Identifiers[0].TokenIndex, 1);
        UNIT_ASSERT(edits.Identifiers[0].Path == "dst/t");
        UNIT_ASSERT(edits.Identifiers[0].QualifyWithDb);
        UNIT_ASSERT_VALUES_EQUAL(edits.Identifiers[1].TokenIndex, 2);
        UNIT_ASSERT(edits.Identifiers[1].Path == "dst/t");
        UNIT_ASSERT(!edits.Identifiers[1].QualifyWithDb);
    }

    Y_UNIT_TEST(ChoosePrefixFromAllReferences) {
        TQueryReferences refs;
        refs.Tables = { { 1, "input", std::nullopt }, { 2, "nested/output", std::nullopt } };
        NYql::TIssues issues;
        const auto relocate = [&] {
            return RelocateReferences(refs, "/db", "/db", "/new", "/new/copy", "query", issues);
        };

        const auto literals = relocate();
        UNIT_ASSERT(literals.Identifiers.empty());
        UNIT_ASSERT(literals.ImplicitPrefix);
        UNIT_ASSERT(literals.ImplicitPrefix->Scope == EPrefixScope::Cluster);
        UNIT_ASSERT_VALUES_EQUAL(literals.ImplicitPrefix->Path, "/new/copy");

        refs.HasComputedPrefix = true;
        const auto dynamicPrefix = relocate();
        UNIT_ASSERT(!dynamicPrefix.ImplicitPrefix);
        UNIT_ASSERT_VALUES_EQUAL(dynamicPrefix.Identifiers.size(), 2);
        UNIT_ASSERT(dynamicPrefix.Identifiers[0].Path == "copy/input");
        UNIT_ASSERT(dynamicPrefix.Identifiers[1].Path == "copy/nested/output");

        refs.HasComputedPrefix = false;
        refs.HasComputedTable = true;
        const auto dynamicTable = relocate();
        UNIT_ASSERT(dynamicTable.Identifiers.empty());
        UNIT_ASSERT(dynamicTable.ImplicitPrefix);
        UNIT_ASSERT(dynamicTable.ImplicitPrefix->Scope == EPrefixScope::Global);
        UNIT_ASSERT_VALUES_EQUAL(dynamicTable.ImplicitPrefix->Path, "/new/copy");
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
    }

    Y_UNIT_TEST(ComputedTableUsesProviderPrefixAfterClusterReset) {
        TQueryReferences refs;
        refs.HasComputedTable = true;
        refs.Prefixes = {
            { EPrefixScope::Global, 1, "", std::nullopt },
            { EPrefixScope::Provider, 2, "/db/src/provider", std::nullopt },
            { EPrefixScope::Cluster, 3, "/db/src/old", std::nullopt },
            { EPrefixScope::Cluster, 4, "", std::nullopt },
        };
        NYql::TIssues issues;
        const auto edits = RelocateReferences(refs, "/db", "/db/src", "/new", "/new/dst", "query", issues);
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT(!edits.ImplicitPrefix);
        UNIT_ASSERT_VALUES_EQUAL(edits.Prefixes.size(), 4);
        UNIT_ASSERT(edits.Prefixes[0].Path.empty());
        UNIT_ASSERT_VALUES_EQUAL(edits.Prefixes[1].Path, "/new/dst/provider");
        UNIT_ASSERT_VALUES_EQUAL(edits.Prefixes[2].Path, "/new/dst/old");
        UNIT_ASSERT(edits.Prefixes[3].Path.empty());
    }

    Y_UNIT_TEST(ComputedTableReusesGlobalResetForLiteralPaths) {
        TQueryReferences refs;
        refs.HasComputedTable = true;
        refs.Prefixes = { { EPrefixScope::Global, 1, "", std::nullopt } };
        refs.Tables = { { 2, "db/src/input", std::nullopt } };
        NYql::TIssues issues;
        const auto edits = RelocateReferences(refs, "/db", "/db/src", "/new", "/new/dst", "query", issues);
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT(!edits.ImplicitPrefix);
        UNIT_ASSERT_VALUES_EQUAL(edits.Prefixes.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(edits.Prefixes.front().Path, "/new/dst");
        UNIT_ASSERT_VALUES_EQUAL(edits.Identifiers.size(), 1);
        UNIT_ASSERT(edits.Identifiers.front().Path == "input");
    }

    Y_UNIT_TEST(ApplyReplacementsPreservesTriviaAndIdentifierSpelling) {
        TQueryTokens query;
        query.AnsiLexer = true;
        query.Tokens = { { "ID_PLAIN", "RelativePathPrefix" }, { "COMMENT", "/* keep */" }, { "STRING_VALUE", "'src'" },
            { "ID_QUOTED", R"(`\x69n`)" }, { "ID_PLAIN", "output" } };
        TReferenceReplacements edits;
        edits.Prefixes = { { EPrefixScope::Global, 2, "/new/o'ne", 0 } };
        edits.Identifiers = { { 3, std::nullopt, true }, { 4, "out`put", true } };
        UNIT_ASSERT(ApplyReplacements(query, edits).empty());
        UNIT_ASSERT_VALUES_EQUAL(query.Tokens[0].Content, "TablePathPrefix");
        UNIT_ASSERT_VALUES_EQUAL(query.Tokens[1].Content, "/* keep */");
        UNIT_ASSERT_VALUES_EQUAL(query.Tokens[2].Content, "'/new/o''ne'");
        UNIT_ASSERT_VALUES_EQUAL(query.Tokens[3].Content, R"(db.`\x69n`)");
        UNIT_ASSERT_VALUES_EQUAL(query.Tokens[4].Content, "db.`out``put`");
    }

    Y_UNIT_TEST(FailedCollectionDoesNotChangeEarlierTokens) {
        const TString sql = R"(PRAGMA RelativePathPrefix = 'src'; SELECT * FROM `src/ds`.`remote/topic` JOIN db.`bad\xzz` ON true;)";
        NSQLv1Generated::TRule_sql_query ast;
        NYql::TIssues issues;
        TQueryTokens query;
        UNIT_ASSERT_C(query.Parse(sql, ast, issues), issues.ToString());
        const auto original = query.Tokens;
        UNIT_ASSERT(!RewriteQueryReferences(query, ast, "/db", "/db/src", "/new", "/new/dst", "query", issues));
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Invalid quoted identifier");
        UNIT_ASSERT_VALUES_EQUAL(query.Tokens.size(), original.size());

        for (size_t i = 0; i < original.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(query.Tokens[i].Content, original[i].Content);
        }
    }
}

Y_UNIT_TEST_SUITE(StreamingQueryDump) {
    TString Archive(const TString& body, NYql::TIssues& issues) {
        const TString ddl =
            TStringBuilder() << "CREATE STREAMING QUERY `src/q` WITH ("
                             << "RUN = TRUE, RESOURCE_POOL = 'pool', READ_FROM = EARLIEST, WATERMARK_LATE_EVENTS_POLICY = 'drop', "
                             << "CHECKPOINT_INTERVAL = 'PT3S', OUTPUT_FROM = Timestamp('2025-01-01T00:00:00Z')) AS DO BEGIN\n"
                             << body << "\nEND DO;";
        return BuildCreateStreamingQuery("q", "/db/src/q", ddl, "/db", "/db/src", issues);
    }

    Y_UNIT_TEST(RelocateDefinition) {
        NYql::TIssues issues;
        auto sql = Archive(R"(
            -- keep the pragma and this comment
            PRAGMA TablePathPrefix = "/db/src";
            INSERT INTO `/db/shared/out` SELECT * FROM `in`;
            INSERT INTO `out` SELECT * FROM `/db/src/in`;
        )", issues);
        UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT(!sql.Contains("RUN"));
        UNIT_ASSERT_STRING_CONTAINS(sql, "-- backup root: \"/db/src\"");
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/copy/v1", "/db/copy/v1/renamed", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "CREATE STREAMING QUERY IF NOT EXISTS `/db/copy/v1/renamed` WITH (\n"
                                         "    RUN = FALSE,\n"
                                         "    RESOURCE_POOL = 'pool',\n"
                                         "    WATERMARK_LATE_EVENTS_POLICY = 'drop',\n"
                                         "    CHECKPOINT_INTERVAL = 'PT3S'\n"
                                         ") AS DO BEGIN");
        UNIT_ASSERT_STRING_CONTAINS(sql, "-- keep the pragma and this comment");
        UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `/db/copy/shared/out` SELECT * FROM `in`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `out` SELECT * FROM `/db/copy/v1/in`");
    }

    Y_UNIT_TEST(RuntimeSettingsOnly) {
        NYql::TIssues issues;
        const TString body = " AS DO BEGIN\n-- RUN = TRUE\nSELECT 'READ_FROM', 'OUTPUT_FROM';\nEND DO;";
        const TString ddl = "CREATE STREAMING QUERY `src/q` WITH (RUN = TRUE, READ_FROM = LATEST)" + body;
        auto sql = BuildCreateStreamingQuery("q", "/db/src/q", ddl, "/db", "/db/src", issues);
        UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "CREATE STREAMING QUERY IF NOT EXISTS `q`" + body);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db", "/db/q", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(sql, "CREATE STREAMING QUERY IF NOT EXISTS `/db/q` WITH (\n    RUN = FALSE\n)" + body);

        TString legacy = "-- database: \"/db\"\n-- backup root: \"/db/src\"\nCREATE STREAMING QUERY `q`" + body;
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(legacy, "/db", "/db", "/db/q", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(legacy, sql);
    }

    Y_UNIT_TEST(ExternalAndDatabaseRelativePaths) {
        NYql::TIssues issues;
        auto sql = Archive(R"(
            INSERT INTO `src/ds`.`/remote/out` SELECT * FROM `src/in`;
            INSERT INTO `/db/src/out` SELECT * FROM `/db/src/ds`.`remote/folder/in`;
        )", issues);
        UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/copy/v1", "/db/copy/v1/q", issues), issues.ToString());
        UNIT_ASSERT(!sql.Contains("TablePathPrefix"));
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/copy/v1/ds`.`/remote/out` SELECT * FROM `copy/v1/in`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/copy/v1/out` SELECT * FROM `/db/copy/v1/ds`.`remote/folder/in`");
    }

    Y_UNIT_TEST(QuotedProvidersDuringRelocation) {
        const TString body = "SELECT * FROM `KiKiMr`:db.`/db/src/input` UNION ALL SELECT * FROM `yt`:db.`/db/src/remote`;";

        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? Archive(body, issues) : BuildCreateViewQuery("q", "/db/src/q", body, "/db", "/db/src", issues);
            UNIT_ASSERT_C(!sql.empty(), issues.ToString());
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/dst/input`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/src/remote`");
        }
    }

    Y_UNIT_TEST(BuiltinQualifiersSurviveRelocation) {
        for (const TString ref : { "pg_catalog.pg_type", "`Pg_Catalog`.pg_type", "information_schema.tables", "INFORMATION_SCHEMA.tables",
                 "bindings.orders", "`BiNdInGs`.orders" }) {
            const TString body = "SELECT * FROM " + ref + ";";
            for (const bool streaming : { false, true }) {
                NYql::TIssues issues;
                auto sql = streaming ? Archive(body, issues) : BuildCreateViewQuery("q", "/db/src/q", body, "/db", "/db/src", issues);
                const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
                UNIT_ASSERT_C(restore(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
                UNIT_ASSERT_C(issues.Empty(), issues.ToString());
                UNIT_ASSERT_STRING_CONTAINS(sql, ref);
            }
        }

        NYql::TIssues issues;
        auto sql = Archive(
            "USE PG_CATALOG; SELECT * FROM pg_type; INSERT INTO BiNdInGs.orders SELECT * FROM information_schema.tables; "
            "SELECT * FROM kikimr:bindings.orders; SELECT * FROM `src/pg_catalog`.orders;", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(
            sql, "USE PG_CATALOG; SELECT * FROM pg_type; INSERT INTO BiNdInGs.orders SELECT * FROM information_schema.tables");
        UNIT_ASSERT_STRING_CONTAINS(sql, "kikimr:`/db/bindings`.orders");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/dst/pg_catalog`.orders");
    }

    Y_UNIT_TEST(RelocateEscapedIdentifiers) {
        NYql::TIssues issues;
        auto sql = Archive(R"(UPSERT INTO `/db/src/out\x60box`
SELECT * FROM `/db/src/ext``feed`.`remote``topic`;
INSERT INTO `src/ends\x5C` SELECT * FROM `/db/src/\u00E9`;)", issues);
        UNIT_ASSERT_C(!sql.empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/copy", "/db/copy/q`1", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "CREATE STREAMING QUERY IF NOT EXISTS `/db/copy/q``1`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "UPSERT INTO `/db/copy/out``box`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "FROM `/db/copy/ext``feed`.`remote``topic`");
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(INSERT INTO `copy/ends\x5C` SELECT * FROM `/db/copy/\u00E9`)");
    }

    Y_UNIT_TEST(BindingsUseTheCurrentCluster) {
        NYql::TIssues issues;
        auto sql = Archive(
            "INSERT INTO BiNdInGs.`src/output` SELECT * FROM bindings.`/db/src/input`; "
            "USE `src/remote`; SELECT * FROM bindings.`/db/src/input`;", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO BiNdInGs.`dst/output` SELECT * FROM bindings.`/db/dst/input`;");
        UNIT_ASSERT_STRING_CONTAINS(sql, "USE `/db/dst/remote`; SELECT * FROM bindings.`/db/src/input`;");
    }

    Y_UNIT_TEST(RewritePathsWhenNoSinglePrefixFits) {
        NYql::TIssues issues;
        auto sql = Archive(R"(
            INSERT INTO `src/output` SELECT * FROM `src/input`;
            SELECT i.k AS x FROM `/db/src/t` VIEW idx AS i;
            SELECT * FROM `src/t` VIEW idx;
        )", issues);
        UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT(!sql.Contains("TablePathPrefix"));
        UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `dst/output` SELECT * FROM `dst/input`;");
        UNIT_ASSERT_STRING_CONTAINS(sql, "SELECT i.k AS x FROM `/db/dst/t` VIEW idx AS i;");
        UNIT_ASSERT_STRING_CONTAINS(sql, "SELECT * FROM `dst/t` VIEW idx;");
    }

    Y_UNIT_TEST(ViewRelativeNamesShareALocalTablePrefix) {
        NYql::TIssues issues;
        auto sql = BuildCreateViewQuery("v", "/db/v", R"(
            SELECT l.k FROM l JOIN `nested/r` AS r ON l.k = r.k
            UNION ALL SELECT k FROM `/db/absolute`
            UNION ALL SELECT k FROM `/db/external`.`remote/key`;
        )", "/db", "/db", issues);
        UNIT_ASSERT_C(RewriteCreateViewQueryWithDatabase(sql, "/other", "/other/copy", "/other/copy/v", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "TablePathPrefix(");
        UNIT_ASSERT_STRING_CONTAINS(sql, "/other/copy");
        UNIT_ASSERT_STRING_CONTAINS(sql, "l.k");
        UNIT_ASSERT(!sql.Contains("`copy/l`"));
        UNIT_ASSERT_STRING_CONTAINS(sql, "`nested/r`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/other/copy/absolute`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/other/copy/external`.`remote/key`");
    }

    Y_UNIT_TEST(ReuseFinalClusterPrefixForRelativeReadsAndWrites) {
        NYql::TIssues issues;
        const TString ddl = R"(CREATE STREAMING QUERY q AS DO BEGIN
PRAGMA TablePathPrefix('db', '/db/unused');
PRAGMA TablePathPrefix('db', /* reset */ '');
INSERT INTO output SELECT * FROM `nested/input` JOIN lookup ON true;
END DO;)";
        auto sql = BuildCreateStreamingQuery("q", "/db/q", ddl, "/db", "/db", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other/copy", "/other/copy/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("TablePathPrefix").Count() - 1, 2, sql);
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix('db', /* reset */ "/other/copy");)");
        UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO output SELECT * FROM `nested/input` JOIN lookup ON true;");
    }

    Y_UNIT_TEST(SharedPrefixAfterGlobalResetIsSchemaRelative) {
        NYql::TIssues issues;
        const TString ddl =
            "CREATE STREAMING QUERY q AS DO BEGIN PRAGMA TablePathPrefix = ''; "
            "INSERT INTO `db/output` SELECT * FROM `db/input`; END DO;";
        auto sql = BuildCreateStreamingQuery("q", "/db/q", ddl, "/db", "/db", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other/copy/db", "/other/copy/db/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix('db', "/other/copy");)");
        UNIT_ASSERT_STRING_CONTAINS(sql, "PRAGMA TablePathPrefix = ''; INSERT INTO `db/output` SELECT * FROM `db/input`;");
    }

    Y_UNIT_TEST(ViewTableReferencesUseTheSameIdentifierEncoding) {
        NYql::TIssues issues;
        TString sql = BuildCreateViewQuery("v`1", "/db/src/v`1", R"(SELECT * FROM `\x2fdb/src/t\x60x`;)", "/db", "/db/src", issues);
        UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "`v``1`");
        UNIT_ASSERT_C(RewriteCreateViewQuery(sql, "/db/co`py", /* restoreRootIsDatabase */ false, "/db/co`py/new view", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/co``py/new view`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/co``py/t``x`");
    }

    Y_UNIT_TEST(ViewAndStreamingQueryUseTheFinalPrefixAndLexicalCluster) {
        const TString context = R"(
            $first = SELECT * FROM db.`db/src/before`;
            PRAGMA TablePathPrefix = '/db/src/p1';
            $second = SELECT * FROM `db/src/first_input`;
            PRAGMA TablePathPrefix('db', '/db/src/p2');
            $third = SELECT * FROM `db/src/second_input`;
            USE `src/ds`;
            $remote = SELECT * FROM `/remote/keep`;
            USE db;
            PRAGMA TablePathPrefix('db', '');
            PRAGMA TablePathPrefix = '';
        )";
        const TString select =
            "SELECT * FROM $remote UNION ALL "
            "SELECT * FROM `db/src/after_reset` JOIN `src/ds`.`remote/topic` ON true";

        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? Archive(context + "INSERT INTO `db/src/out` " + select + ";", issues)
                                 : BuildCreateViewQuery("v", "/db/src/v", context + select, "/db", "/db/src", issues);
            UNIT_ASSERT_C(!sql.empty(), issues.ToString());
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/db", "/db/copy/v2", "/db/copy/v2/new", issues), issues.ToString());
            UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("$remote").Count() - 1, 2, sql);
            UNIT_ASSERT_C(sql.find("$remote") < sql.find("USE db"), sql);
            UNIT_ASSERT_C(sql.find("USE db") < sql.rfind("$remote"), sql);
            UNIT_ASSERT_C(sql.find("$first") < sql.find("TablePathPrefix"), sql);
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, "`db/copy/v2/before`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "/db/copy/v2/p1");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`db/copy/v2/first_input`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "/db/copy/v2/p2");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`db/copy/v2/second_input`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/copy/v2/ds`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`/remote/keep`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`db/copy/v2/after_reset`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/copy/v2/ds`.`remote/topic`");

            if (streaming) {
                UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `db/copy/v2/out`");
            }
        }
    }

    Y_UNIT_TEST(LaterPrefixAppliesToEarlierReadsAndWrites) {
        const TString context = "$first = (SELECT * FROM `src/input`); ";
        const TString pragma = "PRAGMA TablePathPrefix = '/db/src/prefix'; ";

        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? Archive(context + "INSERT INTO `src/out` SELECT * FROM $first; " + pragma, issues)
                                 : BuildCreateViewQuery("v", "/db/src/v", context + pragma + "SELECT * FROM $first", "/db", "/db/src", issues);
            UNIT_ASSERT_C(!sql.empty(), issues.ToString());
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/db", "/db/copy/v2", "/db/copy/v2/q", issues), issues.ToString());
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, "/db/copy/v2/prefix");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`src/input`");
            UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("TablePathPrefix").Count() - 1, 1, sql);

            if (streaming) {
                UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `src/out`");
            }
        }
    }

    Y_UNIT_TEST(NamedSelectAndAliasesKeepDatabaseRelativePaths) {
        const TString context = R"(
            $rows = SELECT * FROM `src/topic`;
            $rows = (SELECT * FROM $rows);
            $alias = (($rows));
            $rows = 'dynamic';
        )";

        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? Archive(context + "INSERT INTO `src/out` SELECT * FROM $alias;", issues)
                                 : BuildCreateViewQuery("q", "/db/src/q", context + "SELECT * FROM $alias", "/db", "/db/src", issues);
            UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
            UNIT_ASSERT_C(!sql.Contains("TablePathPrefix"), sql);
            UNIT_ASSERT_STRING_CONTAINS(sql, "`new/topic`");
            UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("$alias").Count() - 1, 2, sql);

            if (streaming) {
                UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `new/out`");
            }
        }
    }

    Y_UNIT_TEST(AsTableDoesNotRequireRestorePrefix) {
        const TString context = "$allowed = [<|Data: 'ok'|>]; ";
        const TString select = "SELECT Data FROM `src/input` WHERE Data IN (SELECT Data FROM AS_TABLE($allowed))";

        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? Archive(context + "INSERT INTO `src/out` " + select + ";", issues)
                                 : BuildCreateViewQuery("q", "/db/src/q", context + select, "/db", "/db/src", issues);
            UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/db", "/db/copy", "/db/copy/q", issues), issues.ToString());
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
            UNIT_ASSERT_C(!sql.Contains("TablePathPrefix"), sql);
            UNIT_ASSERT_STRING_CONTAINS(sql, "`copy/input`");

            if (streaming) {
                UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `copy/out`");
            }
        }
    }

    Y_UNIT_TEST(AsTableVisitsNestedRead) {
        NYql::TIssues issues;
        auto sql = Archive(R"(
            $path = 'input';
            INSERT INTO `src/out` SELECT Data FROM `src/input`
            WHERE EXISTS (SELECT * FROM `AsTaBle`(AsList(AsStruct(
                EXISTS (SELECT * FROM $path) AS present
            ))));
        )", issues);
        UNIT_ASSERT_C(!sql.empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        const auto& warnings = issues.back().GetSubIssues();
        UNIT_ASSERT_VALUES_EQUAL(warnings.size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(warnings.front()->GetMessage(), R"(Check computed reference "$path")");

        NYql::TIssues restoreIssues;
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/copy", "/db/copy/q", restoreIssues), restoreIssues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(restoreIssues.Size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(restoreIssues.back().GetMessage(), R"(Check computed reference "$path")");
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix = "/db/copy";)");
    }

    Y_UNIT_TEST(ComputedBindingUsesRestorePrefix) {
        for (const TString& value : {"'topic'", "(SELECT 'topic') || '/part'"}) {
            NYql::TIssues issues;
            const TString body = TStringBuilder() << "$rows = SELECT 1; $rows = " << value << "; $alias = $rows; SELECT * FROM $alias;";
            auto sql = Archive(body, issues);
            UNIT_ASSERT_C(!sql.empty(), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), R"(Check computed reference "$alias")");
            NYql::TIssues restoreIssues;
            UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/new", "/db/new/q", restoreIssues), restoreIssues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(restoreIssues.ToString(), R"(Check computed reference "$alias")");
            UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix = "/db/new";)");
        }
    }

    Y_UNIT_TEST(ActionParameterShadowsNamedSelectOnlyInsideAction) {
        NYql::TIssues issues;
        auto sql = Archive(R"(
            $rows = SELECT * FROM `src/in`;
            DEFINE ACTION $copy($rows) AS
                INSERT INTO `src/out` SELECT * FROM $rows;
            END DEFINE;
            DO $copy('in');
            INSERT INTO `src/out` SELECT * FROM $rows;
        )", issues);
        UNIT_ASSERT_C(!sql.empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(issues.back().GetSubIssues().size(), 1);
        UNIT_ASSERT_STRING_CONTAINS(issues.back().GetSubIssues().front()->GetMessage(), R"(Check computed reference "$rows")");
    }

    Y_UNIT_TEST(CteAliasesAreVisibleOnlyInsideTheirSelect) {
        const TString context = R"(
            $rows = WITH `src/alias` AS (SELECT * FROM `src/alias`)
                    SELECT * FROM `src/alias` JOIN db.`src/alias` ON true;
            $same = WITH `dst/physical` AS (SELECT 1) SELECT * FROM `src/physical`;
        )";
        const TString select = "SELECT * FROM `src/alias`";

        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? Archive(context + select + ";", issues)
                                 : BuildCreateViewQuery("q", "/db/src/q", context + select, "/db", "/db/src", issues);
            UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, "db.`dst/alias`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "db.`dst/physical`");
            UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("`src/alias`").Count() - 1, 2, sql);
            UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("`dst/alias`").Count() - 1, 3, sql);
        }
    }

    Y_UNIT_TEST(ViewWithRelativePathPrefix) {
        NYql::TIssues issues;
        auto sql =
            BuildCreateViewQuery("v", "/db/src/v", "PRAGMA RelativePathPrefix = 'src/folder'; SELECT * FROM `input`;", "/db", "/db/src", issues);
        UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateViewQueryWithDatabase(sql, "/other", "/other/new", "/other/new/v", issues), issues.ToString());
        UNIT_ASSERT(!sql.Contains("RelativePathPrefix"));
        UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("TablePathPrefix").Count() - 1, 1, sql);
        UNIT_ASSERT_STRING_CONTAINS(sql, "/other/new/folder");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`input`");
    }

    Y_UNIT_TEST(NormalizePathPrefixPragmaNames) {
        for (const TString pragma : { "Table_Path_Prefix = '/db/src/nested'", "`TaBlE_Path_Prefix` = '/db/src/nested'",
                 "Relative_Path_Prefix = 'src/nested'", "`Relative_Path_Prefix` = 'src/nested'" }) {
            NYql::TIssues issues;
            const TString body = "PRAGMA " + pragma + "; INSERT INTO output SELECT * FROM input;";
            auto sql = Archive(body, issues);
            UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, "/db/dst/nested");
            UNIT_ASSERT_C(!sql.Contains("/db/src"), sql);
            UNIT_ASSERT_C(!sql.Contains("Relative_Path_Prefix"), sql);
            UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO output SELECT * FROM input");
        }
    }

    Y_UNIT_TEST(ViewWithDotInPrefixAndComputedTable) {
        const TString context = "PRAGMA TablePathPrefix = '/db/src/./'; $t = 'tab'; ";
        NYql::TIssues backupIssues;
        auto view = BuildCreateViewQuery("v", "/db/src/v", context + "SELECT * FROM $t;", "/db", "/db/src", backupIssues);
        UNIT_ASSERT_C(!view.empty(), backupIssues.ToString());

        NYql::TIssues viewIssues;
        UNIT_ASSERT_C(RewriteCreateViewQueryWithDatabase(view, "/db", "/db/dst", "/db/dst/v", viewIssues), viewIssues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(view, "PRAGMA TablePathPrefix = '/db/dst';");
        UNIT_ASSERT_VALUES_EQUAL_C(viewIssues.Size(), 1, viewIssues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(viewIssues.back().GetMessage(), "Check computed reference");
    }

    Y_UNIT_TEST(StreamingQueryWithParentDirectoryInPrefix) {
        NYql::TIssues issues;
        auto sql = Archive("PRAGMA TablePathPrefix = '/db/src/child/../topics'; INSERT INTO output SELECT * FROM input;", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix = "/other/new/topics"; INSERT INTO output SELECT * FROM input;)");
    }

    Y_UNIT_TEST(SlashlessTablePathPrefixUsesSchemaRoot) {
        const TString body = "PRAGMA TablePathPrefix = 'db/src/folder'; SELECT * FROM `input`;";
        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? Archive(body, issues) : BuildCreateViewQuery("q", "/db/src/q", body, "/db", "/db/src", issues);
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
            UNIT_ASSERT_C(issues.Empty(), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, "/other/new/folder");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`input`");
        }
    }

    Y_UNIT_TEST(EmptyGlobalPrefixKeepsSchemaRelativeLookup) {
        NYql::TIssues issues;
        auto sql = Archive("PRAGMA TablePathPrefix = ''; SELECT * FROM `db/src/input`;", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "PRAGMA TablePathPrefix = ''; SELECT * FROM `other/new/input`;");
    }

    Y_UNIT_TEST(ComputedReferenceAndLiteralsShareRestorePrefix) {
        NYql::TIssues issues;
        auto sql = Archive("$p = 'dynamic'; INSERT INTO `src/out` SELECT * FROM $p; SELECT * FROM `src/in`;", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "PRAGMA TablePathPrefix = \"/other/new\";");
        UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `out` SELECT * FROM $p; SELECT * FROM `in`;");
    }

    Y_UNIT_TEST(LegacyViewWithoutDatabaseKeepsRelativeToken) {
        TString sql = "-- backup root: \"/old/src\"\nCREATE VIEW IF NOT EXISTS v WITH security_invoker = TRUE AS SELECT * FROM `input`;";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateViewQueryWithDatabase(sql, "/other", "/other/new", "/other/new/v", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "TablePathPrefix");
        UNIT_ASSERT_STRING_CONTAINS(sql, "/other/new");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`input`");
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        UNIT_ASSERT(issues.back().Severity == NYql::TSeverityIds::S_WARNING);
        UNIT_ASSERT_STRING_CONTAINS(issues.back().GetMessage(), R"(relative path "input")");
    }

    Y_UNIT_TEST(StreamingQueryWithoutSourceDatabase) {
        NYql::TIssues backupIssues;
        const TString ddl = "CREATE STREAMING QUERY q AS DO BEGIN INSERT INTO `/old/src/output` SELECT * FROM `input`; END DO;";
        const auto archive = BuildCreateStreamingQuery("q", "/old/src/q", ddl, /* database */ {}, "/old/src", backupIssues);
        UNIT_ASSERT_C(archive.StartsWith("-- database: \"\"\n"), backupIssues.ToString());

        for (auto sql : { archive, archive.substr(archive.find('\n') + 1) }) {
            NYql::TIssues issues;
            UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix = "/other/new";)");
            UNIT_ASSERT_STRING_CONTAINS(sql, "INSERT INTO `/other/new/output` SELECT * FROM `input`;");
            UNIT_ASSERT_VALUES_EQUAL_C(issues.Size(), 1, issues.ToString());
            UNIT_ASSERT(issues.back().Severity == NYql::TSeverityIds::S_WARNING);
            UNIT_ASSERT_STRING_CONTAINS(issues.back().GetMessage(), R"(relative path "input")");
        }

        NYql::TIssues issues;
        TString noRoot = ddl;
        UNIT_ASSERT(!RewriteCreateStreamingQuery(noRoot, "/other", "/other/new", "/other/new/q", issues));
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Expected a backup root");
    }

    Y_UNIT_TEST(LegacyViewWithSlashlessBackupRoot) {
        TString sql =
            "-- database: \"\"\n-- backup root: \"Root/src\"\n"
            "CREATE VIEW IF NOT EXISTS `v` WITH (security_invoker = TRUE) AS SELECT k FROM `/Root/src/t`;";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateViewQueryWithDatabase(sql, "/Root", "/Root/copy", "/Root/copy/v", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/Root/copy/t`");
        UNIT_ASSERT(!sql.Contains("`/Root/src/t`"));
    }

    Y_UNIT_TEST(SlashlessBackupRootWithoutDatabase) {
        TString sql = "-- backup root: \"src\"\nCREATE STREAMING QUERY q AS DO BEGIN SELECT * FROM `/src/input`; END DO;";
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other/new", "/other/new/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "FROM `/other/new/input`");
    }

    Y_UNIT_TEST(ExternalUseKeepsRemoteKeysAndViewDestination) {
        NYql::TIssues issues;
        auto sql = BuildCreateViewQuery("v", "/db/src/v", "USE `src/ds`; SELECT * FROM `/remote/keep`;", "/db", "/db/src", issues);
        UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateViewQuery(sql, "/new", /* restoreRootIsDatabase */ true, "/new/v", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "db.`/new/v`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/new/ds`");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/remote/keep`");
        UNIT_ASSERT(!sql.Contains("TablePathPrefix"));
    }

    Y_UNIT_TEST(AnsiLexerSurvivesBackupAndRestore) {
        const TString body = "PRAGMA TablePathPrefix = '/db/src/o''ne'; SELECT * FROM \"input\"\"1\";";

        for (const bool streaming : { false, true }) {
            NYql::TIssues issues;
            auto sql = streaming ? BuildCreateStreamingQuery("q", "/db/src/q",
                                       "--!ansi_lexer\nCREATE STREAMING QUERY q WITH (\n    RUN = TRUE\n) AS DO BEGIN\n--!ansi_lexer\n" + body +
                                           "\nEND DO;", "/db", "/db/src", issues)
                                 : BuildCreateViewQuery("q", "/db/src/q", "--!ansi_lexer\n" + body, "/db", "/db/src", issues);
            UNIT_ASSERT_C(!sql.empty() && issues.Empty(), issues.ToString());
            UNIT_ASSERT_C(sql.StartsWith("--!ansi_lexer"), sql);
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
            UNIT_ASSERT_C(sql.StartsWith("--!ansi_lexer"), sql);
            UNIT_ASSERT_STRING_CONTAINS(sql, "'/db/dst/o''ne'");
            UNIT_ASSERT_STRING_CONTAINS(sql, R"("input""1")");
        }
    }

    Y_UNIT_TEST(BodyLexerDirectivePrecedesImplicitPrefix) {
        NYql::TIssues issues;
        auto sql = Archive("--!syntax_v1\n--!ansi_lexer\n$input = 'input'; SELECT * FROM $input;", issues);
        UNIT_ASSERT_C(sql.StartsWith("-- database:"), sql << issues.ToString());
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
        UNIT_ASSERT_C(sql.StartsWith("CREATE STREAMING QUERY"), sql);
        UNIT_ASSERT_STRING_CONTAINS(sql, "AS DO BEGIN\n--!syntax_v1\n--!ansi_lexer\nPRAGMA TablePathPrefix = \"/db/dst\";");
        UNIT_ASSERT_STRING_CONTAINS(sql, "SELECT * FROM $input;");
    }

    Y_UNIT_TEST(AnsiOnlyDdlRequiresAnOuterDirective) {
        const TString body = "INSERT INTO `/db/src/out` SELECT * FROM `/db/src/in` WHERE Data != 'don''t copy';";
        for (const TString inner : { "", "--!ansi_lexer\n" }) {
            NYql::TIssues issues;
            UNIT_ASSERT(Archive(inner + body, issues).empty());
            UNIT_ASSERT(!issues.Empty());
        }
    }

    Y_UNIT_TEST(AnsiTextOutsideBodySettingsKeepsDefaultLexer) {
        for (const TString body :
            { "SELECT '--!ansi_lexer';", "-- ordinary comment\n--!ansi_lexer\nSELECT 1;", "SELECT 1;\n--!ansi_lexer\nSELECT 2;" }) {
            NYql::TIssues issues;
            auto sql = Archive(body, issues);
            UNIT_ASSERT_C(!sql.empty() && !sql.StartsWith("--!ansi_lexer"), sql << issues.ToString());
            UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
            UNIT_ASSERT_C(!sql.StartsWith("--!ansi_lexer"), sql);
            UNIT_ASSERT_STRING_CONTAINS(sql, body);
        }
    }

    Y_UNIT_TEST(RelocateAcrossDatabasesKeepsUnchangedIdentifierSpelling) {
        NYql::TIssues issues;
        auto sql = Archive(R"(SELECT * FROM `/db/src/in`;
SELECT * FROM `/db2/src/\x69n`;
PRAGMA TablePathPrefix = '/db/src';
SELECT * FROM plain_name;)", issues);
        UNIT_ASSERT_C(!sql.empty(), issues.ToString());
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/tenant/new", "/tenant/new/copy", "/tenant/new/copy/q", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "SELECT * FROM `/tenant/new/copy/in`");
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(SELECT * FROM `/db2/src/\x69n`)");
        UNIT_ASSERT_STRING_CONTAINS(sql, "SELECT * FROM plain_name");
    }

    Y_UNIT_TEST(ArchiveUnrecognizedViewSyntaxWithWarning) {
        NYql::TIssues issues;
        const auto sql =
            BuildCreateViewQuery("v`1", "/db/src/v`1", "--!ansi_lexer\nPRAGMA OrderedColumns;\nsome query", "/db", "/db/src", issues);
        UNIT_ASSERT_C(sql.StartsWith("--!ansi_lexer\n-- database: \"/db\"\n-- backup root: \"/db/src\"\n"), sql);
        UNIT_ASSERT_STRING_CONTAINS(sql, "PRAGMA OrderedColumns;");
        UNIT_ASSERT_STRING_CONTAINS(sql, "CREATE VIEW IF NOT EXISTS `v``1` WITH (security_invoker = TRUE) AS some query");
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        UNIT_ASSERT(issues.begin()->Severity == NYql::TSeverityIds::S_WARNING);
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Restorability of the view");
    }

    Y_UNIT_TEST(ViewContextMatchesTranslator) {
        NSQLv1Generated::TRule_sql_stmt_core statement;
        const auto* alternatives = statement.GetDescriptor()->FindOneofByName("Alt");
        UNIT_ASSERT(alternatives);

        for (int i = 0; i < alternatives->field_count(); ++i) {
            const auto* field = alternatives->field(i);
            statement.GetReflection()->MutableMessage(&statement, field);
            UNIT_ASSERT_VALUES_EQUAL_C(
                IsViewContextStatement(statement), NSQLTranslationV1::NeedUseForAllStatements(statement.GetAltCase()), field->name());
        }
    }

    Y_UNIT_TEST(RejectWriteInViewContext) {
        NYql::TIssues issues;
        TString sql = "INSERT INTO t SELECT 1; CREATE VIEW IF NOT EXISTS v WITH security_invoker = TRUE AS SELECT 1;";
        const auto original = sql;
        UNIT_ASSERT(!RewriteCreateViewQuery(sql, "/new", /* restoreRootIsDatabase */ true, "/new/v", issues));
        UNIT_ASSERT_VALUES_EQUAL(sql, original);
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Unexpected statement in the view context");
    }

    Y_UNIT_TEST(ViewBackupAndRestoreValidateDifferentStatements) {
        NYql::TIssues backupIssues;
        UNIT_ASSERT(BuildCreateViewQuery("v", "/db/v", "PRAGMA OrderedColumns; DROP VIEW v;", "/db", "/db", backupIssues).empty());
        UNIT_ASSERT_STRING_CONTAINS(backupIssues.ToString(), "Expected SELECT after the view context statements");

        for (const auto& [original, error] :
            TVector<std::pair<TString, TString>>{
                { "PRAGMA OrderedColumns; SELECT 1;", "Expected CREATE VIEW after the view context statements" },
                { "CREATE VIEW @v WITH security_invoker = TRUE AS SELECT 1;", "Expected a literal view name" },
            })
        {
            NYql::TIssues issues;
            auto sql = original;
            UNIT_ASSERT(!RewriteCreateViewQueryWithDatabase(sql, "/db", "/db/copy", "/db/copy/v", issues));
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), error);
            UNIT_ASSERT_VALUES_EQUAL(sql, original);
        }
    }

    Y_UNIT_TEST(InvalidClusterIdentifierRejectsViewAndStreamingQueryBackup) {
        const TString select = R"(SELECT * FROM `src/\xzz`.events;)";
        NYql::TIssues viewIssues;
        UNIT_ASSERT(BuildCreateViewQuery("v", "/db/src/v", select, "/db", "/db/src", viewIssues).empty());
        UNIT_ASSERT_STRING_CONTAINS(viewIssues.ToString(), "Invalid quoted identifier");

        NYql::TIssues streamingIssues;
        UNIT_ASSERT(Archive(select, streamingIssues).empty());
        UNIT_ASSERT_STRING_CONTAINS(streamingIssues.ToString(), "Invalid quoted identifier");
    }

    Y_UNIT_TEST(InvalidArchiveRootsPreserveReferencesAndReportWhy) {
        for (const auto& [root, warning] :
            TVector<std::pair<TString, TString>>{
                { "/db2/src", "outside backup database" },
                { "/db/src/../sibling", "contains dot only segments" },
            })
        {
            TString sql = TStringBuilder() << "-- database: \"/db\"\n-- backup root: \"" << root << "\"\n"
                                           << "CREATE STREAMING QUERY q AS DO BEGIN SELECT * FROM `/db/src/t` JOIN `src/u` ON true; END DO;";
            NYql::TIssues issues;
            UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/copy", "/db/copy/q", issues), issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sql, "FROM `/db/src/t` JOIN `src/u`");
            UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), warning);
            UNIT_ASSERT(issues.begin()->Severity == NYql::TSeverityIds::S_WARNING);
        }
    }

    Y_UNIT_TEST(ExplicitPrefixWithMultilineStringQuoting) {
        NYql::TIssues issues;
        auto sql = Archive("PRAGMA TablePathPrefix = @@/db/src/nested@@; SELECT * FROM input;", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/copy", "/db/copy/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix = "/db/copy/nested"; SELECT * FROM input;)");
    }

    Y_UNIT_TEST(LoopParameterShadowsNamedSourceOnlyInLoopBody) {
        const TString body = R"(
            $rows = SELECT * FROM `/db/src/input`;
            EVALUATE FOR $rows IN AsList('topic') DO BEGIN
                SELECT * FROM $rows;
            END DO ELSE DO BEGIN
                SELECT * FROM $rows;
            END DO;
            SELECT * FROM $rows;
        )";
        NYql::TIssues backupIssues;
        auto sql = Archive(body, backupIssues);
        UNIT_ASSERT_C(!sql.empty(), backupIssues.ToString());
        NYql::TIssues issues;
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/copy", "/db/copy/q", issues), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL_C(issues.Size(), 1, issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), R"(Check computed reference "$rows")");
        UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/copy/input`");
        UNIT_ASSERT_STRING_CONTAINS(sql, R"(PRAGMA TablePathPrefix = "/db/copy";)");
    }

    Y_UNIT_TEST(RecursiveCteKeepsItsOwnNameAndRelocatesSeedTable) {
        NYql::TIssues issues;
        auto sql = Archive(R"(WITH RECURSIVE `src/rows` AS (
            SELECT k FROM `src/seed` UNION ALL SELECT k + 1 FROM `src/rows` WHERE k < 10
        ) SELECT * FROM `src/rows`;)", issues);
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/db", "/db/dst", "/db/dst/q", issues), issues.ToString());
        UNIT_ASSERT_C(issues.Empty(), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "`dst/seed`");
        UNIT_ASSERT_VALUES_EQUAL_C(StringSplitter(sql).SplitByString("`src/rows`").Count() - 1, 3, sql);
    }

    Y_UNIT_TEST(RejectMalformedIdentifierOnRestore) {
        NYql::TIssues issues;
        auto sql = Archive("INSERT INTO `src/out` SELECT * FROM `src/in`;", issues);
        UNIT_ASSERT_C(!sql.empty(), issues.ToString());
        sql.replace(sql.find("src/in"), TStringBuf("src/in").size(), R"(src/\xzz)");
        const auto original = sql;
        UNIT_ASSERT(!RewriteCreateStreamingQuery(sql, "/new", "/new", "/new/q", issues));
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), "Invalid quoted identifier");
        UNIT_ASSERT_VALUES_EQUAL(sql, original);
    }

    Y_UNIT_TEST(ComputedReference) {
        NYql::TIssues issues;
        const TString body = R"($p = "/db/src/in"; $out = "out"; INSERT INTO $out SELECT * FROM $p;)";
        auto sql = Archive(body, issues);
        UNIT_ASSERT_C(!sql.empty(), issues.ToString());
        UNIT_ASSERT_VALUES_EQUAL(issues.Size(), 1);
        const auto& warning = issues.back();
        UNIT_ASSERT(warning.Severity == NYql::TSeverityIds::S_WARNING);
        UNIT_ASSERT_STRING_CONTAINS(warning.GetMessage(), R"(Restorability of the streaming query "/db/src/q" cannot be guaranteed.)");
        UNIT_ASSERT_STRING_CONTAINS(warning.GetMessage(), body);
        UNIT_ASSERT_VALUES_EQUAL(warning.GetSubIssues().size(), 2);
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), R"(Check computed reference "$out")");
        UNIT_ASSERT_STRING_CONTAINS(issues.ToString(), R"(Check computed reference "$p")");
        UNIT_ASSERT_C(RewriteCreateStreamingQuery(sql, "/other", "/other", "/other/q", issues), issues.ToString());
        UNIT_ASSERT_STRING_CONTAINS(sql, "SELECT * FROM $p");
    }

    Y_UNIT_TEST(BoundCluster) {
        const TString context = R"(
            $cluster = "/db/src/ds";
            USE $cluster;
            $events = (SELECT * FROM `/db/src/remote_topic`);
            USE db;
            PRAGMA TablePathPrefix = "/db/src";
        )";
        const TString select = "SELECT * FROM $events UNION ALL SELECT * FROM `/db/src/local_topic`";

        for (const bool streaming : { false, true }) {
            NYql::TIssues backupIssues;
            auto sql = streaming ? Archive(context + "INSERT INTO `out` " + select + ";", backupIssues)
                                 : BuildCreateViewQuery("q", "/db/src/q", context + select, "/db", "/db/src", backupIssues);
            UNIT_ASSERT_C(!sql.empty(), backupIssues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(backupIssues.ToString(), R"(Check computed reference "$cluster")");

            NYql::TIssues restoreIssues;
            const auto restore = streaming ? RewriteCreateStreamingQuery : RewriteCreateViewQueryWithDatabase;
            UNIT_ASSERT_C(restore(sql, "/db", "/db/copy", "/db/copy/q", restoreIssues), restoreIssues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(restoreIssues.ToString(), R"(Check computed reference "$cluster")");
            UNIT_ASSERT_STRING_CONTAINS(sql, "/db/src/ds");
            UNIT_ASSERT_STRING_CONTAINS(sql, "USE $cluster");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/src/remote_topic`");
            UNIT_ASSERT_STRING_CONTAINS(sql, "`/db/copy/local_topic`");
        }
    }

    Y_UNIT_TEST(RejectRuntimeSettingAndExtraStatement) {
        NYql::TIssues issues;
        const auto sql = Archive("SELECT 1;", issues);
        UNIT_ASSERT_C(!sql.empty(), issues.ToString());
        auto extra = sql + "DROP TABLE t;";
        UNIT_ASSERT(!RewriteCreateStreamingQuery(extra, "/db", "/db", "/db/q", issues));
        auto run = sql;
        run.replace(run.find("RESOURCE_POOL"), strlen("RESOURCE_POOL"), "RUN");
        UNIT_ASSERT(!RewriteCreateStreamingQuery(run, "/db", "/db", "/db/q", issues));
    }

    Y_UNIT_TEST(RejectOtherStatement) {
        NYql::TIssues backupIssues;
        UNIT_ASSERT(BuildCreateStreamingQuery("q", "/db/src/q", "SELECT 1;", "/db", "/db/src", backupIssues).empty());
        UNIT_ASSERT_VALUES_EQUAL(backupIssues.Size(), 1);
        UNIT_ASSERT(backupIssues.back().Severity == NYql::TSeverityIds::S_ERROR);
        UNIT_ASSERT_STRING_CONTAINS(backupIssues.ToString(), "Expected a single CREATE STREAMING QUERY");

        NYql::TIssues restoreIssues;
        const TString original = "-- database: \"/db\"\n-- backup root: \"/db/src\"\nSELECT 1;";
        TString query = original;
        UNIT_ASSERT(!RewriteCreateStreamingQuery(query, "/new", "/new", "/new/q", restoreIssues));
        UNIT_ASSERT_STRING_CONTAINS(restoreIssues.ToString(), "Expected a single CREATE STREAMING QUERY");
        UNIT_ASSERT_VALUES_EQUAL(query, original);
    }

    Y_UNIT_TEST(ParseResetsAnsiLexer) {
        const TString sql = "CREATE STREAMING QUERY q AS DO BEGIN SELECT 1; END DO;";
        NSQLv1Generated::TRule_sql_query ast;
        NYql::TIssues issues;
        TQueryTokens parsed;
        UNIT_ASSERT_C(parsed.Parse("--!ansi_lexer\n" + sql, ast, issues), issues.ToString());
        UNIT_ASSERT(parsed.AnsiLexer);
        UNIT_ASSERT_C(parsed.Parse(sql, ast, issues), issues.ToString());
        UNIT_ASSERT(!parsed.AnsiLexer);
    }
}

}   // namespace NYdb::NDump
