#include <ydb/core/kqp/sql/translator.h>

#include <yql/essentials/sql/sql.h>

#include <library/cpp/testing/unittest/registar.h>

#include <google/protobuf/arena.h>
#include <google/protobuf/message.h>

namespace NKikimr::NKqp {
    namespace {

        NSQLTranslation::TTranslationSettings MakeSettings() {
            NSQLTranslation::TTranslationSettings settings;
            settings.SyntaxVersion = 1;
            settings.DefaultCluster = "db";
            settings.ClusterMapping["db"] = "kikimr";
            return settings;
        }

    } // namespace

    Y_UNIT_TEST_SUITE(KqpSqlTranslator) {
        Y_UNIT_TEST(LeadingTableBindings) {
            struct TCase {
                TStringBuf Query;
                TStringBuf Value;
                TStringBuf Rest;
            };
            for (const auto& c : std::initializer_list<TCase>{
                     // ydb_fdw sends the remaining settings on the same line.
                     {"PRAGMA ydb.TableBindings = '{\"version\":1}'; PRAGMA TablePathPrefix = '/Root';\nSELECT 1",
                      "{\"version\":1}", " PRAGMA TablePathPrefix = '/Root';\nSELECT 1"},
                     // Only the binding statement is parsed, even if the rest is not valid SQL.
                     {"PRAGMA ydb.TableBindings = '{}'; SELECT 'unfinished", "{}", " SELECT 'unfinished"},
                     {"pragma YDB.table_bindings='{}';\r\nSELECT 1", "{}", "\r\nSELECT 1"},
                     {"/* bindings */ PRAGMA kikimr.TableBindings = \"{\\\"a\\\":\\\"b'c;\\\"}\"; -- note\nSELECT 1",
                      "{\"a\":\"b'c;\"}", " -- note\nSELECT 1"},
                 }) {
                const auto actual = SplitTableBindings(c.Query);
                UNIT_ASSERT_C(actual, c.Query);
                UNIT_ASSERT_VALUES_EQUAL(actual->Value, c.Value);
                UNIT_ASSERT_VALUES_EQUAL(actual->Rest, c.Rest);
            }
            for (const auto* query : {
                     "PRAGMA ydb.TableBindings = '{}'",
                     "PRAGMA ydb.TableBindings = '{}' -- ;\nSELECT 1",
                     "PRAGMA ydb.TablePathPrefix = '/Root'; SELECT 1",
                     "PRAGMA TableBindings = '{}'; SELECT 1",
                     "PRAGMA yt.TableBindings = '{}'; SELECT 1",
                     "PRAGMA ydb.TableBindings = '{}'u; SELECT 1",
                     "EXPLAIN PRAGMA ydb.TableBindings = '{}'; SELECT 1",
                     "PRAGMA TablePathPrefix = '/Root'; PRAGMA ydb.TableBindings = '{}'; SELECT 1",
                     "SELECT 1; PRAGMA ydb.TableBindings = '{}';",
                     "PRAGMA ydb.TableBindings = '{}; SELECT 1",
                     "--!ansi_lexer\nPRAGMA ydb.TableBindings = '{}'; SELECT 1",
                     "--!syntax_pg\nPRAGMA ydb.TableBindings = '{}'; SELECT 1",
                 }) {
                UNIT_ASSERT_C(!SplitTableBindings(query), query);
            }
        }

        Y_UNIT_TEST(ScalarRemoteEmbedderAliases) {
            NSQLTranslation::TTranslators translators(nullptr, MakeKqpSqlV1Translator(false), nullptr);
            const auto settings = MakeSettings();
            for (const auto* query : {
                     "SELECT ApplyRemoteEmbedder('текст', 'model', 'url', 'secret');",
                     "SELECT applyremoteembedder /* comment */ ('text', 'model', 'url', 'secret');",
                     "SELECT Apply_Remote_Embedder('text', 'model', 'url', 'secret');",
                     "SELECT `ApplyRemoteEmbedder`('text', 'model', 'url', 'secret');",
                     "SELECT `\\x41pplyRemoteEmbedder`('text', 'model', 'url', 'secret');",
                     "--!ansi_lexer\nSELECT \"ApplyRemoteEmbedder\"('text', 'model', 'url', 'secret');",
                     "SELECT 1 IN ApplyRemoteEmbedder('text', 'model', 'url', 'secret');",
                 }) {
                const auto result = NSQLTranslation::SqlToYql(translators, query, settings);
                UNIT_ASSERT_C(result.IsOk(), result.Issues.ToString());
                UNIT_ASSERT_STRING_CONTAINS(result.Root->ToString(), "Knn.ApplyRemoteEmbedder");
            }
        }

        Y_UNIT_TEST(StreamRemoteEmbedderAlias) {
            NSQLTranslation::TTranslators translators(nullptr, MakeKqpSqlV1Translator(false), nullptr);
            const auto settings = MakeSettings();
            const TString query = R"(
            $requests = AsList(AsStruct('текст' AS Text, 1 AS PassThrough));
            SELECT Embedding, Status, PassThrough FROM (
                PROCESS AS_TABLE($requests)
                USING applyremoteembedder(TableRows(), 'model', 'url', 'secret', 32, 10240, 5)
            );
            SELECT ApplyRemoteEmbedder('text', 'model', 'url', 'secret');
        )";

            const auto result = NSQLTranslation::SqlToYql(translators, query, settings);
            UNIT_ASSERT_C(result.IsOk(), result.Issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(result.Root->ToString(), "Knn.ApplyRemoteEmbedder");

            TVector<NYql::TStmtParseInfo> statements;
            const auto parts = NSQLTranslation::SqlToAstStatements(translators, query, settings, nullptr, nullptr, &statements);
            UNIT_ASSERT_VALUES_EQUAL(parts.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(statements.size(), parts.size());
            UNIT_ASSERT_C(parts[0].IsOk(), parts[0].Issues.ToString());
            UNIT_ASSERT_C(parts[1].IsOk(), parts[1].Issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(parts[0].Root->ToString(), "Knn.ApplyRemoteEmbedder");
            UNIT_ASSERT_STRING_CONTAINS(parts[1].Root->ToString(), "Knn.ApplyRemoteEmbedder");

            const auto ansi = NSQLTranslation::SqlToYql(translators, R"(--!ansi_lexer
            PROCESS AS_TABLE(AsList(AsStruct('text' AS Text, 1 AS PassThrough)))
            USING "ApplyRemoteEmbedder"(TableRows(), 'model', 'url', 'secret');
        )", settings);
            UNIT_ASSERT_C(ansi.IsOk(), ansi.Issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(ansi.Root->ToString(), "Knn.ApplyRemoteEmbedder");
        }

        Y_UNIT_TEST(RemoteEmbedderNonAliasOccurrences) {
            NSQLTranslation::TTranslators translators(nullptr, MakeKqpSqlV1Translator(false), nullptr);
            const auto settings = MakeSettings();
            const auto result = NSQLTranslation::SqlToYql(translators, R"(
            CREATE TABLE ApplyRemoteEmbedder (id Int64, PRIMARY KEY (id));
            $ApplyRemoteEmbedder = ($x) -> { RETURN $x; };
            SELECT $ApplyRemoteEmbedder('ApplyRemoteEmbedder()'), Other::ApplyRemoteEmbedder(1);
        )", settings);
            UNIT_ASSERT_C(result.IsOk(), result.Issues.ToString());
            const auto ast = result.Root->ToString();
            UNIT_ASSERT_STRING_CONTAINS(ast, "ApplyRemoteEmbedder()");
            UNIT_ASSERT_STRING_CONTAINS(ast, "Other.ApplyRemoteEmbedder");
            UNIT_ASSERT(!TStringBuf(ast).Contains("Knn.ApplyRemoteEmbedder"));
        }

        Y_UNIT_TEST(RemoteEmbedderAliasSkipsStoredSqlSubtrees) {
            NSQLTranslation::TTranslators aliases(nullptr, MakeKqpSqlV1Translator(false), nullptr);
            NSQLTranslation::TTranslators standard(nullptr, MakeKqpSqlV1Translator(false, /*enableRemoteEmbedderAlias=*/false), nullptr);
            google::protobuf::Arena arena;
            auto settings = MakeSettings();
            settings.Arena = &arena;
            for (const auto* ddl : {
                     "CREATE VIEW v AS SELECT ApplyRemoteEmbedder('text', 'model', 'url', 'secret') AS embedding;",
                     "CREATE VIEW v AS DO BEGIN SELECT ApplyRemoteEmbedder('text', 'model', 'url', 'secret') AS embedding; END DO;",
                     "CREATE TABLE t (id Int32, v Uint32 GENERATED ALWAYS AS (ApplyRemoteEmbedder('text', 'model', 'url', 'secret').Status) STORED, PRIMARY KEY (id));",
                     "ALTER TABLE t ADD COLUMN v Uint32 AS (ApplyRemoteEmbedder('text', 'model', 'url', 'secret').Status) VIRTUAL;",
                     "$value = ApplyRemoteEmbedder('text', 'model', 'url', 'secret'); CREATE VIEW v AS SELECT $value AS embedding;",
                 }) {
                NYql::TIssues issues;
                const auto* actual = NSQLTranslation::SqlAST(aliases, ddl, "test", issues, 10, settings);
                UNIT_ASSERT_C(actual, issues.ToString());
                const auto* expected = NSQLTranslation::SqlAST(standard, ddl, "test", issues, 10, settings);
                UNIT_ASSERT_C(expected, issues.ToString());
                UNIT_ASSERT_VALUES_EQUAL(actual->SerializeAsString(), expected->SerializeAsString());
            }

            const auto sibling = NSQLTranslation::SqlToYql(aliases, R"(
            $value = ApplyRemoteEmbedder('text', 'model', 'url', 'secret');
            SELECT $value;
            CREATE TABLE t (id Int32, v Int32 AS (id + 1) STORED, PRIMARY KEY (id));
        )", settings);
            UNIT_ASSERT_C(sibling.IsOk(), sibling.Issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(sibling.Root->ToString(), "Knn.ApplyRemoteEmbedder");
        }

        Y_UNIT_TEST(RemoteEmbedderStoredSqlRequiresQualifiedName) {
            NSQLTranslation::TTranslators standard(nullptr, MakeKqpSqlV1Translator(false, /*enableRemoteEmbedderAlias=*/false), nullptr);
            auto settings = MakeSettings();
            settings.Mode = NSQLTranslation::ESqlMode::LIMITED_VIEW;
            const auto bare = NSQLTranslation::SqlToYql(standard,
                                                        "SELECT ApplyRemoteEmbedder('text', 'model', 'url', 'secret') AS embedding;", settings);
            UNIT_ASSERT(!bare.IsOk());
            UNIT_ASSERT_STRING_CONTAINS(bare.Issues.ToString(), "Unknown builtin: ApplyRemoteEmbedder");
            const auto qualified = NSQLTranslation::SqlToYql(standard,
                                                             "SELECT Knn::ApplyRemoteEmbedder('text', 'model', 'url', 'secret') AS embedding;", settings);
            UNIT_ASSERT_C(qualified.IsOk(), qualified.Issues.ToString());
            UNIT_ASSERT_STRING_CONTAINS(qualified.Root->ToString(), "Knn.ApplyRemoteEmbedder");
        }
    } // Y_UNIT_TEST_SUITE(KqpSqlTranslator)

} // namespace NKikimr::NKqp
