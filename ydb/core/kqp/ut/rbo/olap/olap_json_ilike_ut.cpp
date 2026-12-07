#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/ut/olap/helpers/local.h>
#include <ydb/core/kqp/ut/olap/helpers/test_case.h>
#include <ydb/core/tx/columnshard/engines/scheme/objects_cache.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>

#include <yql/essentials/ast/yql_ast.h>

#include <util/string/join.h>

#include <algorithm>
#include <cctype>
#include <limits>

namespace NKikimr::NKqp {

using namespace NYdb;

namespace {

// The OLAP program of the first column read of a query AST: its KqpOlapFilter, or with `withProjections` its KqpOlapProjections
// when it has them, with the let bindings inlined, atoms printed by their content and the arguments named by their order,
// so that both optimizers print the same program the same way.
class TOlapProgramPrinter {
public:
    explicit TOlapProgramPrinter(const TString& ast)
        : Ast(NYql::ParseAst(ast))
    {
        UNIT_ASSERT_C(Ast.IsOk(), ast);
        CollectLets(*Ast.Root);
    }

    TString Print(bool withProjections) {
        const auto* program = withProjections ? FindCallable(*Ast.Root, "KqpOlapProjections") : nullptr;
        if (!program) {
            program = FindCallable(*Ast.Root, "KqpOlapFilter");
        }
        if (!program) {
            return {};
        }
        TStringBuilder out;
        Print(*program, out);
        return out;
    }

    // The columns the first column read fetches, and those its program returns to compute.
    TString PrintReadColumns() const {
        const auto* read = FindCallable(*Ast.Root, "KqpBlockReadOlapTableRanges");
        if (!read) {
            read = FindCallable(*Ast.Root, "KqpReadOlapTableRanges");
        }
        if (!read) {
            return {};
        }
        // (KqpBlockReadOlapTableRanges table ranges columns settings explainPrompt process)
        const auto columns = PrintColumns(*read->GetChild(3));
        const auto* extractMembers = FindInlined(*read->GetChild(6), "TKqpOlapExtractMembers");
        return TStringBuilder() << "read " << columns << ", output " << (extractMembers ? PrintColumns(*extractMembers->GetChild(2)) : columns);
    }

    // Whether column shards compute an aggregate in the program of a read.
    bool HasOlapAggregate() const {
        return FindCallable(*Ast.Root, "TKqpOlapAgg");
    }

    // The number of column reads, so a test can tell a read its consumers share from a read copied for each of them.
    size_t CountReads() const {
        return CountCallables(*Ast.Root, "KqpBlockReadOlapTableRanges") + CountCallables(*Ast.Root, "KqpReadOlapTableRanges");
    }

private:
    static size_t CountCallables(const NYql::TAstNode& node, TStringBuf name) {
        if (!node.IsList()) {
            return 0;
        }
        size_t count = node.GetChildrenCount() > 0 && IsAtom(*node.GetChild(0), name) ? 1 : 0;
        for (ui32 i = 0; i < node.GetChildrenCount(); ++i) {
            count += CountCallables(*node.GetChild(i), name);
        }
        return count;
    }

    static bool IsAtom(const NYql::TAstNode& node, TStringBuf content) {
        return node.IsAtom() && node.GetContent() == content;
    }

    // A bare $N atom names a let binding or a lambda argument. A quoted atom, such as a JSON path, is a value.
    static bool IsReference(const NYql::TAstNode& node) {
        const auto content = node.GetContent();
        return node.GetFlags() == NYql::TNodeFlags::Default && content.size() > 1 && content[0] == '$' &&
            std::all_of(content.begin() + 1, content.end(), [](char c) { return std::isdigit(static_cast<unsigned char>(c)); });
    }

    void CollectLets(const NYql::TAstNode& node) {
        if (!node.IsList()) {
            return;
        }
        if (node.GetChildrenCount() == 3 && IsAtom(*node.GetChild(0), "let") && node.GetChild(1)->IsAtom()) {
            Lets[node.GetChild(1)->GetContent()] = node.GetChild(2);
        }
        for (ui32 i = 0; i < node.GetChildrenCount(); ++i) {
            CollectLets(*node.GetChild(i));
        }
    }

    static const NYql::TAstNode* FindCallable(const NYql::TAstNode& node, TStringBuf name) {
        if (!node.IsList()) {
            return nullptr;
        }
        if (node.GetChildrenCount() > 0 && IsAtom(*node.GetChild(0), name)) {
            return &node;
        }
        for (ui32 i = 0; i < node.GetChildrenCount(); ++i) {
            if (const auto* found = FindCallable(*node.GetChild(i), name)) {
                return found;
            }
        }
        return nullptr;
    }

    // `node` without its quotes, with a let reference replaced by its binding.
    const NYql::TAstNode& Unwrap(const NYql::TAstNode& node) const {
        if (const auto* let = node.IsAtom() && IsReference(node) ? Lets.FindPtr(node.GetContent()) : nullptr) {
            return Unwrap(**let);
        }
        if (node.IsList() && node.GetChildrenCount() == 2 && IsAtom(*node.GetChild(0), "quote")) {
            return Unwrap(*node.GetChild(1));
        }
        return node;
    }

    // The first `name` callable in `node`, following its let references.
    const NYql::TAstNode* FindInlined(const NYql::TAstNode& node, TStringBuf name) const {
        const auto& current = Unwrap(node);
        if (!current.IsList()) {
            return nullptr;
        }
        if (current.GetChildrenCount() > 0 && IsAtom(*current.GetChild(0), name)) {
            return &current;
        }
        for (ui32 i = 0; i < current.GetChildrenCount(); ++i) {
            if (const auto* found = FindInlined(*current.GetChild(i), name)) {
                return found;
            }
        }
        return nullptr;
    }

    // The columns of a quoted list, sorted, as the optimizers list them in different orders.
    TString PrintColumns(const NYql::TAstNode& node) const {
        const auto& list = Unwrap(node);
        std::vector<TString> columns;
        for (ui32 i = 0; i < list.GetChildrenCount(); ++i) {
            columns.emplace_back(Unwrap(*list.GetChild(i)).GetContent());
        }
        std::sort(columns.begin(), columns.end());
        return TStringBuilder() << "(" << JoinSeq(" ", columns) << ")";
    }

    TString ArgumentName(TStringBuf argument) {
        return TStringBuilder() << "$" << Arguments.emplace(argument, Arguments.size()).first->second;
    }

    void Print(const NYql::TAstNode& node, TStringBuilder& out) {
        if (node.IsAtom()) {
            if (!IsReference(node)) {
                out << node.GetContent();
            } else if (const auto* let = Lets.FindPtr(node.GetContent())) {
                Print(**let, out);
            } else {
                out << ArgumentName(node.GetContent());
            }
            return;
        }
        // 'x is (quote x).
        if (node.GetChildrenCount() == 2 && IsAtom(*node.GetChild(0), "quote")) {
            Print(*node.GetChild(1), out);
            return;
        }
        // Both optimizers drop the columns compute does not need from the program output: the old one before the
        // projections, the new one after them. PrintReadColumns compares the columns, so the program skips it.
        if (node.GetChildrenCount() == 3 && (IsAtom(*node.GetChild(0), "TKqpOlapExtractMembers") || IsAtom(*node.GetChild(0), "KqpOlapExtractMembers"))) {
            Print(*node.GetChild(1), out);
            return;
        }
        // (block '((let ...) ... (return x))) is x, its lets are inlined.
        if (node.GetChildrenCount() == 2 && IsAtom(*node.GetChild(0), "block")) {
            const auto* body = node.GetChild(1);
            body = body->IsList() && body->GetChildrenCount() == 2 && IsAtom(*body->GetChild(0), "quote") ? body->GetChild(1) : body;
            for (ui32 i = 0; i < body->GetChildrenCount(); ++i) {
                const auto* item = body->GetChild(i);
                if (item->IsList() && item->GetChildrenCount() == 2 && IsAtom(*item->GetChild(0), "return")) {
                    Print(*item->GetChild(1), out);
                    return;
                }
            }
        }
        out << "(";
        for (ui32 i = 0; i < node.GetChildrenCount(); ++i) {
            out << (i ? " " : "");
            Print(*node.GetChild(i), out);
        }
        out << ")";
    }

    NYql::TAstParseResult Ast;
    THashMap<TStringBuf, const NYql::TAstNode*> Lets;
    THashMap<TStringBuf, ui32> Arguments;
};

// The rows of a result, each with its columns by name, in a fixed order, so that a different column order of SELECT * does not matter.
std::vector<TString> CanonicalRows(const TResultSet& resultSet) {
    std::vector<TString> rows;
    TResultSetParser parser(resultSet);
    while (parser.TryNextRow()) {
        std::vector<TString> columns;
        for (size_t i = 0; i < resultSet.ColumnsCount(); ++i) {
            columns.push_back(TStringBuilder() << resultSet.GetColumnsMeta()[i].Name << "=" << FormatValueYson(parser.GetValue(i)));
        }
        std::sort(columns.begin(), columns.end());
        rows.push_back(JoinSeq(";", columns));
    }
    std::sort(rows.begin(), rows.end());
    return rows;
}

struct TQueryOutcome {
    TString Program;
    TString ReadColumns;
    bool OlapAggregate = false;
    std::vector<TString> Rows;
    size_t ReadCount = 0;
};

std::vector<TQueryOutcome> RunQueries(bool newRbo, const std::function<void(TKikimrRunner&)>& prepare, const std::vector<TString>& queries,
                                      bool withProjections) {
    // Column-shard schema caches are process-wide and keyed by path ID, which every new runner reuses.
    NOlap::TSchemaCachesManager::DropCaches();
    auto settings = TKikimrSettings().SetColumnShardAlterObjectEnabled(true).SetWithSampleTables(false);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapSink(true);
    settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(newRbo);
    // The release defaults this feature off; exercise projection pushdown explicitly.
    settings.AppConfig.MutableTableServiceConfig()->SetEnableOlapPushdownProjections(true);
    // A query the new optimizer cannot compile must fail, not run with the old one.
    settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
    TKikimrRunner kikimr(settings);
    prepare(kikimr);

    std::vector<TQueryOutcome> outcomes;
    auto session = kikimr.GetQueryClient().GetSession().GetValueSync().GetSession();
    for (const auto& query : queries) {
        auto result = session.ExecuteQuery(query, NQuery::TTxControl::NoTx(), NQuery::TExecuteQuerySettings().StatsMode(NQuery::EStatsMode::Full))
            .ExtractValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), (newRbo ? "new" : "old") << " optimizer, " << query << ": " << result.GetIssues().ToString());
        TOlapProgramPrinter printer(TString{*result.GetStats()->GetAst()});
        outcomes.push_back({printer.Print(withProjections), printer.PrintReadColumns(), printer.HasOlapAggregate(),
                            CanonicalRows(result.GetResultSet(0)), printer.CountReads()});
    }
    return outcomes;
}

// The new optimizer gives the column shard the same program as the old one, the read fetches and returns the same
// columns, an aggregate is pushed to column shards when the old one pushes it, and the query returns the same rows.
// The projections are compared only with `withProjections`: the new optimizer pushes some projections the old one does
// not. Returns the outcomes of the new optimizer, so that a test can check what both push.
std::vector<TQueryOutcome> CheckSameAsOldOptimizer(const std::function<void(TKikimrRunner&)>& prepare,
                                                   const std::vector<TString>& queries, bool withProjections = false) {
    const auto oldOutcomes = RunQueries(false, prepare, queries, withProjections);
    auto newOutcomes = RunQueries(true, prepare, queries, withProjections);
    for (size_t i = 0; i < queries.size(); ++i) {
        UNIT_ASSERT_VALUES_EQUAL_C(newOutcomes[i].Program, oldOutcomes[i].Program, queries[i]);
        UNIT_ASSERT_VALUES_EQUAL_C(newOutcomes[i].ReadColumns, oldOutcomes[i].ReadColumns, queries[i]);
        UNIT_ASSERT_VALUES_EQUAL_C(newOutcomes[i].OlapAggregate, oldOutcomes[i].OlapAggregate, queries[i]);
        UNIT_ASSERT_VALUES_EQUAL_C(JoinSeq("\n", newOutcomes[i].Rows), JoinSeq("\n", oldOutcomes[i].Rows), queries[i]);
    }
    return newOutcomes;
}

void ExecuteSchemeQueries(TKikimrRunner& kikimr, const std::vector<TString>& queries) {
    auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
    for (const auto& query : queries) {
        const auto result = session.ExecuteSchemeQuery(query).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), query << ": " << result.GetIssues().ToString());
    }
}

void BulkUpsertJson(TKikimrRunner& kikimr, const std::vector<std::pair<ui64, std::optional<std::string>>>& rows) {
    TValueBuilder builder;
    builder.BeginList();
    for (const auto& [key, json] : rows) {
        builder.AddListItem().BeginStruct().AddMember("Col1").Uint64(key).AddMember("Col2").OptionalJsonDocument(json).EndStruct();
    }
    builder.EndList();
    const auto result = kikimr.GetTableClient().BulkUpsert("/Root/ColumnTable", builder.Build()).GetValueSync();
    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
}

const TString CreateColumnTable = R"(
    CREATE TABLE `/Root/ColumnTable` (
        Col1 Uint64 NOT NULL,
        Col2 JsonDocument,
        PRIMARY KEY (Col1)
    )
    PARTITION BY HASH(Col1)
    WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
)";

const TString UseSubColumns = R"(
    ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=ALTER_COLUMN, NAME=Col2, `DATA_ACCESSOR_CONSTRUCTOR.CLASS_NAME`=`SUB_COLUMNS`,
        `DATA_EXTRACTOR_CLASS_NAME`=`JSON_SCANNER`)
)";

} // namespace

// Ported from ut/olap/types/json_ut.cpp and ut/olap/kqp_olap_ut.cpp: the selects of the JSON and simple ILIKE tests.
// Their scripts write data with REPLACE INTO ... VALUES, which the new optimizer does not support, so instead of running
// them the tests write the same data with bulk upserts and check each select against the old optimizer.
Y_UNIT_TEST_SUITE(KqpRboOlapCompat) {

    // ComplexPathVariants.
    Y_UNIT_TEST(JsonPathsSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {CreateColumnTable, UseSubColumns});
            BulkUpsertJson(kikimr, {{1, R"({"a":{"b":"nested"},"a.b":"flat","a[0]":{"b":"literal"},"a":[{"b":"array"}],"":{"x":"empty"},)"
                                        R"("q\"u":{"b":"quote"},"slash/key":{"b":"slash"},"?":{"x":"question"}})"}});
            BulkUpsertJson(kikimr, {{1, R"({"a":{"b":"merged_nested"},"a.b":"merged_flat","a[0]":{"b":"merged_literal"},)"
                                        R"("a":[{"b":"merged_array"}],"":{"x":"merged_empty"},"q\"u":{"b":"merged_quote"},)"
                                        R"("slash\/key":{"b":"merged_slash"},"?":{"x":"merged_question"}})"}});
        }, {
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a.b") = "merged_nested")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a\".\"b\"") = "merged_nested")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.'a'.'b'") = "merged_nested")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b\"") = "merged_flat")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a[0]\".b") = "merged_literal")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a[0].b") = "merged_array")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"\".x") = "merged_empty")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, @@$."q\"u".b@@) = "merged_quote")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, @@$."slash/key".b@@) = "merged_slash")q",
            R"q(SELECT Col1 FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"?\".x") = "merged_question")q",
        });
    }

    // BloomMixIndexesVariants, BloomCategoryIndexesVariants and BloomNGrammIndexesVariants.
    Y_UNIT_TEST(JsonIndexesSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {CreateColumnTable, UseSubColumns});
            BulkUpsertJson(kikimr, {{1, R"({"a.b.c" : "a1"})"}, {2, R"({"a.b.c" : "a2"})"}, {3, R"({"b.c.d" : "b3"})"},
                                    {4, R"({"b.c.d" : "b4", "a" : "a4"})"}});
            BulkUpsertJson(kikimr, {{11, R"({"a.b.c" : "1a1"})"}, {12, R"({"a.b.c" : "1a2"})"}, {13, R"({"b.c.d" : "1b3"})"},
                                    {14, R"({"b.c.d" : "1b4", "a" : "a4"})"}});
            ExecuteSchemeQueries(kikimr, {
                R"(ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=a_index, TYPE=CATEGORY_BLOOM_FILTER,
                    FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`))",
                R"(ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_b, TYPE=BLOOM_NGRAMM_FILTER,
                    FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : false, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"b.c.d"'}}`))",
                R"(ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=index_ngramm_a, TYPE=BLOOM_NGRAMM_FILTER,
                    FEATURES=`{"column_name" : "Col2", "ngramm_size" : 3, "hashes_count" : 2, "filter_size_bytes" : 4096,
                        "records_count" : 1024, "case_sensitive" : true, "data_extractor" : {"class_name" : "SUB_COLUMN", "sub_column_name" : '"a"'}}`))",
            });
            BulkUpsertJson(kikimr, {{10, std::nullopt}});
            ExecuteSchemeQueries(kikimr, {
                R"(ALTER OBJECT `/Root/ColumnTable` (TYPE TABLE) SET (ACTION=UPSERT_INDEX, NAME=b_index, TYPE=CATEGORY_BLOOM_FILTER,
                    FEATURES=`{"column_name" : "Col2", "false_positive_probability" : 0.01}`))",
            });
        }, {
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "a1" AND JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" AND JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a.b.c\"") = "1a1" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") = "1b4" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "%1b4%" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1b4%" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "%1B4" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") ilike "1b5" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "1b5" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.a") = "a4" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"a\"") = "a4" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d111\"") = "1b5" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b3" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1b5" ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` ORDER BY Col1)q",
            R"q(SELECT * FROM `/Root/ColumnTable` WHERE JSON_VALUE(Col2, "$.\"b.c.d\"") like "1B3" ORDER BY Col1)q",
        });
    }

    // Json_GetValue*, JsonDoc_GetValue*, Json_Exists, JsonDoc_Exists, Json_Query, MixedJsonAndOlapApply,
    // JsonValuePushedIntoOlapApply, JsonValueUsedBySeveralPushedPredicates, JsonValueWithReturningTypeIsNotPushedAsOlapJsonValue
    // and JsonValueExternalArgsDoNotWidenPushdown.
    Y_UNIT_TEST(JsonFunctionsSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            TTableWithNullsHelper(kikimr).CreateTableWithNulls();
            WriteTestDataForTableWithNulls(kikimr, "/Root/tableWithNulls");
        }, {
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1"), JSON_VALUE(jsondoc, "$.col1") FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") = "val1" AND id = 1)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.'col-abc'"), JSON_VALUE(jsondoc, "$.'col-abc'") FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.'col-abc'") = "val-abc" AND id = 1)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1" RETURNING String), JSON_VALUE(jsondoc, "$.col1") FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1" RETURNING String) = "val1" AND id = 1)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Int), JSON_VALUE(jsondoc, "$.obj.obj_col2_int" RETURNING Int) FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Int) = 16 AND id = 1)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1"), JSON_VALUE(jsondoc, "$.col1") FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.col1") = "val1" AND id = 6)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1"), JSON_VALUE(jsondoc, "$.col1" RETURNING String) FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.col1" RETURNING String) = "val1" AND id = 6)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.obj.obj_col2_int"), JSON_VALUE(jsondoc, "$.obj.obj_col2_int" RETURNING Int) FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.obj.obj_col2_int" RETURNING Int) = 16 AND id = 6)q",
            R"q(SELECT id, JSON_EXISTS(jsonval, "$.col1"), JSON_EXISTS(jsondoc, "$.col1") FROM `/Root/tableWithNulls` WHERE JSON_EXISTS(jsonval, "$.col1") AND level = 1)q",
            R"q(SELECT id, JSON_EXISTS(jsonval, "$.col1"), JSON_EXISTS(jsondoc, "$.col1") FROM `/Root/tableWithNulls` WHERE JSON_EXISTS(jsondoc, "$.col1") AND id = 6)q",
            R"q(SELECT id, JSON_QUERY(jsonval, "$.col1" WITH UNCONDITIONAL WRAPPER), JSON_QUERY(jsondoc, "$.col1" WITH UNCONDITIONAL WRAPPER) FROM `/Root/tableWithNulls` WHERE level = 1)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.\"col-abc\"") FROM `/Root/tableWithNulls` WHERE id = 1 AND JSON_VALUE(jsonval, "$.col1") = "val1" AND JSON_VALUE(jsonval, "$.\"col-abc\"") ilike "%A%b%" AND JSON_EXISTS(jsonval, "$.obj.obj_col2_int"))q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.\"col-abc\"") ILIKE "%A%b%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.\"col-abc\"") ILIKE "%A%b%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE CAST(JSON_VALUE(jsonval, "$.obj.obj_col2_int") AS Int32) + 1 > 16 AND id < 3 ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") || JSON_VALUE(jsonval, "$.\"col-abc\"") LIKE "val1%abc" AND id > 3 ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE COALESCE(JSON_VALUE(jsonval, "$.missing"), "dflt") = "dflt" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE IF(JSON_VALUE(jsonval, "$.col1") = "val1", 1, 0) = 1 ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") || JSON_VALUE(jsonval, "$.\"col-abc\"") = "val1val-abc" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") ILIKE "%V%1%" AND JSON_VALUE(jsonval, "$.col1") ILIKE "%a%l%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") ILIKE "%V%1%" AND CAST(JSON_VALUE(jsonval, "$.col1") AS String) ILIKE "%a%l%" AND JSON_VALUE(jsonval, "$.\"col-abc\"") ILIKE "%A%b%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") = "val1" AND JSON_VALUE(jsonval, "$.col1") ILIKE "%a%l%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") = "val1" OR JSON_VALUE(jsonval, "$.col1") = "val2" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") = JSON_VALUE(jsonval, "$.col1") ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") || JSON_VALUE(jsonval, "$.col1") ILIKE "VAL1val1" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING String) ILIKE "%1%6%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Utf8) ILIKE "%1%6%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE CAST(JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Date) AS Utf8) LIKE "1970%17" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE CAST(JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Int32) AS Utf8) ILIKE "%1%6%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Utf8) LIKE "%16%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.obj.obj_col2_int" RETURNING String) = "16" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Int32) = 16 ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.missing" DEFAULT "dflt" ON EMPTY) = "dflt" AND id <= 5 ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1" PASSING "unused"u AS v) = "val1" ORDER BY id)q",
            R"q(SELECT JSON_VALUE(jsonval, "$.obj.obj_col2_int" RETURNING Utf8) FROM `/Root/tableWithNulls` WHERE id = 1)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.obj" DEFAULT "none" ON ERROR) = "none" AND id <= 5 ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") IS NULL AND id < 8 ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsondoc, "$.col1") IS NOT NULL ORDER BY id)q",
            R"q(SELECT id FROM `/Root/tableWithNulls` WHERE JSON_VALUE(jsonval, "$.col1") IN ("val1", "val2") ORDER BY id)q",
        });
    }

    // JSON_VALUE projections over a filter the column shard cannot run, which reads other columns.
    // Not ported: a filter which reads the JSON column itself. The old optimizer then pushes the projection
    // as a new column named by its alias, while the new optimizer only pushes projections in place of their source column.
    Y_UNIT_TEST(JsonProjectionsOverRemainingFilterSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            TTableWithNullsHelper(kikimr).CreateTableWithNulls();
            WriteTestDataForTableWithNulls(kikimr, "/Root/tableWithNulls");
        }, {
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1") AS x FROM `/Root/tableWithNulls` WHERE resource_id || "x" != "x" ORDER BY id)q",
            R"q(SELECT id, JSON_VALUE(jsondoc, "$.col1") AS x FROM `/Root/tableWithNulls` WHERE resource_id || "x" != "x" ORDER BY id)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1") AS x FROM `/Root/tableWithNulls` WHERE level = 1 AND resource_id || "x" != "x" ORDER BY id)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1") AS a, JSON_VALUE(jsondoc, "$.col1") AS b FROM `/Root/tableWithNulls`
                WHERE resource_id || "x" != "x" ORDER BY id)q",
            R"q(SELECT id, JSON_VALUE(jsondoc, "$.obj.obj_col2_int") || "!" AS x FROM `/Root/tableWithNulls` WHERE resource_id || "x" != "x" ORDER BY id)q",
            R"q(SELECT id, JSON_VALUE(jsonval, "$.col1") AS x FROM `/Root/tableWithNulls` WHERE resource_id || "x" != "x" OR level = 2 ORDER BY id)q",
        }, /*withProjections=*/true);
    }

    // PredicatePushdown_FastAsciiContainsIgnoreCase, PredicatePushdown_IgnoreCaseUdfDifferentStringTypes and
    // PredicatePushdown_IgnoreCaseUdfUsesIndex.
    Y_UNIT_TEST(SimpleILikeSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {R"(
                CREATE TABLE `/Root/foo` (
                    id Int64 NOT NULL,
                    str String,
                    u_str Utf8,
                    PRIMARY KEY (id),
                    INDEX idx_u_str LOCAL USING bloom_ngram_filter ON (u_str)
                        WITH (ngram_size = 3, false_positive_probability = 0.01, case_sensitive = false)
                )
                PARTITION BY HASH(id)
                WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            )"});
            TValueBuilder rows;
            rows.BeginList();
            for (const auto& [id, value] : std::vector<std::pair<i64, std::optional<std::string>>>{
                     {1, "foobar"}, {2, "baz"}, {3, "fooqux"}, {4, std::nullopt}}) {
                rows.AddListItem().BeginStruct().AddMember("id").Int64(id).AddMember("str").OptionalString(value)
                    .AddMember("u_str").OptionalUtf8(value).EndStruct();
            }
            rows.EndList();
            const auto result = kikimr.GetTableClient().BulkUpsert("/Root/foo", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }, {
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str ILIKE '%foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str ILIKE '%FOO%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str ILIKE 'foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str ILIKE '%QUX' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str ILIKE 'BAZ' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str ILIKE '%nomatch%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE str NOT ILIKE '%foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%FOO%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE u_str ILIKE 'foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%QUX' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE u_str ILIKE 'BAZ' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%nomatch%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; SELECT id FROM `/Root/foo` WHERE u_str NOT ILIKE '%foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str ILIKE '%foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str ILIKE '%FOO%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str ILIKE 'foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str ILIKE '%QUX' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str ILIKE 'BAZ' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str ILIKE '%nomatch%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE str NOT ILIKE '%foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%FOO%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE u_str ILIKE 'foo%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%QUX' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE u_str ILIKE 'BAZ' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE u_str ILIKE '%nomatch%' ORDER BY id)q",
            R"q(PRAGMA OptimizeSimpleILike; PRAGMA AnsiLike; PRAGMA kikimr.OptEnableOlapFastAsciiIgnoreCase = "true"; SELECT id FROM `/Root/foo` WHERE u_str NOT ILIKE '%foo%' ORDER BY id)q",
        });
    }

    // As in the old optimizer, column shards do not return the columns that only the program or the ranges need.
    Y_UNIT_TEST(ReadColumnsSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {R"(
                CREATE TABLE `/Root/foo` (
                    id Int64 NOT NULL,
                    level Int32,
                    message String,
                    payload JsonDocument,
                    PRIMARY KEY (id)
                )
                PARTITION BY HASH(id)
                WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            )"});
            using TRow = std::tuple<i64, std::optional<i32>, std::optional<std::string>, std::optional<std::string>>;
            TValueBuilder rows;
            rows.BeginList();
            for (const auto& [id, level, message, payload] : std::vector<TRow>{
                     {1, 1, "foo", R"({"a":"x"})"}, {2, 2, "bar", R"({"a":"y"})"}, {3, 3, "foobar", std::nullopt},
                     {4, std::nullopt, std::nullopt, R"({"b":"z"})"}}) {
                rows.AddListItem().BeginStruct().AddMember("id").Int64(id).AddMember("level").OptionalInt32(level)
                    .AddMember("message").OptionalString(message).AddMember("payload").OptionalJsonDocument(payload).EndStruct();
            }
            rows.EndList();
            const auto result = kikimr.GetTableClient().BulkUpsert("/Root/foo", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }, {
            // Filter columns.
            R"q(SELECT id FROM `/Root/foo` WHERE level > 1 ORDER BY id)q",
            R"q(SELECT id, level FROM `/Root/foo` WHERE message LIKE "%foo%" ORDER BY id)q",
            R"q(SELECT id FROM `/Root/foo` WHERE level > 1 ORDER BY id LIMIT 2)q",
            // A filter column that the remaining compute filter reads too.
            R"q(SELECT id FROM `/Root/foo` WHERE level > 1 AND message || "x" = "barx")q",
            // No column but the row count.
            R"q(SELECT COUNT(*) FROM `/Root/foo` WHERE level > 1)q",
            R"q(SELECT 1 FROM `/Root/foo`)q",
            R"q(SELECT 1 FROM `/Root/foo` WHERE level > 1)q",
            R"q(SELECT 1 FROM `/Root/foo` WHERE level > 1 AND message LIKE "%foo%")q",
            R"q(SELECT 1 FROM `/Root/foo` WHERE id = 2)q",
            // A key column the ranges read.
            R"q(SELECT message FROM `/Root/foo` WHERE id = 2)q",
            // A filter column under a projection.
            R"q(SELECT JSON_VALUE(payload, "$.a") AS a FROM `/Root/foo` WHERE level > 1 ORDER BY a)q",
        }, /*withProjections=*/true);
    }

    // As in the old optimizer, column shards compute MIN and MAX of floating-point values, ignoring NaN, the sum of a
    // Float column without keys and the sum of an Interval column.
    Y_UNIT_TEST(FloatAggregatesSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {R"(
                CREATE TABLE `/Root/foo` (
                    id Uint64 NOT NULL, k Int32, f Float, d Double, g Float, iv Interval, v Int64,
                    PRIMARY KEY (id)
                )
                PARTITION BY HASH(id)
                WITH (STORE = COLUMN, PARTITION_COUNT = 1);
            )"});
            // In Float, 2^24 + 1 rounds back to 2^24, so the Float sum depends on how it is computed.
            const double nan = std::numeric_limits<double>::quiet_NaN();
            TValueBuilder rows;
            rows.BeginList();
            for (ui64 id = 1; id <= 12; ++id) {
                const double d = id <= 2 ? 1.0 : id <= 4 ? nan : id <= 6 ? 3.0 : 2.0;
                rows.AddListItem().BeginStruct().AddMember("id").Uint64(id).AddMember("k").OptionalInt32(id % 2)
                    .AddMember("f").OptionalFloat(id <= 2 ? 16777216.f : 1.f).AddMember("d").OptionalDouble(d)
                    .AddMember("g").OptionalFloat(static_cast<float>(d)).AddMember("iv").OptionalInterval(id * 1000000)
                    .AddMember("v").OptionalInt64(id).EndStruct();
            }
            rows.EndList();
            const auto result = kikimr.GetTableClient().BulkUpsert("/Root/foo", rows.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }, {
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT SUM(f) AS s FROM `/Root/foo`)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT MIN(d) AS mn, MAX(d) AS mx FROM `/Root/foo`)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, MIN(d) AS mn, MAX(d) AS mx FROM `/Root/foo` GROUP BY k)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT MIN(g) AS mn, MAX(g) AS mx FROM `/Root/foo`)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, MIN(g) AS mn, MAX(g) AS mx FROM `/Root/foo` GROUP BY k)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT SUM(iv) AS s FROM `/Root/foo`)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, SUM(iv) AS s FROM `/Root/foo` GROUP BY k)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT MIN(d) AS mn, SUM(v) AS s FROM `/Root/foo`)q",
            R"q(PRAGMA Kikimr.OptEnableOlapPushdownAggregate = "true"; SELECT k, MAX(g) AS mx, SUM(v) AS s FROM `/Root/foo` GROUP BY k)q",
        });
    }

    // With channel spilling, which the test runner enables, the consumers of a subquery share its read. When no other
    // consumer reads the column, the new optimizer pushes the JSON_VALUE projection into the shared read, as into an
    // unshared one. The old optimizer computes it in the read stage, so only the rows are compared with it. Both branch
    // orders, to push the projection through the first port and through another one, and a join of the two consumers.
    Y_UNIT_TEST(JsonProjectionIntoSharedRead) {
        const auto prepare = [](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {CreateColumnTable, UseSubColumns});
            BulkUpsertJson(kikimr, {{1, R"({"host":"constant"})"}, {2, R"({"host":"other"})"}, {3, R"({"dc":"x"})"},
                                    {4, R"({"host":"constant"})"}, {5, std::nullopt}});
        };
        const std::vector<TString> queries = {
            R"q(SELECT JSON_VALUE(Col2, "$.host") AS value FROM `/Root/ColumnTable`)q",
            R"q($rows = SELECT Col2 FROM `/Root/ColumnTable`;
                SELECT JSON_VALUE(Col2, "$.host") AS value FROM $rows
                UNION ALL
                SELECT CAST("constant" AS Utf8) AS value FROM $rows)q",
            R"q($rows = SELECT Col2 FROM `/Root/ColumnTable`;
                SELECT CAST("constant" AS Utf8) AS value FROM $rows
                UNION ALL
                SELECT JSON_VALUE(Col2, "$.host") AS value FROM $rows)q",
            R"q($rows = SELECT Col2 FROM `/Root/ColumnTable`;
                $hosts = SELECT JSON_VALUE(Col2, "$.host") AS key FROM $rows;
                $constants = SELECT CAST("constant" AS Utf8) AS key FROM $rows;
                SELECT COUNT(*) AS matches FROM $hosts AS h INNER JOIN $constants AS c ON h.key = c.key)q",
        };
        const auto oldOutcomes = RunQueries(false, prepare, queries, /*withProjections=*/true);
        const auto newOutcomes = RunQueries(true, prepare, queries, /*withProjections=*/true);
        // The program of the unshared read, which every shared read must get.
        UNIT_ASSERT_C(!newOutcomes[0].Program.empty(), queries[0]);
        for (size_t i = 0; i < queries.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(newOutcomes[i].ReadCount, size_t(1), queries[i]);
            UNIT_ASSERT_VALUES_EQUAL_C(newOutcomes[i].Program, newOutcomes[0].Program, queries[i]);
            UNIT_ASSERT_VALUES_EQUAL_C(JoinSeq("\n", newOutcomes[i].Rows), JoinSeq("\n", oldOutcomes[i].Rows), queries[i]);
        }
    }

    // The projection overwrites its column in the shared read, so it stays in compute when another consumer of the read
    // reads the column as well: with a projection of its own or as it is stored.
    Y_UNIT_TEST(NoJsonProjectionIntoSharedReadOtherConsumerReadsColumn) {
        const auto prepare = [](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {CreateColumnTable, UseSubColumns});
            BulkUpsertJson(kikimr, {{1, R"({"host":"h1","dc":"d1"})"}, {2, R"({"host":"h2"})"}, {3, std::nullopt}});
        };
        const std::vector<TString> queries = {
            R"q($rows = SELECT Col2 FROM `/Root/ColumnTable`;
                SELECT JSON_VALUE(Col2, "$.host") AS value FROM $rows
                UNION ALL
                SELECT JSON_VALUE(Col2, "$.dc") AS value FROM $rows)q",
            R"q($rows = SELECT Col2 FROM `/Root/ColumnTable`;
                SELECT JSON_VALUE(Col2, "$.host") AS value FROM $rows
                UNION ALL
                SELECT CAST(Col2 IS NULL AS Utf8) AS value FROM $rows)q",
        };
        const auto oldOutcomes = RunQueries(false, prepare, queries, /*withProjections=*/true);
        const auto newOutcomes = RunQueries(true, prepare, queries, /*withProjections=*/true);
        for (size_t i = 0; i < queries.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(newOutcomes[i].ReadCount, size_t(1), queries[i]);
            UNIT_ASSERT_VALUES_EQUAL_C(newOutcomes[i].Program, "", queries[i]);
            UNIT_ASSERT_VALUES_EQUAL_C(JoinSeq("\n", newOutcomes[i].Rows), JoinSeq("\n", oldOutcomes[i].Rows), queries[i]);
        }
    }

    // The projection overwrites its column, so it stays in compute when the expression with the JSON_VALUE also reads the
    // column, in an unshared read and in a shared one. The old optimizer pushes the unshared query and returns "none" for the
    // document without the path, so the rows are checked against the expected ones instead.
    Y_UNIT_TEST(NoJsonProjectionWhenSameExpressionReadsColumn) {
        const auto prepare = [](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {CreateColumnTable, UseSubColumns});
            BulkUpsertJson(kikimr, {{1, R"({"host":"h1"})"}, {2, R"({"dc":"x"})"}, {3, std::nullopt}});
        };
        const std::vector<std::pair<TString, std::vector<TString>>> cases = {
            {R"q(SELECT Col1, IF(Col2 IS NULL, CAST("none" AS Utf8), JSON_VALUE(Col2, "$.host")) AS v FROM `/Root/ColumnTable`)q",
             {R"(Col1=1u;v=["h1"])", R"(Col1=2u;v=#)", R"(Col1=3u;v=["none"])"}},
            {R"q($rows = SELECT Col1, Col2 FROM `/Root/ColumnTable`;
                SELECT Col1, IF(Col2 IS NULL, CAST("none" AS Utf8), JSON_VALUE(Col2, "$.host")) AS v FROM $rows
                UNION ALL
                SELECT Col1, CAST("c" AS Utf8) AS v FROM $rows)q",
             {R"(Col1=1u;v=["c"])", R"(Col1=1u;v=["h1"])", R"(Col1=2u;v=#)", R"(Col1=2u;v=["c"])", R"(Col1=3u;v=["c"])",
              R"(Col1=3u;v=["none"])"}},
        };
        std::vector<TString> queries;
        for (const auto& [query, rows] : cases) {
            queries.push_back(query);
        }
        const auto outcomes = RunQueries(true, prepare, queries, /*withProjections=*/true);
        for (size_t i = 0; i < cases.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL_C(outcomes[i].Program, "", queries[i]);
            UNIT_ASSERT_VALUES_EQUAL_C(JoinSeq("\n", outcomes[i].Rows), JoinSeq("\n", cases[i].second), queries[i]);
        }
    }

    // Several JSON_VALUE of one column: the first projection overwrites the column, each other one adds a column to the
    // read.
    Y_UNIT_TEST(SeveralJsonValuesOfColumnSameAsOldOptimizer) {
        CheckSameAsOldOptimizer([](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {CreateColumnTable, UseSubColumns});
            BulkUpsertJson(kikimr, {{1, R"({"a":"a1","b":"b1","c":"c1"})"}, {2, R"({"a":"a2"})"}, {3, R"({"b":"b3"})"},
                                    {4, std::nullopt}});
        }, {
            R"q(SELECT JSON_VALUE(Col2, "$.a") AS a, JSON_VALUE(Col2, "$.b") AS b FROM `/Root/ColumnTable`)q",
            R"q(SELECT Col1, JSON_VALUE(Col2, "$.a") AS a, JSON_VALUE(Col2, "$.b") AS b, JSON_VALUE(Col2, "$.c") AS c
                FROM `/Root/ColumnTable`)q",
            R"q(SELECT Col1, JSON_VALUE(Col2, "$.a") AS a, JSON_VALUE(Col2, "$.a") AS b FROM `/Root/ColumnTable`)q",
            R"q(SELECT Col1, JSON_VALUE(Col2, "$.a") AS a, JSON_VALUE(Col2, "$.b") AS b FROM `/Root/ColumnTable` WHERE Col1 > 1)q",
            R"q(SELECT Col1, Col2, JSON_VALUE(Col2, "$.a") AS a, JSON_VALUE(Col2, "$.b") AS b FROM `/Root/ColumnTable`)q",
            R"q(SELECT Col1, JSON_VALUE(Col2, "$.a") AS a, JSON_VALUE(Col2, "$.b") AS b FROM `/Root/ColumnTable` ORDER BY b, Col1)q",
            R"q(SELECT a, b, COUNT(*) AS n
                FROM (SELECT JSON_VALUE(Col2, "$.a") AS a, JSON_VALUE(Col2, "$.b") AS b FROM `/Root/ColumnTable`)
                GROUP BY a, b)q",
        }, /*withProjections=*/true);
    }

    // An expression reads the column beside its JSON_VALUE, while another JSON_VALUE of the column comes first. The
    // first projection may not overwrite the column then, the second one adds a column to the read.
    Y_UNIT_TEST(JsonProjectionAddsColumnWhenSameExpressionReadsColumn) {
        const auto prepare = [](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {CreateColumnTable, UseSubColumns});
            BulkUpsertJson(
                kikimr, {{1, R"({"a":"a1","b":"b1"})"}, {2, R"({"a":"a2"})"}, {3, R"({"b":"b3"})"}, {4, std::nullopt}});
        };
        const auto outcomes = RunQueries(true, prepare, {
            R"q(SELECT Col1, JSON_VALUE(Col2, "$.a") AS a, IF(Col2 IS NULL, CAST("none" AS Utf8), JSON_VALUE(Col2, "$.b")) AS b
                FROM `/Root/ColumnTable`)q",
        }, /*withProjections=*/true);
        const auto& program = outcomes.front().Program;
        UNIT_ASSERT_C(program.Contains("__kqp_olap_projection_Col20"), program);
        UNIT_ASSERT_C(!program.Contains("$.a"), program);
        UNIT_ASSERT_VALUES_EQUAL(JoinSeq("\n", outcomes.front().Rows),
                                 JoinSeq("\n", std::vector<TString>{R"(Col1=1u;a=["a1"];b=["b1"])", R"(Col1=2u;a=["a2"];b=#)",
                                                                    R"(Col1=3u;a=#;b=["b3"])", R"(Col1=4u;a=#;b=["none"])"}));
    }

    // The events of the last hour of one class, with several JSON_VALUE of the column the filter reads too. Column
    // shards run the whole filter and compute every JSON_VALUE.
    Y_UNIT_TEST(JsonValuesOfFilteredColumnSameAsOldOptimizer) {
        // Both optimizers read the same rows, all but one written in the last hour.
        const auto now = TInstant::Seconds(TInstant::Now().Seconds());
        const auto prepare = [now](TKikimrRunner& kikimr) {
            ExecuteSchemeQueries(kikimr, {R"(
                CREATE TABLE `/Root/t1` (
                    a Timestamp NOT NULL,
                    b Utf8,
                    c JsonDocument,
                    d Uint64 NOT NULL,
                    PRIMARY KEY (a, d)
                )
                PARTITION BY HASH(d)
                WITH (STORE = COLUMN, AUTO_PARTITIONING_MIN_PARTITIONS_COUNT = 2);
            )"});
            const std::vector<std::tuple<TDuration, std::optional<std::string>, std::optional<std::string>>> rows = {
                {TDuration::Minutes(0), "x1",
                 R"({"k1":"y1","k2":{"k3":{"k4":"u1"}},"k5":{"k6":"10.0.0.1"},"k7":{"k8":"e1"}})"},
                {TDuration::Minutes(1), "x1", R"({"k1":"y2","k2":{"k3":{"k4":"u2"}}})"},
                {TDuration::Minutes(2), "x2", R"({"k1":"y1"})"},
                {TDuration::Hours(2), "x1", R"({"k1":"y1","k2":{"k3":{"k4":"u4"}}})"},
                {TDuration::Minutes(3), "x1", R"({"k1":"y1","k5":{"k6":"10.0.0.5"}})"},
                {TDuration::Minutes(4), "x1", std::nullopt},
                {TDuration::Minutes(5), std::nullopt, R"({"k1":"y1"})"},
                {TDuration::Minutes(6), "x1",
                 R"({"k1":"y1","k2":{"k3":{"k4":"u8"}},"k5":{"k6":"10.0.0.8"},"k7":{"k8":"e8"}})"},
            };
            TValueBuilder builder;
            builder.BeginList();
            ui64 d = 0;
            for (const auto& [age, b, c] : rows) {
                // clang-format off
                builder.AddListItem()
                    .BeginStruct()
                    .AddMember("a").Timestamp(now - age)
                    .AddMember("b").OptionalUtf8(b)
                    .AddMember("c").OptionalJsonDocument(c)
                    .AddMember("d").Uint64(++d)
                    .EndStruct();
                // clang-format on
            }
            builder.EndList();
            const auto result = kikimr.GetTableClient().BulkUpsert("/Root/t1", builder.Build()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        };
        const auto outcomes = CheckSameAsOldOptimizer(prepare, {
            R"q($filter_query = SELECT
                    a,
                    b,
                    JSON_VALUE(c, "$.\"k1\"") AS e,
                    JSON_VALUE(c, "$.k2.k3.k4") AS f,
                    JSON_VALUE(c, "$.k5.k6") AS g,
                    JSON_VALUE(c, "$.k7.k8") AS h
                FROM `/Root/t1`
                WHERE
                    a >= CurrentUtcDatetime() - Interval("PT1H")
                    AND b = 'x1'
                    AND JSON_VALUE(c, "$.\"k1\"") = 'y1'
                LIMIT 100;

                SELECT * FROM $filter_query;)q",
        }, /*withProjections=*/true);
        const auto& outcome = outcomes.front();
        UNIT_ASSERT_C(outcome.Program.Contains("KqpOlapFilter"), outcome.Program);
        size_t projections = 0;
        for (size_t pos = outcome.Program.find("(KqpOlapProjection "); pos != TString::npos;
             pos = outcome.Program.find("(KqpOlapProjection ", pos + 1)) {
            ++projections;
        }
        UNIT_ASSERT_VALUES_EQUAL_C(projections, 4, outcome.Program);
        UNIT_ASSERT_VALUES_EQUAL_C(outcome.Rows.size(), 3, JoinSeq("\n", outcome.Rows));
    }
}

} // namespace NKikimr::NKqp
