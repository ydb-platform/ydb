#include "query_utils.h"
#include "view_utils.h"

#include <ydb/library/sql_identifier/sql_identifier.h>

#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/settings/translation_settings.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/lexer/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/token.h>

#include <util/string/builder.h>

namespace NYdb::NDump {

using namespace NSQLTranslation;
using namespace NSQLTranslationV1;
using namespace NSQLv1Generated;

bool IsViewContextStatement(const TRule_sql_stmt_core& statement) {
    // Keep in sync with NeedUseForAllStatements without linking the SQL translator into the CLI.
    switch (statement.GetAltCase()) {
        case TRule_sql_stmt_core::kAltSqlStmtCore1:   // PRAGMA
        case TRule_sql_stmt_core::kAltSqlStmtCore3:   // named expression
        case TRule_sql_stmt_core::kAltSqlStmtCore6:   // USE
        case TRule_sql_stmt_core::kAltSqlStmtCore12:   // DECLARE
        case TRule_sql_stmt_core::kAltSqlStmtCore13:   // IMPORT
        case TRule_sql_stmt_core::kAltSqlStmtCore14:   // EXPORT
        case TRule_sql_stmt_core::kAltSqlStmtCore18:   // DEFINE ACTION or SUBQUERY
            return true;
        default:
            return false;
    }
}

namespace {

const TRule_sql_stmt_core* FinalViewStatement(const TRule_sql_query& ast, TRule_sql_stmt_core::AltCase expected, NYql::TIssues& issues) {
    const auto& list = ast.GetAlt_sql_query1().GetRule_sql_stmt_list1().GetBlock2();
    const auto* stmt = &list.GetRule_sql_stmt1();

    for (const auto& next : list.GetBlock2()) {
        if (!IsViewContextStatement(stmt->GetRule_sql_stmt_core2())) {
            issues.AddIssue("Unexpected statement in the view context");
            return nullptr;
        }

        stmt = &next.GetRule_sql_stmt2();
    }

    const auto& core = stmt->GetRule_sql_stmt_core2();
    if (stmt->HasBlock1() || core.GetAltCase() != expected) {
        issues.AddIssue(expected == TRule_sql_stmt_core::kAltSqlStmtCore2 ? "Expected SELECT after the view context statements"
                                                                          : "Expected CREATE VIEW after the view context statements");
        return nullptr;
    }

    return &core;
}

void ReportViewIssues(const TString& query, const TString& dbPath, const NYql::TIssues& subIssues, NYql::TIssues& issues) {
    if (!subIssues.Empty()) {
        NYql::TIssue restorabilityIssue(TStringBuilder()
            << "Restorability of the view " << dbPath.Quote() << " cannot be guaranteed. "
            << "For more information, please refer to the 'ydb tools dump' documentation. "
            << "Query stored in the view:\n" << query
        );

        for (const auto& subIssue : subIssues) {
            restorabilityIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(subIssue));
        }

        restorabilityIssue.Severity = NYql::TSeverityIds::S_WARNING;
        issues.AddIssue(std::move(restorabilityIssue));
    }
}

bool BuildTranslationSettings(const TString& query, google::protobuf::Arena& arena, TTranslationSettings& settings, NYql::TIssues& issues) {
    settings.Arena = &arena;
    return ParseTranslationSettings(query, settings, issues);
}

TLexers BuildLexers() {
    TLexers lexers;
    lexers.Antlr4 = MakeAntlr4LexerFactory();
    lexers.Antlr4Ansi = MakeAntlr4AnsiLexerFactory();
    return lexers;
}

} // anonymous

TViewQuerySplit::TViewQuerySplit(const TVector<TString>& statements) {
    TStringBuilder context;
    for (int i = 0; i < std::ssize(statements) - 1; ++i) {
        context << statements[i] << '\n';
    }

    ContextRecreation = context;

    Y_ENSURE(!statements.empty());
    Select = statements.back();
}

bool SplitViewQuery(
        const TString& query,
        const TLexers& lexers,
        const TTranslationSettings& translationSettings,
        TViewQuerySplit& split,
        NYql::TIssues& issues)
{
    TVector<TString> statements;
    auto lexer = MakeLexer(lexers, translationSettings.AnsiLexer);
    if (!SplitQueryToStatements(query, lexer, statements, issues)) {
        return false;
    }

    if (statements.empty()) {
        issues.AddIssue(TStringBuilder() << "No select statement in the view query: " << query.Quote());
        return false;
    }

    split = TViewQuerySplit(statements);
    return true;
}

bool SplitViewQuery(const TString& query, TViewQuerySplit& split, NYql::TIssues& issues) {
    google::protobuf::Arena arena;
    TTranslationSettings translationSettings;
    if (!BuildTranslationSettings(query, arena, translationSettings, issues)) {
        return false;
    }

    return SplitViewQuery(query, BuildLexers(), translationSettings, split, issues);
}

TString BuildCreateViewQuery(
        const TString& name,
        const TString& dbPath,
        const TString& viewQuery,
        const TString& database,
        const TString& backupRoot,
        NYql::TIssues& issues)
{
    const TString headers = TStringBuilder() << "-- database: \"" << database << "\"\n-- backup root: \"" << backupRoot << "\"\n";
    const TString viewDefinition = TStringBuilder() << NKikimr::QuoteYqlIdentifier(name) << " WITH (security_invoker = TRUE) AS ";
    NYql::TIssues subIssues;
    TRule_sql_query ast;
    TQueryTokens parsed;
    if (!parsed.Parse(viewQuery, ast, subIssues)) {
        // A server can store a view using syntax this version of the dump parser cannot read.
        google::protobuf::Arena arena;
        TTranslationSettings settings;
        TViewQuerySplit split;
        if (!BuildTranslationSettings(viewQuery, arena, settings, issues) ||
            !SplitViewQuery(viewQuery, BuildLexers(), settings, split, issues)) {
            issues.AddIssues(subIssues);
            return {};
        }

        ReportViewIssues(viewQuery, dbPath, subIssues, issues);
        return TStringBuilder() << (settings.AnsiLexer ? "--!ansi_lexer\n" : "") << headers << split.ContextRecreation
                                << "CREATE VIEW IF NOT EXISTS " << viewDefinition << split.Select << "\n;\n";
    }

    const auto* statement = FinalViewStatement(ast, TRule_sql_stmt_core::kAltSqlStmtCore2, issues);
    if (!statement) {
        return {};
    }

    TReferenceRewriterBase rewriter(
        parsed, database, backupRoot, /* restoreDatabase */ {}, /* restoreRoot */ {}, TStringBuilder() << "view " << dbPath.Quote(), subIssues);
    if (!rewriter.Visit(ast)) {
        issues.AddIssues(subIssues);
        return {};
    }

    ReportViewIssues(viewQuery, dbPath, subIssues, issues);

    auto& select = parsed.Tokens.at(statement->GetStartTokenIndex()).Content;
    select = TStringBuilder() << "CREATE VIEW IF NOT EXISTS " << (rewriter.UsesExternalCluster() ? "db." : "") << viewDefinition << select;

    for (ui32 i = 0; i < ast.GetStartTokenIndex(); ++i) {
        auto& token = parsed.Tokens.at(i);
        if (token.Name == "COMMENT" && token.Content.StartsWith("--!")) {
            token.Content.clear();
        }
    }

    TStringBuilder sql;
    sql << parsed.LexerDirective() << headers << QueryText(parsed.Tokens, GetTokenIndexRange(ast), { .IsSurroundingTriviaIncluded = true });
    TString formattedQuery;
    if (!Format(sql, formattedQuery, issues)) {
        return {};
    }

    return formattedQuery;
}

bool RewriteCreateViewQuery(
        TString& query,
        const TString& restoreRoot,
        bool restoreRootIsDatabase,
        const TString& dbPath,
        NYql::TIssues& issues)
{
    return RewriteCreateViewQueryWithDatabase(query, restoreRootIsDatabase ? restoreRoot : TString{}, restoreRoot, dbPath, issues);
}

bool RewriteCreateViewQueryWithDatabase(
        TString& query,
        const TString& restoreDatabase,
        const TString& restoreRoot,
        const TString& dbPath,
        NYql::TIssues& issues)
{
    TRule_sql_query ast;
    TQueryTokens parsed;
    if (!parsed.Parse(query, ast, issues)) {
        return false;
    }

    const auto* statement = FinalViewStatement(ast, TRule_sql_stmt_core::kAltSqlStmtCore42, issues);
    if (!statement) {
        return false;
    }

    const auto& create = statement->GetAlt_sql_stmt_core42().GetRule_create_view_stmt1();
    const auto& target = create.GetRule_simple_table_ref_core4();
    const auto& ref = target.GetAlt_simple_table_ref_core1().GetRule_object_ref1();
    if (!target.HasAlt_simple_table_ref_core1() || ref.GetRule_id_or_at2().HasBlock1()) {
        issues.AddIssue("Expected a literal view name in CREATE VIEW");
        return false;
    }

    const auto database = GetDatabase(query);
    const auto backupRoot = GetBackupRoot(query);
    TReferenceRewriterBase rewriter(
        parsed, database, backupRoot, restoreDatabase, restoreRoot, TStringBuilder() << "view " << dbPath.Quote(), issues);
    if (!rewriter.Visit(ast)) {
        return false;
    }

    // The destination is a YDB object even when the last USE selected an external source.
    const auto range = GetTokenIndexRange(target);
    for (ui32 i = range.Start; i < range.End; ++i) {
        parsed.Tokens.at(i).Content.clear();
    }

    parsed.Tokens.at(range.End).Content = TStringBuilder()
                                          << (rewriter.UsesExternalCluster() ? "db." : "") << NKikimr::QuoteYqlIdentifier(dbPath);

    TStringBuilder sql;
    sql << parsed.LexerDirective();

    if (auto pragma = rewriter.ImplicitPrefixPragma()) {
        sql << pragma << '\n';
    }

    sql << QueryText(parsed.Tokens, GetTokenIndexRange(ast));
    return Format(sql, query, issues);
}

} // NYdb::NDump
