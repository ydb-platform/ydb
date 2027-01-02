#include "query_utils.h"
#include "view_utils.h"

#include <yql/essentials/parser/proto_ast/gen/v1_antlr4/SQLv1Antlr4Lexer.h>
#include <yql/essentials/parser/proto_ast/gen/v1_proto_split_antlr4/SQLv1Antlr4Parser.pb.main.h>
#include <yql/essentials/public/issue/yql_issue.h>
#include <yql/essentials/sql/settings/translation_settings.h>
#include <yql/essentials/sql/v1/lexer/antlr4/lexer.h>
#include <yql/essentials/sql/v1/lexer/antlr4_ansi/lexer.h>
#include <yql/essentials/sql/v1/lexer/lexer.h>

#include <util/string/builder.h>

#include <re2/re2.h>

namespace NYdb::NDump {

using namespace NSQLTranslation;
using namespace NSQLTranslationV1;
using namespace NSQLv1Generated;

namespace {

bool ValidateViewQuery(const TString& query, NYql::TIssues& issues) {
    TRule_sql_query queryProto;
    if (!SqlToProtoAst(query, queryProto, issues)) {
        return false;
    }

    return ValidateTableRefs(queryProto, issues);
}

void ValidateViewQuery(const TString& query, const TString& dbPath, NYql::TIssues& issues) {
    NYql::TIssues subIssues;
    if (!ValidateViewQuery(query, subIssues)) {
        NYql::TIssue restorabilityIssue(TStringBuilder()
            << "Restorability of the view " << dbPath.Quote() << " cannot be guaranteed. "
            << "For more information, please refer to the 'ydb tools dump' documentation. "
            << "Query stored in the view:\n" << query
        );

        restorabilityIssue.Severity = NYql::TSeverityIds::S_WARNING;
        for (const auto& subIssue : subIssues) {
            restorabilityIssue.AddSubIssue(MakeIntrusive<NYql::TIssue>(subIssue));
        }

        issues.AddIssue(std::move(restorabilityIssue));
    }
}

bool RewriteTablePathPrefix(TString& query, TStringBuf backupRoot, TStringBuf restoreRoot, const TString& backupDatabase,
    const TString& restoreDatabase, TString& backupPathPrefix, TString& restorePathPrefix, NYql::TIssues& issues)
{
    restorePathPrefix = restoreRoot;

    re2::RE2::Options options;
    options.set_case_sensitive(false);
    re2::RE2 pattern(R"(PRAGMA TablePathPrefix = '(\S+)';)", options);

    if (!re2::RE2::PartialMatch(query, pattern, &backupPathPrefix)) {
        if (restoreRoot != restoreDatabase) {
            // Initially, the view relied on the implicit table path prefix;
            // however, this approach is now incorrect because the requested restore root differs from the database root.
            // We need to explicitly set the TablePathPrefix pragma to ensure that the reference targets
            // keep the same relative positions to the view's location as before.

            size_t contextRecreationEnd = query.find("CREATE VIEW");
            if (contextRecreationEnd == TString::npos) {
                issues.AddIssue(TStringBuilder() << "no create view statement in the query: " << query);
                return false;
            }

            query.insert(contextRecreationEnd, TString(
                std::format("PRAGMA TablePathPrefix = '{}';\n", restoreRoot.data())
            ));
        }
        return true;
    }

    restorePathPrefix = RewriteAbsolutePath(backupPathPrefix, backupRoot, restoreRoot, backupDatabase, restoreDatabase, &issues);
    if (backupRoot == restoreRoot) {
        return true;
    }

    const auto rewrite = std::format(R"(PRAGMA TablePathPrefix = '{}';)", restorePathPrefix.c_str());
    if (!re2::RE2::Replace(&query, pattern, rewrite)) {
        issues.AddIssue(TStringBuilder() << "Query: " << query.Quote()
            << " does not contain the pattern: \"" << pattern.pattern() << "\""
        );
        return false;
    }

    return true;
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
    TViewQuerySplit split;
    if (!SplitViewQuery(viewQuery, split, issues)) {
        return "";
    }

    const TString creationQuery = std::format(
        "-- database: \"{}\"\n"
        "-- backup root: \"{}\"\n"
        "{}\n"
        "CREATE VIEW IF NOT EXISTS `{}` WITH (security_invoker = TRUE) AS\n"
        "    {};\n",
        database.data(),
        backupRoot.data(),
        split.ContextRecreation.data(),
        name.data(),
        split.Select.data()
    );

    ValidateViewQuery(creationQuery, dbPath, issues);

    TString formattedQuery;
    if (!Format(creationQuery, formattedQuery, issues)) {
        return "";
    }

    return formattedQuery;
}

bool RewriteCreateViewQuery(TString& query, const TString& restoreRoot, bool restoreRootIsDatabase, const TString& dbPath, NYql::TIssues& issues)
{
    return RewriteCreateViewQueryWithDatabase(query, restoreRootIsDatabase ? restoreRoot : TString{}, restoreRoot, dbPath, issues);
}

bool RewriteCreateViewQueryWithDatabase(
    TString& query, const TString& restoreDatabase, const TString& restoreRoot, const TString& dbPath, NYql::TIssues& issues)
{
    const auto backupRoot = GetBackupRoot(query);
    const auto backupDatabase = GetDatabase(query);

    TString backupPathPrefix = backupDatabase;
    TString restorePathPrefix;
    if (!RewriteTablePathPrefix(query, backupRoot, restoreRoot, backupDatabase, restoreDatabase, backupPathPrefix, restorePathPrefix, issues)) {
        return false;
    }

    if (!RewriteTableRefs(query, backupRoot, restoreRoot, backupPathPrefix, restorePathPrefix, issues, backupDatabase, restoreDatabase)) {
        return false;
    }

    return RewriteCreateQuery(query, "CREATE VIEW IF NOT EXISTS `{}`", dbPath, issues);
}

} // NYdb::NDump
