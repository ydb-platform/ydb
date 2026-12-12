#include "sql.h"
#include "sql_query.h"

#include <yql/essentials/sql/v1/lexer/lexer.h>
#include <yql/essentials/sql/v1/proto_parser/proto_parser.h>
#include <yql/essentials/sql/v1/proto_parser/parse_tree.h>

#include <yql/essentials/parser/proto_ast/collect_issues/collect_issues.h>

#include <utility>

namespace NSQLTranslationV1 {

using namespace NSQLv1Generated;

namespace {

void FinalizeAstParseResult(NYql::TAstParseResult& res, TContext& ctx) {
    res.Pool = std::move(ctx.Pool);
    if (res.Root) {
        const bool unusedHintsAreValid = ctx.WarnUnusedHints();
        if (ctx.RespectWarnPolicyForUnusedSqlHints && !unusedHintsAreValid) {
            res.Root = nullptr;
        }
    }
    if (!res.Root) {
        if (ctx.Issues.Size()) {
            ctx.IncrementMonCounter("sql_errors", "AstToYqlError");
        } else {
            ctx.IncrementMonCounter("sql_errors", "AstToYqlSilentError");
            ctx.Fatal() << "Error occurred on parse SQL query, but no error is collected";
        }
    }
}

} // namespace

TAstNode* SqlASTToYql(const google::protobuf::Message& protoAst, TContext& ctx) {
    const google::protobuf::Descriptor* d = protoAst.GetDescriptor();
    if (d && d->name() != "TSQLv1ParserAST") {
        ctx.Error() << "Invalid AST structure: " << d->name() << ", expected TSQLv1ParserAST";
        return nullptr;
    }

    try {
        TSqlQuery query(ctx, ctx.Settings.Mode, /*topLevel=*/true);
        TNodePtr node(query.Build(static_cast<const TSQLv1ParserAST&>(protoAst)));
        if (node && node->Init(ctx, /*src=*/nullptr)) {
            return node->Translate(ctx);
        }
    } catch (const NAST::TTooManyErrors&) {
        // do not add error issue, no room for it
    }

    return nullptr;
}

TAstNode* SqlASTsToYqls(const std::vector<::NSQLv1Generated::TRule_sql_stmt_core>& ast, TContext& ctx) {
    try {
        TSqlQuery query(ctx, ctx.Settings.Mode, /*topLevel=*/true);
        TNodePtr node(query.Build(ast));
        if (node && node->Init(ctx, /*src=*/nullptr)) {
            return node->Translate(ctx);
        }
    } catch (const NAST::TTooManyErrors&) {
        // do not add error issue, no room for it
    }

    return nullptr;
}

void SqlASTToYqlImpl(NYql::TAstParseResult& res, const google::protobuf::Message& protoAst,
                     TContext& ctx) {
    res.Root = SqlASTToYql(protoAst, ctx);
    FinalizeAstParseResult(res, ctx);
}

void SqlASTsToYqlsImpl(NYql::TAstParseResult& res, const std::vector<::NSQLv1Generated::TRule_sql_stmt_core>& ast, TContext& ctx) {
    res.Root = SqlASTsToYqls(ast, ctx);
    FinalizeAstParseResult(res, ctx);
}

NYql::TAstParseResult SqlASTToYql(const TLexers& lexers, const TParsers& parsers,
                                  const TString& query,
                                  const google::protobuf::Message& protoAst,
                                  const NSQLTranslation::TParsedTokenList& tokens,
                                  const NSQLTranslation::TTranslationSettings& settings)
{
    TAstParseResult res;
    NSQLTranslation::TSQLHints hints;
    if (!CollectSqlHints(tokens, settings.File, settings.File, hints, res.Issues, settings.MaxErrors, /*utf8Aware=*/true)) {
        return res;
    }
    TContext ctx(lexers, parsers, settings, hints, tokens, res.Issues, query);
    SqlASTToYqlImpl(res, protoAst, ctx);
    res.ActualSyntaxType = NYql::ESyntaxType::YQLv1;
    return res;
}

NYql::TAstParseResult SqlToYql(const TLexers& lexers, const TParsers& parsers, const TString& query, const NSQLTranslation::TTranslationSettings& settings, NYql::TWarningRules* warningRules)
{
    TAstParseResult res;
    const TString queryName = settings.File;

    NSQLTranslation::TSQLHints hints;
    auto lexer = MakeLexer(lexers, settings.AnsiLexer);
    YQL_ENSURE(lexer);
    NSQLTranslation::TParsedTokenList tokens;
    if (!NSQLTranslation::Tokenize(*lexer, query, queryName, tokens, res.Issues, settings.MaxErrors)) {
        return res;
    }
    if (!CollectSqlHints(tokens, queryName, settings.File, hints, res.Issues, settings.MaxErrors, /*utf8Aware=*/true)) {
        return res;
    }

    TContext ctx(lexers, parsers, settings, hints, tokens, res.Issues, query);
    NSQLTranslation::TErrorCollectorOverIssues collector(res.Issues, settings.MaxErrors, settings.File);

    google::protobuf::Message* ast(SqlAST(parsers, query, queryName, collector, settings.AnsiLexer, settings.Arena));
    if (ast) {
        SqlASTToYqlImpl(res, *ast, ctx);
    } else {
        ctx.IncrementMonCounter("sql_errors", "AstError");
    }
    if (warningRules) {
        *warningRules = ctx.WarningPolicy.GetRules();
        ctx.WarningPolicy.Clear();
    }
    res.ActualSyntaxType = NYql::ESyntaxType::YQLv1;
    return res;
}

bool NeedUseForAllStatements(const TRule_sql_stmt_core::AltCase& subquery) {
    switch (subquery) {
        case TRule_sql_stmt_core::kAltSqlStmtCore1:  // pragma
        case TRule_sql_stmt_core::kAltSqlStmtCore3:  // named nodes
        case TRule_sql_stmt_core::kAltSqlStmtCore6:  // use
        case TRule_sql_stmt_core::kAltSqlStmtCore12: // declare
        case TRule_sql_stmt_core::kAltSqlStmtCore13: // import
        case TRule_sql_stmt_core::kAltSqlStmtCore14: // export
        case TRule_sql_stmt_core::kAltSqlStmtCore18: // define action or subquery
            return true;
        case TRule_sql_stmt_core::kAltSqlStmtCore2:  // select
        case TRule_sql_stmt_core::kAltSqlStmtCore4:  // create table
        case TRule_sql_stmt_core::kAltSqlStmtCore5:  // drop table
        case TRule_sql_stmt_core::kAltSqlStmtCore7:  // into table
        case TRule_sql_stmt_core::kAltSqlStmtCore8:  // commit
        case TRule_sql_stmt_core::kAltSqlStmtCore9:  // update
        case TRule_sql_stmt_core::kAltSqlStmtCore10: // delete
        case TRule_sql_stmt_core::kAltSqlStmtCore11: // rollback
        case TRule_sql_stmt_core::kAltSqlStmtCore15: // alter table
        case TRule_sql_stmt_core::kAltSqlStmtCore16: // alter external table
        case TRule_sql_stmt_core::kAltSqlStmtCore17: // do
        case TRule_sql_stmt_core::kAltSqlStmtCore19: // if
        case TRule_sql_stmt_core::kAltSqlStmtCore20: // for
        case TRule_sql_stmt_core::kAltSqlStmtCore21: // values
        case TRule_sql_stmt_core::kAltSqlStmtCore22: // create user
        case TRule_sql_stmt_core::kAltSqlStmtCore23: // alter user
        case TRule_sql_stmt_core::kAltSqlStmtCore24: // create group
        case TRule_sql_stmt_core::kAltSqlStmtCore25: // alter group
        case TRule_sql_stmt_core::kAltSqlStmtCore26: // drop role
        case TRule_sql_stmt_core::kAltSqlStmtCore27: // create object
        case TRule_sql_stmt_core::kAltSqlStmtCore28: // alter object
        case TRule_sql_stmt_core::kAltSqlStmtCore29: // drop object
        case TRule_sql_stmt_core::kAltSqlStmtCore30: // create external data source
        case TRule_sql_stmt_core::kAltSqlStmtCore31: // alter external data source
        case TRule_sql_stmt_core::kAltSqlStmtCore32: // drop external data source
        case TRule_sql_stmt_core::kAltSqlStmtCore33: // create replication
        case TRule_sql_stmt_core::kAltSqlStmtCore34: // drop replication
        case TRule_sql_stmt_core::kAltSqlStmtCore35: // create topic
        case TRule_sql_stmt_core::kAltSqlStmtCore36: // alter topic
        case TRule_sql_stmt_core::kAltSqlStmtCore37: // drop topic
        case TRule_sql_stmt_core::kAltSqlStmtCore38: // grant permissions
        case TRule_sql_stmt_core::kAltSqlStmtCore39: // revoke permissions
        case TRule_sql_stmt_core::kAltSqlStmtCore40: // alter table store
        case TRule_sql_stmt_core::kAltSqlStmtCore41: // upsert object
        case TRule_sql_stmt_core::kAltSqlStmtCore42: // create view
        case TRule_sql_stmt_core::kAltSqlStmtCore43: // drop view
        case TRule_sql_stmt_core::kAltSqlStmtCore44: // alter replication
        case TRule_sql_stmt_core::kAltSqlStmtCore45: // create resource pool
        case TRule_sql_stmt_core::kAltSqlStmtCore46: // alter resource pool
        case TRule_sql_stmt_core::kAltSqlStmtCore47: // drop resource pool
        case TRule_sql_stmt_core::kAltSqlStmtCore48: // create backup collection
        case TRule_sql_stmt_core::kAltSqlStmtCore49: // alter backup collection
        case TRule_sql_stmt_core::kAltSqlStmtCore50: // drop backup collection
        case TRule_sql_stmt_core::kAltSqlStmtCore51: // analyze
        case TRule_sql_stmt_core::kAltSqlStmtCore52: // create resource pool classifier
        case TRule_sql_stmt_core::kAltSqlStmtCore53: // alter resource pool classifier
        case TRule_sql_stmt_core::kAltSqlStmtCore54: // drop resource pool classifier
        case TRule_sql_stmt_core::kAltSqlStmtCore55: // backup
        case TRule_sql_stmt_core::kAltSqlStmtCore56: // restore
        case TRule_sql_stmt_core::kAltSqlStmtCore57: // alter sequence
        case TRule_sql_stmt_core::kAltSqlStmtCore58: // create transfer
        case TRule_sql_stmt_core::kAltSqlStmtCore59: // alter transfer
        case TRule_sql_stmt_core::kAltSqlStmtCore60: // drop transfer
        case TRule_sql_stmt_core::kAltSqlStmtCore61: // alter database
        case TRule_sql_stmt_core::kAltSqlStmtCore62: // show create table
        case TRule_sql_stmt_core::kAltSqlStmtCore63: // create streaming query
        case TRule_sql_stmt_core::kAltSqlStmtCore64: // alter streaming query
        case TRule_sql_stmt_core::kAltSqlStmtCore65: // drop streaming query
        case TRule_sql_stmt_core::kAltSqlStmtCore66: // create secret
        case TRule_sql_stmt_core::kAltSqlStmtCore67: // alter secret
        case TRule_sql_stmt_core::kAltSqlStmtCore68: // drop secret
        case TRule_sql_stmt_core::kAltSqlStmtCore69: // truncate table
        case TRule_sql_stmt_core::kAltSqlStmtCore70: // materialize
        case TRule_sql_stmt_core::kAltSqlStmtCore71: // create symlink
        case TRule_sql_stmt_core::kAltSqlStmtCore72: // drop symlink
        case TRule_sql_stmt_core::kAltSqlStmtCore73: // kill session
        case TRule_sql_stmt_core::kAltSqlStmtCore74: // checksum table
        case TRule_sql_stmt_core::kAltSqlStmtCore75: // create module
        case TRule_sql_stmt_core::kAltSqlStmtCore76: // drop module
            return false;
        case TRule_sql_stmt_core::ALT_NOT_SET:
            YQL_ENSURE(false, "Unreachable");
    }
}

void SqlASTToAstStatementsImpl(
    TVector<TAstParseResult>& result,
    const TRule_sql_stmt_list& stmtList,
    const TLexers& lexers,
    const TParsers& parsers,
    const TString& queryText,
    const NSQLTranslation::TTranslationSettings& settings,
    TVector<NYql::TStmtParseInfo>* stmtParseInfo,
    TIssues&& issues,
    NSQLTranslation::TSQLHints&& hints,
    const NSQLTranslation::TParsedTokenList& tokens)
{
    std::vector<::NSQLv1Generated::TRule_sql_stmt_core> commonStates;
    std::vector<::NSQLv1Generated::TRule_sql_stmt_core> statementResult;

    if (!stmtList.HasBlock2() && settings.Flags.contains("AllowNoStatements")) {
        return;
    }

    if (!stmtList.HasBlock2()) {
        result.emplace_back();
        if (stmtParseInfo) {
            stmtParseInfo->push_back({});
        }

        issues.AddIssue(
            TIssue()
                .SetMessage("At least one statement was expected, but got none")
                .SetCode(NYql::TIssuesIds::YQL_NO_STATEMENTS, NYql::TSeverityIds::S_ERROR));

        result.back().Issues = std::move(issues);
        return;
    }

    const auto& statements = stmtList.GetBlock2();

    const auto visit = [&](const TRule_sql_stmt_core& statement, bool isBegin) {
        if (NeedUseForAllStatements(statement.Alt_case())) {
            commonStates.push_back(statement);
            return;
        }

        TContext ctx(lexers, parsers, settings, hints, tokens, issues, queryText);
        result.emplace_back();
        if (stmtParseInfo) {
            stmtParseInfo->push_back({});
        }

        if (isBegin) {
            SqlASTsToYqlsImpl(result.back(), {statement}, ctx);
        } else {
            statementResult = commonStates;
            statementResult.push_back(statement);
            SqlASTsToYqlsImpl(result.back(), statementResult, ctx);
        }

        result.back().Issues = std::move(issues);
        issues = {};
    };

    visit(statements.GetRule_sql_stmt1().GetRule_sql_stmt_core2(), /*isBegin=*/true);
    for (const auto& block : statements.GetBlock2()) {
        visit(block.GetRule_sql_stmt2().GetRule_sql_stmt_core2(), /*isBegin=*/false);
    }
}

TVector<NYql::TAstParseResult> SqlToAstStatements(
    const TLexers& lexers,
    const TParsers& parsers,
    const TString& queryText,
    const NSQLTranslation::TTranslationSettings& settings,
    NYql::TWarningRules* warningRules,
    TVector<NYql::TStmtParseInfo>* stmtParseInfo)
{
    TVector<TAstParseResult> result;
    const TString queryName = settings.File;
    TIssues issues;

    NSQLTranslation::TSQLHints hints;
    auto lexer = MakeLexer(lexers, settings.AnsiLexer);
    YQL_ENSURE(lexer);
    NSQLTranslation::TParsedTokenList tokens;
    if (!NSQLTranslation::Tokenize(*lexer, queryText, queryName, tokens, issues, settings.MaxErrors)) {
        return result;
    }
    if (!CollectSqlHints(tokens, queryName, settings.File, hints, issues, settings.MaxErrors, /*utf8Aware=*/true)) {
        return result;
    }

    TContext ctx(lexers, parsers, settings, hints, tokens, issues, queryText);
    NSQLTranslation::TErrorCollectorOverIssues collector(issues, settings.MaxErrors, settings.File);

    google::protobuf::Message* astProto(SqlAST(parsers, queryText, queryName, collector, settings.AnsiLexer, settings.Arena));
    if (astProto) {
        const auto& ast = static_cast<const TSQLv1ParserAST&>(*astProto);
        const auto& query = ast.GetRule_sql_query();
        if (query.Alt_case() == NSQLv1Generated::TRule_sql_query::kAltSqlQuery1) {
            SqlASTToAstStatementsImpl(
                result,
                query.GetAlt_sql_query1().GetRule_sql_stmt_list1(),
                lexers, parsers,
                queryText,
                settings,
                stmtParseInfo,
                std::move(issues),
                std::move(hints),
                tokens);
        }
    } else {
        ctx.IncrementMonCounter("sql_errors", "AstError");
    }

    if (warningRules) {
        *warningRules = ctx.WarningPolicy.GetRules();
        ctx.WarningPolicy.Clear();
    }

    return result;
}

bool IsEmptyQuery(
    const TParsers& parsers,
    const TString& query,
    const NSQLTranslation::TTranslationSettings& settings)
{
    NYql::TIssues parserIssues;
    google::protobuf::Message* message = NSQLTranslationV1::SqlAST(
        parsers,
        query,
        settings.File,
        parserIssues,
        NSQLTranslation::SQL_MAX_PARSER_ERRORS,
        settings.AnsiLexer,
        settings.Arena);

    if (!message) {
        return true;
    }

    return IsEmptyQuery(message);
}

bool SplitQueryToStatements(const TLexers& lexers, const TParsers& parsers, const TString& query, TVector<TString>& statements, NYql::TIssues& issues,
                            const NSQLTranslation::TTranslationSettings& settings) {
    auto lexer = NSQLTranslationV1::MakeLexer(lexers, settings.AnsiLexer);

    TVector<TString> parts;
    if (!SplitQueryToStatements(query, lexer, parts, issues)) {
        return false;
    }

    for (auto& currentQuery : parts) {
        if (IsEmptyQuery(parsers, currentQuery, settings)) {
            continue;
        }

        statements.push_back(std::move(currentQuery));
    }

    return true;
}

class TTranslator: public NSQLTranslation::ITranslator {
public:
    bool AcceptsProjectSetting(const NYql::TProjectSettings::TPragma& pragma) const override {
        return AcceptsSqlProjectSetting(pragma);
    }

    TTranslator(TLexers lexers, TParsers parsers)
        : Lexers_(std::move(lexers))
        , Parsers_(std::move(parsers))
    {
    }

    NSQLTranslation::ILexer::TPtr MakeLexer(const NSQLTranslation::TTranslationSettings& settings) final {
        return NSQLTranslationV1::MakeLexer(Lexers_, settings.AnsiLexer);
    }

    NYql::TAstParseResult TextToAst(const TString& query, const NSQLTranslation::TTranslationSettings& settings,
                                    NYql::TWarningRules* warningRules, NYql::TStmtParseInfo* stmtParseInfo) final {
        Y_UNUSED(stmtParseInfo);
        return SqlToYql(Lexers_, Parsers_, query, settings, warningRules);
    }

    google::protobuf::Message* TextToMessage(const TString& query, const TString& queryName,
                                             NYql::TIssues& issues, size_t maxErrors, const NSQLTranslation::TTranslationSettings& settings) final {
        return SqlAST(Parsers_, query, queryName, issues, maxErrors, settings.AnsiLexer, settings.Arena);
    }

    NYql::TAstParseResult TextAndMessageToAst(const TString& query, const google::protobuf::Message& protoAst,
                                              const NSQLTranslation::TParsedTokenList& tokens, const NSQLTranslation::TTranslationSettings& settings) final {
        return SqlASTToYql(Lexers_, Parsers_, query, protoAst, tokens, settings);
    }

    TVector<NYql::TAstParseResult> TextToManyAst(const TString& query, const NSQLTranslation::TTranslationSettings& settings,
                                                 NYql::TWarningRules* warningRules, TVector<NYql::TStmtParseInfo>* stmtParseInfo) final {
        return SqlToAstStatements(Lexers_, Parsers_, query, settings, warningRules, stmtParseInfo);
    }

private:
    const TLexers Lexers_;
    const TParsers Parsers_;
};

NSQLTranslation::TTranslatorPtr MakeTranslator(const TLexers& lexers, const TParsers& parsers) {
    return MakeIntrusive<TTranslator>(lexers, parsers);
}

} // namespace NSQLTranslationV1
