#include "column_expression_impl.h"

#include <ydb/core/kqp/sql/translator.h>
#include <yql/essentials/core/sql_types/normalize_name.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/parser/common/error.h>
#include <yql/essentials/sql/sql.h>
#include <yql/essentials/sql/v1/proto_parser/parse_tree.h>
#include <yql/essentials/sql/v1/proto_parser/range.h>
#include <yql/essentials/sql/v1/translation/sql_query.h>

#include <google/protobuf/arena.h>

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

namespace NYql::NColumnExpression {

TStringBuf GetEvaluationCallName(TStringBuf name) {
    for (const TStringBuf operation : {"EvaluateAtom"_sb, "EvaluateExpr"_sb, "EvaluateType"_sb,
        "EvaluateCode"_sb, "EvaluateExprIfPure"_sb})
    {
        if (AsciiEqualsIgnoreCase(name, operation)) {
            return operation;
        }
    }
    return {};
}

namespace {

bool IsTypeOnlyCall(TStringBuf name) {
    return AsciiEqualsIgnoreCase(name, "TypeOf");
}

bool IsAggregateImplementation(TStringBuf name) {
    return name.StartsWith("aggregate") || name.StartsWith("aggregation") || name.StartsWith("aggapply")
        || name.StartsWith("pgaggregationtraits") || name == "aggoverstate" || name == "multiaggregate"
        || name == "sqlaggregateall";
}

bool CheckGeneratedCall(TStringBuf name, TPosition pos, bool qualified, TIssues& issues) {
    const auto rejectExplicit = [&](TStringBuf operation) {
        issues.AddIssue(TIssue(pos, TStringBuilder() << "Generated column expression does not support explicit " << operation));
        return false;
    };

    for (const TStringBuf operation : {"AssumeStrict"_sb, "AssumeNonStrict"_sb, "WithSideEffectsMode"_sb,
        "TypeHandle"_sb, "RemoveSystemMembers"_sb, "RemovePrefixMembers"_sb})
    {
        if (AsciiEqualsIgnoreCase(name, operation)) {
            return rejectExplicit(operation);
        }
    }

    if (const auto operation = GetEvaluationCallName(name); !operation.empty()) {
        return rejectExplicit(operation);
    }

    if (AsciiEqualsIgnoreCase(name, "JoinTableRow")) {
        issues.AddIssue(TIssue(pos, "Generated column expression uses the whole row (JoinTableRow())"));
        return false;
    }

    if (AsciiEqualsIgnoreCase(name, "DictAggregate")) {
        issues.AddIssue(TIssue(pos, "Generated column expression does not support dictionary aggregate factories"));
        return false;
    }

    if (qualified) {
        const auto lower = to_lower(TString(name));
        if (lower == "bind" || lower == "import") {
            return rejectExplicit(name);
        }

        if (IsAggregateImplementation(lower)) {
            issues.AddIssue(TIssue(pos, TStringBuilder()
                << "Generated column expression has no determinism contract for aggregate " << name));
            return false;
        }
    }

    return true;
}

bool IsAtom(const TAstNode& node, TStringBuf name) {
    return node.IsAtom() && node.GetContent() == name;
}

const TAstNode* UnquoteList(const TAstNode& node) {
    if (node.IsListOfSize(2) && IsAtom(*node.GetChild(0), "quote") && node.GetChild(1)->IsList()) {
        return node.GetChild(1);
    }
    return nullptr;
}

// Follows SQL bindings to distinguish value uses from uses that only supply a type.
template <class TCheck>
class TGeneratedAstVisitor {
public:
    explicit TGeneratedAstVisitor(const TCheck& check)
        : Check(check)
    {}

    bool VisitProgram(const TAstNode& root) const {
        TUses uses;
        return VisitBlock(root, false, uses);
    }

    bool VisitExpression(const TAstNode& expression) const {
        TUses uses;
        return Visit(expression, false, uses);
    }

private:
    // A name is type-only if every use in its scope is type-only.
    using TUses = THashMap<TStringBuf, bool>;

    static void AddUse(TUses& uses, TStringBuf name, bool typeOnly) {
        const auto [it, inserted] = uses.try_emplace(name, typeOnly);
        if (!inserted) {
            it->second &= typeOnly;
        }
    }

    static void MergeUses(TUses& parent, const TUses& local) {
        for (const auto& [name, typeOnly] : local) {
            AddUse(parent, name, typeOnly);
        }
    }

    bool VisitChildren(TArrayRef<TAstNode* const> children, bool typeOnly, TUses& uses) const {
        for (const auto* child : children) {
            if (!Visit(*child, typeOnly, uses)) {
                return false;
            }
        }
        return true;
    }

    bool VisitLetBinding(const TAstNode& statement, bool typeOnly, TUses& uses) const {
        const auto use = uses.find(statement.GetChild(1)->GetContent());
        const bool bindingTypeOnly = typeOnly || (use != uses.end() && use->second);
        if (use != uses.end()) {
            uses.erase(use);
        }

        return VisitChildren(statement.GetChildren().subspan(2), bindingTypeOnly, uses);
    }

    bool VisitBlock(const TAstNode& block, bool typeOnly, TUses& parent) const {
        TUses uses;
        const auto statements = block.GetChildren();
        // Going backwards makes the nearest preceding let consume the uses of its name.
        for (auto it = statements.rbegin(); it != statements.rend(); ++it) {
            const auto& statement = **it;
            if (statement.IsList() && statement.GetChildrenCount() >= 3 && IsAtom(*statement.GetChild(0), "let")
                && statement.GetChild(1)->IsAtom())
            {
                if (!VisitLetBinding(statement, typeOnly, uses)) {
                    return false;
                }
            } else if (!Visit(statement, typeOnly, uses)) {
                return false;
            }
        }

        MergeUses(parent, uses);
        return true;
    }

    bool VisitLambda(const TAstNode& node, const TAstNode& parameters, bool typeOnly, TUses& parent) const {
        TUses uses;
        if (!VisitChildren(node.GetChildren().subspan(2), typeOnly, uses)) {
            return false;
        }
        for (const auto* parameter : parameters.GetChildren()) {
            if (parameter->IsAtom()) {
                uses.erase(parameter->GetContent());
            }
        }
        MergeUses(parent, uses);
        return true;
    }

    bool Visit(const TAstNode& node, bool typeOnly, TUses& uses) const {
        if (node.IsAtom()) {
            AddUse(uses, node.GetContent(), typeOnly);
            return true;
        }

        const auto children = node.GetChildren();
        if (children.empty() || !children.front()->IsAtom()) {
            return VisitChildren(children, typeOnly, uses);
        }

        const auto name = children.front()->GetContent();
        if (!Check(node, name, typeOnly)) {
            return false;
        }
        if (name == "quote") {
            const auto* list = UnquoteList(node);
            return !list || VisitChildren(list->GetChildren(), typeOnly, uses);
        }
        const auto* quotedBody = children.size() > 1 ? UnquoteList(*children[1]) : nullptr;
        if (quotedBody && name == "lambda") {
            return VisitLambda(node, *quotedBody, typeOnly, uses);
        }
        if (quotedBody && name == "block") {
            return VisitBlock(*quotedBody, typeOnly, uses);
        }
        if (name == "bind" || name == "import") {
            return true;
        }

        return VisitChildren(children.subspan(1), typeOnly || name == "TypeOf", uses);
    }

    const TCheck& Check;
};

bool CheckEmbeddedYql(TStringBuf text, TPosition pos, TIssues& issues) {
    const TString source = TStringBuilder() << '(' << text << ')';
    const auto ast = ParseAst(source);
    if (!ast.IsOk() || !ast.Root->IsListOfSize(1)) {
        return true; // SQL translation reports malformed embedded YQL.
    }

    const auto check = [&](const TAstNode&, TStringBuf name, bool typeOnly) {
        return typeOnly || CheckGeneratedCall(name, pos, true, issues);
    };
    return TGeneratedAstVisitor(check).VisitExpression(*ast.Root->GetChild(0));
}

bool IsSqlStringLiteral(const NSQLTranslation::TParsedToken& token, bool ansiLexer) {
    return token.Name == "STRING_VALUE" && !(ansiLexer && token.Content.StartsWith('"'));
}

bool IsUnqualifiedSqlCall(const NSQLTranslation::TParsedTokenList& tokens, size_t index, bool ansiLexer) {
    return tokens[index + 1].Name == "LPAREN" && !IsSqlStringLiteral(tokens[index], ansiLexer)
        && (index == 0 || (tokens[index - 1].Name != "DOT" && tokens[index - 1].Name != "DOLLAR"));
}

size_t SkipParenthesizedArguments(const NSQLTranslation::TParsedTokenList& tokens, size_t opening) {
    size_t depth = 1;
    for (size_t i = opening + 1; i < tokens.size(); ++i) {
        if (tokens[i].Name == "LPAREN") {
            ++depth;
        } else if (tokens[i].Name == "RPAREN" && --depth == 0) {
            return i;
        }
    }

    return tokens.size();
}

bool CheckExpressionParentheses(const NSQLTranslation::TParsedTokenList& tokens, const TString& file, TIssues& issues) {
    // A standalone caller supplies expression text. Its parentheses must close
    // inside that text so it cannot change the surrounding SELECT projection.
    size_t depth = 0;
    for (const auto& token : tokens) {
        if (token.Name == "LPAREN") {
            ++depth;
        } else if (token.Name == "RPAREN") {
            if (!depth) {
                issues.AddIssue(TIssue(TPosition(token.LinePos + 1, token.Line, file),
                    "Unexpected closing parenthesis in generated column expression"));
                return false;
            }
            --depth;
        }
    }
    if (depth) {
        issues.AddIssue(TIssue("Unclosed parenthesis in generated column expression"));
        return false;
    }
    return true;
}

bool RemoveGeneratedSelectPrefix(NSQLTranslation::TParsedTokenList& tokens) {
    // The standalone pass lexed exactly "SELECT " + raw text. Trivia can span
    // the boundary (including leading newlines), so discard it before rebasing.
    if (tokens.size() < 2 || tokens[0].Name != "SELECT" || tokens[0].Content != "SELECT"
        || tokens[0].Line != 1 || tokens[0].LinePos != 0
        || tokens[1].Name != "WS" || !tokens[1].Content.StartsWith(' ')
        || tokens[1].Line != 1 || tokens[1].LinePos != 6)
    {
        return false;
    }
    NSQLTranslation::TParsedTokenList sourceTokens;
    sourceTokens.reserve(tokens.size());
    for (size_t i = 1; i < tokens.size(); ++i) {
        auto& token = tokens[i];
        if (token.Name == "WS" || token.Name == "COMMENT") {
            continue;
        }
        if (token.Line == 1) {
            if (token.LinePos < 7) {
                return false;
            }
            token.LinePos -= 7;
        }
        sourceTokens.push_back(std::move(token));
    }
    tokens = std::move(sourceTokens);
    return true;
}

bool CheckGeneratedSqlCalls(const TString& sqlText, const NSQLTranslation::TTranslationSettings& settings,
    NSQLTranslation::ITranslator& translator, TIssues& issues,
    const NSQLTranslation::TParsedTokenList* standaloneTokens = nullptr)
{
    using namespace NSQLTranslationV1;

    NSQLTranslation::TParsedTokenList lexedTokens;
    if (!standaloneTokens) {
        const auto lexer = translator.MakeLexer(settings);
        if (!lexer->Tokenize(sqlText, settings.File, [&](NSQLTranslation::TParsedToken&& token) {
            if (token.Name != "WS" && token.Name != "COMMENT") {
                lexedTokens.push_back(std::move(token));
            }
        }, issues, settings.MaxErrors)) {
            return false;
        }
    }
    const auto& tokens = standaloneTokens ? *standaloneTokens : lexedTokens;

    if (!CheckExpressionParentheses(tokens, settings.File, issues)) {
        return false;
    }

    TContext sqlContext({}, {}, settings, {}, tokens, issues, sqlText);
    const auto position = [&](size_t i) { return TPosition(tokens[i].LinePos + 1, tokens[i].Line, settings.File); };
    const auto nameAt = [&](size_t i) -> TString {
        const auto& token = tokens[i];
        if (token.Name == "ID_QUOTED") {
            return IdContent(sqlContext, token.Content);
        }
        if (token.Name == "STRING_VALUE") {
            if (const auto parsed = StringContentOrIdContent(sqlContext, position(i), token.Content)) {
                return parsed->Content;
            }
            return {};
        }
        return token.Content;
    };

    // Check source operations before SQL lowering and library expansion obscure their origin.
    for (size_t i = 0; i + 1 < tokens.size(); ++i) {
        const auto& token = tokens[i];
        const bool qualified = i >= 2 && tokens[i - 1].Name == "NAMESPACE";
        if (qualified) {
            if (!AsciiEqualsIgnoreCase(nameAt(i - 2), "YQL")) {
                continue;
            }
        } else if (!IsUnqualifiedSqlCall(tokens, i, settings.AnsiLexer)) {
            continue;
        }

        auto name = nameAt(i);
        const auto pos = position(i);
        if (qualified && IsSqlStringLiteral(token, settings.AnsiLexer)) {
            if (!CheckEmbeddedYql(name, pos, issues)) {
                return false;
            }
        } else if (qualified || !NormalizeName(pos, name)) {
            if (IsTypeOnlyCall(name) && tokens[i + 1].Name == "LPAREN") {
                i = SkipParenthesizedArguments(tokens, i + 1);
            } else if (!CheckGeneratedCall(name, pos, qualified, issues)) {
                return false;
            }
        }
    }
    return true;
}

TStringBuf GetQuotedFunctionName(const TAstNode& node) {
    if (node.GetChildrenCount() > 1) {
        const auto& quotedName = *node.GetChild(1);
        if (quotedName.IsListOfSize(2) && IsAtom(*quotedName.GetChild(0), "quote") && quotedName.GetChild(1)->IsAtom()) {
            return quotedName.GetChild(1)->GetContent();
        }
    }
    return {};
}

TStringBuf GetPostgreSqlFunction(TStringBuf callable, TStringBuf name) {
    static const THashSet<TStringBuf> pgCalls = {
        "PgCall", "PgResolvedCall", "PgResolvedCallCtx", "BlockPgResolvedCall",
        "PgAgg", "PgAggWindowCall", "PgWindowCall", "PgAggregationTraits", "PgAggregationTraitsTuple",
        "PgAggregationTraitsOverState", "PgWindowTraits", "PgWindowTraitsTuple",
    };
    if (pgCalls.contains(callable)) {
        return name.empty() ? callable : name;
    }
    if ((callable.StartsWith("AggApply") || callable.StartsWith("AggBlockApply")) && name.StartsWith("pg_")) {
        return name.SubStr(3);
    }
    constexpr TStringBuf simplePgPrefix = "SimplePg.";
    if ((callable == "SqlCall" || callable == "Udf") && name.StartsWith(simplePgPrefix)) {
        return name.SubStr(simplePgPrefix.size());
    }
    return {};
}

TIssue UnsupportedPostgreSqlFunction(TPosition pos, TStringBuf function) {
    return TIssue(pos, TStringBuilder() << "Generated column expression does not support PostgreSQL function " << function);
}

bool CheckTranslatedGeneratedCalls(const TAstNode& root, TIssues& issues) {
    const auto check = [&](const TAstNode& node, TStringBuf name, bool typeOnly) {
        if (!typeOnly && (name == "FailMe" || name == "RaiseError" || name == "Error")) {
            issues.AddIssue(TIssue(node.GetPosition(), TStringBuilder()
                << "Generated column expression does not support explicit " << name));
            return false;
        }
        if (const auto function = GetPostgreSqlFunction(name, GetQuotedFunctionName(node)); !function.empty()) {
            issues.AddIssue(UnsupportedPostgreSqlFunction(node.GetPosition(), function));
            return false;
        }
        return true;
    };
    return TGeneratedAstVisitor(check).VisitProgram(root);
}

bool CheckCompiledPgCalls(const TExprNode::TPtr& graph, TExprContext& ctx) {
    // Compilation resolves names supplied through let bindings and imported lambdas.
    TStringBuf function;
    const auto call = FindNode(graph, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable() && node->ChildrenSize() && node->Head().IsAtom()) {
            function = GetPostgreSqlFunction(node->Content(), node->Head().Content());
        }
        return !function.empty();
    });
    if (call) {
        ctx.AddError(UnsupportedPostgreSqlFunction(ctx.GetPosition(call->Pos()), function));
        return false;
    }
    return true;
}

bool CheckTranslatedAstBudget(const TAstNode& root, TExprContext& ctx) {
    TVector<const TAstNode*> pending{&root};
    ui64 nodeCount = 1;
    while (!pending.empty() && nodeCount <= ctx.NodesAllocationLimit) {
        const auto* node = pending.back();
        pending.pop_back();
        if (!node->IsList()) {
            continue;
        }

        const auto children = node->GetChildren();
        nodeCount += children.size();
        if (nodeCount <= ctx.NodesAllocationLimit) {
            pending.insert(pending.end(), children.begin(), children.end());
        }
    }

    if (nodeCount > ctx.NodesAllocationLimit) {
        ctx.AddError(TIssue(root.GetPosition(),
            TStringBuilder() << "Too many translated AST nodes, allowed: " << ctx.NodesAllocationLimit));
        return false;
    }
    return true;
}

const NSQLTranslationV1::TRule_expr* FindSingleProjection(const NSQLTranslationV1::TSQLv1ParserAST& ast) {
    using namespace NSQLTranslationV1;

    const auto statements = Statements(ast.GetRule_sql_query());
    if (statements.size() != 1 || !statements.front()->HasAlt_sql_stmt_core2()) {
        return nullptr;
    }

    const auto& select = statements.front()->GetAlt_sql_stmt_core2().GetRule_select_stmt1();
    if (!IsOnlySelect(select)) {
        return nullptr;
    }

    const auto& branch = select.GetRule_select_stmt_core2().GetRule_select_stmt_intersect1().GetRule_select_kind_parenthesis1();
    const auto& kind = Unpack(branch).GetRule_select_kind1().GetBlock2();
    if (!kind.HasAlt3()) {
        return nullptr;
    }

    const auto& projection = kind.GetAlt3().GetRule_select_core1().GetRule_result_column5();
    return projection.HasAlt_result_column2() ? &projection.GetAlt_result_column2().GetRule_expr1() : nullptr;
}

bool CoversExpressionText(const NSQLTranslationV1::TRule_expr& expression, const NSQLTranslation::TParsedTokenList& tokens) {
    if (tokens.size() < 3 || tokens.front().Name != "SELECT" || tokens.back().Name != "EOF") {
        return false;
    }

    const auto trivia = [](const auto& token) { return token.Name == "WS" || token.Name == "COMMENT"; };
    // The compiler supplies SELECT. Every other significant token belongs to the body.
    size_t first = 1;
    size_t end = tokens.size() - 1;
    while (first < end && trivia(tokens[first])) {
        ++first;
    }
    while (first < end && trivia(tokens[end - 1])) {
        --end;
    }

    const auto range = NSQLTranslationV1::GetTokenIndexRange(expression);
    return first < end && range.Start == first && range.End == end - 1;
}

const google::protobuf::Message* ParseSingleColumnExpression(const TString& query, TStringBuf subject,
    NSQLTranslation::ITranslator& translator, NSQLTranslation::TTranslationSettings& settings,
    NSQLTranslation::TParsedTokenList& tokens, TIssues& issues, TMaybe<ui64> maxTokens, const TColumnExpressionSql& sql)
{
    if (!NSQLTranslation::ParseTranslationSettings(query, settings, issues)) {
        return nullptr;
    }

    if (settings.SyntaxVersion != 1 || settings.Syntax || settings.PgParser) {
        issues.AddIssue(TIssue(TStringBuilder() << subject << " requires SQLv1 syntax"));
        return nullptr;
    }

    if (sql.IsDeadlineExpired()) {
        return nullptr;
    }
    bool tokenLimitExceeded = false;
    const auto lexer = translator.MakeLexer(settings);
    const auto onToken = [&](NSQLTranslation::TParsedToken&& token) {
        if (maxTokens && tokens.size() >= *maxTokens) {
            tokenLimitExceeded = true;
            // Both ANTLR lexer collectors recognize this signal and stop without
            // turning the expected quota exit into a synthetic lexer error.
            throw NAST::TTooManyErrors{};
        }
        tokens.push_back(std::move(token));
    };
    const bool tokenized = lexer->Tokenize(query, settings.File, onToken, issues, settings.MaxErrors);
    if (tokenLimitExceeded) {
        issues.AddIssue(TIssue(TStringBuilder() << subject << " has too many SQL tokens, allowed: " << *maxTokens));
        return nullptr;
    }
    if (!tokenized || sql.IsDeadlineExpired()) {
        return nullptr;
    }

    const auto* message = translator.TextToMessage(query, settings.File, issues, settings.MaxErrors, settings);
    if (!message || sql.IsDeadlineExpired()
        || AnyOf(issues, [](const auto& issue) { return issue.GetSeverity() == TSeverityIds::S_ERROR; }))
    {
        return nullptr;
    }

    const auto* expression = FindSingleProjection(static_cast<const NSQLTranslationV1::TSQLv1ParserAST&>(*message));
    if (!expression || !CoversExpressionText(*expression, tokens)) {
        issues.AddIssue(TIssue(TStringBuilder() << subject << " must be a single scalar expression"));
        return nullptr;
    }

    return message;
}

TAstParseResult TranslateDefaultExpression(const TString& query, const TString& subject,
    NSQLTranslation::ITranslator& translator, NSQLTranslation::TTranslationSettings settings,
    TMaybe<ui64> maxTokens, const TColumnExpressionSql& sql)
{
    TAstParseResult result;
    google::protobuf::Arena arena;
    if (!settings.Arena) {
        settings.Arena = &arena;
    }

    NSQLTranslation::TParsedTokenList tokens;
    const auto* message = ParseSingleColumnExpression(query, subject, translator, settings, tokens, result.Issues, maxTokens, sql);
    if (!message || sql.IsDeadlineExpired()) {
        return result;
    }

    auto translated = translator.TextAndMessageToAst(query, *message, tokens, settings);
    translated.Issues.AddIssues(result.Issues);
    return translated;
}

} // namespace

TExprNode::TPtr CompileSqlV1(const TString& sqlText, TExprContext& ctx,
    const TColumnExpressionSql& sql,
    const TExpressionCompileMode& mode)
{
    const auto* generated = std::get_if<TGeneratedExpression>(&mode);
    const auto* defaultExpression = std::get_if<TDefaultExpression>(&mode);
    const auto* stored = std::get_if<TStoredExpression>(&mode);
    if (sql.IsDeadlineExpired()) {
        return nullptr;
    }
    auto translationSettings = sql.Settings;
    translationSettings.Mode = NSQLTranslation::ESqlMode::LIMITED_VIEW;
    // Stored expressions use the same IN semantics across DDL, reads and writes.
    translationSettings.Flags.erase("DisableAnsiInForEmptyOrNullableItemsCollections");
    translationSettings.Flags.insert("AnsiInForEmptyOrNullableItemsCollections");

    auto translator = defaultExpression || (stored && stored->WritableDefault)
        ? NKikimr::NKqp::MakeKqpDefaultExpressionTranslator(sql.IsAmbiguityError)
        : NKikimr::NKqp::MakeKqpSqlV1Translator(sql.IsAmbiguityError, /*enableRemoteEmbedderAlias=*/false);
    NSQLTranslation::TTranslators translators(nullptr, std::move(translator), nullptr);

    const auto maxTokens = sql.EnforceMemoryBudget ? TMaybe<ui64>(ctx.NodesAllocationLimit) : Nothing();
    NSQLTranslation::TParsedTokenList standaloneTokens;
    bool reuseStandaloneTokens = false;
    bool standaloneAnsiLexer = false;
    if (generated && sql.CheckStandaloneGeneratedExpression) {
        // Check the raw body before wrapping it. In the generated SELECT envelope a
        // standalone comma would otherwise turn multiple expressions into a tuple.
        const TString query = TStringBuilder() << "SELECT " << generated->Body;
        auto settings = translationSettings;
        google::protobuf::Arena arena;
        settings.Arena = &arena;

        TIssues issues;
        const auto* parsed = ParseSingleColumnExpression(query, "Generated column expression", *translators.V1,
            settings, standaloneTokens, issues, maxTokens, sql);
        ctx.IssueManager.RaiseIssues(issues);
        if (!parsed) {
            return nullptr;
        }
        standaloneAnsiLexer = settings.AnsiLexer;
        reuseStandaloneTokens = RemoveGeneratedSelectPrefix(standaloneTokens);
    }

    if (sql.IsDeadlineExpired()) {
        return nullptr;
    }
    NSQLTranslation::TTranslationSettings effectiveSettings = translationSettings;
    auto queryAst = defaultExpression
        ? TranslateDefaultExpression(sqlText, defaultExpression->Subject, *translators.V1, translationSettings, maxTokens, sql)
        : NSQLTranslation::SqlToYql(translators, sqlText, translationSettings, nullptr, nullptr, generated ? &effectiveSettings : nullptr);
    ctx.IssueManager.RaiseIssues(queryAst.Issues);
    if (sql.IsDeadlineExpired()) {
        return nullptr;
    }
    if (generated) {
        TIssues issues;
        // TTranslator::MakeLexer selects its supplied lexer only by AnsiLexer.
        // Reuse only the SQLv1 raw body checked above under the same lexer mode.
        const bool sameLexer = reuseStandaloneTokens && effectiveSettings.SyntaxVersion == 1
            && !effectiveSettings.Syntax && !effectiveSettings.PgParser
            && effectiveSettings.AnsiLexer == standaloneAnsiLexer;
        const bool valid = CheckGeneratedSqlCalls(generated->Body, effectiveSettings, *translators.V1, issues,
            sameLexer ? &standaloneTokens : nullptr);
        ctx.IssueManager.RaiseIssues(issues);
        if (!valid) {
            return nullptr;
        }
    }

    if (sql.IsDeadlineExpired() || !queryAst.IsOk()) {
        return nullptr;
    }

    auto* root = queryAst.Root;
    if (sql.EnforceMemoryBudget && !CheckTranslatedAstBudget(*root, ctx)) {
        return nullptr;
    }

    if (generated) {
        TIssues issues;
        if (!CheckTranslatedGeneratedCalls(*root, issues)) {
            ctx.IssueManager.RaiseIssues(issues);
            return nullptr;
        }
    }

    if (sql.IsDeadlineExpired()) {
        return nullptr;
    }
    TExprNode::TPtr queryGraph;
    if (!CompileExpr(*root, queryGraph, ctx, sql.Modules.get(), nullptr)
        || !CheckColumnExpressionMemoryBudget(*queryGraph, ctx, sql))
    {
        return nullptr;
    }

    if (sql.IsDeadlineExpired()) {
        return nullptr;
    }
    if (generated && !CheckCompiledPgCalls(queryGraph, ctx)) {
        return nullptr;
    }

    return queryGraph;
}

} // namespace NYql::NColumnExpression
