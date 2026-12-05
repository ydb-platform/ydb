#include "generated_column.h"
#include "generated_column_projections.h"
#include "row_expression_udf_determinism.h"

#include <ydb/core/kqp/sql/translator.h>

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/sql_types/normalize_name.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/sql/settings/translation_settings.h>
#include <yql/essentials/sql/sql.h>
#include <yql/essentials/sql/v1/proto_parser/parse_tree.h>
#include <yql/essentials/sql/v1/translation/sql_query.h>

#include <google/protobuf/arena.h>

#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/ascii.h>
#include <util/string/builder.h>

#include <algorithm>

namespace NYql {

namespace {

constexpr TStringBuf SelectPrefix = "SELECT ";
constexpr TStringBuf GeneratedSourceClause = " FROM `__yql_generated_column_source`";

TString AssembleBatchQuery(TConstArrayRef<TString> exprBodies, TStringBuf sourceClause) {
    YQL_ENSURE(!exprBodies.empty(), "Column expression batch must not be empty");

    TStringBuilder query;
    query << "SELECT AsTuple(\n";

    for (size_t i = 0; i < exprBodies.size(); ++i) {
        if (i) {
            query << ",\n";
        }

        query << "(\n" << exprBodies[i] << "\n)";
    }

    return query << "\n)" << sourceClause << ";";
}

}   // namespace

TString AssembleGeneratedQuery(const TString& exprBody) {
    return TStringBuilder() << SelectPrefix << exprBody << GeneratedSourceClause << ';';
}

TString AssembleGeneratedQuery(TConstArrayRef<TString> exprBodies) {
    YQL_ENSURE(!exprBodies.empty(), "Column expression batch must not be empty");
    if (exprBodies.size() == 1) {
        return AssembleGeneratedQuery(exprBodies.front());
    }

    return AssembleBatchQuery(exprBodies, GeneratedSourceClause);
}

TString AssembleDefaultQuery(const TString& exprBody) {
    return TStringBuilder() << "SELECT " << exprBody << ";";
}

TString AssembleDefaultQuery(TConstArrayRef<TString> exprBodies) {
    YQL_ENSURE(!exprBodies.empty(), "Column expression batch must not be empty");
    if (exprBodies.size() == 1) {
        return AssembleDefaultQuery(exprBodies.front());
    }

    return AssembleBatchQuery(exprBodies, {});
}

bool CanEvaluateDefaultAtCompileTime(const TExprNode& expression) {
    if (expression.HasSideEffects() || !IsPureIsolatedLambda(expression)) {
        return false;
    }

    TNodeSet boundArguments;
    bool hasRuntimeInput = false;
    VisitExpr(expression, [&](const TExprNode& node) {
        if (node.IsLambda()) {
            for (const auto& argument : node.Head().Children()) {
                boundArguments.insert(argument.Get());
            }
        }
        hasRuntimeInput |= node.HasSideEffects() || NNodes::TCoNonDeterministicBase::Match(&node)
            || node.IsCallable({"Parameter", "CurrentActorId", "HostRuntimeSetting", "UdfRuntimeSetting"});
        return true;
    });
    if (hasRuntimeInput) {
        return false;
    }

    bool hasFreeArgument = false;
    VisitExpr(expression, [&](const TExprNode& node) {
        hasFreeArgument |= node.IsArgument() && !boundArguments.contains(&node);
        return true;
    });
    return !hasFreeArgument;
}

namespace {

using namespace NNodes;

bool IsTypeOnlyCall(TStringBuf name) {
    return AsciiEqualsIgnoreCase(name, "TypeOf");
}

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

bool CheckGeneratedSqlCalls(const TString& sqlText, const NSQLTranslation::TTranslationSettings& settings,
    NSQLTranslation::ITranslator& translator, TIssues& issues)
{
    using namespace NSQLTranslationV1;

    NSQLTranslation::TParsedTokenList tokens;
    const auto lexer = translator.MakeLexer(settings);
    if (!lexer->Tokenize(sqlText, settings.File, [&](NSQLTranslation::TParsedToken&& token) {
        if (token.Name != "WS" && token.Name != "COMMENT") {
            tokens.push_back(std::move(token));
        }
    }, issues, settings.MaxErrors)) {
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

bool CheckTranslatedGeneratedCalls(const TAstNode& root, THashMap<const TAstNode*, bool>& typeOnlyApplications, TIssues& issues) {
    const auto check = [&](const TAstNode& node, TStringBuf name, bool typeOnly) {
        if (IsGeneratedColumnProjectionMarker(name)) {
            issues.AddIssue(TIssue(node.GetPosition(), TStringBuilder() << "Unknown callable: " << name));
            return false;
        }
        if (name == "Apply") {
            const auto [it, inserted] = typeOnlyApplications.try_emplace(&node, typeOnly);
            if (!inserted) {
                it->second &= typeOnly;
            }
        }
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

TExprNode::TPtr CompileText(const TString& sqlText, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver,
    bool generated, TLangVersion& langVer)
{
    auto translationSettings = settingsBuilder.Build(ctx);
    translationSettings.Mode = NSQLTranslation::ESqlMode::LIMITED_VIEW;
    translationSettings.Flags.insert("AnsiInForEmptyOrNullableItemsCollections");

    NSQLTranslation::TTranslators translators(nullptr,
        NKikimr::NKqp::MakeKqpSqlV1Translator(settingsBuilder.GetIsAmbiguityError(), /*enableRemoteEmbedderAlias=*/false),
        nullptr);

    NSQLTranslation::TTranslationSettings effectiveSettings;
    auto queryAst = NSQLTranslation::SqlToYql(translators, sqlText, translationSettings, nullptr, nullptr,
        generated ? &effectiveSettings : nullptr);
    if (generated) {
        TIssues issues;
        const bool valid = CheckGeneratedSqlCalls(sqlText, effectiveSettings, *translators.V1, issues);
        ctx.IssueManager.AddIssues(issues);
        if (!valid) {
            return nullptr;
        }
    }

    ctx.IssueManager.AddIssues(queryAst.Issues);
    if (!queryAst.IsOk()) {
        return nullptr;
    }

    auto* root = queryAst.Root;
    if (generated) {
        TIssues issues;
        THashMap<const TAstNode*, bool> typeOnlyApplications;
        if (!CheckTranslatedGeneratedCalls(*root, typeOnlyApplications, issues)) {
            ctx.IssueManager.AddIssues(issues);
            return nullptr;
        }

        langVer = effectiveSettings.LangVer;
        root = RewriteGeneratedColumnProjectionBindings(*root, *queryAst.Pool, typeOnlyApplications);
    }

    TExprNode::TPtr queryGraph;
    if (!CompileExpr(*root, queryGraph, ctx, moduleResolver.get(), nullptr)) {
        return nullptr;
    }

    if (generated) {
        // Compilation resolves names supplied through let bindings and imported lambdas.
        TStringBuf function;
        const auto call = FindNode(queryGraph, [&](const TExprNode::TPtr& node) {
            if (node->IsCallable() && node->ChildrenSize() && node->Head().IsAtom()) {
                function = GetPostgreSqlFunction(node->Content(), node->Head().Content());
            }
            return !function.empty();
        });
        if (call) {
            ctx.AddError(UnsupportedPostgreSqlFunction(ctx.GetPosition(call->Pos()), function));
            return nullptr;
        }
    }

    return queryGraph;
}

const THashSet<TStringBuf>& NonRowCallables() {
    static const THashSet<TStringBuf> callables = {
        "TablePath",
        "TableName",
        "TableRecord",
        "TableRow",
        "JoinTableRow",
        "SystemMetadata",
        "FilePath",
        "FileContent",
        "FolderPath",
        "Files",
        "EvaluateAtom",
        "EvaluateExpr",
        "EvaluateType",
        "EvaluateCode",
        "CurrentOperationId",
        "CurrentOperationSharedId",
        "CurrentAuthenticatedUser",
        "CurrentLanguageVersion",
        "SecureParam",
    };
    return callables;
}

const THashSet<TStringBuf>& ReadsDataCallables() {
    static const THashSet<TStringBuf> callables = {
        "Read!",
        "Left!",
        "Right!",
        "Cons!",
        "WithWorld",
        "Write!",
        "Commit!",
        "Configure!",
        "Sync!",
        "DataSource",
        "DataSink",
    };
    return callables;
}

const THashSet<TStringBuf>& AggregationExtraCallables() {
    static const THashSet<TStringBuf> callables = {
        "AggOverState",
        "MultiAggregate",
        "SqlAggregateAll",
    };
    return callables;
}

const THashSet<TStringBuf>& WindowExtraCallables() {
    static const THashSet<TStringBuf> callables = {
        "CalcOverWindowGroup",
        "RowNumber",
        "Rank",
        "DenseRank",
        "PercentRank",
        "CumeDist",
        "NTile",
        "Lead",
        "Lag",
        "SessionWindowTraits",
        "HoppingTraits",
    };
    return callables;
}

bool IsAggregationCallable(const TStringBuf name) {
    return name.StartsWith("Aggregate") || name.StartsWith("Aggregation") || name.StartsWith("AggApply");
}

bool IsWindowCallable(const TStringBuf name) {
    return name.StartsWith("CalcOver") || name.StartsWith("WinOn");
}

bool IsReadsDataNode(const TExprNode& node) {
    return TCoRight::Match(&node) || TCoLeft::Match(&node) || TCoCons::Match(&node)
        || TCoRead::Match(&node) || TCoWrite::Match(&node) || TCoCommit::Match(&node)
        || TCoDataSource::Match(&node) || TCoDataSink::Match(&node) || TCoSync::Match(&node)
        || TCoConfigure::Match(&node) || TCoWithWorld::Match(&node)
        || ReadsDataCallables().contains(node.Content());
}

bool IsAggregationNode(const TExprNode& node) {
    return TCoAggregateBase::Match(&node) || TCoAggApplyBase::Match(&node)
        || TCoAggregationTraits::Match(&node) || TCoAggOverState::Match(&node)
        || IsAggregationCallable(node.Content()) || AggregationExtraCallables().contains(node.Content());
}

bool IsWindowNode(const TExprNode& node) {
    return TCoCalcOverWindowBase::Match(&node) || TCoCalcOverWindowGroup::Match(&node)
        || TCoWinOnBase::Match(&node) || TCoSessionWindowTraits::Match(&node)
        || IsWindowCallable(node.Content()) || WindowExtraCallables().contains(node.Content());
}

bool IsNonRowNode(const TExprNode& node) {
    return TCoTablePropBase::Match(&node) || TCoSecureParam::Match(&node)
        || NonRowCallables().contains(node.Content());
}

struct TGeneratedFindings {
    ui32 Reads = 0;
    ui32 ProjectionItems = 0;
    bool HasStar = false;
    bool ReadsData = false;
    bool HasSqlProjection = false;
    bool HasAggregation = false;
    bool HasWindow = false;
    bool HasParameter = false;
    const TExprNode* NonRowNode = nullptr;
    TStringBuf NonRowCallable;
    TExprNode::TPtr ProjectionLambda;
};

enum class EColumnExpressionKind {
    Default,
    Generated,
};

bool IsGenerated(EColumnExpressionKind kind) {
    return kind == EColumnExpressionKind::Generated;
}

enum class EFindingsScope {
    Query,
    Expression,
};

TGeneratedFindings CollectFindings(const TExprNode::TPtr& root, EColumnExpressionKind kind, EFindingsScope scope) {
    const bool generated = IsGenerated(kind);
    TGeneratedFindings findings;

    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (!node->IsCallable()) {
            return true;
        }

        const TStringBuf name = node->Content();
        if (generated && node->IsCallable("TypeOf")) {
            return false;
        }

        findings.HasSqlProjection |= node->IsCallable({"SqlProject", "OrderedSqlProject"});
        if (name == "SqlProjectStarItem") {
            findings.HasStar = true;
            return true;
        }

        if (name == "SqlProjectItem") {
            ++findings.ProjectionItems;
            findings.ProjectionLambda = node->ChildPtr(2);
            return scope == EFindingsScope::Expression || !generated;
        }

        if (name == "Read!") {
            ++findings.Reads;
        }

        if (IsReadsDataNode(*node)) {
            findings.ReadsData = true;
        } else if (IsAggregationNode(*node)) {
            findings.HasAggregation = true;
        } else if (IsWindowNode(*node)) {
            findings.HasWindow = true;
        } else if (TCoParameter::Match(node.Get())) {
            findings.HasParameter = true;
        } else if (!findings.NonRowNode && node->IsCallable({"SqlCall", "Udf"}) && node->ChildrenSize()
            && node->Head().IsAtom("Knn.ApplyRemoteEmbedder"))
        {
            findings.NonRowNode = node.Get();
            findings.NonRowCallable = "Knn::ApplyRemoteEmbedder";
        } else if (!findings.NonRowNode && IsNonRowNode(*node) && (!generated || GetEvaluationCallName(name).empty())) {
            findings.NonRowNode = node.Get();
            findings.NonRowCallable = name;
        }

        return true;
    });

    return findings;
}

bool UsesWholeRow(const TExprNode& node, const TExprNode* rowArg, TNodeSet& visited) {
    if (&node == rowArg) {
        return true;
    }

    if (!visited.insert(&node).second) {
        return false;
    }

    if (IsColumnReference(node, rowArg)) {
        return false;
    }

    for (const auto& child : node.Children()) {
        if (UsesWholeRow(*child, rowArg, visited)) {
            return true;
        }
    }

    return false;
}

struct TDiagnostics {
    TString Subject;
    TString CompileFailure;
    TStringBuf Scope;
};

TDiagnostics GeneratedDiagnostics(const TString& columnName) {
    return {
        .Subject = TStringBuilder() << "Generated column " << columnName << " expression",
        .CompileFailure = TStringBuilder() << "Failed to compile the expression of generated column " << columnName,
        .Scope = "must depend only on the row being written",
    };
}

TDiagnostics DefaultDiagnostics(const TString& columnName) {
    return {
        .Subject = TStringBuilder() << "DEFAULT expression of column " << columnName,
        .CompileFailure = TStringBuilder() << "Failed to compile the DEFAULT expression of column " << columnName,
        .Scope = "must not depend on table data",
    };
}

TDiagnostics BatchDiagnostics(EColumnExpressionKind kind) {
    if (IsGenerated(kind)) {
        return {
            .Subject = "Generated column expression batch",
            .CompileFailure = "Failed to compile generated column expressions",
            .Scope = "must depend only on the row being written",
        };
    }

    return {
        .Subject = "DEFAULT expression batch",
        .CompileFailure = "Failed to compile DEFAULT expressions",
        .Scope = "must not depend on table data",
    };
}

TDiagnostics CompilationDiagnostics(EColumnExpressionKind kind, TConstArrayRef<TString> columnNames) {
    if (columnNames.size() != 1) {
        return BatchDiagnostics(kind);
    }

    return IsGenerated(kind) ? GeneratedDiagnostics(columnNames.front()) : DefaultDiagnostics(columnNames.front());
}

bool EmitOutOfRowError(const TGeneratedFindings& findings, bool readsDataIsSubquery,
    const TDiagnostics& diagnostics, TExprContext& ctx, TPositionHandle pos)
{
    const auto rejectDependency = [&](TPositionHandle position, TStringBuf dependency) {
        ctx.AddError(TIssue(ctx.GetPosition(position), TStringBuilder()
            << diagnostics.Subject << " " << diagnostics.Scope << ", but it uses " << dependency));
    };

    if (readsDataIsSubquery && (findings.ReadsData || findings.HasSqlProjection)) {
        rejectDependency(pos, "a subquery");
        return true;
    }

    if (findings.HasWindow) {
        rejectDependency(pos, "a window function");
        return true;
    }

    if (findings.HasAggregation) {
        rejectDependency(pos, "an aggregate function");
        return true;
    }

    if (findings.HasParameter) {
        rejectDependency(pos, "a query parameter");
        return true;
    }

    if (findings.NonRowNode) {
        rejectDependency(findings.NonRowNode->Pos(), findings.NonRowCallable);
        return true;
    }

    return false;
}

bool CheckTypeAnnotationEffects(const TExprNode::TPtr& body, TExprContext& ctx) {
    const auto effect = FindNode(body, [](const TExprNode::TPtr& node) {
        return node->IsCallable("FailMe") && node->ChildrenSize() && node->Head().IsAtom({"exception", "oom", "crash"});
    });
    if (!effect) {
        return true;
    }

    ctx.AddError(TIssue(ctx.GetPosition(effect->Pos()), TStringBuilder()
        << "FailMe(" << effect->Head().Content() << ") cannot be type-checked without executing it"));
    return false;
}

bool PrefixesKeepField(const TExprNode& prefixes, TStringBuf field) {
    return prefixes.IsList() && std::none_of(prefixes.Children().begin(), prefixes.Children().end(), [&](const auto& prefix) {
        return !prefix->IsAtom() || field.StartsWith(prefix->Content());
    });
}

bool IsProjectedTableRow(const TExprNode& node, const TExprNode& row, TStringBuf field) {
    const auto* source = &node;
    if (source->IsCallable("RemovePrefixMembers") && source->ChildrenSize() == 2) {
        if (!PrefixesKeepField(source->Tail(), field)) {
            return false;
        }
        source = source->Child(0);
    }

    if (source->IsCallable("RemoveSystemMembers") && source->ChildrenSize() == 1) {
        if (field.StartsWith("_yql_")) {
            return false;
        }
        source = source->Child(0);
    }
    return source == &row;
}

bool HasPlainFieldAccessOptions(const TExprNode& node) {
    if (node.ChildrenSize() == 3) {
        return true;
    }
    const auto& options = node.Tail();
    return options.IsList() && std::all_of(options.Children().begin(), options.Children().end(), [](const auto& option) {
        return option->IsAtom({"yson_auto_convert", "yson_fast", "yson_strict"});
    });
}

TExprNode::TPtr GetProjectedTableRowField(const TExprNode& access, const TExprNode& row) {
    if (!access.IsCallable("SqlAccess") || (access.ChildrenSize() != 3 && access.ChildrenSize() != 4)
        || !access.Head().IsAtom("struct"))
    {
        return {};
    }

    const auto& field = access.ChildPtr(2);
    if (!field->IsAtom() || !HasPlainFieldAccessOptions(access) || !IsProjectedTableRow(*access.Child(1), row, field->Content())) {
        return {};
    }
    return field;
}

bool NormalizeTableRowAccess(TExprNode::TPtr& lambda, TExprContext& ctx) {
    const auto row = lambda->Head().HeadPtr();
    TNodeOnNodeOwnedMap replacements;

    VisitExpr(lambda->Tail(), [&](const TExprNode& node) {
        if (auto field = GetProjectedTableRowField(node, *row)) {
            replacements.emplace(&node, ctx.NewCallable(node.Pos(), "Member", {row, std::move(field)}));
        }
        return true;
    });

    return replacements.empty()
        || RemapExpr(lambda, lambda, replacements, ctx, TOptimizeExprSettings(nullptr)) != IGraphTransformer::TStatus::Error;
}

// Compiles `SELECT <expr> [FROM <source>];` down to the projection lambda and rejects
// everything that is not a scalar expression over the row
TExprNode::TPtr CompileScalarExpr(const TString& sqlText, const TDiagnostics& diagnostics, EColumnExpressionKind kind,
    TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder,
    const IModuleResolver::TPtr& moduleResolver)
{
    const bool isGenerated = IsGenerated(kind);
    TLangVersion langVer = UnknownLangVersion;
    auto queryGraph = CompileText(sqlText, ctx, settingsBuilder, moduleResolver, isGenerated, langVer);
    if (!queryGraph) {
        ctx.AddError(TIssue(diagnostics.CompileFailure));
        return nullptr;
    }

    const ui32 expectedReads = isGenerated ? 1 : 0;
    auto checks = CollectFindings(queryGraph, kind, EFindingsScope::Query);

    if (checks.HasStar || checks.Reads > expectedReads || checks.ProjectionItems > 1) {
        ctx.AddError(TIssue(ctx.GetPosition(queryGraph->Pos()), TStringBuilder()
            << diagnostics.Subject << " " << diagnostics.Scope << ", but it uses a subquery"));
        return nullptr;
    }

    if (checks.ProjectionItems != 1 || !checks.ProjectionLambda || checks.ProjectionLambda->Type() != TExprNode::Lambda) {
        ctx.AddError(TIssue(ctx.GetPosition(queryGraph->Pos()), TStringBuilder()
            << diagnostics.Subject << " must be a single scalar expression"));
        return nullptr;
    }

    if (EmitOutOfRowError(checks, /* readsDataIsSubquery */ false, diagnostics, ctx, queryGraph->Pos())) {
        return nullptr;
    }

    auto& lambda = checks.ProjectionLambda;
    if (isGenerated) {
        if (!CheckTypeAnnotationEffects(lambda->TailPtr(), ctx)
            || (lambda->Head().ChildrenSize() == 1 && !NormalizeTableRowAccess(lambda, ctx)))
        {
            return nullptr;
        }
    }

    const auto body = CollectFindings(lambda->TailPtr(), kind, EFindingsScope::Expression);
    if (EmitOutOfRowError(body, /* readsDataIsSubquery */ true, diagnostics, ctx, lambda->Pos())) {
        return nullptr;
    }

    TNodeSet visited;
    // TypeOf still needs named column dependencies to recompile after schema changes.
    if (lambda->Head().ChildrenSize() != 1 || UsesWholeRow(lambda->Tail(), &lambda->Head().Head(), visited)) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda->Pos()), TStringBuilder()
            << diagnostics.Subject << " must reference columns by name,"
            << " but it uses the whole row (for example TableRow() or JoinTableRow())"));
        return nullptr;
    }

    return isGenerated ? PrepareGeneratedColumnLike(lambda, langVer, ctx) : lambda;
}

TMaybe<TVector<TExprNode::TPtr>> SplitBatchProjection(const TExprNode::TPtr& batchLambda, size_t columnCount, TExprContext& ctx) {
    const auto& body = batchLambda->Tail();
    const size_t projectionCount = body.IsList() ? body.ChildrenSize() : 1;

    if (!body.IsList() || projectionCount != columnCount) {
        ctx.AddError(TIssue(ctx.GetPosition(body.Pos()), TStringBuilder()
            << "Column expression batch expected " << columnCount << " projection, but got " << projectionCount));
        return Nothing();
    }

    TVector<TExprNode::TPtr> lambdas;
    lambdas.reserve(projectionCount);
    for (size_t i = 0; i < projectionCount; ++i) {
        lambdas.push_back(ctx.DeepCopyLambda(*batchLambda, body.ChildPtr(i)));
    }
    return lambdas;
}

TMaybe<TVector<TExprNode::TPtr>> CompileExpressionBatch(const TString& sqlText, TConstArrayRef<TString> columnNames,
    EColumnExpressionKind kind, TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder,
    const IModuleResolver::TPtr& moduleResolver)
{
    if (columnNames.empty()) {
        ctx.AddError(TIssue("Column expression batch must not be empty"));
        return Nothing();
    }

    auto batchLambda = CompileScalarExpr(sqlText, CompilationDiagnostics(kind, columnNames), kind, ctx, settingsBuilder, moduleResolver);
    if (!batchLambda) {
        return Nothing();
    }

    if (columnNames.size() == 1 && !batchLambda->Tail().IsList()) {
        return TVector<TExprNode::TPtr>{std::move(batchLambda)};
    }

    return SplitBatchProjection(batchLambda, columnNames.size(), ctx);
}

}   // namespace

bool IsColumnReference(const TExprNode& node, const TExprNode* rowArg) {
    return node.IsCallable("Member") && node.ChildrenSize() == 2 && node.Child(0) == rowArg && node.Child(1)->IsAtom();
}

void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs) {
    VisitExpr(body, [&](const TExprNode& node) {
        if (IsColumnReference(node, rowArg)) {
            refs.insert(TString(node.Child(1)->Content()));
        }
        return true;
    });
}

bool IsNonRowColumnNode(const TExprNode& node) {
    return node.IsCallable() && IsNonRowNode(node);
}

namespace {

bool ValidateDefaultColumnReferences(const TExprNode& lambda, const TString& columnName, TExprContext& ctx) {
    THashSet<TString> refs;
    CollectColumnRefs(lambda.Tail(), &lambda.Head().Head(), refs);
    if (refs.empty()) {
        return true;
    }

    ctx.AddError(TIssue(ctx.GetPosition(lambda.Pos()), TStringBuilder()
        << DefaultDiagnostics(columnName).Subject << " cannot reference table columns: " << *refs.begin()));
    return false;
}

}   // namespace

TExprNode::TPtr CompileGeneratedExpr(const TString& sqlText, const TString& columnName, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver)
{
    return CompileScalarExpr(sqlText, GeneratedDiagnostics(columnName), EColumnExpressionKind::Generated, ctx, settingsBuilder, moduleResolver);
}

TMaybe<TVector<TExprNode::TPtr>> CompileGeneratedExprs(const TString& sqlText, TConstArrayRef<TString> columnNames,
    TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver)
{
    return CompileExpressionBatch(sqlText, columnNames, EColumnExpressionKind::Generated, ctx, settingsBuilder, moduleResolver);
}

bool CheckDefaultExpressionPragmas(const TStringBuf prefix, const NSQLTranslation::TTranslationSettings& settings,
    TPositionHandle pos, TExprContext& ctx)
{
    if (prefix.empty()) {
        return true;
    }

    TIssues issues;
    google::protobuf::Arena arena;
    auto parseSettings = settings;
    parseSettings.Arena = &arena;
    const auto translator = NKikimr::NKqp::MakeKqpSqlV1Translator(/*isAmbiguityError=*/false, /*enableRemoteEmbedderAlias=*/false);
    const auto* ast = translator->TextToMessage(
        TString(prefix), settings.File, issues, NSQLTranslation::SQL_MAX_PARSER_ERRORS, parseSettings);
    if (!ast) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "Cannot parse the SQL context of the DEFAULT expression"));
        return false;
    }

    // Pragma replay only consumes the parsed AST.
    const NSQLTranslation::TParsedTokenList tokens;
    NSQLTranslationV1::TContext sqlContext({}, {}, settings, {}, tokens, issues);
    NSQLTranslationV1::TSqlQuery sqlQuery(sqlContext, settings.Mode, /*topLevel=*/true);
    const auto& query = static_cast<const NSQLv1Generated::TSQLv1ParserAST&>(*ast).GetRule_sql_query();
    static const THashSet<TStringBuf> checkedPragmas = {
        "ansiinforemptyornullableitemscollections",
        "disableansiinforemptyornullableitemscollections",
        "checkedops",
        "classicdivision",
        "unicodeliterals",
        "disableunicodeliterals",
    };

    // Use the translator to resolve pragma arguments and resets in statement order.
    NSQLTranslationV1::TBlocks blocks;
    for (const auto* statement : NSQLTranslationV1::Statements(query)) {
        if (!statement->HasAlt_sql_stmt_core1()) {
            continue;
        }
        const auto& pragma = statement->GetAlt_sql_stmt_core1().GetRule_pragma_stmt1();
        if (!NSQLTranslationV1::OptIdPrefixAsStr(pragma.GetRule_opt_id_prefix_or_type2(), sqlQuery).empty()) {
            continue;
        }
        auto name = NSQLTranslationV1::Id(pragma.GetRule_an_id3(), sqlQuery);
        if (!NormalizeName(sqlContext.Pos(), name) && checkedPragmas.contains(name) && !sqlQuery.Statement(blocks, *statement, {})) {
            ctx.IssueManager.AddIssues(issues);
            return false;
        }
    }

    TStringBuf unsupportedPragma;
    if (!sqlContext.AnsiInForEmptyOrNullableItemsCollections.GetOrElse(true)) {
        unsupportedPragma = "DisableAnsiInForEmptyOrNullableItemsCollections";
    } else if (sqlContext.Scoped->PragmaCheckedOps) {
        unsupportedPragma = "CheckedOps = 'true'";
    } else if (!sqlContext.Scoped->PragmaClassicDivision) {
        unsupportedPragma = "ClassicDivision = 'false'";
    } else if (sqlContext.Scoped->UnicodeLiterals) {
        unsupportedPragma = "UnicodeLiterals";
    } else {
        return true;
    }

    ctx.AddError(TIssue(ctx.GetPosition(pos), TStringBuilder() << "DEFAULT expressions do not support PRAGMA " << unsupportedPragma));
    return false;
}

TExprNode::TPtr CompileDefaultExpr(const TString& sqlText, const TString& columnName, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver)
{
    const TDiagnostics diagnostics = DefaultDiagnostics(columnName);

    // The DEFAULT envelope has no FROM, so any read at all is a subquery
    auto lambda = CompileScalarExpr(sqlText, diagnostics, EColumnExpressionKind::Default, ctx, settingsBuilder, moduleResolver);
    if (!lambda) {
        return nullptr;
    }

    // A FROM-less SELECT already rejects column references while parsing; this is the backstop
    if (!ValidateDefaultColumnReferences(*lambda, columnName, ctx)) {
        return nullptr;
    }

    return lambda;
}

TMaybe<TVector<TExprNode::TPtr>> CompileDefaultExprs(const TString& sqlText, TConstArrayRef<TString> columnNames,
    TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver)
{
    auto lambdas = CompileExpressionBatch(sqlText, columnNames, EColumnExpressionKind::Default, ctx, settingsBuilder, moduleResolver);
    if (!lambdas) {
        return Nothing();
    }

    for (size_t i = 0; i < lambdas->size(); ++i) {
        if (!ValidateDefaultColumnReferences(*lambdas->at(i), columnNames[i], ctx)) {
            return Nothing();
        }
    }

    return lambdas;
}

}   // namespace NYql
