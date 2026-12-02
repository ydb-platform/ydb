#include "generated_column.h"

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

#include <util/generic/hash_set.h>
#include <util/generic/ylimits.h>
#include <util/string/builder.h>

namespace NYql {

namespace {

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
    return TStringBuilder() << "SELECT " << exprBody << " FROM `__yql_generated_column_source`;";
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

enum class ECompileIssueMode {
    Standalone,
    ScopedErrors,
};

void ReportTranslationIssues(TExprContext& ctx, const TIssues& issues, ECompileIssueMode issueMode) {
    if (issueMode == ECompileIssueMode::Standalone) {
        ctx.IssueManager.AddIssues(issues);
        return;
    }

    TIssues unscopedIssues;
    for (const auto& issue : issues) {
        if (issue.GetSeverity() <= TSeverityIds::S_ERROR) {
            ctx.IssueManager.RaiseIssue(issue);
        } else {
            unscopedIssues.AddIssue(issue);
        }
    }
    ctx.IssueManager.AddIssues(unscopedIssues);
}

TExprNode::TPtr CompileText(const TString& sqlText, TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder,
    const IModuleResolver::TPtr& moduleResolver, ECompileIssueMode issueMode)
{
    auto translationSettings = settingsBuilder.Build(ctx);
    translationSettings.Mode = NSQLTranslation::ESqlMode::LIMITED_VIEW;

    NSQLTranslation::TTranslators translators(nullptr,
        NKikimr::NKqp::MakeKqpSqlV1Translator(settingsBuilder.GetIsAmbiguityError(), /*enableRemoteEmbedderAlias=*/false),
        nullptr);

    auto queryAst = NSQLTranslation::SqlToYql(translators, sqlText, translationSettings);
    ReportTranslationIssues(ctx, queryAst.Issues, issueMode);
    if (!queryAst.IsOk()) {
        return nullptr;
    }

    TExprNode::TPtr queryGraph;
    if (!CompileExpr(*queryAst.Root, queryGraph, ctx, moduleResolver.get(), nullptr)) {
        return nullptr;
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
        "HasItems",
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
        || TCoConfigure::Match(&node) || TCoWithWorld::Match(&node) || TCoHasItems::Match(&node)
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
    bool HasAggregation = false;
    bool HasWindow = false;
    bool HasParameter = false;
    TStringBuf NonRowCallable;
    TExprNode::TPtr ProjectionLambda;
};

TGeneratedFindings CollectFindings(const TExprNode::TPtr& root, bool treatHasItemsAsRead) {
    TGeneratedFindings findings;

    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (!node->IsCallable()) {
            return true;
        }

        const TStringBuf name = node->Content();
        if (name == "SqlProjectStarItem") {
            findings.HasStar = true;
            return true;
        }

        if (name == "SqlProjectItem") {
            ++findings.ProjectionItems;
            findings.ProjectionLambda = node->ChildPtr(2);
            return true;
        }

        if (name == "Read!") {
            ++findings.Reads;
        }

        if (IsReadsDataNode(*node) && (treatHasItemsAsRead || !TCoHasItems::Match(node.Get()))) {
            findings.ReadsData = true;
        } else if (IsAggregationNode(*node)) {
            findings.HasAggregation = true;
        } else if (IsWindowNode(*node)) {
            findings.HasWindow = true;
        } else if (TCoParameter::Match(node.Get())) {
            findings.HasParameter = true;
        } else if (node->IsCallable({"SqlCall", "Udf"}) && node->ChildrenSize()
            && node->Head().IsAtom() && node->Head().Content() == "Knn.ApplyRemoteEmbedder") {
            findings.NonRowCallable = "Knn::ApplyRemoteEmbedder";
        } else if (IsNonRowNode(*node)) {
            if (findings.NonRowCallable.empty()) {
                findings.NonRowCallable = name;
            }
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

    if (node.IsCallable("Member") && node.ChildrenSize() == 2 && node.Child(0) == rowArg && node.Child(1)->IsAtom()) {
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

enum class EColumnExpressionKind {
    Default,
    Generated,
};

bool IsGenerated(EColumnExpressionKind kind) {
    return kind == EColumnExpressionKind::Generated;
}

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
    const auto rejectDependency = [&](const TStringBuf dependency) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), TStringBuilder()
            << diagnostics.Subject << " " << diagnostics.Scope << ", but it uses " << dependency));
    };

    if (readsDataIsSubquery && findings.ReadsData) {
        rejectDependency("a subquery");
        return true;
    }

    if (findings.HasWindow) {
        rejectDependency("a window function");
        return true;
    }

    if (findings.HasAggregation) {
        rejectDependency("an aggregate function");
        return true;
    }

    if (findings.HasParameter) {
        rejectDependency("a query parameter");
        return true;
    }

    if (!findings.NonRowCallable.empty()) {
        rejectDependency(findings.NonRowCallable);
        return true;
    }

    return false;
}

// Compiles `SELECT <expr> [FROM <source>];` down to the projection lambda and rejects
// everything that is not a scalar expression over the row
TExprNode::TPtr CompileScalarExpr(const TString& sqlText, const TDiagnostics& diagnostics, EColumnExpressionKind kind,
    TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder,
    const IModuleResolver::TPtr& moduleResolver, ECompileIssueMode issueMode = ECompileIssueMode::Standalone)
{
    auto queryGraph = CompileText(sqlText, ctx, settingsBuilder, moduleResolver, issueMode);
    if (!queryGraph) {
        if (issueMode == ECompileIssueMode::Standalone) {
            ctx.AddError(TIssue(diagnostics.CompileFailure));
        }
        return nullptr;
    }

    const bool isGenerated = IsGenerated(kind);
    const ui32 expectedReads = isGenerated ? 1 : 0;
    auto checks = CollectFindings(queryGraph, isGenerated);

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

    // DEFAULT allows HasItems on local collections. Reads inside its argument are still checked.
    const TGeneratedFindings body = CollectFindings(checks.ProjectionLambda->TailPtr(), isGenerated);
    if (EmitOutOfRowError(body, /* readsDataIsSubquery */ true, diagnostics, ctx, checks.ProjectionLambda->Pos())) {
        return nullptr;
    }

    TNodeSet visited;
    if (checks.ProjectionLambda->Head().ChildrenSize() != 1
        || UsesWholeRow(checks.ProjectionLambda->Tail(), &checks.ProjectionLambda->Head().Head(), visited))
    {
        ctx.AddError(TIssue(ctx.GetPosition(checks.ProjectionLambda->Pos()), TStringBuilder()
            << diagnostics.Subject << " must reference columns by name,"
            << " but it uses the whole row (for example TableRow() or JoinTableRow())"));
        return nullptr;
    }

    return checks.ProjectionLambda;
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
    const IModuleResolver::TPtr& moduleResolver, ECompileIssueMode issueMode = ECompileIssueMode::Standalone)
{
    if (columnNames.empty()) {
        ctx.AddError(TIssue("Column expression batch must not be empty"));
        return Nothing();
    }

    auto batchLambda = CompileScalarExpr(sqlText, CompilationDiagnostics(kind, columnNames), kind, ctx, settingsBuilder, moduleResolver, issueMode);
    if (!batchLambda) {
        return Nothing();
    }

    if (columnNames.size() == 1 && !batchLambda->Tail().IsList()) {
        return TVector<TExprNode::TPtr>{std::move(batchLambda)};
    }

    return SplitBatchProjection(batchLambda, columnNames.size(), ctx);
}

}   // namespace

// Names of the columns the lambda body reads off its row argument
void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs) {
    VisitExpr(body, [&](const TExprNode& node) {
        if (node.IsCallable("Member") && node.ChildrenSize() == 2 && node.Child(0) == rowArg && node.Child(1)->IsAtom()) {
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
    // The generated envelope reads the table the column belongs to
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

namespace {

TString FormatDefaultBatchCompileFailure(TConstArrayRef<TString> columnNames) {
    if (columnNames.empty()) {
        return BatchDiagnostics(EColumnExpressionKind::Default).CompileFailure;
    }

    if (columnNames.size() == 1) {
        return DefaultDiagnostics(columnNames.front()).CompileFailure;
    }

    TStringBuilder message;
    message << "Failed to compile DEFAULT expressions of columns ";
    for (size_t i = 0; i < columnNames.size(); ++i) {
        if (i) {
            message << ", ";
        }
        message << columnNames[i];
    }
    return message;
}

// Max<ui32>() makes the scope transparent on success: its child issues are emitted directly.
TIssuePtr MakeIssueScopePlaceholder() {
    auto issue = MakeIntrusive<TIssue>();
    issue->SetCode(Max<ui32>(), TSeverityIds::S_INFO);
    return issue;
}

bool HasError(const TIssuePtr& issue) {
    return issue && issue->GetSeverity() <= TSeverityIds::S_ERROR;
}

TVector<TString> FindFailedDefaultColumns(TConstArrayRef<TString> expressions, TConstArrayRef<TString> columnNames,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver)
{
    if (expressions.size() != columnNames.size()) {
        return {};
    }

    TVector<TString> failedColumns;
    for (size_t i = 0; i < columnNames.size(); ++i) {
        TExprContext diagnosticCtx;
        const TString query = AssembleDefaultQuery(expressions[i]);
        if (!CompileDefaultExpr(query, columnNames[i], diagnosticCtx, settingsBuilder, moduleResolver)) {
            failedColumns.push_back(columnNames[i]);
        }
    }
    return failedColumns;
}

void DescribeDefaultBatchCompileFailure(TIssue& batchIssue, TConstArrayRef<TString> expressions, TConstArrayRef<TString> columnNames,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver)
{
    const auto failedColumns = FindFailedDefaultColumns(expressions, columnNames, settingsBuilder, moduleResolver);
    batchIssue.SetMessage(FormatDefaultBatchCompileFailure(failedColumns));
    batchIssue.SetCode(DEFAULT_ERROR, Min(batchIssue.GetSeverity(), TSeverityIds::S_ERROR));
}

TMaybe<TVector<TExprNode::TPtr>> CompileDefaultExpressionBatch(const TString& sqlText, TConstArrayRef<TString> expressions,
    TConstArrayRef<TString> columnNames, TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder,
    const IModuleResolver::TPtr& moduleResolver)
{
    TIssuePtr batchIssue;
    TIssueScopeGuard issueScope(ctx.IssueManager, [&batchIssue] {
        batchIssue = MakeIssueScopePlaceholder();
        return batchIssue;
    });

    auto lambdas = CompileExpressionBatch(sqlText, columnNames, EColumnExpressionKind::Default, ctx, settingsBuilder, moduleResolver,
        ECompileIssueMode::ScopedErrors);
    if (!lambdas) {
        if (HasError(batchIssue)) {
            DescribeDefaultBatchCompileFailure(*batchIssue, expressions, columnNames, settingsBuilder, moduleResolver);
        } else {
            ctx.AddError(TIssue(BatchDiagnostics(EColumnExpressionKind::Default).CompileFailure));
        }
    }
    return lambdas;
}

}   // namespace

TMaybe<TVector<TExprNode::TPtr>> CompileDefaultExprs(const TString& sqlText, TConstArrayRef<TString> expressions,
    TConstArrayRef<TString> columnNames, TExprContext& ctx, NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder,
    const IModuleResolver::TPtr& moduleResolver)
{
    TMaybe<TVector<TExprNode::TPtr>> lambdas;
    if (columnNames.size() > 1) {
        lambdas = CompileDefaultExpressionBatch(sqlText, expressions, columnNames, ctx, settingsBuilder, moduleResolver);
    } else {
        lambdas = CompileExpressionBatch(sqlText, columnNames, EColumnExpressionKind::Default, ctx, settingsBuilder, moduleResolver);
    }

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
