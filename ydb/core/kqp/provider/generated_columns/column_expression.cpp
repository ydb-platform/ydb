#include "generated_column.h"
#include "default_column.h"
#include "row_expression_dependencies.h"
#include "column_expression_impl.h"

#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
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

#include <util/generic/algorithm.h>
#include <util/generic/hash.h>
#include <util/generic/hash_set.h>
#include <util/string/builder.h>

#include <algorithm>

namespace NYql {

namespace {

// Facts collected from the SELECT envelope or its scalar projection before annotation.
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

// The outer SELECT owns the synthetic read. Its projection body must be row-local.
enum class EFindingsScope {
    Query,
    Expression,
};

// Column-specific wording for errors from the shared SQL compiler.
struct TDiagnostics {
    TString Subject;
    TString CompileFailure;
    TStringBuf Scope;
};

constexpr TStringBuf GeneratedSourceClause = "\nFROM `__yql_generated_column_source`";

TString AssembleGeneratedQuery(const TString& body) {
    return TStringBuilder() << "SELECT (\n" << body << "\n)" << GeneratedSourceClause << ';';
}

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

TString AssembleDefaultQuery(const TString& exprBody) {
    return TStringBuilder() << "SELECT " << exprBody << NColumnExpression::DefaultSourceClause << ";";
}

TString AssembleDefaultQuery(TConstArrayRef<TString> exprBodies) {
    YQL_ENSURE(!exprBodies.empty(), "Column expression batch must not be empty");
    if (exprBodies.size() == 1) {
        return AssembleDefaultQuery(exprBodies.front());
    }

    return AssembleBatchQuery(exprBodies, NColumnExpression::DefaultSourceClause);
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

// TypeOf needs the schema of its operand, but never evaluates its scalar functions.
void CollectTypeOnlyStructure(const TExprNode& root, TGeneratedFindings& findings, TNodeSet& visited) {
    VisitExpr(root, [&](const TExprNode& node) {
        if (node.IsCallable()) {
            findings.ReadsData |= IsReadsDataNode(node);
            // A local ListAggregate can lower to Aggregate. Only a SQL projection implies a subquery here.
            findings.HasSqlProjection |= node.IsCallable({"SqlProject", "OrderedSqlProject"});
            findings.HasWindow |= TCoCalcOverWindowBase::Match(&node) || TCoCalcOverWindowGroup::Match(&node);
            findings.HasParameter |= TCoParameter::Match(&node);
        }
        return true;
    }, visited);
}

TGeneratedFindings CollectFindings(const TExprNode::TPtr& root, bool generated, EFindingsScope scope) {
    TGeneratedFindings findings;
    TNodeSet visitedTypeOnly;

    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (!node->IsCallable()) {
            return true;
        }

        const TStringBuf name = node->Content();
        if (generated && node->IsCallable("TypeOf")) {
            CollectTypeOnlyStructure(*node, findings, visitedTypeOnly);
            return false;
        }

        findings.HasSqlProjection |= generated && node->IsCallable({"SqlProject", "OrderedSqlProject"});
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
        } else if (const auto dependency = GetExternalRowDependency(*node); !dependency.empty()) {
            if (dependency == "Parameter") {
                findings.HasParameter = true;
            } else if (!findings.NonRowNode && (!generated || NColumnExpression::GetEvaluationCallName(name).empty())) {
                findings.NonRowNode = node.Get();
                findings.NonRowCallable = dependency;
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

TDiagnostics BatchDiagnostics(bool generated) {
    if (generated) {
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

TExprNode::TPtr CompileVersionedSql(const TString& sqlText, ui32 exprTextVersion, const TDiagnostics& diagnostics,
    TExprContext& ctx, const TColumnExpressionSql& sql, const NColumnExpression::TExpressionCompileMode& mode)
{
    switch (exprTextVersion) {
        case 1:
            return NColumnExpression::CompileSqlV1(sqlText, ctx, sql, mode);
        default:
            ctx.AddError(TIssue(TStringBuilder() << diagnostics.Subject
                << " has unsupported expression text version " << exprTextVersion));
            return nullptr;
    }
}

// Compiles `SELECT <expr> [FROM <source>];` down to the projection lambda and rejects
// everything that is not a scalar expression over the row
TExprNode::TPtr CompileScalarExpr(const TString& sqlText, ui32 exprTextVersion, const TDiagnostics& diagnostics,
    TExprContext& ctx, const TColumnExpressionSql& sql, const NColumnExpression::TExpressionCompileMode& mode)
{
    const bool generated = std::holds_alternative<NColumnExpression::TGeneratedExpression>(mode);
    auto queryGraph = CompileVersionedSql(sqlText, exprTextVersion, diagnostics, ctx, sql, mode);
    if (!queryGraph) {
        ctx.AddError(TIssue(diagnostics.CompileFailure));
        return nullptr;
    }

    const ui32 expectedReads = generated ? 1 : 0;
    auto checks = CollectFindings(queryGraph, generated, EFindingsScope::Query);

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
    if (generated && !CheckTypeAnnotationEffects(lambda->TailPtr(), ctx)) {
        return nullptr;
    }

    const auto body = CollectFindings(lambda->TailPtr(), generated, EFindingsScope::Expression);
    if (EmitOutOfRowError(body, /* readsDataIsSubquery */ true, diagnostics, ctx, lambda->Pos())) {
        return nullptr;
    }

    TNodeSet visited;
    // TypeOf still needs named column dependencies to recompile after schema changes.
    if (lambda->Head().ChildrenSize() != 1 || (generated && UsesWholeRow(lambda->Tail(), &lambda->Head().Head(), visited))) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda->Pos()), TStringBuilder()
            << diagnostics.Subject << " must reference columns by name,"
            << " but it uses the whole row (for example TableRow() or JoinTableRow())"));
        return nullptr;
    }

    return lambda;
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

TExprNode::TPtr CompileStoredProjection(const TString& sqlText, ui32 exprTextVersion, const TDiagnostics& diagnostics,
    TExprContext& ctx, const TColumnExpressionSql& sql)
{
    auto graph = CompileVersionedSql(sqlText, exprTextVersion, diagnostics, ctx, sql, NColumnExpression::TStoredExpression{});
    if (!graph) {
        ctx.AddError(TIssue(diagnostics.CompileFailure));
        return nullptr;
    }

    // The SELECT envelope translates to PersistableRepr(SqlProject(input, items)).
    // Only its direct items define the output columns; a single item may itself return a tuple.
    if (graph->IsCallable("PersistableRepr") && graph->ChildrenSize() == 1) {
        const auto& project = graph->Head();
        if (project.IsCallable({"SqlProject", "OrderedSqlProject"}) && project.ChildrenSize() == 2
            && project.Tail().IsList() && project.Tail().ChildrenSize() == 1) {
            const auto& item = project.Tail().Head();
            if (item.IsCallable("SqlProjectItem") && item.ChildrenSize() >= 3
                && item.Child(2)->IsLambda() && item.Child(2)->Head().ChildrenSize() == 1) {
                return item.ChildPtr(2);
            }
        }
    }
    ctx.AddError(TIssue(ctx.GetPosition(graph->Pos()), TStringBuilder() << diagnostics.Subject << " must have exactly one scalar projection"));
    return nullptr;
}

TMaybe<TVector<TExprNode::TPtr>> CompileStoredProjectionBatch(const TString& sqlText, ui32 exprTextVersion, size_t count,
    const TDiagnostics& diagnostics, TExprContext& ctx, const TColumnExpressionSql& sql)
{
    auto projection = CompileStoredProjection(sqlText, exprTextVersion, diagnostics, ctx, sql);
    if (!projection) {
        return Nothing();
    }
    // A single expression can itself return a tuple. Split only tuples introduced by the batch envelope.
    if (count == 1) {
        return TVector<TExprNode::TPtr>{std::move(projection)};
    }
    return SplitBatchProjection(projection, count, ctx);
}

}   // namespace

namespace {

// Match the spelling emitted by TTableRow and RemoveSystemColumns before type annotation.
bool IsDirectDefaultRow(const TExprNode& arg, const TExprNode* row, TConstArrayRef<TString> prefixes) {
    if (&arg == row) {
        return true;
    }

    const auto* input = &arg;
    if (!prefixes.empty()) {
        if (!arg.IsCallable("RemovePrefixMembers") || arg.ChildrenSize() != 2
            || !arg.Tail().IsList() || arg.Tail().ChildrenSize() != prefixes.size()) {
            return false;
        }
        for (ui32 i = 0; i < prefixes.size(); ++i) {
            if (!arg.Tail().Child(i)->IsAtom(prefixes[i])) {
                return false;
            }
        }
        input = arg.Child(0);
    }
    return input->IsCallable("RemoveSystemMembers") && input->ChildrenSize() == 1 && input->Child(0) == row;
}

bool UsesDefaultRowAsValue(const TExprNode& node, const TExprNode* row, TConstArrayRef<TString> prefixes, TNodeSet& visited) {
    if (&node == row) {
        return true;
    }
    if (!visited.insert(&node).second) {
        return false;
    }

    const bool nonDeterministic = TCoNonDeterministicBase::Match(&node);
    const ui32 dependencyStart = TCoTzTimeBase::Match(&node) ? 1 : 0;

    for (ui32 i = 0; i < node.ChildrenSize(); ++i) {
        const auto& child = *node.Child(i);
        if (nonDeterministic && i >= dependencyStart && child.IsCallable("DependsOn") && child.ChildrenSize() == 1) {
            if (!IsDirectDefaultRow(child.Head(), row, prefixes) && FindNode(child.HeadPtr(), [row](const TExprNode::TPtr& n) { return n.Get() == row; })) {
                return true;
            }
            continue;
        }

        if (UsesDefaultRowAsValue(child, row, prefixes, visited)) {
            return true;
        }
    }

    return false;
}

bool ValidateDefaultColumnReferences(const TExprNode& lambda, const TString& columnName,
    TConstArrayRef<TString> prefixes, TExprContext& ctx)
{
    const auto* row = &lambda.Head().Head();

    THashSet<TString> refs;
    CollectColumnRefs(lambda.Tail(), row, refs);

    if (!refs.empty()) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda.Pos()), TStringBuilder()
            << DefaultDiagnostics(columnName).Subject << " cannot reference table columns: " << *refs.begin()));
        return false;
    }

    TNodeSet visited;
    if (UsesDefaultRowAsValue(lambda.Tail(), row, prefixes, visited)) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda.Pos()), TStringBuilder()
            << DefaultDiagnostics(columnName).Subject
            << " may use TableRow() or JoinTableRow() only as a dependency argument on its own, without field access or other expressions"));
        return false;
    }

    return true;
}

}   // namespace

namespace NColumnExpression {

TExprNode::TPtr CompileGeneratedProjection(const TGeneratedColumnDefinition& column,
    const TColumnExpressionSql& sql, TExprContext& ctx)
{
    const TString query = AssembleGeneratedQuery(column.Expression);
    return CompileScalarExpr(query, column.ExprTextVersion, GeneratedDiagnostics(column.Name), ctx, sql, TGeneratedExpression{column.Expression});
}

TMaybe<TVector<TExprNode::TPtr>> CompileStoredProjections(TConstArrayRef<TGeneratedColumnDefinition> columns,
    const TColumnExpressionSql& sql, TExprContext& ctx)
{
    if (columns.size() == 1) {
        const auto& column = columns.front();
        return CompileStoredProjectionBatch(AssembleGeneratedQuery(column.Expression), column.ExprTextVersion, 1, GeneratedDiagnostics(column.Name), ctx, sql);
    }

    TVector<TString> bodies;
    bodies.reserve(columns.size());
    const auto version = columns.front().ExprTextVersion;
    for (const auto& column : columns) {
        if (column.ExprTextVersion != version) {
            ctx.AddError(TIssue(TStringBuilder() << GeneratedDiagnostics(column.Name).Subject << " has expression text version "
                << column.ExprTextVersion << ", but the batch uses version " << version));
            return Nothing();
        }
        bodies.push_back(column.Expression);
    }
    return CompileStoredProjectionBatch(AssembleBatchQuery(bodies, GeneratedSourceClause), version, columns.size(),
        BatchDiagnostics(/*generated=*/true), ctx, sql);
}

} // namespace NColumnExpression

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

TExprNode::TPtr CompileDefaultExpr(const TString& expression, ui32 exprTextVersion, const TString& columnName, TExprContext& ctx,
    const TColumnExpressionSql& sql)
{
    const TDiagnostics diagnostics = DefaultDiagnostics(columnName);

    const TString query = TStringBuilder() << "SELECT " << expression;
    auto lambda = CompileScalarExpr(query, exprTextVersion, diagnostics, ctx, sql, NColumnExpression::TDefaultExpression{diagnostics.Subject});
    if (!lambda) {
        return nullptr;
    }

    // DEFAULT may use its row as a dependency, but cannot read table columns
    if (!ValidateDefaultColumnReferences(*lambda, columnName, sql.Settings.ExtraSystemColumnPrefixes, ctx)) {
        return nullptr;
    }

    if (!NKikimr::NKqp::ValidateUserPgInternalCalls(lambda, ctx)) {
        return nullptr;
    }

    return lambda;
}

namespace NColumnExpression {

bool CheckColumnExpressionMemoryBudget(const TExprNode& root, TExprContext& ctx, const TColumnExpressionSql& sql) {
    if (!sql.EnforceMemoryBudget) {
        return true;
    }

    if (ctx.ExprNodes.size() > ctx.NodesAllocationLimit) {
        const auto liveNodes = static_cast<ui64>(std::count_if(ctx.ExprNodes.begin(), ctx.ExprNodes.end(), [](const auto& node) {
            return !node->Dead();
        }));
        if (liveNodes > ctx.NodesAllocationLimit) {
            ctx.AddError(YqlIssue(ctx.GetPosition(root.Pos()), TIssuesIds::CORE_GC_NODES_LIMIT_EXCEEDED,
                TStringBuilder() << "Too many allocated nodes, allowed: " << ctx.NodesAllocationLimit << ", current: " << liveNodes));
            return false;
        }
    }

    const auto poolSize = ctx.StringPool.MemoryAllocated() + ctx.StringPool.MemoryWaste();
    if (poolSize > ctx.StringsAllocationLimit) {
        ctx.AddError(YqlIssue(ctx.GetPosition(root.Pos()), TIssuesIds::CORE_GC_STRINGS_LIMIT_EXCEEDED,
            TStringBuilder() << "Too large string pool, allowed: " << ctx.StringsAllocationLimit << ", current: " << poolSize));
        return false;
    }

    return true;
}

bool ExpandColumnLambdas(TExprNode::TPtr& lambda, TExprContext& ctx, TTypeAnnotationContext& types) {
    auto expand = CreateFunctorTransformer([&types](const TExprNode::TPtr& input, TExprNode::TPtr& output, TExprContext& ctx) {
        return ExpandApply(input, output, ctx, types);
    });
    return InstantTransform(*expand, lambda, ctx) == IGraphTransformer::TStatus::Ok;
}

} // namespace NColumnExpression

namespace {

bool AnnotateDefaultColumnLambda(TExprNode::TPtr& lambda, const TStructExprType* rowType,
    TExprContext& ctx, TTypeAnnotationContext& types, bool disablePgCompatibility, const TColumnExpressionSql& sql)
{
    const auto transform = NColumnExpression::StartColumnExpressionTransform(ctx, types);
    // Expanding a nested lambda can replace the outer row argument.
    return !sql.IsDeadlineExpired()
        && NColumnExpression::ExpandColumnLambdas(lambda, ctx, types)
        && NColumnExpression::CheckColumnExpressionMemoryBudget(*lambda, ctx, sql)
        && UpdateLambdaAllArgumentsTypes(lambda, {rowType}, ctx)
        && !sql.IsDeadlineExpired()
        && NKikimr::NKqp::InstantAnnotateKqpTypes(lambda, ctx, types, disablePgCompatibility)
        && !sql.IsDeadlineExpired()
        && NColumnExpression::CheckColumnExpressionMemoryBudget(*lambda, ctx, sql);
}

} // namespace

bool ValidateDefaultColumnDefinition(const TString& expression, ui32 exprTextVersion, const TString& columnName,
    const TTypeAnnotationNode& columnType, TExprContext& ctx, const TColumnExpressionSql& sql,
    TTypeAnnotationContext& types, bool disablePgCompatibility)
{
    auto lambda = CompileDefaultExpr(expression, exprTextVersion, columnName, ctx, sql);
    const auto* emptyRowType = ctx.MakeType<TStructExprType>(TVector<const TItemExprType*>{});
    if (!lambda || !CheckTypeAnnotationEffects(lambda->TailPtr(), ctx)
        || !AnnotateDefaultColumnLambda(lambda, emptyRowType, ctx, types, disablePgCompatibility, sql))
    {
        return false;
    }

    const auto* expressionType = lambda->GetTypeAnn().Get();
    const auto diagnostics = DefaultDiagnostics(columnName);
    if (!expressionType) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda->Pos()), TStringBuilder() << diagnostics.Subject << " has no inferred type"));
        return false;
    }

    const auto& columnUnwrapped = RemoveOptionality(columnType);
    const auto& expressionUnwrapped = RemoveOptionality(*expressionType);
    const bool requiresNonNull = columnType.GetKind() != ETypeAnnotationKind::Pg && !columnType.IsOptionalOrNull();
    const bool nullableMismatch = requiresNonNull && expressionType->IsOptionalOrNull();

    auto body = lambda->TailPtr();
    // Report a nullability mismatch directly if the underlying types already match.
    const bool needsConversion = !IsSameAnnotation(columnType, *expressionType)
        && !(nullableMismatch && IsSameAnnotation(columnUnwrapped, expressionUnwrapped));
    if (columnUnwrapped.GetKind() != expressionUnwrapped.GetKind()
        || (needsConversion && TryConvertTo(body, columnType, ctx, types) == IGraphTransformer::TStatus::Error))
    {
        ctx.AddError(TIssue(ctx.GetPosition(lambda->Pos()), TStringBuilder()
            << diagnostics.Subject << " type mismatch, expected: " << columnUnwrapped << ", actual: " << expressionUnwrapped));
        return false;
    }

    if (needsConversion) {
        auto probe = ctx.DeepCopyLambda(*lambda, std::move(body));
        if (!AnnotateDefaultColumnLambda(probe, emptyRowType, ctx, types, disablePgCompatibility, sql)) {
            return false;
        }

        expressionType = probe->GetTypeAnn().Get();
        if (!expressionType || !IsSameAnnotation(RemoveOptionality(*expressionType), columnUnwrapped)) {
            ctx.AddError(TIssue(ctx.GetPosition(lambda->Pos()), TStringBuilder()
                << diagnostics.Subject << " cannot be implicitly converted to " << columnType));
            return false;
        }
    }

    if (nullableMismatch || (requiresNonNull && expressionType->IsOptionalOrNull())) {
        ctx.AddError(TIssue(ctx.GetPosition(lambda->Pos()), TStringBuilder()
            << "Column " << columnName << " is declared NOT NULL, but its DEFAULT expression can evaluate to NULL (type "
            << *expressionType << "). Make the expression non-nullable, for example with COALESCE, or declare the column nullable"));
        return false;
    }

    return true;
}

TMaybe<TVector<TExprNode::TPtr>> CompileStoredDefaultExprs(TConstArrayRef<TString> expressions, ui32 exprTextVersion, TConstArrayRef<TString> columnNames,
    TExprContext& ctx, const TColumnExpressionSql& sql)
{
    if (columnNames.empty()) {
        ctx.AddError(TIssue("Column expression batch must not be empty"));
        return Nothing();
    }
    if (expressions.size() != columnNames.size()) {
        ctx.AddError(TIssue(TStringBuilder() << "Column expression batch expected " << columnNames.size()
            << " projection, but got " << expressions.size()));
        return Nothing();
    }
    const auto diagnostics = columnNames.size() == 1 ? DefaultDiagnostics(columnNames.front()) : BatchDiagnostics(/*generated=*/false);
    auto lambdas = CompileStoredProjectionBatch(AssembleDefaultQuery(expressions), exprTextVersion, columnNames.size(), diagnostics, ctx, sql);
    if (!lambdas) {
        return Nothing();
    }

    for (size_t i = 0; i < lambdas->size(); ++i) {
        if (!ValidateDefaultColumnReferences(*(*lambdas)[i], columnNames[i], sql.Settings.ExtraSystemColumnPrefixes, ctx)) {
            return Nothing();
        }
        if (!NKikimr::NKqp::ValidateUserPgInternalCalls((*lambdas)[i], ctx)) {
            return Nothing();
        }
    }

    return lambdas;
}

}   // namespace NYql
