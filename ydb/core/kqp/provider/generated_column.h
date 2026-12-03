#pragma once

#include <ydb/core/kqp/host/kqp_translate.h>

#include <yql/essentials/ast/yql_expr.h>

#include <util/datetime/base.h>
#include <util/generic/array_ref.h>
#include <util/generic/hash_set.h>
#include <util/generic/maybe.h>
#include <util/generic/vector.h>

namespace NKikimrSchemeOp {
class TTableDescription;
}

namespace NYql {

// Wraps a raw GENERATED expression body in the SELECT envelope.
TString AssembleGeneratedQuery(const TString& exprBody);

// Wraps raw GENERATED expression bodies in one SELECT, using a tuple for batches.
TString AssembleGeneratedQuery(TConstArrayRef<TString> exprBodies);

// Wraps a raw DEFAULT expression body in a FROM-less SELECT envelope.
TString AssembleDefaultQuery(const TString& exprBody);

// Wraps raw DEFAULT expression bodies in one FROM-less SELECT, using a tuple for batches.
TString AssembleDefaultQuery(TConstArrayRef<TString> exprBodies);

// Checks whether a closed DEFAULT expression can be evaluated as a schema literal.
bool CanEvaluateDefaultAtCompileTime(const TExprNode& expression);

// Identifies callables that require table, file or session context.
bool IsNonRowColumnNode(const TExprNode& node);

// Collects named reads from a scalar column expression's row argument.
void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs);

// Compiles the stored SQL text of a GENERATED column into a normalized
// `(lambda '(row) <expr>)` whose single argument is the table row.
TExprNode::TPtr CompileGeneratedExpr(const TString& exprText, const TString& columnName, const TString& cluster,
    EKikimrQueryType queryType, const TKikimrConfiguration& config, TExprContext& ctx, const IModuleResolver::TPtr& moduleResolver);

// Compiles an assembled GENERATED query into one row lambda per column, in columnNames order.
TMaybe<TVector<TExprNode::TPtr>> CompileGeneratedExprs(const TString& sqlText, TConstArrayRef<TString> columnNames, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver);

bool CheckDefaultExpressionPragmas(TStringBuf prefix, const NSQLTranslation::TTranslationSettings& settings,
    TPositionHandle pos, TExprContext& ctx);

// Compiles the stored SQL text of a DEFAULT column into `(lambda '(row) <expr>)`.
// The lambda argument is an unused empty struct: a DEFAULT expression cannot reference columns.
TExprNode::TPtr CompileDefaultExpr(const TString& exprText, const TString& columnName, const TString& cluster,
    const TKikimrConfiguration& config, TExprContext& ctx, const IModuleResolver::TPtr& moduleResolver);

// Compiles an assembled DEFAULT query into one empty-row lambda per column, in columnNames order.
TMaybe<TVector<TExprNode::TPtr>> CompileDefaultExprs(const TString& sqlText, TConstArrayRef<TString> columnNames, TExprContext& ctx,
    NKikimr::NKqp::TKqpTranslationSettingsBuilder& settingsBuilder, const IModuleResolver::TPtr& moduleResolver);

Ydb::StatusIds::StatusCode ValidateTableColumnExpressions(NKikimrSchemeOp::TTableDescription& table,
    const TString& cluster, const TKikimrConfiguration& config, TExprContext& ctx, TTypeAnnotationContext& types, TInstant deadline);

}   // namespace NYql
