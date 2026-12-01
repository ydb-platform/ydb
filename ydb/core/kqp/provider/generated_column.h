#pragma once

#include <ydb/core/kqp/host/kqp_translate.h>

#include <yql/essentials/ast/yql_expr.h>

#include <util/datetime/base.h>
#include <util/generic/hash_set.h>

namespace NKikimrSchemeOp {
class TTableDescription;
}

namespace NYql {

// Checks whether a closed DEFAULT expression can be evaluated as a schema literal.
bool CanEvaluateDefaultAtCompileTime(const TExprNode& expression);

// Identifies callables that require table, file or session context.
bool IsNonRowColumnNode(const TExprNode& node);

// Collects named reads from a scalar column expression's row argument.
void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs);

// Compiles the stored SQL text of a GENERATED column into
// a normalized `(lambda '(row) <expr>)` whose single argument is the table row
TExprNode::TPtr CompileGeneratedExpr(const TString& exprText, const TString& columnName, const TString& cluster,
    EKikimrQueryType queryType, const TKikimrConfiguration& config, TExprContext& ctx, const IModuleResolver::TPtr& moduleResolver);

bool CheckDefaultExpressionPragmas(TStringBuf prefix, const NSQLTranslation::TTranslationSettings& settings,
    TPositionHandle pos, TExprContext& ctx);

// Compiles the stored SQL text of a DEFAULT column into `(lambda '(row) <expr>)`.
// The lambda argument is an unused empty struct: a DEFAULT expression cannot reference columns
TExprNode::TPtr CompileDefaultExpr(const TString& exprText, const TString& columnName, const TString& cluster,
    const TKikimrConfiguration& config, TExprContext& ctx, const IModuleResolver::TPtr& moduleResolver);

Ydb::StatusIds::StatusCode ValidateTableColumnExpressions(NKikimrSchemeOp::TTableDescription& table,
    const TString& cluster, const TKikimrConfiguration& config, TExprContext& ctx, TTypeAnnotationContext& types, TInstant deadline);

}   // namespace NYql
