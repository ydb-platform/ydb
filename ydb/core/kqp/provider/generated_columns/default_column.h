#pragma once

#include "column_expression_sql.h"

#include <util/generic/array_ref.h>

namespace NYql {

// Wraps a raw DEFAULT expression body in a FROM-less SELECT envelope.
TString AssembleDefaultQuery(const TString& exprBody);

// Wraps raw DEFAULT expression bodies in one FROM-less SELECT, using a tuple for batches.
TString AssembleDefaultQuery(TConstArrayRef<TString> exprBodies);

// Checks whether a closed DEFAULT expression can be evaluated as a schema literal.
bool CanEvaluateDefaultAtCompileTime(const TExprNode& expression);

bool CheckDefaultExpressionPragmas(TStringBuf prefix, const NSQLTranslation::TTranslationSettings& settings,
    TPositionHandle pos, TExprContext& ctx);

// Compiles the stored SQL text of a DEFAULT column into `(lambda '(row) <expr>)`.
// The lambda argument is an unused empty struct: a DEFAULT expression cannot reference columns.
TExprNode::TPtr CompileDefaultExpr(const TString& sqlText, const TString& columnName, TExprContext& ctx,
    const TColumnExpressionSql& sql);

// Compiles an assembled DEFAULT query into one empty-row lambda per column, in columnNames order.
TMaybe<TVector<TExprNode::TPtr>> CompileDefaultExprs(const TString& sqlText, TConstArrayRef<TString> columnNames, TExprContext& ctx,
    const TColumnExpressionSql& sql);

}   // namespace NYql
