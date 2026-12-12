#pragma once

#include "column_expression_sql.h"

#include <util/generic/array_ref.h>

namespace NYql {

struct TTypeAnnotationContext;

// Wraps a raw DEFAULT expression body in a FROM-less SELECT envelope.
TString AssembleDefaultQuery(const TString& exprBody);

// Wraps raw DEFAULT expression bodies in one FROM-less SELECT, using a tuple for batches.
TString AssembleDefaultQuery(TConstArrayRef<TString> exprBodies);

// Checks whether a closed DEFAULT expression can be evaluated as a schema literal.
bool CanEvaluateDefaultAtCompileTime(const TExprNode& expression);

bool CheckDefaultExpressionPragmas(TStringBuf prefix, const NSQLTranslation::TTranslationSettings& settings,
    TPositionHandle pos, TExprContext& ctx);

// Checks a new DEFAULT definition and compiles it into `(lambda '(row) <expr>)`.
// The lambda argument is an unused empty struct: a DEFAULT expression cannot reference columns.
TExprNode::TPtr CompileDefaultExpr(const TString& sqlText, ui32 exprTextVersion, const TString& columnName, TExprContext& ctx,
    const TColumnExpressionSql& sql);

bool ValidateDefaultColumnLambda(const TString& columnName, const TTypeAnnotationNode& columnType,
    TExprNode::TPtr& lambda, TExprContext& ctx, TTypeAnnotationContext& types, bool disablePgCompatibility);

// Compiles previously accepted DEFAULT expressions in columnNames order, without checking DDL rules.
TMaybe<TVector<TExprNode::TPtr>> CompileStoredDefaultExprs(TConstArrayRef<TString> expressions, ui32 exprTextVersion, TConstArrayRef<TString> columnNames, TExprContext& ctx,
    const TColumnExpressionSql& sql);

}   // namespace NYql
