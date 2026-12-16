#pragma once

#include "column_expression_sql.h"

#include <util/generic/array_ref.h>

namespace NYql {

// Wraps a raw DEFAULT expression body in a SELECT over one local empty row.
TString AssembleDefaultQuery(const TString& exprBody);

// Wraps raw DEFAULT expression bodies in one SELECT over a local empty row, using a tuple for batches.
TString AssembleDefaultQuery(TConstArrayRef<TString> exprBodies);

// Checks whether a closed DEFAULT expression can be evaluated as a schema literal.
bool CanEvaluateDefaultAtCompileTime(const TExprNode& expression);

bool CheckDefaultExpressionPragmas(TStringBuf prefix, const NSQLTranslation::TTranslationSettings& settings,
    TPositionHandle pos, TExprContext& ctx);

// Checks a new DEFAULT definition and compiles it into `(lambda '(row) <expr>)`.
// The row argument is available only in dependency arguments of non-deterministic functions.
TExprNode::TPtr CompileDefaultExpr(const TString& sqlText, ui32 exprTextVersion, const TString& columnName, TExprContext& ctx,
    const TColumnExpressionSql& sql);

// Compiles previously accepted DEFAULT expressions in columnNames order, checking row usage before binding the write input.
TMaybe<TVector<TExprNode::TPtr>> CompileStoredDefaultExprs(TConstArrayRef<TString> expressions, ui32 exprTextVersion, TConstArrayRef<TString> columnNames, TExprContext& ctx,
    const TColumnExpressionSql& sql);

}   // namespace NYql
