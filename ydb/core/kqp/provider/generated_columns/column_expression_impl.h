#pragma once

#include "generated_column.h"

namespace NYql::NColumnExpression {

TStringBuf GetEvaluationCallName(TStringBuf name);
TExprNode::TPtr CompileSqlV1(const TString& sqlText, TExprContext& ctx, const TColumnExpressionSql& sql,
    const TString* generatedBody, const TString* defaultColumn = nullptr);

// These helpers only translate and extract projections. ValidateGeneratedColumn
// owns the schema and determinism checks for newly supplied definitions.
TExprNode::TPtr CompileGeneratedProjection(const TGeneratedColumnDefinition& column,
    const TColumnExpressionSql& sql, TExprContext& ctx);

TMaybe<TVector<TExprNode::TPtr>> CompileStoredProjections(TConstArrayRef<TGeneratedColumnDefinition> columns,
    const TColumnExpressionSql& sql, TExprContext& ctx);

} // namespace NYql::NColumnExpression
