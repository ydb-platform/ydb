#pragma once

#include "generated_column.h"

#include <yql/essentials/core/yql_type_annotation.h>

#include <util/generic/scope.h>

#include <variant>

namespace NYql::NColumnExpression {

// Each column lambda is a new graph in the caller's expression arena.
[[nodiscard]] inline auto StartColumnExpressionTransform(TExprContext& ctx, TTypeAnnotationContext& types) {
    return TDeferredOnceFunction([&ctx, &types,
        cycleDetector = ctx.CycleDetector,
        steps = std::exchange(ctx.Step, {}),
        repeats = std::exchange(ctx.RepeatTransformCounter, 0),
        expectedTypes = std::exchange(types.ExpectedTypes, {}),
        expectedOrders = std::exchange(types.ExpectedColumnOrders, {})]() mutable noexcept {
        ctx.Step = steps;
        ctx.RepeatTransformCounter = repeats;
        if (cycleDetector) {
            ctx.CycleDetector.ConstructInPlace(std::move(*cycleDetector));
        }
        types.ExpectedTypes = std::move(expectedTypes);
        types.ExpectedColumnOrders = std::move(expectedOrders);
    });
}

bool ExpandColumnLambdas(TExprNode::TPtr& lambda, TExprContext& ctx, TTypeAnnotationContext& types);
bool CheckColumnExpressionMemoryBudget(const TExprNode& root, TExprContext& ctx, const TColumnExpressionSql& sql);

inline constexpr TStringBuf DefaultSourceClause = "\nFROM AS_TABLE([<||>])";

TStringBuf GetEvaluationCallName(TStringBuf name);
struct TStoredExpression {};
struct TGeneratedExpression {
    const TString& Body;
};
struct TDefaultExpression {
    const TString& Subject;
};
using TExpressionCompileMode = std::variant<TStoredExpression, TGeneratedExpression, TDefaultExpression>;

TExprNode::TPtr CompileSqlV1(const TString& sqlText, TExprContext& ctx, const TColumnExpressionSql& sql,
    const TExpressionCompileMode& mode);

// These helpers only translate and extract projections. ValidateGeneratedColumn
// owns the schema and determinism checks for newly supplied definitions.
TExprNode::TPtr CompileGeneratedProjection(const TGeneratedColumnDefinition& column,
    const TColumnExpressionSql& sql, TExprContext& ctx);

TMaybe<TVector<TExprNode::TPtr>> CompileStoredProjections(TConstArrayRef<TGeneratedColumnDefinition> columns,
    const TColumnExpressionSql& sql, TExprContext& ctx);

} // namespace NYql::NColumnExpression
