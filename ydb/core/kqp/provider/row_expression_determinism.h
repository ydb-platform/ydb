#pragma once

#include <yql/essentials/ast/yql_expr.h>

namespace NYql {

struct TTypeAnnotationContext;

enum class ERowExpressionDeterminism {
    RowDeterministic,
    Unknown,
    ContainsNonRepeatableOperation,
    ContainsErrorOperation,
    TooComplex,
};

struct TRowExpressionFinding {
    ERowExpressionDeterminism Result = ERowExpressionDeterminism::RowDeterministic;
    const TExprNode* Node = nullptr;
    TString Reason;
};

// Inspect the original scalar body before annotation or optimization can erase dependencies.
TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    const TTypeAnnotationContext* types = nullptr);

// Check overloads and effects introduced by annotation after the original body has passed.
TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types = nullptr);

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx);

} // namespace NYql
