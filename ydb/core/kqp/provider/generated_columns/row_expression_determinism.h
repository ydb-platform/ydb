#pragma once

#include "row_expression_udf_determinism.h"

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_graph_transformer.h>

namespace NYql {

// Higher values take precedence. Traversal prunes at ContainsNonRepeatableOperation or above.
enum class ERowExpressionDeterminism {
    RowDeterministic,
    Unknown,
    ContainsNonRepeatableOperation,
    TooComplex,
};

// The highest-priority finding and its source node, used to explain a rejection.
struct TRowExpressionFinding {
    ERowExpressionDeterminism Result = ERowExpressionDeterminism::RowDeterministic;
    const TExprNode* Node = nullptr;
    TString Reason;
};

// Inspect the original body before annotation or optimization can erase dependencies.
TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    TRowUdfChecks& udfs, bool allowDeferred = false);

// Check overloads and effects introduced by annotation after the original body has passed.
TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, TRowUdfChecks& udfs);

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx);

} // namespace NYql
