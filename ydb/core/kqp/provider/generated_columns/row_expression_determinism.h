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

struct TRowExpressionFinding {
    ERowExpressionDeterminism Result = ERowExpressionDeterminism::RowDeterministic;
    const TExprNode* Node = nullptr;
    TString Reason;
};

// Overloads whose argument type is unknown until scalar annotation.
class TRowUdfOverloadChecks {
public:
    bool Empty() const { return PendingNames.empty(); }
    bool Defer(const TExprNode& call);
    void Observe(const TExprNode& call);
    TRowExpressionFinding Unchecked() const;

private:
    TNodeOnNodeOwnedMap PendingNames;
};

// Inspect the original body before annotation or optimization can erase dependencies.
TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    const TRowUdfResolver& udfs = {}, TRowUdfOverloadChecks* deferred = nullptr);

// Check overloads and effects introduced by annotation after the original body has passed.
TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TRowUdfResolver& udfs = {});

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx);

} // namespace NYql
