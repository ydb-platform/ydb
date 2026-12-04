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

class TRowExpressionTypeChecks {
public:
    bool Defer(const TExprNode& call);
    bool Empty() const;
    TRowExpressionFinding CheckCallable(const TExprNode& call);
    TRowExpressionFinding CheckComplete() const;

private:
    struct TSite {
        TExprNode::TPtr Name;
        ui64 CallId;
        bool Checked = false;
    };

    // The name atom survives lambda expansion and identifies the original call.
    TNodeMap<TSite> Sites;
};

// Inspect the original scalar body before annotation or optimization can erase dependencies.
// When typeChecks is supplied, complete its deferred checks during and after annotation.
TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    const TTypeAnnotationContext* types = nullptr, TRowExpressionTypeChecks* typeChecks = nullptr);

// Check overloads and effects introduced by annotation after the original body has passed.
TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types = nullptr);

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx);

} // namespace NYql
