#pragma once

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_graph_transformer.h>

#include <optional>
#include <unordered_set>

namespace NKikimr::NMiniKQL {
class IFunctionRegistry;
}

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
    bool PrepareForAnnotation(TExprNode::TPtr& root, TExprContext& ctx) const;
    std::optional<IGraphTransformer::TStatus> Annotate(const TExprNode& node, TExprNode::TPtr& output,
        TExprContext& ctx, TTypeAnnotationContext& types, TStringBuf columnName, bool pgCallChecked);
    TRowExpressionFinding CheckComplete() const;

private:
    bool IsDeferredCall(const TExprNode& call) const;
    TExprNode::TPtr KeepDiscardedLambdaTypeChecks(const TExprNode& node, TExprContext& ctx);
    TRowExpressionFinding CheckCallable(const TExprNode& call, bool pgCallChecked);

    struct TSite {
        TExprNode::TPtr Name;
        ui64 CallId;
        TStringBuf Description;
        bool Checked = false;
    };

    // The name atom survives lambda expansion and identifies the original call.
    TNodeMap<TSite> Sites;
    std::unordered_set<ui64> GuardedCollections;
};

// Inspect the original scalar body before annotation or optimization can erase dependencies.
// When typeChecks is supplied, complete its deferred checks during and after annotation.
TRowExpressionFinding AnalyzeRowExpression(const TExprNode& body, const TExprNode& rowArg,
    const TTypeAnnotationContext* types = nullptr, TRowExpressionTypeChecks* typeChecks = nullptr,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry = nullptr);

// Check overloads and effects introduced by annotation after the original body has passed.
TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types = nullptr,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry = nullptr);

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx);

} // namespace NYql
