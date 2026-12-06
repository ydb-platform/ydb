#pragma once

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/yql_graph_transformer.h>

namespace NKikimr::NMiniKQL {
class IFunctionRegistry;
}

namespace NYql {

struct TTypeAnnotationContext;

bool IsNonRowColumnNode(const TExprNode& node);
bool IsColumnReference(const TExprNode& node, const TExprNode* rowArg);
void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs);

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
    const TTypeAnnotationContext* types = nullptr,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry = nullptr, TRowUdfOverloadChecks* deferred = nullptr);

// Check overloads and effects introduced by annotation after the original body has passed.
TRowExpressionFinding CheckResolvedRowExpression(const TExprNode& body, const TTypeAnnotationContext* types = nullptr,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry = nullptr);

bool ReportGeneratedColumnDeterminism(const TRowExpressionFinding& finding, TStringBuf columnName, TExprContext& ctx);

} // namespace NYql
