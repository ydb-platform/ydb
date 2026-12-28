#include "row_expression_dependencies.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_optimize.h>

namespace NYql {
namespace {

const THashSet<TStringBuf>& NonRowCallables() {
    static const THashSet<TStringBuf> callables = {
        "TablePath",
        "TableName",
        "TableRecord",
        "TableRow",
        "JoinTableRow",
        "SystemMetadata",
        "FilePath",
        "FileContent",
        "FolderPath",
        "Files",
        "EvaluateAtom",
        "EvaluateExpr",
        "EvaluateType",
        "EvaluateCode",
        "CurrentOperationId",
        "CurrentOperationSharedId",
        "CurrentAuthenticatedUser",
        "CurrentLanguageVersion",
        "SecureParam",
    };
    return callables;
}

} // namespace

bool IsColumnReference(const TExprNode& node, const TExprNode* rowArg) {
    return node.IsCallable("Member") && node.ChildrenSize() == 2 && node.Child(0) == rowArg && node.Child(1)->IsAtom();
}

void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs) {
    VisitExpr(body, [&](const TExprNode& node) {
        if (IsColumnReference(node, rowArg)) {
            refs.insert(TString(node.Child(1)->Content()));
        }
        return true;
    });
}

bool IsNonRowColumnNode(const TExprNode& node) {
    return node.IsCallable() && (NNodes::TCoTablePropBase::Match(&node) || NNodes::TCoSecureParam::Match(&node)
        || NonRowCallables().contains(node.Content()));
}

TStringBuf GetExternalRowDependency(const TExprNode& node) {
    if (NNodes::TCoParameter::Match(&node) || IsNonRowColumnNode(node)) {
        return node.Content();
    }
    if (node.IsCallable({"SqlCall", "Udf"}) && node.ChildrenSize() && node.Head().IsAtom("Knn.ApplyRemoteEmbedder")) {
        return "Knn::ApplyRemoteEmbedder";
    }
    return {};
}

} // namespace NYql
