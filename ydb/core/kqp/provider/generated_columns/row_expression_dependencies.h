#pragma once

#include <yql/essentials/ast/yql_expr.h>

namespace NYql {

bool IsColumnReference(const TExprNode& node, const TExprNode* rowArg);
void CollectColumnRefs(const TExprNode& body, const TExprNode* rowArg, THashSet<TString>& refs);

// Also used when deciding whether a DEFAULT can be evaluated during DDL.
bool IsNonRowColumnNode(const TExprNode& node);
TStringBuf GetExternalRowDependency(const TExprNode& node);

} // namespace NYql
