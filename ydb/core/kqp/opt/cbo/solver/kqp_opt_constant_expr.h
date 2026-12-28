#pragma once

#include <yql/essentials/ast/yql_expr.h>

#include <functional>

namespace NKikimr::NKqp {

// An optimizer may supply its own eligibility check for a UDF or a Map/FlatMap lambda.
using TUdfFoldingCheck = std::function<bool(const NYql::TExprNode::TPtr&)>;
bool IsConstantExpr(const NYql::TExprNode::TPtr& input, bool foldUdfs = true);
bool IsConstantExpr(const NYql::TExprNode::TPtr& input, bool foldUdfs, const TUdfFoldingCheck& canFoldUdfs);
bool IsConstantExprWithParams(const NYql::TExprNode::TPtr& input, const TUdfFoldingCheck& canFoldUdfs = {});

} // namespace NKikimr::NKqp
