#pragma once

#include "../html_log/cpp/optimizer_trace.h"

#include <yql/essentials/ast/yql_expr.h>
#include <util/generic/vector.h>

#include <string>
#include <string_view>

namespace NKikimr::NKqp::NYqlAstTrace {

inline constexpr char PhysicalSeries[] = "Physical AST";

optimizer_trace::OperatorColor OperatorColorFor(std::string_view op);
optimizer_trace::Node BuildExprTree(const NYql::TExprNode& expr);
optimizer_trace::Node BuildExprListTree(const TVector<NYql::TExprNode::TPtr>& nodes,
                                       const std::string& name, const std::string& inputName);
optimizer_trace::Tile ExprTile(NYql::TExprContext& ctx, const std::string& title, const NYql::TExprNode& expr);
optimizer_trace::Tile PhysicalListTile(NYql::TExprContext& ctx, const std::string& title, const TVector<NYql::TExprNode::TPtr>& nodes,
                                       const std::string& group, const std::string& role);

} // namespace NKikimr::NKqp::NYqlAstTrace
