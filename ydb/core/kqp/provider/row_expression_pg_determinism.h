#pragma once

#include <yql/essentials/core/yql_graph_transformer.h>

#include <util/generic/strbuf.h>

#include <optional>

namespace NYql {

class TExprNode;
struct TExprContext;

bool IsRowPgScalarCallable(const TExprNode& node);
bool IsRowPgFunctionCall(const TExprNode& node);
// Ok means the overload passed the determinism check. Normal annotation still applies.
std::optional<IGraphTransformer::TStatus> CheckRowPgCallBeforeAnnotation(
    const TExprNode& node, TExprContext& ctx, TStringBuf columnName);
bool IsDeterministicRowPgOperation(const TExprNode& node);

} // namespace NYql
