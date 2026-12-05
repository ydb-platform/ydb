#pragma once

#include <yql/essentials/core/yql_graph_transformer.h>

namespace NYql {

// Apply after type annotation and determinism validation of a generated column.
IGraphTransformer::TStatus StabilizeGeneratedColumnCollections(TExprNode::TPtr& lambda, TExprContext& ctx);

} // namespace NYql
