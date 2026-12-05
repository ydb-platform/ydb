#pragma once

#include <yql/essentials/core/yql_graph_transformer.h>

#include <util/generic/hash.h>

#include <optional>

namespace NYql {

bool IsGeneratedColumnProjectionMarker(TStringBuf name);
bool IsGeneratedColumnProjection(const TExprNode& node);

// Takes the translated SQL AST after rejecting explicit uses of the internal marker names.
TAstNode* RewriteGeneratedColumnProjectionBindings(TAstNode& root, TMemoryPool& pool,
    const THashMap<const TAstNode*, bool>& typeOnlyApplications);

std::optional<IGraphTransformer::TStatus> AnnotateGeneratedColumnProjection(
    TExprNode& node, TExprNode::TPtr& output, TExprContext& ctx);

} // namespace NYql
