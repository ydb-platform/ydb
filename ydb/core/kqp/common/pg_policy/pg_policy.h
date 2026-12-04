#pragma once

#include <yql/essentials/core/yql_type_annotation.h>

#include <util/generic/strbuf.h>

#include <functional>
#include <optional>

namespace NKikimr::NKqp {

bool IsPgCallable(TStringBuf name);

bool ContainsPgType(const NYql::TTypeAnnotationNode& type);

bool ValidateOptimizedKqpPgTypes(const NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx);

NYql::TTypeAnnCallableFactory CreateKqpTypeAnnCallableFactory(NYql::TTypeAnnotationContext& types, bool disablePgCompatibility);

using TKqpCallableAnnotation = std::function<std::optional<NYql::IGraphTransformer::TStatus>(
    const NYql::TExprNode&, NYql::TExprNode::TPtr&, NYql::TExprContext&)>;

bool InstantAnnotateKqpTypes(NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx, NYql::TTypeAnnotationContext& types,
    bool disablePgCompatibility, TKqpCallableAnnotation annotateCallable = {});

} // namespace NKikimr::NKqp
