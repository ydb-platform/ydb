#pragma once

#include <yql/essentials/core/yql_type_annotation.h>

#include <util/generic/strbuf.h>

#include <functional>

namespace NKikimr::NKqp {

bool IsPgCallable(TStringBuf name);

bool ContainsPgType(const NYql::TTypeAnnotationNode& type);

bool ValidateOptimizedKqpPgTypes(const NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx);

NYql::TTypeAnnCallableFactory CreateKqpTypeAnnCallableFactory(NYql::TTypeAnnotationContext& types, bool disablePgCompatibility);

using TKqpCallableValidator = std::function<bool(const NYql::TExprNode&, NYql::TExprContext&)>;

bool InstantAnnotateKqpTypes(NYql::TExprNode::TPtr& root, NYql::TExprContext& ctx, NYql::TTypeAnnotationContext& types,
    bool disablePgCompatibility, TKqpCallableValidator validateCallable = {});

} // namespace NKikimr::NKqp
