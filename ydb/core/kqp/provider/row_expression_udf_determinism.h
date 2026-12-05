#pragma once

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/public/langver/yql_langver.h>

#include <util/generic/array_ref.h>

namespace NKikimr::NMiniKQL {
class IFunctionRegistry;
}

namespace NYql {

struct TTypeAnnotationContext;

enum class ERowUdfDeterminism {
    Unknown,
    Deterministic,
    NeedsArguments,
};

// Preserve the legacy default result for LIKE without consulting the process environment.
TExprNode::TPtr PrepareGeneratedColumnLike(const TExprNode::TPtr& lambda, TLangVersion langVer, TExprContext& ctx);

ERowUdfDeterminism ClassifyRowUdf(const TExprNode& node, const TTypeAnnotationContext* types,
    const NKikimr::NMiniKQL::IFunctionRegistry* registry);

bool CheckRowUdfArguments(TStringBuf name, TConstArrayRef<TExprNode::TPtr> args);

} // namespace NYql
