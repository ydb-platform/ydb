#pragma once

#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/public/langver/yql_langver.h>

#include <util/generic/array_ref.h>
#include <util/generic/hash.h>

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

// Keep binding checks for one validation only. Configuration and argument checks remain per call.
class TRowUdfResolver {
public:
    TRowUdfResolver(const TTypeAnnotationContext* types = nullptr,
        const NKikimr::NMiniKQL::IFunctionRegistry* registry = nullptr)
        : Types(types)
        , Registry(registry)
    {}

    ERowUdfDeterminism Classify(const TExprNode& node) const;

private:
    bool HasTrustedBinding(TStringBuf name, TStringBuf module, TStringBuf function) const;

    const TTypeAnnotationContext* Types;
    const NKikimr::NMiniKQL::IFunctionRegistry* Registry;
    mutable THashMap<TString, bool> TrustedBindings;
};

bool CheckRowUdfArguments(TStringBuf name, TConstArrayRef<TExprNode::TPtr> args);

} // namespace NYql
