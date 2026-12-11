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

// Some static UDFs are repeatable only for particular arguments or overloads.
enum class ERowUdfDeterminism {
    Unknown,
    Deterministic,
    NeedsArguments,
};

// Per-column UDF checks share verified bindings and track overloads until argument types are known.
class TRowUdfChecks {
public:
    TRowUdfChecks(const TTypeAnnotationContext* types = nullptr,
        const NKikimr::NMiniKQL::IFunctionRegistry* registry = nullptr)
        : Types(types)
        , Registry(registry)
    {}

    ERowUdfDeterminism Classify(const TExprNode& node);
    bool AcceptsSourceCall(const TExprNode& call, bool canDefer);
    bool AcceptsApplication(const TExprNode& callee, const TExprNode& application);

    const TExprNode* FirstUncheckedName() const;
    void CheckDeferredArguments(const TExprNode& call);

private:
    bool HasTrustedBinding(TStringBuf name, TStringBuf module, TStringBuf function);
    bool Defer(const TExprNode& call);

    const TTypeAnnotationContext* Types;
    const NKikimr::NMiniKQL::IFunctionRegistry* Registry;
    THashMap<TString, bool> TrustedBindings;
    TNodeOnNodeOwnedMap PendingNames;
};

TStringBuf GetUdfName(const TExprNode& node);

} // namespace NYql
