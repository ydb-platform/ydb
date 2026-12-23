#pragma once

#include <yql/essentials/ast/yql_expr.h>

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

// Classifies trusted static UDFs using this compilation's bindings and language version.
class TUdfDeterminism {
public:
    TUdfDeterminism(const TTypeAnnotationContext* types = nullptr,
        const NKikimr::NMiniKQL::IFunctionRegistry* registry = nullptr)
        : Types(types)
        , Registry(registry)
    {}

    // Classify the binding alone, or check a specific invocation with its arguments.
    ERowUdfDeterminism Classify(const TExprNode& node);
    bool IsDeterministicCall(const TExprNode& call);

protected:
    static TConstArrayRef<TExprNode::TPtr> GetSqlCallArguments(const TExprNode& node);
    static bool CheckApplicationArguments(TStringBuf name, const TExprNode& call);
    static bool CheckRowUdfArguments(TStringBuf name, TConstArrayRef<TExprNode::TPtr> args);

private:
    bool HasTrustedBinding(TStringBuf name, TStringBuf module, TStringBuf function);

    const TTypeAnnotationContext* Types;
    const NKikimr::NMiniKQL::IFunctionRegistry* Registry;
    THashMap<TString, bool> TrustedBindings;
};

bool IsNonRepeatableBuiltin(const TExprNode& node);
TStringBuf GetUdfName(const TExprNode& node);

} // namespace NYql
