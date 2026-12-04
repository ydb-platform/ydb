#include "row_expression_pg_determinism.h"

#include <ydb/core/kqp/common/pg_policy/pg_policy.h>
#include <yql/essentials/ast/yql_expr.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_type_annotation_pg.h>
#include <yql/essentials/parser/pg_catalog/catalog.h>

#include <util/generic/hash_set.h>
#include <util/string/cast.h>

#include <algorithm>

namespace NYql {
namespace {

bool IsImmutableProc(ui32 procId) {
    return procId && NPg::IsImmutableBuiltinProc(NPg::LookupProc(procId));
}

bool IsTrustedPgType(const NPg::TTypeDesc& type) {
    if (type.ExtensionIndex || type.TypType == NPg::ETypType::Composite || type.TypType == NPg::ETypType::Domain
        || type.TypeId == NPg::RecordOid || type.Name == "internal")
    {
        return false;
    }
    return !NPg::IsArrayType(type) || IsTrustedPgType(NPg::LookupType(type.ElementTypeId));
}

ui32 GetPgTypeId(const TExprNode& node) {
    const auto* type = node.GetTypeAnn().Get();
    return type && type->GetKind() == ETypeAnnotationKind::Pg ? type->Cast<TPgExprType>()->GetId() : 0;
}

bool HasTrustedPgType(const TExprNode& node) {
    const auto id = GetPgTypeId(node);
    return !id || IsTrustedPgType(NPg::LookupType(id));
}

bool HasTrustedPgOperands(const TExprNode& node, size_t firstOperand) {
    return HasTrustedPgType(node) && std::all_of(node.Children().begin() + firstOperand, node.Children().end(),
        [](const auto& operand) { return HasTrustedPgType(*operand); });
}

bool IsImmutableOperator(const NPg::TOperDesc& op) {
    return !op.ExtensionIndex && IsImmutableProc(op.ProcId);
}

bool IsImmutableCast(ui32 sourceId, ui32 targetId, bool hasTypeMod) {
    const auto& target = NPg::LookupType(targetId);
    if (!IsTrustedPgType(target)) {
        return false;
    }

    const bool targetArray = NPg::IsArrayType(target);
    const auto& targetElement = targetArray ? NPg::LookupType(target.ElementTypeId) : target;
    if (sourceId == targetId || !sourceId) {
        if (sourceId && hasTypeMod && NPg::HasCast(targetElement.TypeId, targetElement.TypeId)) {
            const auto& cast = NPg::LookupCast(targetElement.TypeId, targetElement.TypeId);
            return !cast.ExtensionIndex && IsImmutableProc(cast.FunctionId);
        }
        return true;
    }

    const auto& source = NPg::LookupType(sourceId);
    if (!IsTrustedPgType(source)) {
        return false;
    }

    // TPgCast chooses a cast on the element types for array-to-array conversion.
    const bool sourceArray = NPg::IsArrayType(source);
    const auto& sourceElement = sourceArray ? NPg::LookupType(source.ElementTypeId) : source;
    if (sourceArray == targetArray && NPg::HasCast(sourceElement.TypeId, targetElement.TypeId)) {
        const auto& cast = NPg::LookupCast(sourceElement.TypeId, targetElement.TypeId);
        if (cast.ExtensionIndex) {
            return false;
        }
        switch (cast.Method) {
            case NPg::ECastMethod::Binary:
                return true;
            case NPg::ECastMethod::Function:
                return IsImmutableProc(cast.FunctionId);
            case NPg::ECastMethod::InOut:
                return IsImmutableProc(sourceElement.OutFuncId) && IsImmutableProc(targetElement.InFuncId);
        }
    }

    if (sourceArray != targetArray) {
        return sourceArray ? NPg::IsImmutableBuiltinProc(NPg::LookupProc("array_out", {0}))
                           : NPg::IsImmutableBuiltinProc(NPg::LookupProc("array_in", {0, 0, 0}));
    }
    return sourceElement.Category == 'S' || sourceId == NPg::UnknownOid
        ? IsImmutableProc(targetElement.InFuncId) : IsImmutableProc(sourceElement.OutFuncId);
}

bool IsImmutableBinaryOperator(const TString& name, ui32 lhs, ui32 rhs) {
    const auto& op = NPg::LookupOper(name, {lhs, rhs});
    return IsImmutableOperator(op)
        && (!IsCastRequired(lhs, op.LeftType) || IsImmutableCast(lhs, op.LeftType, false))
        && (!IsCastRequired(rhs, op.RightType) || IsImmutableCast(rhs, op.RightType, false));
}

enum class ETypeOperation {
    Equality,
    Comparison,
    DictionaryKey,
};

bool IsImmutableTypeOperation(const NPg::TTypeDesc& type, ETypeOperation operation) {
    if (!IsTrustedPgType(type)) {
        return false;
    }

    if (NPg::IsArrayType(type)) {
        const auto elementOperation = operation == ETypeOperation::Equality ? ETypeOperation::Comparison : operation;
        return IsImmutableTypeOperation(NPg::LookupType(type.ElementTypeId), elementOperation);
    }

    switch (operation) {
        case ETypeOperation::Equality:
            return IsImmutableProc(type.EqualProcId);
        case ETypeOperation::Comparison:
            return IsImmutableProc(type.LessProcId) && IsImmutableProc(type.EqualProcId) && IsImmutableProc(type.CompareProcId);
        case ETypeOperation::DictionaryKey:
            return IsImmutableProc(type.EqualProcId)
                && (!type.HashProcId || IsImmutableProc(type.HashProcId))
                && (!type.CompareProcId || (IsImmutableProc(type.CompareProcId) && IsImmutableProc(type.LessProcId)));
    }
    return false;
}

class TTypeOperationChecker : public TDefaultTypeAnnotationVisitor {
public:
    explicit TTypeOperationChecker(ETypeOperation operation)
        : Operation(operation)
    {}

    bool Check(const TTypeAnnotationNode* type) {
        if (type && IsImmutable) {
            type->Accept(*this);
        }
        return IsImmutable;
    }

private:
    void Visit(const TPgExprType& type) final {
        if (IsImmutable && Seen.insert(&type).second) {
            IsImmutable = IsImmutableTypeOperation(NPg::LookupType(type.GetId()), Operation);
        }
    }

#define VISIT_COMPOSITE_TYPE(name) \
    void Visit(const T##name##ExprType& type) final { \
        if (IsImmutable && Seen.insert(&type).second) { \
            TDefaultTypeAnnotationVisitor::Visit(type); \
        } \
    }

    VISIT_COMPOSITE_TYPE(Tuple)
    VISIT_COMPOSITE_TYPE(Struct)
    VISIT_COMPOSITE_TYPE(List)
    VISIT_COMPOSITE_TYPE(Optional)
    VISIT_COMPOSITE_TYPE(Dict)
    VISIT_COMPOSITE_TYPE(Tagged)
    VISIT_COMPOSITE_TYPE(Variant)

#undef VISIT_COMPOSITE_TYPE

    const ETypeOperation Operation;
    THashSet<const TTypeAnnotationNode*> Seen;
    bool IsImmutable = true;
};

bool CheckImplicitPgOperation(const TExprNode& node) {
    using namespace NNodes;

    if (node.IsCallable({"ToDict", "Dict", "AsDict", "AsSet"})) {
        const auto* type = node.GetTypeAnn().Get();
        return !type || type->GetKind() != ETypeAnnotationKind::Dict
            || TTypeOperationChecker(ETypeOperation::DictionaryKey).Check(type->Cast<TDictExprType>()->GetKeyType());
    }
    if (node.IsCallable({"Contains", "Lookup"}) && node.ChildrenSize() > 0) {
        const auto* type = node.Head().GetTypeAnn().Get();
        const auto* dictType = type ? &RemoveOptionality(*type) : nullptr;
        return !dictType || dictType->GetKind() != ETypeAnnotationKind::Dict
            || TTypeOperationChecker(ETypeOperation::DictionaryKey).Check(dictType->Cast<TDictExprType>()->GetKeyType());
    }
    if (node.IsCallable({"SqlIn", "UniqStable", "ListUniqStable"})) {
        TTypeOperationChecker checker(ETypeOperation::DictionaryKey);
        return std::all_of(node.Children().begin(), node.Children().end(), [&](const auto& child) {
            const auto* type = child->GetTypeAnn().Get();
            const auto* item = type ? &RemoveOptionality(*type) : nullptr;
            return checker.Check(item && item->GetKind() == ETypeAnnotationKind::Dict
                ? item->Cast<TDictExprType>()->GetKeyType() : type);
        });
    }
    if (node.IsCallable({"Sort", "Top", "TopSort"})) {
        const auto index = node.IsCallable("Sort") ? ui32{TCoSort::idx_KeySelectorLambda} : ui32{TCoTopSort::idx_KeySelectorLambda};
        const auto* key = node.Child(index);
        return TTypeOperationChecker(ETypeOperation::Comparison).Check(key->Tail().GetTypeAnn().Get());
    }
    if (node.IsCallable("StablePickle")) {
        const auto* type = node.Head().GetTypeAnn().Get();
        return !type || !NKikimr::NKqp::ContainsPgType(*type);
    }

    const bool equality = node.IsCallable({"==", "!=", "Equals", "NotEquals", "AggrEquals", "AggrNotEquals",
        "IsDistinctFrom", "IsNotDistinctFrom", "ListHas"});
    if (equality || TCoCompare::Match(&node) || node.IsCallable({"Min", "Max", "AggrMin", "AggrMax", "SqlBetween"})) {
        TTypeOperationChecker checker(equality ? ETypeOperation::Equality : ETypeOperation::Comparison);
        return std::all_of(node.Children().begin(), node.Children().end(), [&](const auto& child) {
            return checker.Check(child->GetTypeAnn().Get());
        });
    }
    return true;
}

} // namespace

bool IsRowPgScalarCallable(const TExprNode& node) {
    return node.IsCallable({"PgType", "PgConst", "PgCast", "ToPg", "FromPg", "PgArray", "PgTypeMod", "PgNullIf",
        "PgAnd", "PgOr", "PgNot", "PgIsTrue", "PgIsFalse", "PgIsUnknown", "PgIn", "PgBetween", "PgBetweenSym",
        "PgLike", "PgILike", "PgCall", "PgResolvedCall", "PgOp", "PgResolvedOp", "PgAnyOp", "PgAllOp",
        "PgAnyResolvedOp", "PgAllResolvedOp"});
}

bool IsDeterministicRowPgOperation(const TExprNode& node) {
    if (!node.IsCallable()) {
        return true;
    }

    try {
        if (node.IsCallable({"PgResolvedCall", "PgResolvedOp", "PgAnyResolvedOp", "PgAllResolvedOp"})) {
            ui32 oid = 0;
            const bool isCall = node.IsCallable("PgResolvedCall");
            if (node.ChildrenSize() < (isCall ? 3U : 2U) || !node.Child(1)->IsAtom()
                || !TryFromString(node.Child(1)->Content(), oid) || !HasTrustedPgOperands(node, isCall ? 3 : 2))
            {
                return false;
            }
            if (isCall) {
                const auto& proc = NPg::LookupProc(oid);
                return proc.Kind == NPg::EProcKind::Function && !proc.ReturnSet && NPg::IsImmutableBuiltinProc(proc);
            }
            return IsImmutableOperator(NPg::LookupOper(oid));
        }
        if (node.IsCallable("PgConst")) {
            const auto& type = NPg::LookupType(GetPgTypeId(node));
            if (!IsTrustedPgType(type)) {
                return false;
            }
            if (NPg::IsArrayType(type)) {
                return NPg::IsImmutableBuiltinProc(NPg::LookupProc("array_in", {0, 0, 0}))
                    && IsImmutableProc(NPg::LookupType(type.ElementTypeId).InFuncId);
            }
            return IsImmutableProc(type.InFuncId);
        }
        if (node.IsCallable("PgCast")) {
            return IsImmutableCast(GetPgTypeId(node.Head()), GetPgTypeId(node), node.ChildrenSize() == 3);
        }
        if (node.IsCallable("PgNullIf")) {
            return HasTrustedPgOperands(node, 0) && IsImmutableBinaryOperator("=", GetPgTypeId(node.Head()), GetPgTypeId(node.Tail()));
        }
        if (node.IsCallable({"PgBetween", "PgBetweenSym"})) {
            const auto value = GetPgTypeId(node.Head());
            const auto begin = GetPgTypeId(*node.Child(1));
            const auto end = GetPgTypeId(node.Tail());
            if (!HasTrustedPgOperands(node, 0) || !IsImmutableBinaryOperator(">=", value, begin)
                || !IsImmutableBinaryOperator("<=", value, end))
            {
                return false;
            }
            return !node.IsCallable("PgBetweenSym") || (IsImmutableBinaryOperator("<", end, begin)
                && IsImmutableBinaryOperator(">=", value, end) && IsImmutableBinaryOperator("<=", value, begin));
        }
        if (node.IsCallable({"PgType", "ToPg", "FromPg", "PgArray", "PgAnd", "PgOr", "PgNot", "PgIsTrue",
            "PgIsFalse", "PgIsUnknown", "PgLike", "PgILike"}))
        {
            return HasTrustedPgOperands(node, 0);
        }
        if (NKikimr::NKqp::IsPgCallable(node.Content())) {
            return false;
        }
        return CheckImplicitPgOperation(node);
    } catch (const yexception&) {
        return false;
    }
}

} // namespace NYql
