#include "kqp_opt_constant_expr.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

namespace NKikimr::NKqp {

using namespace NYql::NNodes;
using NYql::TExprNode;

namespace {
    /***
     * We maintain a white list of callables that we consider part of constant expressions
     * All other callables will not be evaluated
     */
    THashSet<TString> ConstantFoldingWhiteList = {
        "Concat", "Just", "Optional", "SafeCast", "AsList", "Size", "IfPresent",
        "+", "-", "*", "/", "%", ">", "<", ">=", "<=", "==", "!="};

    THashSet<TString> PgConstantFoldingWhiteList = {
        "PgResolvedOp", "PgResolvedCall", "PgCast", "PgConst", "PgArray", "PgType"};

    const THashSet<TString> UdfBlackList = {
        "Knn.ApplyRemoteEmbedder",
        "RandomNumber",
        "Random",
        "RandomUuid",
        "Now",
        "CurrentUtcDate",
        "CurrentUtcDatetime",
        "CurrentUtcTimestamp"
    };

    bool IsBlockedUdf(const TExprNode& udf) {
        const auto name = udf.Head().Content();
        return AnyOf(UdfBlackList, [name](const auto& pattern) {
            return name.find(pattern) != TStringBuf::npos;
        });
    }

    // A UDF can take value inputs on the callee itself. For instance, Re2 stores
    // its pattern and options in a tuple, separate from the text passed to Apply.
    bool IsConstantRunConfig(const TExprNode::TPtr& value, const TUdfFoldingCheck& canFoldUdfs) {
        if (value->IsCallable({"Void", "Nothing", "Null"})) {
            return true;
        }
        if (value->IsList() || value->IsCallable("Just")) {
            return AllOf(value->Children(), [&](const auto& item) { return IsConstantRunConfig(item, canFoldUdfs); });
        }
        if (value->IsCallable("AsStruct")) {
            return AllOf(value->Children(), [&](const auto& field) { return IsConstantRunConfig(field->TailPtr(), canFoldUdfs); });
        }
        return IsConstantExpr(value, true, canFoldUdfs);
    }

    bool IsConstantUdf(const TExprNode::TPtr& input, const TUdfFoldingCheck& canFoldUdfs) {
        if (!TCoApply::Match(input.Get()) || !input->Head().IsCallable("Udf")) {
            return false;
        }

        if (canFoldUdfs) {
            if (!canFoldUdfs(input)) {
                return false;
            }
            const auto config = TCoUdf(input->HeadPtr()).RunConfigValue();
            if (config && !IsConstantRunConfig(config.Cast().Ptr(), canFoldUdfs)) {
                return false;
            }
        } else if (IsBlockedUdf(input->Head())) {
            return false;
        }

        return AllOf(input->Children().Slice(1), [&](const auto& arg) {
            return arg->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Type || IsConstantExpr(arg, true, canFoldUdfs);
        });
    }

    bool IsConstantExprPg(const TExprNode::TPtr& input) {
        if (input->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Pg) {
            if (input->IsCallable("PgConst")) {
                return true;
            }
        }
        if (TMaybeNode<TCoAtom>(input)) {
            return true;
        }
        if (input->IsCallable(PgConstantFoldingWhiteList) || input->IsList()) {
            for (size_t i = 0; i < input->ChildrenSize(); i++) {
                auto callableInput = input->Child(i);
                if (callableInput->IsLambda() && !IsConstantExprPg(callableInput->Child(1))) {
                    return false;
                }
                if (!callableInput->IsCallable("PgType") && !IsConstantExprPg(callableInput)) {
                    return false;
                }
            }
            return true;
        }
        return false;
    }

    bool IsConstantMapInput(const TExprNode::TPtr& source, const TUdfFoldingCheck& canFoldUdfs) {
        if (IsConstantExpr(source, true, canFoldUdfs)) {
            return true;
        }

        // DateTime::Parse(format)(text) produces a resource. Evaluate the
        // nested application only as part of the enclosing Map or FlatMap.
        return source->IsCallable("Apply") && source->ChildrenSize() == 2 &&
            IsConstantUdf(source->HeadPtr(), canFoldUdfs) && IsConstantExpr(source->TailPtr(), true, canFoldUdfs);
    }

    bool IsSuitableToFoldFlatMap(const TExprNode::TPtr& input, const TUdfFoldingCheck& canFoldUdfs) {
        if (!TCoFlatMap::Match(input.Get()) && !TCoMap::Match(input.Get())) {
            return false;
        }

        const auto lambda = input->ChildPtr(1);
        if (!IsConstantMapInput(input->HeadPtr(), canFoldUdfs) || !IsPureIsolatedLambda(*lambda)
            || (canFoldUdfs && !canFoldUdfs(lambda))) {
            return false;
        }

        // A map over a constant can still capture a row column or a query
        // parameter. Only arguments bound inside this lambda are available.
        NYql::TNodeSet boundArgs;
        return !NYql::FindNode(lambda, [&](const TExprNode::TPtr& node) {
            if (node->IsArguments()) {
                for (const auto& arg : node->Children()) {
                    boundArgs.insert(arg.Get());
                }
            }
            if (node->IsArgument()) {
                return !boundArgs.contains(node.Get());
            }
            if (!canFoldUdfs && node->IsCallable("Udf")) {
                return IsBlockedUdf(*node);
            }
            return node->IsCallable("Parameter") || (!canFoldUdfs && node->IsCallable(UdfBlackList));
        });
    }

} // namespace

bool NeedCalc(TExprBase node) {
    auto type = node.Ref().GetTypeAnn();
    if (type->IsSingleton()) {
        return false;
    }
    if (type->GetKind() == NYql::ETypeAnnotationKind::Optional) {
        if (node.Maybe<TCoNothing>()) {
            return false;
        }
        if (auto maybeJust = node.Maybe<TCoJust>()) {
            return NeedCalc(maybeJust.Cast().Input());
        }
        return true;
    }
    if (type->GetKind() == NYql::ETypeAnnotationKind::Tuple) {
        if (auto maybeTuple = node.Maybe<TExprList>()) {
            return AnyOf(maybeTuple.Cast(), [](const auto& item) { return NeedCalc(item); });
        }
        return true;
    }
    if (type->GetKind() == NYql::ETypeAnnotationKind::List) {
        if (node.Maybe<TCoList>()) {
            YQL_ENSURE(node.Ref().ChildrenSize() == 1, "Should be rewritten to AsList");
            return false;
        }
        if (auto maybeAsList = node.Maybe<TCoAsList>()) {
            return AnyOf(maybeAsList.Cast().Args(), [](const auto& item) { return NeedCalc(TExprBase(item)); });
        }
        return true;
    }
    YQL_ENSURE(type->GetKind() == NYql::ETypeAnnotationKind::Data,
                "Object of type " << *type << " should not be considered for calculation");
    return !node.Maybe<TCoDataCtor>();
}

bool IsLiteralDataExpr(TExprBase node) {
    auto type = node.Ref().GetTypeAnn();
    if (type->IsSingleton()) {
        return false;
    }
    if (node.Maybe<TCoDataCtor>()) {
        return true;
    }
    if (node.Maybe<TCoNothing>()) {
        return true;
    }
    if (auto maybeJust = node.Maybe<TCoJust>()) {
        return IsLiteralDataExpr(maybeJust.Cast().Input());
    }
    if (node.Maybe<TCoPgConst>()) {
        return true;
    }
    return false;
}

/***
 * Check if the expression is a constant expression
 * Its type annotation need to specify that its a data type, and then we check:
 *   - If its a literal, its a constant expression
 *   - If its a callable in the while list and all children are constant expressions, then its a constant expression
 *   - If one of the child is a type expression, it also passes the check
 */
bool IsConstantExpr(const TExprNode::TPtr& input, bool foldUdfs) {
    return IsConstantExpr(input, foldUdfs, {});
}

bool IsConstantExpr(const TExprNode::TPtr& input, bool foldUdfs, const TUdfFoldingCheck& canFoldUdfs) {
    if (!input->GetTypeAnn()) {
        return false;
    }
    if (input->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Pg) {
        return IsConstantExprPg(input);
    }
    if (foldUdfs && (input->IsCallable("Map") || input->IsCallable("FlatMap"))) {
        return IsSuitableToFoldFlatMap(input, canFoldUdfs);
    }
    if (foldUdfs && (input->IsCallable("Apply"))) {
        return IsConstantUdf(input, canFoldUdfs);
    }
    if (!NYql::IsDataOrOptionalOfData(input->GetTypeAnn())) {
        return false;
    }
    if (!NeedCalc(TExprBase(input))) {
        return true;
    } else if (input->IsCallable(ConstantFoldingWhiteList)) {
        for (size_t i = 0; i < input->ChildrenSize(); i++) {
            auto callableInput = input->Child(i);
            if (callableInput->GetTypeAnn()->GetKind() != NYql::ETypeAnnotationKind::Type && !IsConstantExpr(callableInput, foldUdfs, canFoldUdfs)) {
                return false;
            }
        }
        return true;
    }
    return false;
}

bool IsConstantExprWithParams(const TExprNode::TPtr& input, const TUdfFoldingCheck& canFoldUdfs) {
    if (input->IsCallable("Parameter")) {
        return true;
    }
    if (!input->GetTypeAnn()) {
        return false;
    }
    if (input->GetTypeAnn()->GetKind() == NYql::ETypeAnnotationKind::Pg) {
        return IsConstantExprPg(input);
    }
    if (!NYql::IsDataOrOptionalOfData(input->GetTypeAnn())) {
        return false;
    }
    if (!NeedCalc(TExprBase(input))) {
        return true;
    } else if (input->IsCallable(ConstantFoldingWhiteList)) {
        for (size_t i = 0; i < input->ChildrenSize(); i++) {
            auto callableInput = input->Child(i);
            if (callableInput->GetTypeAnn()->GetKind() != NYql::ETypeAnnotationKind::Type && !IsConstantExprWithParams(callableInput, canFoldUdfs)) {
                return false;
            }
        }
        return true;
    } else if (TCoApply::Match(input.Get()) && IsConstantUdf(input, canFoldUdfs)) {
        return true;
    }
    return false;
}

} // namespace NKikimr::NKqp
