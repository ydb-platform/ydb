#include "generated_column_collection_rewrites.h"

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/public/udf/udf_data_type.h>

#include <util/string/cast.h>

namespace NYql {
namespace {

TExprNode::TPtr Nth(TPositionHandle pos, const TExprNode::TPtr& tuple, ui32 index, TExprContext& ctx) {
    return ctx.NewCallable(pos, "Nth", {tuple, ctx.NewAtom(pos, ToString(index))});
}

TExprNode::TPtr SelectTupleItem(TPositionHandle pos, ui32 index, TExprContext& ctx) {
    auto tuple = ctx.NewArgument(pos, "tuple");
    return ctx.NewLambda(pos, ctx.NewArguments(pos, {tuple}), Nth(pos, tuple, index, ctx));
}

TExprNode::TPtr StabilizeSort(const TExprNode& node, TExprContext& ctx) {
    const auto pos = node.Pos();
    const auto directionIndex = node.ChildrenSize() - 2;
    const auto direction = node.ChildPtr(directionIndex);
    const auto directionType = direction->GetTypeAnn();
    auto indexedItem = ctx.NewArgument(pos, "item");
    auto originalItem = Nth(pos, indexedItem, 1, ctx);
    auto originalKey = ctx.NewCallable(pos, "Apply", {node.TailPtr(), std::move(originalItem)});

    TExprNode::TListType directions;
    TExprNode::TListType keys;
    if (directionType->GetKind() == ETypeAnnotationKind::Tuple) {
        const auto count = directionType->Cast<TTupleExprType>()->GetSize();
        for (ui32 i = 0; i < count; ++i) {
            directions.push_back(Nth(pos, direction, i, ctx));
            // YQL normalizes a one-element direction tuple to a scalar direction.
            keys.push_back(count == 1 ? originalKey : Nth(pos, originalKey, i, ctx));
        }
    } else {
        directions.push_back(direction);
        keys.push_back(std::move(originalKey));
    }

    // Keep ties in input order even if the optimizer folds a limit into the sort.
    directions.push_back(ctx.NewCallable(pos, "Bool", {ctx.NewAtom(pos, "true")}));
    auto originalIndex = Nth(pos, indexedItem, 0, ctx);
    keys.push_back(std::move(originalIndex));

    auto children = node.ChildrenList();
    children[0] = ctx.NewCallable(pos, "Enumerate", {node.HeadPtr()});
    children[directionIndex] = ctx.NewList(pos, std::move(directions));
    children.back() = ctx.NewLambda(pos, ctx.NewArguments(pos, {indexedItem}), ctx.NewList(pos, std::move(keys)));
    auto sorted = ctx.ChangeChildren(node, std::move(children));
    auto originalItemSelector = SelectTupleItem(pos, 1, ctx);
    return ctx.NewCallable(pos, "OrderedMap", {std::move(sorted), std::move(originalItemSelector)});
}

bool HasFixedOptionalDictKey(const TDictExprType& type) {
    const auto& key = *type.GetKeyType();
    if (type.GetPayloadType()->GetKind() == ETypeAnnotationKind::Void || key.GetKind() != ETypeAnnotationKind::Optional
        || !key.IsComparable())
    {
        return false;
    }

    const auto& unwrapped = RemoveOptionality(key);
    if (unwrapped.GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    switch (unwrapped.Cast<TDataExprType>()->GetSlot()) {
#define FIXED_KEY_CASE(type, layout) case NUdf::TDataType<type>::Slot:
        KNOWN_FIXED_VALUE_TYPES(FIXED_KEY_CASE)
#undef FIXED_KEY_CASE
            return true;
        default:
            return false;
    }
}

TExprNode::TPtr MakeFirstWinsDict(const TExprNode& node, const TDictExprType& type, size_t firstPair, TExprContext& ctx) {
    // A literal Lookup simplification can select a later pair that has the same key at runtime.
    const auto pos = node.Pos();
    const auto pairs = node.Children().subspan(firstPair);
    auto list = ctx.NewCallable(pos, "AsList", TExprNode::TListType(pairs.begin(), pairs.end()));
    const auto implementation = HasFixedOptionalDictKey(type) ? "Sorted" : "Auto";
    auto settings = ctx.NewList(pos, {ctx.NewAtom(pos, implementation), ctx.NewAtom(pos, "One")});
    auto keySelector = SelectTupleItem(pos, 0, ctx);
    auto payloadSelector = SelectTupleItem(pos, 1, ctx);
    return ctx.NewCallable(pos, "ToDict", {std::move(list), std::move(keySelector), std::move(payloadSelector), std::move(settings)});
}

TExprNode::TPtr StabilizeToDict(const TExprNode& node, const TDictExprType& type, TExprContext& ctx) {
    if (!HasFixedOptionalDictKey(type)) {
        return {};
    }

    TMaybe<bool> isMany;
    TMaybe<EDictType> implementation;
    TMaybe<ui64> itemsCount;
    bool isCompact;
    if (ParseToDictSettings(node, ctx, implementation, isMany, itemsCount, isCompact)) {
        return {};
    }
    if (*isMany || SelectDictType(*implementation, type.GetKeyType()) != EDictType::Hashed) {
        return {};
    }

    // Sorting keeps the first null key's payload. Fixed-key hashing keeps the last.
    // Validation checks iteration order before this rewrite.
    auto settings = node.Tail().ChildrenList();
    for (auto& setting : settings) {
        if (setting->IsAtom({"Auto", "Hashed"})) {
            setting = ctx.NewAtom(setting->Pos(), "Sorted");
        }
    }
    return ctx.ChangeChild(node, 3, ctx.ChangeChildren(node.Tail(), std::move(settings)));
}

bool IsFloatAggregate(const TExprNode& node, const TTypeAnnotationNode& type) {
    if (!node.IsCallable({"AggrMin", "AggrMax"})) {
        return false;
    }

    const auto* inner = RemoveAllOptionals(&type);
    if (inner->GetKind() != ETypeAnnotationKind::Data) {
        return false;
    }

    const auto slot = inner->Cast<TDataExprType>()->GetSlot();
    return slot == EDataSlot::Float || slot == EDataSlot::Double;
}

TExprNode::TPtr StabilizeFloatAggregate(TPositionHandle pos, bool minimum, const TTypeAnnotationNode& type,
    const TExprNode::TPtr& left, const TExprNode::TPtr& right, TExprContext& ctx)
{
    if (type.GetKind() == ETypeAnnotationKind::Optional) {
        auto lhs = ctx.NewArgument(pos, "left");
        auto rhs = ctx.NewArgument(pos, "right");
        auto body = StabilizeFloatAggregate(pos, minimum, RemoveOptionality(type), lhs, rhs, ctx);
        auto combine = ctx.NewLambda(pos, ctx.NewArguments(pos, {lhs, rhs}), std::move(body));
        return ctx.NewCallable(pos, "OptionalReduce", {left, right, std::move(combine)});
    }

    // The interpreter selects the left operand for two NaNs and the right operand for numeric ties, including signed zeros.
    auto better = ctx.NewCallable(pos, minimum ? "<" : ">", {left, right});
    const auto& value = minimum ? right : left;
    auto isNaN = ctx.NewCallable(pos, "!=", {value, value});
    auto chooseLeft = ctx.NewCallable(pos, "Or", {std::move(better), std::move(isNaN)});
    return ctx.NewCallable(pos, "If", {std::move(chooseLeft), left, right});
}

TExprNode::TPtr RewriteCollectionOperation(const TExprNode& node, const TTypeAnnotationNode& type, TExprContext& ctx) {
    if (node.IsCallable({"Sort", "TopSort"}) && type.GetKind() == ETypeAnnotationKind::List) {
        return StabilizeSort(node, ctx);
    }

    if (type.GetKind() == ETypeAnnotationKind::Dict) {
        const auto& dict = *type.Cast<TDictExprType>();
        if (node.IsCallable("AsDict") && node.ChildrenSize() > 1) {
            return MakeFirstWinsDict(node, dict, 0, ctx);
        }
        if (node.IsCallable("Dict") && node.ChildrenSize() > 2) {
            return MakeFirstWinsDict(node, dict, 1, ctx);
        }
        if (node.IsCallable("ToDict")) {
            return StabilizeToDict(node, dict, ctx);
        }
    }

    if (IsFloatAggregate(node, type)) {
        return StabilizeFloatAggregate(node.Pos(), node.IsCallable("AggrMin"), type, node.HeadPtr(), node.TailPtr(), ctx);
    }

    return {};
}

} // namespace

IGraphTransformer::TStatus StabilizeGeneratedColumnCollections(TExprNode::TPtr& lambda, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replacements;
    VisitExpr(lambda, [&](const TExprNode::TPtr& node) {
        if (const auto* type = node->GetTypeAnn().Get(); node->IsCallable() && type) {
            if (auto rewritten = RewriteCollectionOperation(*node, *type, ctx)) {
                replacements.emplace(node.Get(), std::move(rewritten));
            }
        }
        return true;
    });

    if (replacements.empty()) {
        return IGraphTransformer::TStatus::Ok;
    }
    return RemapExpr(lambda, lambda, replacements, ctx, TOptimizeExprSettings(nullptr));
}

} // namespace NYql
