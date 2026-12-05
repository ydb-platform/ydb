#include "generated_column_projections.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

namespace NYql {
namespace {

using TStatus = IGraphTransformer::TStatus;

constexpr TStringBuf ChooseMembers = "KqpGeneratedProjectionChooseMembers";
constexpr TStringBuf GatherMembers = "KqpGeneratedProjectionGatherMembers";
constexpr TStringBuf StructMembers = "KqpGeneratedProjectionStructMembers";
constexpr TStringBuf ListFromTuple = "KqpGeneratedProjectionListFromTuple";
constexpr TStringBuf ListIndexOf = "KqpGeneratedProjectionListIndexOf";
constexpr TStringBuf ListSum = "KqpGeneratedProjectionListSum";

bool IsAtom(const TAstNode& node, TStringBuf content) {
    return node.IsAtom() && node.GetContent() == content;
}

const TAstNode* Unquote(const TAstNode& node) {
    return node.IsListOfSize(2) && IsAtom(*node.GetChild(0), "quote") ? node.GetChild(1) : nullptr;
}

TStringBuf LookupBinding(const TAstNode& node, TStringBuf module, const TPosition& origin) {
    // The SQL translator gives a generated binding its enclosing call's source position.
    if (node.GetPosition() != origin || !node.IsListOfSize(3)
        || !IsAtom(*node.GetChild(0), "bind") || !IsAtom(*node.GetChild(1), module))
    {
        return {};
    }

    const auto* name = Unquote(*node.GetChild(2));
    return name && name->IsAtom() ? name->GetContent() : TStringBuf{};
}

bool IsSumFactory(const TAstNode& node) {
    // SQL builds AggregationFactory('Sum') as a lambda applying the aggregate module's factory.
    if (!node.IsListOfSize(3) || !IsAtom(*node.GetChild(0), "lambda")) {
        return false;
    }

    const auto* args = Unquote(*node.GetChild(1));
    if (!args || !args->IsListOfSize(2) || !args->GetChild(0)->IsAtom() || !args->GetChild(1)->IsAtom()) {
        return false;
    }

    const auto& body = *node.GetChild(2);
    if (!body.IsListOfSize(4) || !IsAtom(*body.GetChild(0), "Apply")) {
        return false;
    }

    if (LookupBinding(*body.GetChild(1), "aggregate_module", node.GetPosition()) != "sum_traits_factory") {
        return false;
    }

    const auto typeArg = args->GetChild(0)->GetContent();
    const auto extractorArg = args->GetChild(1)->GetContent();
    const auto& type = *body.GetChild(2);
    return type.IsListOfSize(2) && IsAtom(*type.GetChild(0), "ListType")
        && typeArg != extractorArg && IsAtom(*type.GetChild(1), typeArg) && IsAtom(*body.GetChild(3), extractorArg);
}

TStringBuf GetProjection(const TAstNode& node) {
    if (!node.IsList() || node.GetChildrenCount() < 3 || !IsAtom(*node.GetChild(0), "Apply")) {
        return {};
    }

    const auto name = LookupBinding(*node.GetChild(1), "core_module", node.GetPosition());
    const auto arity = node.GetChildrenCount() - 2;
    if (arity == 1) {
        if (name == "GatherMembers") {
            return GatherMembers;
        }
        if (name == "StructMembers") {
            return StructMembers;
        }
        if (name == "ListFromTuple") {
            return ListFromTuple;
        }
    } else if (arity == 2) {
        if (name == "ChooseMembers") {
            return ChooseMembers;
        }
        if (name == "IndexOf") {
            return ListIndexOf;
        }
        if (name == "ListAggregate" && IsSumFactory(*node.GetChild(3))) {
            return ListSum;
        }
    }
    return {};
}

TAstNode* RewriteBindings(TAstNode& node, TMemoryPool& pool, const THashMap<const TAstNode*, bool>& typeOnlyApplications,
    bool quotedList = false)
{
    if (node.IsAtom()) {
        return &node;
    }

    // Match compiler-emitted bindings before CompileExpr substitutes the library bodies.
    const auto pos = node.GetPosition();
    const auto projection = quotedList ? TStringBuf{} : GetProjection(node);
    // Type inference can use the normal aggregate factory without choosing a runtime reduction.
    const auto* typeOnly = projection == ListSum ? typeOnlyApplications.FindPtr(&node) : nullptr;
    const bool typeOnlySum = typeOnly && *typeOnly;
    if (!projection.empty() && !typeOnlySum) {
        auto* name = TAstNode::NewLiteralAtom(pos, projection, pool);
        auto* input = RewriteBindings(*node.GetChild(2), pool, typeOnlyApplications);
        if (projection == ChooseMembers || projection == ListIndexOf) {
            auto* argument = RewriteBindings(*node.GetChild(3), pool, typeOnlyApplications);
            return TAstNode::NewList(pos, pool, name, input, argument);
        }
        return TAstNode::NewList(pos, pool, name, input);
    }

    TVector<TAstNode*> children;
    children.reserve(node.GetChildrenCount());
    bool changed = false;
    const auto* quoted = quotedList ? nullptr : Unquote(node);
    for (auto* child : node.GetChildren()) {
        auto* rewritten = RewriteBindings(*child, pool, typeOnlyApplications, child == quoted);
        changed |= rewritten != child;
        children.push_back(rewritten);
    }
    return changed ? TAstNode::NewList(pos, children.data(), children.size(), pool) : &node;
}

TExprNode::TPtr Nth(TPositionHandle pos, const TExprNode::TPtr& item, TStringBuf index, TExprContext& ctx) {
    return ctx.NewCallable(pos, "Nth", {item, ctx.NewAtom(pos, index)});
}

TExprNode::TPtr BuildListIndexOf(const TExprNode& node, TExprContext& ctx) {
    const auto pos = node.Pos();
    auto list = ctx.NewCallable(pos, "Coalesce", {node.HeadPtr(), ctx.NewCallable(pos, "EmptyList", {})});
    auto enumerated = ctx.NewCallable(pos, "Enumerate", {std::move(list)});

    auto pair = ctx.NewArgument(pos, "pair");
    auto equal = ctx.NewCallable(pos, "==", {Nth(pos, pair, "1", ctx), node.TailPtr()});
    auto falseValue = ctx.NewCallable(pos, "Bool", {ctx.NewAtom(pos, "0")});
    auto predicate = ctx.NewCallable(pos, "Coalesce", {std::move(equal), std::move(falseValue)});
    auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, {pair}), std::move(predicate));

    auto filtered = ctx.NewCallable(pos, "OrderedFilter", {std::move(enumerated), std::move(lambda)});
    return Nth(pos, ctx.NewCallable(pos, "ToOptional", {std::move(filtered)}), "0", ctx);
}

TExprNode::TPtr StrictCast(TExprNode::TPtr input, TExprNode::TListType typeArgs, TExprContext& ctx) {
    const auto pos = input->Pos();
    return ctx.NewCallable(pos, "StrictCast", {std::move(input), ctx.NewCallable(pos, "DataType", std::move(typeArgs))});
}

std::optional<EDataSlot> GetListSumItemSlot(const TTypeAnnotationNode& listType, TPositionHandle pos, TExprContext& ctx) {
    const auto* itemType = listType.GetKind() == ETypeAnnotationKind::List
        ? RemoveOptionalType(listType.Cast<TListExprType>()->GetItemType()) : nullptr;
    if (!itemType || itemType->GetKind() != ETypeAnnotationKind::Data) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "ListAggregate with Sum in a generated column expects numeric or interval items"));
        return {};
    }

    const auto slot = itemType->Cast<TDataExprType>()->GetSlot();
    if (!IsDataTypeInterval(slot) && !IsDataTypeIntegral(slot) && !IsDataTypeDecimal(slot)) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "ListAggregate with Sum supports integer, decimal, and interval items in a generated column"));
        return {};
    }
    return slot;
}

TExprNode::TPtr BuildListSum(const TExprNode& node, EDataSlot slot, TExprContext& ctx) {
    const auto pos = node.Pos();
    const bool interval = IsDataTypeInterval(slot);
    auto item = ctx.NewArgument(pos, "item");
    TExprNode::TPtr widened;
    if (interval) {
        auto intervalAsInt64 = StrictCast(item, {ctx.NewAtom(pos, "Int64")}, ctx);
        widened = StrictCast(std::move(intervalAsInt64),
            {ctx.NewAtom(pos, "Decimal"), ctx.NewAtom(pos, "35"), ctx.NewAtom(pos, "0")}, ctx);
    } else {
        widened = ctx.NewCallable(pos, "WidenIntegral", {item});
    }
    auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, {item}), std::move(widened));
    auto values = ctx.NewCallable(pos, "ListMap", {node.HeadPtr(), std::move(lambda)});
    auto sum = ctx.NewCallable(pos, "ListSum", {std::move(values)});
    if (interval) {
        auto sumAsInt64 = StrictCast(std::move(sum), {ctx.NewAtom(pos, "Int64")}, ctx);
        return StrictCast(std::move(sumAsInt64), {ctx.NewAtom(pos, slot == EDataSlot::Interval ? "Interval" : "Interval64")}, ctx);
    }
    return sum;
}

TExprNode::TPtr ExpandListSum(const TExprNode& node, const TTypeAnnotationNode& type, TExprContext& ctx) {
    const auto* listType = RemoveOptionalType(&type);
    if (listType->GetKind() == ETypeAnnotationKind::EmptyList || type.GetKind() == ETypeAnnotationKind::Null) {
        return ctx.NewCallable(node.Pos(), "Null", {});
    }

    const auto slot = GetListSumItemSlot(*listType, node.Pos(), ctx);
    return slot ? BuildListSum(node, *slot, ctx) : TExprNode::TPtr{};
}

TExprNode::TPtr BuildChosenMembers(const TExprNode::TPtr& value, const TTypeAnnotationNode& type,
    const TExprNode& fields, TExprContext& ctx)
{
    const auto pos = fields.Pos();
    if (type.GetKind() != ETypeAnnotationKind::Struct) {
        ctx.AddError(TIssue(ctx.GetPosition(value->Pos()), "ChooseMembers expects a struct"));
        return {};
    }

    const bool typedList = fields.IsCallable("List");
    if (!fields.IsCallable({"AsList", "EmptyList", "List"}) || (typedList && !fields.ChildrenSize())) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "ChooseMembers in a generated column expects a literal list of member names"));
        return {};
    }

    const auto names = fields.Children().subspan(typedList ? 1U : 0U);
    TExprNode::TListType members;
    members.reserve(names.size());
    for (const auto& name : names) {
        if (!name->IsCallable({"String", "Utf8"}) || name->ChildrenSize() != 1 || !name->Head().IsAtom()) {
            ctx.AddError(TIssue(ctx.GetPosition(name->Pos()), "ChooseMembers in a generated column expects literal member names"));
            return {};
        }
        auto atom = name->HeadPtr();
        auto member = ctx.NewCallable(pos, "Member", {value, atom});
        members.push_back(ctx.NewList(pos, {std::move(atom), std::move(member)}));
    }
    return ctx.NewCallable(pos, "AsStruct", std::move(members));
}

TExprNode::TPtr BuildStructMemberNames(const TExprNode& value, const TTypeAnnotationNode& type, TExprContext& ctx) {
    const auto pos = value.Pos();
    const auto& baseType = RemoveOptionality(type);
    TExprNode::TListType names;
    if (baseType.GetKind() == ETypeAnnotationKind::Struct) {
        for (const auto* field : baseType.Cast<TStructExprType>()->GetItems()) {
            names.push_back(ctx.NewCallable(pos, "String", {ctx.NewAtom(pos, field->GetName())}));
        }
    } else if (baseType.GetKind() != ETypeAnnotationKind::Null) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "StructMembers expects a struct"));
        return {};
    }

    if (names.empty()) {
        auto string = ctx.NewCallable(pos, "DataType", {ctx.NewAtom(pos, "String")});
        return ctx.NewCallable(pos, "List", {ctx.NewCallable(pos, "ListType", {std::move(string)})});
    }
    return ctx.NewCallable(pos, "AsList", std::move(names));
}

TExprNode::TPtr BuildGatheredMembers(const TExprNode::TPtr& value, const TTypeAnnotationNode& type, TExprContext& ctx) {
    const auto pos = value->Pos();
    const auto* structType = RemoveOptionalType(&type);
    if (structType->GetKind() == ETypeAnnotationKind::Null) {
        return ctx.NewCallable(pos, "EmptyList", {});
    }
    if (structType->GetKind() != ETypeAnnotationKind::Struct) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "GatherMembers expects a struct"));
        return {};
    }

    const auto& fields = structType->Cast<TStructExprType>()->GetItems();
    TExprNode::TListType items;
    items.reserve(fields.size());
    for (const auto* field : fields) {
        auto atom = ctx.NewAtom(pos, field->GetName());
        auto name = ctx.NewCallable(pos, "String", {atom});
        auto member = ctx.NewCallable(pos, "Member", {value, std::move(atom)});
        items.push_back(ctx.NewList(pos, {std::move(name), std::move(member)}));
    }
    return ctx.NewCallable(pos, "AsList", std::move(items));
}

TStatus ExpandNullableProjection(const TExprNode& node, const TTypeAnnotationNode& type, TExprNode::TPtr& output, TExprContext& ctx) {
    const auto pos = node.Pos();
    const bool choose = node.IsCallable(ChooseMembers);
    const bool gather = node.IsCallable(GatherMembers);
    if (type.GetKind() == ETypeAnnotationKind::Null) {
        output = gather ? ctx.NewCallable(pos, "EmptyList", {}) : node.HeadPtr();
        return TStatus::Repeat;
    }

    const auto expand = [&](const TExprNode::TPtr& value, const TTypeAnnotationNode& valueType) {
        if (choose) {
            return BuildChosenMembers(value, valueType, node.Tail(), ctx);
        }
        if (gather) {
            return BuildGatheredMembers(value, valueType, ctx);
        }
        return valueType.GetKind() == ETypeAnnotationKind::Tuple
            ? ctx.NewCallable(pos, "ToList", {value})
            : ctx.NewCallable(pos, "EmptyList", {});
    };

    if (type.GetKind() == ETypeAnnotationKind::Optional) {
        auto item = ctx.NewArgument(pos, "item");
        auto body = expand(item, *type.Cast<TOptionalExprType>()->GetItemType());
        if (!body) {
            return TStatus::Error;
        }
        auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, {item}), std::move(body));
        output = ctx.NewCallable(pos, "Map", {node.HeadPtr(), std::move(lambda)});
    } else {
        output = expand(node.HeadPtr(), type);
    }
    return output ? TStatus::Repeat : TStatus::Error;
}

} // namespace

bool IsGeneratedColumnProjectionMarker(TStringBuf name) {
    return name == ChooseMembers || name == GatherMembers || name == StructMembers || name == ListFromTuple
        || name == ListIndexOf || name == ListSum;
}

bool IsGeneratedColumnProjection(const TExprNode& node) {
    return node.IsCallable() && IsGeneratedColumnProjectionMarker(node.Content());
}

TAstNode* RewriteGeneratedColumnProjectionBindings(TAstNode& root, TMemoryPool& pool,
    const THashMap<const TAstNode*, bool>& typeOnlyApplications)
{
    return RewriteBindings(root, pool, typeOnlyApplications);
}

std::optional<TStatus> AnnotateGeneratedColumnProjection(TExprNode& node, TExprNode::TPtr& output, TExprContext& ctx) {
    if (!IsGeneratedColumnProjection(node)) {
        return std::nullopt;
    }

    const bool choose = node.IsCallable(ChooseMembers);
    const bool index = node.IsCallable(ListIndexOf);
    const auto pos = node.Pos();
    if (node.ChildrenSize() != (choose || index ? 2 : 1) || !node.Head().GetTypeAnn()) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "Invalid arguments to generated column projection"));
        return TStatus::Error;
    }

    const auto* type = node.Head().GetTypeAnn().Get();
    if (type->GetKind() == ETypeAnnotationKind::Universal) {
        node.SetTypeAnn(type);
        return TStatus::Ok;
    }

    if (index) {
        output = BuildListIndexOf(node, ctx);
        return TStatus::Repeat;
    }

    if (node.IsCallable(ListSum)) {
        output = ExpandListSum(node, *type, ctx);
        return output ? TStatus::Repeat : TStatus::Error;
    }

    if (node.IsCallable(StructMembers)) {
        output = BuildStructMemberNames(node.Head(), *type, ctx);
        return output ? TStatus::Repeat : TStatus::Error;
    }

    return ExpandNullableProjection(node, *type, output, ctx);
}

} // namespace NYql
