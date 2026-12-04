#include "generated_column_rewrites.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/string/cast.h>

namespace NYql {
namespace {

using TStatus = IGraphTransformer::TStatus;

constexpr TStringBuf ChooseMembers = "KqpGeneratedChooseMembers";
constexpr TStringBuf StructMembers = "KqpGeneratedStructMembers";
constexpr TStringBuf GatherMembers = "KqpGeneratedGatherMembers";
constexpr TStringBuf ListFromTuple = "KqpGeneratedListFromTuple";

bool IsAtom(const TAstNode& node, TStringBuf value) {
    return node.IsAtom() && node.GetContent() == value;
}

TStringBuf GeneratedBinding(const TAstNode& node) {
    if (!node.IsListOfSize(3) || !IsAtom(*node.GetChild(0), "bind") || !IsAtom(*node.GetChild(1), "core_module")) {
        return {};
    }

    const auto& symbol = *node.GetChild(2);
    if (!symbol.IsListOfSize(2) || !IsAtom(*symbol.GetChild(0), "quote")) {
        return {};
    }
    if (IsAtom(*symbol.GetChild(1), "ChooseMembers")) {
        return ChooseMembers;
    }
    if (IsAtom(*symbol.GetChild(1), "StructMembers")) {
        return StructMembers;
    }
    if (IsAtom(*symbol.GetChild(1), "GatherMembers")) {
        return GatherMembers;
    }
    if (IsAtom(*symbol.GetChild(1), "ListFromTuple")) {
        return ListFromTuple;
    }
    return {};
}

TAstNode* RewriteBindings(TAstNode* node, TMemoryPool& pool) {
    if (node->IsAtom()) {
        return node;
    }

    const auto pos = node->GetPosition();
    if (const auto name = GeneratedBinding(*node); !name.empty()) {
        const auto atom = [&](TStringBuf value) { return TAstNode::NewLiteralAtom(pos, value, pool); };
        auto* value = atom("value");
        auto* fields = atom("fields");
        auto* args = name == ChooseMembers ? TAstNode::NewList(pos, pool, value, fields) : TAstNode::NewList(pos, pool, value);
        auto* body = name == ChooseMembers ? TAstNode::NewList(pos, pool, atom(name), value, fields)
            : TAstNode::NewList(pos, pool, atom(name), value);
        return TAstNode::NewList(pos, pool, atom("lambda"), TAstNode::Quote(pos, pool, args), body);
    }

    TVector<TAstNode*> children;
    children.reserve(node->GetChildrenCount());
    bool changed = false;
    for (auto* child : node->GetChildren()) {
        auto* rewritten = RewriteBindings(child, pool);
        changed |= rewritten != child;
        children.push_back(rewritten);
    }
    return changed ? TAstNode::NewList(pos, children.data(), children.size(), pool) : node;
}

TExprNode::TPtr Nth(TPositionHandle pos, const TExprNode::TPtr& tuple, ui32 index, TExprContext& ctx) {
    return ctx.NewCallable(pos, "Nth", {tuple, ctx.NewAtom(pos, ToString(index))});
}

TExprNode::TPtr MakeTupleList(const TExprNode::TPtr& input, const TTypeAnnotationNode& type, TExprContext& ctx) {
    const auto pos = input->Pos();
    TExprNode::TListType items;
    if (type.GetKind() == ETypeAnnotationKind::Tuple) {
        const auto* tuple = type.Cast<TTupleExprType>();
        items.reserve(tuple->GetSize());
        for (ui32 i = 0; i < tuple->GetSize(); ++i) {
            items.push_back(Nth(pos, input, i, ctx));
        }
    }
    return ctx.NewCallable(pos, "AsList", std::move(items));
}

TExprNode::TPtr MakeStructMemberList(const TExprNode::TPtr& input, const TTypeAnnotationNode& type,
    bool gather, TExprContext& ctx)
{
    const auto pos = input->Pos();
    TExprNode::TListType items;
    if (!gather) {
        auto* list = ctx.MakeType<TListExprType>(ctx.MakeType<TDataExprType>(EDataSlot::String));
        items.push_back(ExpandType(pos, *list, ctx));
    }

    if (type.GetKind() == ETypeAnnotationKind::Struct) {
        for (const auto* field : type.Cast<TStructExprType>()->GetItems()) {
            auto name = ctx.NewAtom(pos, field->GetName());
            auto key = ctx.NewCallable(pos, "String", {name});
            if (gather) {
                auto value = ctx.NewCallable(pos, "Member", {input, std::move(name)});
                items.push_back(ctx.NewList(pos, {std::move(key), std::move(value)}));
            } else {
                items.push_back(std::move(key));
            }
        }
    } else if (type.GetKind() != ETypeAnnotationKind::Null) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), gather ? "GatherMembers expects a struct" : "StructMembers expects a struct"));
        return {};
    }
    return ctx.NewCallable(pos, gather ? "AsList" : "List", std::move(items));
}

TExprNode::TPtr ChooseStructMembers(const TExprNode::TPtr& input, const TTypeAnnotationNode& type,
    const TExprNode& fields, TExprContext& ctx)
{
    const auto pos = fields.Pos();
    if (type.GetKind() != ETypeAnnotationKind::Struct) {
        ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), "ChooseMembers expects a struct"));
        return {};
    }

    if (!fields.IsCallable({"AsList", "EmptyList", "List"})) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), "ChooseMembers in a generated column expects a literal list of member names"));
        return {};
    }

    TExprNode::TListType members;
    members.reserve(fields.ChildrenSize());
    const ui32 firstItem = fields.IsCallable("List") ? 1 : 0;
    for (ui32 i = firstItem; i < fields.ChildrenSize(); ++i) {
        const auto* field = fields.Child(i);
        if (!field->IsCallable({"String", "Utf8"}) || field->ChildrenSize() != 1 || !field->Head().IsAtom()) {
            ctx.AddError(TIssue(ctx.GetPosition(field->Pos()), "ChooseMembers expects a literal member name"));
            return {};
        }

        auto name = field->HeadPtr();
        auto value = ctx.NewCallable(pos, "Member", {input, name});
        members.push_back(ctx.NewList(pos, {std::move(name), std::move(value)}));
    }
    return ctx.NewCallable(pos, "AsStruct", std::move(members));
}

void AppendSortKey(const TExprNode::TPtr& directions, const TExprNode::TPtr& key,
    TExprNode::TListType& sortDirections, TExprNode::TListType& sortKeys, TExprContext& ctx)
{
    if (directions->GetTypeAnn()->GetKind() != ETypeAnnotationKind::Tuple) {
        sortDirections.push_back(directions);
        sortKeys.push_back(key);
        return;
    }

    const auto pos = directions->Pos();
    const auto count = directions->GetTypeAnn()->Cast<TTupleExprType>()->GetSize();
    for (ui32 i = 0; i < count; ++i) {
        sortDirections.push_back(Nth(pos, directions, i, ctx));
        sortKeys.push_back(count == 1 ? key : Nth(pos, key, i, ctx));
    }
}

TExprNode::TPtr StabilizeSort(const TExprNode& node, TExprContext& ctx) {
    // Keep ties in input order whether Take is fused into the sort or executed separately.
    const auto pos = node.Pos();
    const auto dirIndex = node.ChildrenSize() - 2;
    const auto item = ctx.NewArgument(pos, "item");
    const auto key = ctx.NewCallable(pos, "Apply", {node.TailPtr(), Nth(pos, item, 1, ctx)});

    TExprNode::TListType directions;
    TExprNode::TListType keys;
    AppendSortKey(node.ChildPtr(dirIndex), key, directions, keys, ctx);
    directions.push_back(ctx.NewCallable(pos, "Bool", {ctx.NewAtom(pos, "true")}));
    keys.push_back(Nth(pos, item, 0, ctx));

    auto children = node.ChildrenList();
    children[0] = ctx.NewCallable(pos, "ListEnumerate", {node.HeadPtr()});
    children[dirIndex] = ctx.NewList(pos, std::move(directions));
    children.back() = ctx.NewLambda(pos, ctx.NewArguments(pos, {item}), ctx.NewList(pos, std::move(keys)));
    auto sorted = ctx.ChangeChildren(node, std::move(children));

    auto pair = ctx.NewArgument(pos, "pair");
    auto value = ctx.NewLambda(pos, ctx.NewArguments(pos, {pair}), Nth(pos, pair, 1, ctx));
    return ctx.NewCallable(pos, "OrderedMap", {std::move(sorted), std::move(value)});
}

TStringBuf OrderedListOperation(const TExprNode& node) {
    if (node.IsCallable("FlatMap")) {
        // An optional input can also produce a list.
        return "OrderedFlatMap";
    }
    if (node.IsCallable("Filter")) {
        return "OrderedFilter";
    }
    if (node.IsCallable("Map") && node.ChildrenSize() && node.Head().GetTypeAnn()
        && node.Head().GetTypeAnn()->GetKind() == ETypeAnnotationKind::List)
    {
        return "OrderedMap";
    }
    return {};
}

TExprNode::TPtr MakeFirstWinsDict(const TExprNode& node, size_t firstPair, TExprContext& ctx) {
    // Lookup can fold a dictionary literal to a later matching key. ToDict keeps the first pair.
    const auto pos = node.Pos();
    const auto pairs = node.Children();
    auto list = ctx.NewCallable(pos, "AsList", TExprNode::TListType(pairs.begin() + firstPair, pairs.end()));
    const auto select = [&](ui32 index) {
        auto pair = ctx.NewArgument(pos, "pair");
        return ctx.NewLambda(pos, ctx.NewArguments(pos, {pair}), Nth(pos, pair, index, ctx));
    };

    TStringBuf implementation = "Auto";
    if (const auto* type = node.GetTypeAnn().Get(); type && type->GetKind() == ETypeAnnotationKind::Dict) {
        const auto* key = type->Cast<TDictExprType>()->GetKeyType();
        if (key->GetKind() == ETypeAnnotationKind::Optional && key->IsComparable()) {
            // The fixed-key hash accumulator overwrites the payload for a null key.
            implementation = "Sorted";
        }
    }
    auto settings = ctx.NewList(pos, {ctx.NewAtom(pos, implementation), ctx.NewAtom(pos, "One")});
    return ctx.NewCallable(pos, "ToDict", {std::move(list), select(0), select(1), std::move(settings)});
}

} // namespace

TAstParseResult RewriteGeneratedColumnBindings(const TAstParseResult& ast) {
    TAstParseResult rewritten;
    if (auto* root = RewriteBindings(ast.Root, *ast.Pool); root != ast.Root) {
        rewritten.Root = root;
    }
    return rewritten;
}

std::optional<TStatus> AnnotateGeneratedColumnBuiltin(const TExprNode& node, TExprNode::TPtr& output, TExprContext& ctx) {
    if (const auto ordered = OrderedListOperation(node); !ordered.empty()) {
        output = ctx.RenameNode(node, ordered);
        return TStatus::Repeat;
    }

    const bool choose = node.IsCallable(ChooseMembers);
    const bool names = node.IsCallable(StructMembers);
    const bool gather = node.IsCallable(GatherMembers);
    if (!choose && !names && !gather && !node.IsCallable(ListFromTuple)) {
        return std::nullopt;
    }

    if (node.ChildrenSize() != (choose ? 2 : 1) || !node.Head().GetTypeAnn()) {
        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Invalid arguments to generated column builtin"));
        return TStatus::Error;
    }

    const auto type = node.Head().GetTypeAnn();
    const auto pos = node.Pos();
    if (names) {
        output = MakeStructMemberList(node.HeadPtr(), *RemoveOptionalType(type), false, ctx);
        return output ? TStatus::Repeat : TStatus::Error;
    }
    if (type->GetKind() == ETypeAnnotationKind::Null) {
        output = gather ? ctx.NewCallable(pos, "EmptyList", {}) : node.HeadPtr();
        return TStatus::Repeat;
    }

    const auto expand = [&](const TExprNode::TPtr& value, const TTypeAnnotationNode& type) {
        if (choose) {
            return ChooseStructMembers(value, type, node.Tail(), ctx);
        }
        return gather ? MakeStructMemberList(value, type, true, ctx) : MakeTupleList(value, type, ctx);
    };

    if (type->GetKind() == ETypeAnnotationKind::Optional) {
        auto item = ctx.NewArgument(pos, "value");
        auto body = expand(item, *type->Cast<TOptionalExprType>()->GetItemType());
        if (!body) {
            return TStatus::Error;
        }
        auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, {item}), std::move(body));
        output = ctx.NewCallable(pos, "Map", {node.HeadPtr(), std::move(lambda)});
    } else {
        output = expand(node.HeadPtr(), *type);
        if (!output) {
            return TStatus::Error;
        }
    }
    return TStatus::Repeat;
}

TStatus StabilizeGeneratedColumnExpression(TExprNode::TPtr& lambda, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replacements;
    VisitExpr(lambda, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable({"Sort", "TopSort"})) {
            replacements.emplace(node.Get(), StabilizeSort(*node, ctx));
        } else if (node->IsCallable("AsDict") && node->ChildrenSize() > 1) {
            replacements.emplace(node.Get(), MakeFirstWinsDict(*node, 0, ctx));
        } else if (node->IsCallable("Dict") && node->ChildrenSize() > 2) {
            replacements.emplace(node.Get(), MakeFirstWinsDict(*node, 1, ctx));
        }
        return true;
    });

    if (replacements.empty()) {
        return TStatus::Ok;
    }

    auto rewritten = lambda;
    const auto status = RemapExpr(lambda, rewritten, replacements, ctx, TOptimizeExprSettings(nullptr));
    if (status != TStatus::Error) {
        lambda = std::move(rewritten);
    }
    return status;
}

} // namespace NYql
