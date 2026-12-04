#include "generated_column_rewrites.h"

#include <yql/essentials/core/yql_expr_type_annotation.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/hash_set.h>
#include <util/string/cast.h>

namespace NYql {
namespace {

using TStatus = IGraphTransformer::TStatus;

constexpr TStringBuf GeneratedPrefix = "KqpGenerated";
constexpr TStringBuf ChooseMembers = "KqpGeneratedChooseMembers";
constexpr TStringBuf RemoveMembers = "KqpGeneratedRemoveMembers";
constexpr TStringBuf ForceRemoveMembers = "KqpGeneratedForceRemoveMembers";
constexpr TStringBuf RenameMembers = "KqpGeneratedRenameMembers";
constexpr TStringBuf ForceRenameMembers = "KqpGeneratedForceRenameMembers";
constexpr TStringBuf StructMembers = "KqpGeneratedStructMembers";
constexpr TStringBuf GatherMembers = "KqpGeneratedGatherMembers";
constexpr TStringBuf ListFromTuple = "KqpGeneratedListFromTuple";

bool IsStructProjection(TStringBuf name) {
    return name == ChooseMembers || name == RemoveMembers || name == ForceRemoveMembers
        || name == RenameMembers || name == ForceRenameMembers;
}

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
    for (const auto name : {ChooseMembers, RemoveMembers, ForceRemoveMembers, RenameMembers,
                            ForceRenameMembers, StructMembers, GatherMembers, ListFromTuple}) {
        if (IsAtom(*symbol.GetChild(1), name.SubStr(GeneratedPrefix.size()))) {
            return name;
        }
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
        const bool hasFields = IsStructProjection(name);
        auto* args = hasFields ? TAstNode::NewList(pos, pool, value, fields) : TAstNode::NewList(pos, pool, value);
        auto* body = hasFields ? TAstNode::NewList(pos, pool, atom(name), value, fields)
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

TExprNode::TPtr LiteralMemberName(const TExprNode& node, TStringBuf operation, TExprContext& ctx) {
    if (node.IsCallable({"String", "Utf8"}) && node.ChildrenSize() == 1 && node.Head().IsAtom()) {
        return node.HeadPtr();
    }
    ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), TString(operation) + " expects a literal member name"));
    return {};
}

TExprNode::TPtr MakeProjectedMember(const TExprNode::TPtr& input, const TExprNode::TPtr& source,
    const TExprNode::TPtr& target, TExprContext& ctx)
{
    auto value = ctx.NewCallable(source->Pos(), "Member", {input, source});
    return ctx.NewList(target->Pos(), {target, std::move(value)});
}

TExprNode::TPtr RenameStructMembers(const TExprNode::TPtr& input, const TStructExprType& type,
    TConstArrayRef<TExprNode::TPtr> rules, TPositionHandle pos, TStringBuf operation, bool force, TExprContext& ctx)
{
    THashSet<TStringBuf> renamed;
    TExprNode::TListType members;
    for (const auto& rule : rules) {
        if ((!rule->IsList() && !rule->IsCallable("AsTuple")) || rule->ChildrenSize() != 2) {
            ctx.AddError(TIssue(ctx.GetPosition(rule->Pos()), TString(operation) + " expects pairs of literal member names"));
            return {};
        }
        auto source = LiteralMemberName(rule->Head(), operation, ctx);
        auto target = LiteralMemberName(rule->Tail(), operation, ctx);
        if (!source || !target) {
            return {};
        }
        if (force && !type.FindItem(source->Content())) {
            continue;
        }
        renamed.insert(source->Content());
        members.push_back(MakeProjectedMember(input, source, target, ctx));
    }
    for (const auto* field : type.GetItems()) {
        if (!renamed.contains(field->GetName())) {
            auto name = ctx.NewAtom(pos, field->GetName());
            members.push_back(MakeProjectedMember(input, name, name, ctx));
        }
    }
    return ctx.NewCallable(pos, "AsStruct", std::move(members));
}

TExprNode::TPtr ProjectStructMembers(const TExprNode::TPtr& input, const TTypeAnnotationNode& type,
    const TExprNode& fields, TStringBuf projection, TExprContext& ctx)
{
    const auto operation = projection.SubStr(GeneratedPrefix.size());
    if (type.GetKind() != ETypeAnnotationKind::Struct) {
        ctx.AddError(TIssue(ctx.GetPosition(input->Pos()), TString(operation) + " expects a struct"));
        return {};
    }

    const auto pos = fields.Pos();
    const bool rename = projection == RenameMembers || projection == ForceRenameMembers;
    if (!fields.IsCallable({"AsList", "EmptyList", "List"}) || (fields.IsCallable("List") && !fields.ChildrenSize())) {
        ctx.AddError(TIssue(ctx.GetPosition(pos), TString(operation) + " in a generated column expects a literal list of "
            + (rename ? "rename pairs" : "member names")));
        return {};
    }
    const auto items = fields.Children().subspan(fields.IsCallable("List") ? 1U : 0U);
    if (rename) {
        return RenameStructMembers(input, *type.Cast<TStructExprType>(), items, pos, operation, projection == ForceRenameMembers, ctx);
    }

    TExprNode::TListType members;
    members.reserve(items.size());
    for (const auto& field : items) {
        auto name = LiteralMemberName(*field, operation, ctx);
        if (!name) {
            return {};
        }
        members.push_back(projection == ChooseMembers ? MakeProjectedMember(input, name, name, ctx) : std::move(name));
    }
    if (projection == ChooseMembers) {
        return ctx.NewCallable(pos, "AsStruct", std::move(members));
    }
    return ctx.NewCallable(pos, operation, {input, ctx.NewList(pos, std::move(members))});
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
    const bool projection = node.IsCallable() && IsStructProjection(node.Content());
    const bool names = node.IsCallable(StructMembers);
    const bool gather = node.IsCallable(GatherMembers);
    if (!projection && !names && !gather && !node.IsCallable(ListFromTuple)) {
        return std::nullopt;
    }

    if (node.ChildrenSize() != (projection ? 2 : 1) || !node.Head().GetTypeAnn()) {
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
        if (projection) {
            return ProjectStructMembers(value, type, node.Tail(), node.Content(), ctx);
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

} // namespace NYql
