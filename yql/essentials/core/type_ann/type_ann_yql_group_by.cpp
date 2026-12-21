#include "type_ann_yql_group_by.h"

#include "type_ann_yql.h"

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_opt_utils.h>

#include <util/generic/hash_set.h>
#include <util/string/builder.h>
#include <util/string/cast.h>

namespace NYql::NTypeAnnImpl {

namespace {

template <class TRewrite> // A shared expression can appear both inside and outside an aggregate.
TExprNode::TPtr RewriteGroupAliasUses(const TExprNode& options, TRewrite rewrite, TExprContext& ctx) {
    std::array<std::array<TNodeMap<TExprNode::TPtr>, 2>, 2> visited;
    const bool groupByExprBeforeWhere = HasSetting(options, "group_by_expr_before_where");

    bool inSort = false;
    const auto visit = [&](auto&& self, const TExprNode::TPtr& node, bool beforeAggregation) -> TExprNode::TPtr {
        // EvaluateCode can embed a PgSelect inside a YQL expression.
        if (node->IsCallable({"YqlSelect", "PgSelect"})) {
            return node;
        }

        beforeAggregation |= node->IsCallable("YqlAgg");
        auto& cache = visited[inSort][beforeAggregation];
        if (auto it = cache.find(node.Get()); it != cache.end()) {
            return it->second;
        }

        TExprNode::TPtr result = node;
        if (node->IsCallable({"YqlSubLink", "PgSubLink"})) {
            // Only the test lambda reads the outer row in either dialect.
            const auto& test = node->ChildPtr(3);
            auto rewritten = self(self, test, beforeAggregation);
            if (rewritten != test) {
                result = ctx.ChangeChild(*node, 3, std::move(rewritten));
            }
        } else {
            result = rewrite(node, beforeAggregation, inSort);

            if (result == node && !node->IsCallable("YqlGroupAliasRef")) {
                TExprNode::TListType children;
                for (ui32 i = 0; i < node->ChildrenSize(); ++i) {
                    auto child = self(self, node->ChildPtr(i), beforeAggregation);
                    if (child != node->ChildPtr(i)) {
                        if (children.empty()) {
                            children = node->ChildrenList();
                        }

                        children[i] = std::move(child);
                    }
                }

                if (!children.empty()) {
                    result = ctx.ChangeChildren(*node, std::move(children));
                }
            }
        }

        cache.emplace(node.Get(), result);
        return result;
    };

    auto rewritten = options.ChildrenList();
    bool changed = false;
    for (auto& option : rewritten) {
        if (!option->IsList() || option->ChildrenSize() != 2 || !option->Head().IsAtom()) {
            continue;
        }

        const auto name = option->Head().Content();
        inSort = (name == "sort");
        const bool inWhere = ((name == "where") && groupByExprBeforeWhere);
        if (inWhere || name == "result" || name == "having" || name == "window" || inSort) {
            auto value = visit(visit, option->TailPtr(), inWhere);
            if (value != option->TailPtr()) {
                option = ctx.ChangeChild(*option, 1, std::move(value));
                changed = true;
            }
        }
    }

    return changed ? ctx.ChangeChildren(options, std::move(rewritten)) : nullptr;
}

} // namespace

bool HasGroupByAlias(const TExprNode& group) {
    return group.ChildrenSize() == 3;
}

bool HasAnyGroupByAlias(const TExprNode& groups) {
    // Normalization places named keys after all unnamed keys.
    return groups.ChildrenSize() && HasGroupByAlias(groups.Tail());
}

bool ReadSqlGroupingKeys(const TExprNode& group, TSqlGroupingKeys& keys, TExprContext& ctx) {
    const auto& body = group.Child(1)->TailPtr();
    auto* aliases = HasGroupByAlias(group) ? group.Child(2) : nullptr;

    if (!body->IsCallable({"YqlGroupingSet", "PgGroupingSet"})) {
        if (aliases && !EnsureAtom(*aliases, ctx)) {
            return false;
        }

        keys.push_back({{.Expression = body, .Alias = aliases}});
        return true;
    }

    if (aliases && !body->IsCallable("YqlGroupingSet")) {
        ctx.AddError(TIssue(ctx.GetPosition(body->Pos()), "GROUP BY alias metadata requires YqlGroupingSet"));
        return false;
    }

    if (!EnsureMinArgsCount(*body, 2, ctx) || !EnsureAtom(body->Head(), ctx)) {
        return false;
    }

    const auto kind = body->Head().Content();
    const bool expand = ((kind == "rollup") || (kind == "cube"));
    if (aliases) {
        if (!EnsureTupleSize(*aliases, body->ChildrenSize(), ctx) || !EnsureAtom(aliases->Head(), ctx)) {
            return false;
        }

        if (aliases->Head().Content() != kind || !(expand || kind == "sets")) {
            ctx.AddError(TIssue(ctx.GetPosition(aliases->Head().Pos()), "GROUP BY alias kind must match the grouping set kind"));
            return false;
        }
    }

    for (ui32 i = 1; i < body->ChildrenSize(); ++i) {
        auto& set = *body->Child(i);
        auto* labels = aliases ? aliases->Child(i) : nullptr;
        if (!EnsureTuple(set, ctx) || (labels && !EnsureTupleSize(*labels, set.ChildrenSize(), ctx))) {
            return false;
        }

        if (!expand) {
            keys.emplace_back();
        }

        for (ui32 j = 0; j < set.ChildrenSize(); ++j) {
            const auto& expr = set.ChildPtr(j);
            auto* label = labels ? labels->Child(j) : nullptr;
            if (expand) {
                keys.emplace_back();
            }

            auto& component = keys.back();
            if (expand && expr->IsList()) {
                if (label && !EnsureTupleSize(*label, expr->ChildrenSize(), ctx)) {
                    return false;
                }

                for (ui32 k = 0; k < expr->ChildrenSize(); ++k) {
                    auto* name = label ? label->Child(k) : nullptr;
                    if (name && !EnsureAtom(*name, ctx)) {
                        return false;
                    }

                    component.push_back({.Expression = expr->ChildPtr(k), .Alias = name});
                }
            } else {
                if (label && !EnsureAtom(*label, ctx)) {
                    return false;
                }

                component.push_back({.Expression = expr, .Alias = label});
            }
        }
    }

    return true;
}

TMaybe<IGraphTransformer::TStatus> CollectYqlGroupAliases(
    const TExprNode::TPtr& input, THashSet<TStringBuf>& aliases, TExprContext& ctx) {
    const auto groupBy = GetSetting(input->Head(), "group_by");
    if (!groupBy || groupBy->ChildrenSize() != 2 || !groupBy->Tail().IsList()) {
        return Nothing();
    }

    for (const auto& group : groupBy->Tail().Children()) {
        if (!group->IsCallable("YqlGroup") || !HasGroupByAlias(*group)) {
            continue;
        }

        if (group->GetTypeAnn() && group->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(group->GetTypeAnn());
            return IGraphTransformer::TStatus::Ok;
        }

        TSqlGroupingKeys keys;
        if (!ReadSqlGroupingKeys(*group, keys, ctx)) {
            return IGraphTransformer::TStatus::Error;
        }

        for (const auto& component : keys) {
            for (const auto& key : component) {
                const auto& alias = *key.Alias;
                if (!alias.Content().empty() && !aliases.emplace(alias.Content()).second) {
                    ctx.AddError(TIssue(ctx.GetPosition(alias.Pos()), TStringBuilder() << "Duplicate GROUP BY alias: " << alias.Content()));
                    return IGraphTransformer::TStatus::Error;
                }
            }
        }
    }

    return Nothing();
}

TMaybe<TGroupedColumns> CollectYqlGroupedColumns(const TExprNode& groups, const TInputs& inputs, TExprContext& ctx) {
    TGroupedColumns result;
    ui32 anonymous = 0;
    for (const auto& group : groups.Children()) {
        if (!group->IsCallable("YqlGroup")) {
            ctx.AddError(TIssue(ctx.GetPosition(group->Pos()), "Expected YqlGroup"));
            return Nothing();
        }
        TSqlGroupingKeys keys;
        if (!ReadSqlGroupingKeys(*group, keys, ctx)) {
            return Nothing();
        }
        result.HasGroupingSets |= group->Child(1)->Tail().IsCallable("YqlGroupingSet");
        for (const auto& component : keys) {
            for (const auto& key : component) {
                if (key.Alias && key.Alias->Content()) {
                    const auto name = key.Alias->Content();
                    const auto ref = ctx.Builder(key.Alias->Pos())
                        .Callable("YqlGroupAliasRef")
                            .Atom(0, name)
                        .Seal()
                        .Build();
                    if (!result.Columns.emplace(std::make_pair(TString(name), TString{}), ref).second) {
                        ctx.AddError(TIssue(ctx.GetPosition(key.Alias->Pos()), TStringBuilder() << "Duplicate GROUP BY alias: " << name));
                        return Nothing();
                    }
                } else if (key.Expression->IsCallable({"YqlColumnRef", "YqlColumnRefOrType"}) && key.Expression->ChildrenSize() && key.Expression->Tail().IsAtom()) {
                    const auto source = key.Expression->ChildrenSize() == 2 ? key.Expression->Head().Content()
                        : ResolveUnqualifiedColumnSource(*key.Expression, inputs);
                    result.Columns.emplace(std::make_pair(TString(key.Expression->Tail().Content()), TString(source)), key.Expression);
                } else {
                    const auto name = "group" + ToString(anonymous++);
                    if (!result.Columns.emplace(std::make_pair(name, TString{}), key.Expression).second) {
                        ctx.AddError(TIssue(ctx.GetPosition(key.Expression->Pos()), TStringBuilder() << "Duplicate GROUP BY alias: " << name));
                        return Nothing();
                    }
                }
            }
        }
    }

    return result;
}

bool ValidateWhereGroupAliases(const TExprNode::TPtr& where, const THashSet<TStringBuf>& groupAliases,
                              const TInputs& inputs, const THashSet<TString>& sourceAliases, TExprContext& ctx) {
    // JOIN input members are source-qualified, so an unqualified GROUP BY alias
    // does not overwrite them when grouping expressions precede WHERE.
    if (inputs.size() > 1) {
        return true;
    }

    bool valid = true;
    VisitExpr(where, [&](const TExprNode::TPtr& node) {
        if (!valid || node->IsCallable({"YqlSelect", "PgSelect"})) {
            return false;
        }

        const auto ref = node->IsCallable("YqlColumnOrAccess") ? BuildYqlColumnOrAccessRef(node, sourceAliases, ctx)
            : node->IsCallable("YqlColumnRefOrDefault") ? ctx.NewCallable(node->Pos(), "YqlColumnRef", {node->TailPtr()})
            : node;
        if (!ref) {
            valid = false;
            return false;
        }

        if (ref->IsCallable({"YqlColumnRef", "YqlColumnRefOrType"}) && ref->ChildrenSize() == 1 &&
            groupAliases.contains(ref->Tail().Content()) && MatchesCurrentInputColumn(*ref, inputs)) {
            ctx.AddError(TIssue(ctx.GetPosition(ref->Pos()), TStringBuilder()
                << "Column " << ref->Tail().Content() << " in WHERE also names a GROUP BY alias"));
            valid = false;
        }

        return valid;
    });
    return valid;
}

TExprNode::TPtr ResolveYqlGroupAliases(const TExprNode& options, const THashSet<TStringBuf>& aliases, TStringBuf sourceAlias, const THashSet<TString>& sourceAliases, TExprContext& ctx) {
    return RewriteGroupAliasUses(options, [&](const TExprNode::TPtr& node, bool, bool inSort) {
        if (!inSort && node->IsCallable("YqlColumnOrAccess") && node->ChildrenSize() >= 4 && node->Head().IsCallable("Void")) {
            const auto& base = node->ChildrenSize() == 5 ? node->ChildPtr(4) : node->ChildPtr(1);
            if (base->IsAtom() && aliases.contains(base->Content()) &&
                node->Child(1)->IsAtom() && !sourceAliases.contains(TString(node->Child(1)->Content()))) {
                return ctx.Builder(node->Pos())
                    .Callable("SqlAccess")
                        .Atom(0, "struct")
                        .Callable(1, base->Pos(), "YqlGroupAliasRef")
                            .Add(0, base)
                        .Seal()
                        .Add(2, node->ChildPtr(2))
                        .Add(3, node->ChildPtr(3))
                    .Seal()
                    .Build();
            }
        }

        if (!node->IsCallable({"YqlColumnRef", "YqlColumnRefOrType", "YqlColumnRefOrDefault"}) ||
            !node->ChildrenSize() || !node->Tail().IsAtom()) {
            return node;
        }

        const bool qualified = node->ChildrenSize() == 2 && !node->IsCallable("YqlColumnRefOrDefault") &&
            sourceAlias && node->Head().IsAtom() && node->Head().Content() == sourceAlias;
        const ui32 arity = node->IsCallable("YqlColumnRefOrDefault") ? 2 : 1;
        if ((!qualified && node->ChildrenSize() != arity) || !aliases.contains(node->Tail().Content())) {
            return node;
        }

        if (inSort) {
            // A single source qualifier in ORDER BY still names the projected key.
            return qualified ? ctx.ChangeChildren(*node, {node->TailPtr()}) : node;
        }
        return ctx.NewCallable(node->Pos(), "YqlGroupAliasRef", {node->TailPtr()});
    }, ctx);
}

bool AnnotateYqlGroupAliasRefs(TExprNode::TPtr& settings, const TExprNode& groupSets,
                               const THashMap<TString, ui32>& aliasIndices, TArrayRef<const TExprNode*> keyRoots, TExprContext& ctx) {
    if (aliasIndices.empty()) {
        return true;
    }

    const auto types = InferYqlGroupRefTypes(keyRoots, groupSets, ctx);

    bool hasError = false;
    auto resolved = RewriteGroupAliasUses(*settings, [&](const TExprNode::TPtr& node, bool beforeAggregation, bool) {
        if (node->IsCallable("YqlAgg") && node->ChildrenSize() == 4 && HasSetting(*node->Child(1), "distinct")) {
            const auto& argument = node->Tail();
            const auto& key = argument.IsCallable("PersistableRepr") ? argument.Head() : argument;
            if (key.IsCallable("YqlGroupAliasRef")) {
                ctx.AddError(TIssue(ctx.GetPosition(key.Pos()), TStringBuilder() << "Unable to use DISTINCT by grouping column: " << key.Head().Content()));
                hasError = true;
            }
        }
        if (!node->IsCallable("YqlGroupAliasRef")) {
            return node;
        }

        const auto* index = aliasIndices.FindPtr(node->Head().Content());
        if (!index) {
            ctx.AddError(TIssue(ctx.GetPosition(node->Pos()), TStringBuilder() << "Unknown GROUP BY alias: " << node->Head().Content()));
            hasError = true;
            return node;
        }

        // WHERE and aggregate arguments read the materialized key on each input row.
        // The grouped value is nullable when a grouping set omits it.
        const auto* key = keyRoots[*index];
        auto type = beforeAggregation ? ExpandType(node->Pos(), *key->GetTypeAnn(), ctx) : types[*index];
        return ctx.Builder(node->Pos())
            .Callable("YqlGroupAliasRef")
                .Add(0, node->HeadPtr())
                .Add(1, std::move(type))
                .Atom(2, ToString(*index))
            .Seal()
            .Build();
    }, ctx);

    if (hasError) {
        return false;
    }

    if (resolved) {
        settings = std::move(resolved);
    }

    return true;
}

TExprNode::TPtr BindYqlGroupAliasRef(const TExprNode& node, const TExprNode::TPtr& row, TExprContext& ctx) {
    if (node.ChildrenSize() < 3) {
        ctx.AddError(TIssue(ctx.GetPosition(node.Pos()), "Unresolved GROUP BY alias"));
        return nullptr;
    }

    auto children = node.ChildrenList();
    children[0] = row;
    return ctx.NewCallable(node.Pos(), "YqlGroupRef", std::move(children));
}

IGraphTransformer::TStatus YqlGroupAliasRefWrapper(const TExprNode::TPtr& input, TExprNode::TPtr& output, TContext& ctx) {
    Y_UNUSED(output);

    // Before normalization only the name is known. Afterwards the marker
    // carries the group reference children until its lambda receives a row.
    const bool bound = (input->ChildrenSize() != 1);
    if (bound && !EnsureArgsCount(*input, 3, ctx.Expr)) {
        return IGraphTransformer::TStatus::Error;
    }

    for (const auto& child : input->Children()) {
        if (child->GetTypeAnn() && child->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Universal) {
            input->SetTypeAnn(child->GetTypeAnn());
            return IGraphTransformer::TStatus::Ok;
        }
    }

    if (!EnsureAtom(input->Head(), ctx.Expr) ||
        (bound && (!EnsureType(*input->Child(1), ctx.Expr) || !EnsureAtom(*input->Child(2), ctx.Expr)))) {
        return IGraphTransformer::TStatus::Error;
    }

    input->SetTypeAnn(ctx.Expr.MakeType<TUnitExprType>());
    return IGraphTransformer::TStatus::Ok;
}

} // namespace NYql::NTypeAnnImpl
