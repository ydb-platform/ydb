#include "yql_co_sqlselect.h"

#include "yql_co_yqlselect.h"

#include <yql/essentials/core/type_ann/type_ann_impl.h>
#include <yql/essentials/core/type_ann/type_ann_pg.h>
#include <yql/essentials/core/type_ann/type_ann_sql.h>
#include <yql/essentials/core/type_ann/type_ann_yql.h>
#include <yql/essentials/core/type_ann/type_ann_yql_flatten.h>
#include <yql/essentials/core/type_ann/type_ann_yql_group_by.h>

#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/core/yql_join.h>
#include <yql/essentials/core/yql_module_helpers.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_sqlselect.h>
#include <yql/essentials/core/yql_window_features.h>

#include <library/cpp/iterator/zip.h>

#include <utility>

namespace NYql {

namespace {

THashMap<TString, TString> BuildSortKeyRenames(const TStructExprType& projectionType, const TExprNode::TPtr& extraSortKeys,
                                               const TVector<TString>& extraColumns) {
    THashMap<TString, TString> renames;
    if (!extraSortKeys) {
        return renames;
    }
    THashSet<TString> usedNames(extraColumns.begin(), extraColumns.end());
    for (const auto* field : projectionType.GetItems()) {
        usedNames.emplace(field->GetName());
    }
    for (const auto& key : extraSortKeys->Tail().Children()) {
        if (projectionType.FindItem(key->Content())) {
            renames.emplace(key->Content(), NTypeAnnImpl::AllocateSqlColumnName(0, usedNames));
        }
    }
    return renames;
}

TExprNode::TPtr RenameSortGroupRefs(const TExprNode::TPtr& root, const THashMap<TString, TString>& renames, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replacements;
    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            // Only the test expression reads the outer sort row; the query has its own grouping keys.
            if (!node->Child(3)->IsCallable("Void")) {
                replacements[node.Get()] = ctx.ChangeChild(*node, 3, RenameSortGroupRefs(node->ChildPtr(3), renames, ctx));
            }
            return false;
        }
        if (node->IsCallable({"PgGroupRef", "YqlGroupRef"})) {
            const TString name = node->ChildrenSize() == 3 ? "_yql_agg_key_" + ToString(node->Tail().Content()) : TString(node->Tail().Content());
            if (const auto* renamed = renames.FindPtr(name)) {
                auto children = node->ChildrenList();
                children.resize(4);
                children[3] = ctx.NewAtom(node->Pos(), *renamed);
                replacements[node.Get()] = ctx.ChangeChildren(*node, std::move(children));
            }
            return false;
        }
        return true;
    });
    return ctx.ReplaceNodes(TExprNode::TPtr(root), replacements);
}

TExprNode::TPtr BuildSqlSourceRenameLambda(
    TPositionHandle pos,
    const TColumnOrder& sourceOrder,
    const TExprNode::TListType& targetNames,
    TExprContext& ctx)
{
    YQL_ENSURE(sourceOrder.Size() == targetNames.size());
    // clang-format off
    return ctx.Builder(pos)
        .Lambda()
            .Param("item")
            .Callable("AsStruct")
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    for (ui32 i = 0; i < targetNames.size(); ++i) {
                        parent.List(i)
                            .Add(0, targetNames[i])
                            .Callable(1, "Member")
                                .Arg(0, "item")
                                .Atom(1, sourceOrder.at(i).PhysicalName)
                            .Seal()
                        .Seal();
                    }
                    return parent;
                })
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

} // namespace

TExprNode::TPtr WrapWithNonNegativeCheck(TPositionHandle pos, const TExprNode::TPtr& value, TExprContext& ctx, const TString& message) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("Ensure")
            .Add(0, value)
            .Callable(1, "FromPg")
                .Callable(0, "PgOp")
                    .Atom(0, ">=")
                    .Add(1, value)
                    .Callable(2, "PgConst")
                        .Atom(0, "0")
                        .Callable(1, "PgType")
                            .Atom(0, "int8")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
            .Callable(2, "String")
                .Atom(0, message)
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildArrayAggTraits(TExprContext& ctx, TPositionHandle pos, const TExprNode::TPtr& typeNode) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("AggApply")
            .Atom(0, "pg_array_agg")
            .Callable(1, "ListItemType")
                .Add(0, typeNode)
            .Seal()
            .Lambda(2)
                .Param("row")
                .Callable("SingleMember")
                    .Callable(0, "RemoveSystemMembers")
                        .Arg(0, "row")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TNodeMap<ui32> GatherSubLinks(const TExprNode::TPtr& root) {
    TNodeMap<ui32> subLinks;

    VisitExpr(root, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            subLinks[node.Get()] = subLinks.size();
            return false;
        }

        return true;
    });

    return subLinks;
}

std::tuple<TNodeMap<ui32>, THashMap<ui32, const TExprNode*>>
GatherSubLinksWithOriginal(
    const TExprNode::TPtr& root,
    const TExprNode::TPtr& originalRoot)
{
    TNodeMap<ui32> subLinks = GatherSubLinks(root);

    THashMap<ui32, const TExprNode*> originalSubLinks;
    originalSubLinks.reserve(subLinks.size());
    for (const auto& [originalNode, id] : GatherSubLinks(originalRoot)) {
        originalSubLinks[id] = originalNode;
    }

    return {std::move(subLinks), std::move(originalSubLinks)};
}

TExprNode::TPtr AsFilterPredicate(TPositionHandle pos, const TExprNode::TPtr& expr, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("Coalesce")
            .Callable(0, "FromPg")
                .Add(0, expr)
            .Seal()
            .Callable(1, "Bool")
                .Atom(0, "0")
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

std::pair<TExprNode::TPtr, TExprNode::TPtr> SplitByPredicate(TPositionHandle pos, const TExprNode::TPtr& input,
    const TExprNode::TPtr& predicate, const TExprNode::TPtr& args, TExprContext& ctx) {
    auto coalescedPredicate = AsFilterPredicate(pos, predicate, ctx);
    auto inversePredicate = ctx.NewCallable(pos, "Not", { coalescedPredicate });
    // clang-format off
    auto lambda = ctx.Builder(pos)
        .Lambda()
            .Param("row")
            .ApplyPartial(args, coalescedPredicate)
                .With(0, "row")
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    auto inverseLambda = ctx.Builder(pos)
        .Lambda()
            .Param("row")
            .ApplyPartial(args, inversePredicate)
                .With(0, "row")
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    return {
        ctx.NewCallable(pos, "OrderedFilter", { input, lambda }),
        ctx.NewCallable(pos, "OrderedFilter", { input, inverseLambda })
    };
}

THashSet<TString> NullableCorrelationColumns(const TExprNode& extTypes) {
    THashSet<TString> columns;
    for (const auto& input : extTypes.Tail().Children()) {
        const auto* type = input->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
        for (const auto* item : type->GetItems()) {
            if (item->GetItemType()->HasOptionalOrNull()) {
                columns.insert(NTypeAnnImpl::MakeAliasedColumn(input->Head().Content(), item->GetName()));
            }
        }
    }
    return columns;
}

TExprNode::TPtr AddCorrelationKeys(const TExprNode::TPtr& list, const TExprNode& columns, TStringBuf prefix,
                                   const THashSet<TString>& nullableColumns, TExprContext& ctx) {
    if (nullableColumns.empty()) {
        return list;
    }
    // Correlation joins restore groups, so NULL keys must match each other.
    auto row = ctx.NewArgument(list->Pos(), "row");
    auto result = row;
    for (ui32 index = 0; index < columns.ChildrenSize(); ++index) {
        if (!nullableColumns.contains(columns.Child(index)->Content())) {
            continue;
        }
        // clang-format off
        result = ctx.Builder(list->Pos())
            .Callable("AddMember")
                .Add(0, result)
                .Atom(1, "_yql_correlation_key_" + ToString(index))
                .Callable(2, "StablePickle")
                    .Callable(0, "Member")
                        .Add(0, row)
                        .Atom(1, TString(prefix) + columns.Child(index)->Content())
                    .Seal()
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    }
    return ctx.NewCallable(list->Pos(), "OrderedMap", {list,
                                                       ctx.NewLambda(list->Pos(), ctx.NewArguments(list->Pos(), {row}), std::move(result))});
}

TExprNode::TPtr JoinColumns(TPositionHandle pos, const TExprNode::TPtr& list1, const TExprNode::TPtr& list2,
                            TExprNode::TPtr leftJoinColumns, TMaybe<ui32> subLinkId, TExprContext& ctx,
                            const THashSet<TString>& nullableColumns = {}, const TString& leftPrefix = {}) {
    const auto left = leftJoinColumns ? AddCorrelationKeys(list1, *leftJoinColumns, leftPrefix, nullableColumns, ctx) : list1;
    const TString rightPrefix = subLinkId ? "_yql_join_sublink_" + ToString(*subLinkId) + "_" : TString();
    const auto right = leftJoinColumns ? AddCorrelationKeys(list2, *leftJoinColumns, rightPrefix, nullableColumns, ctx) : list2;
    // clang-format off
    auto join = ctx.Builder(pos)
        .Callable("EquiJoin")
            .List(0)
                .Add(0, left)
                .Atom(1, "a")
            .Seal()
            .List(1)
                .Add(0, right)
                .Atom(1, "b")
            .Seal()
            .List(2)
                .Atom(0, leftJoinColumns ? "Left" : "Cross")
                .Atom(1, "a")
                .Atom(2, "b")
                .List(3)
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                     // clang-format on
                     if (leftJoinColumns) {
                         for (ui32 i = 0; i < leftJoinColumns->ChildrenSize(); ++i) {
                             parent.Atom(2 * i, "a");
                             parent.Atom(2 * i + 1, nullableColumns.contains(leftJoinColumns->Child(i)->Content())
                                                        ? "_yql_correlation_key_" + ToString(i)
                                                        : leftPrefix + leftJoinColumns->Child(i)->Content());
                         }
                     }

                     return parent;
                     // clang-format off
                    })
                .Seal()
                .List(4)
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                     // clang-format on
                     if (leftJoinColumns) {
                         for (ui32 i = 0; i < leftJoinColumns->ChildrenSize(); ++i) {
                             parent.Atom(2 * i, "b");
                             // clang-format off
                                parent.Atom(2 * i + 1, nullableColumns.contains(leftJoinColumns->Child(i)->Content())
                                    ? "_yql_correlation_key_" + ToString(i)
                                    : rightPrefix + leftJoinColumns->Child(i)->Content());
                             // clang-format on
                         }
                     }

                     return parent;
                     // clang-format off
                    })
                .Seal()
                .List(5)
                .Seal()
            .Seal()
            .List(3)
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                     // clang-format on
                     if (leftJoinColumns) {
                         ui32 optionIndex = 0;
                         for (ui32 i = 0; i < leftJoinColumns->ChildrenSize(); ++i) {
                             // clang-format off
                            parent.List(optionIndex++)
                                .Atom(0, "rename")
                                .Atom(1, TString("b.") + (subLinkId ? (TString("_yql_join_sublink_") + ToString(*subLinkId) +
                                    "_") : "") + leftJoinColumns->Child(i)->Content())
                                .Atom(2, "")
                                .Seal();
                             // clang-format on
                             if (!nullableColumns.contains(leftJoinColumns->Child(i)->Content())) {
                                 continue;
                             }
                             // clang-format off
                            parent.List(optionIndex++)
                                .Atom(0, "rename")
                                .Atom(1, "a._yql_correlation_key_" + ToString(i))
                                .Atom(2, "")
                                .Seal();
                            parent.List(optionIndex++)
                                .Atom(0, "rename")
                                .Atom(1, "b._yql_correlation_key_" + ToString(i))
                                .Atom(2, "")
                                .Seal();
                             // clang-format on
                         }
                     }

                     return parent;
                     // clang-format off
                })
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    return ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, join)
            .Lambda(1)
                .Param("row")
                .Callable("DivePrefixMembers")
                    .Arg(0, "row")
                    .List(1)
                        .Atom(0, "a.")
                        .Atom(1, "b.")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

using TAggregationMap = TNodeMap<std::pair<ui32, bool>>; // uid + sublink test expression
using TAggs = TVector<std::pair<TExprNode::TPtr, TExprNode::TPtr>>;

void RewriteAggs(TExprNode::TPtr& lambda, const TAggregationMap& aggId, TExprContext& ctx, TOptimizeContext& optCtx, bool testExpr);

void RewriteAggsPartial(TExprNode::TPtr& root, const TExprNode::TPtr& arg, const TAggregationMap& aggId, TExprContext& ctx, TOptimizeContext& optCtx, bool testExpr) {
    auto subLinks = GatherSubLinks(root);
    auto status = OptimizeExpr(root, root, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
        auto subIt = subLinks.find(node.Get());
        if (subIt != subLinks.end()) {
            if (!node->Child(3)->IsCallable("Void")) {
                auto lambda = node->ChildPtr(3);
                RewriteAggs(lambda, aggId, ctx, optCtx, /*testExpr=*/true);
                return ctx.ChangeChild(*node, 3, std::move(lambda));
            }
        }

        auto it = aggId.find(node.Get());
        if (it != aggId.end() && it->second.second == testExpr) {
            // clang-format off
            auto ret = ctx.Builder(node->Pos())
                .Callable("Member")
                    .Add(0, arg)
                    .Atom(1, "_yql_agg_" + ToString(it->second.first))
                .Seal()
                .Build();
            // clang-format on

            if (node->IsCallable("YqlAgg")) {
                // The result type slot is retained from the original typed tree.
                const auto* resultType = node->Child(2)->GetTypeAnn()->Cast<TTypeExprType>()->GetType();
                // Grouping by correlation keys can make a scalar aggregate's result non-optional.
                return ctx.WrapByCallableIf(resultType->IsOptionalOrNull(), "AsOptional", std::move(ret));
            }
            return ret;
        }

        return node;
    }, ctx, TOptimizeExprSettings(optCtx.Types));

    YQL_ENSURE(status.Level != IGraphTransformer::TStatus::Error);
}

void RewriteAggs(TExprNode::TPtr& lambda, const TAggregationMap& aggId, TExprContext& ctx, TOptimizeContext& optCtx, bool testExpr) {
    RewriteAggsPartial(lambda, lambda->Head().HeadPtr(), aggId, ctx, optCtx, testExpr);
};

TExprNode::TPtr WrapSubLinkPredicateResult(const TExprNode& originalNode, TExprNode::TPtr result, TExprContext& ctx, bool correlated = false) {
    if (originalNode.IsCallable("PgSubLink")) {
        return ctx.NewCallable(originalNode.Pos(), "ToPg", {std::move(result)});
    }
    if (correlated && originalNode.ChildrenSize() == 6) {
        if (const auto setting = GetSetting(*originalNode.Child(5), "unknownResultIfCorrelated")) {
            // clang-format off
            auto fallback = ctx.Builder(originalNode.Pos())
                .Callable("Bool")
                    .Atom(0, setting->Tail().Content())
                .Seal()
                .Build();
            // clang-format on
            fallback = ctx.WrapByCallableIf(originalNode.GetTypeAnn()->IsOptionalOrNull(), "AsOptional", std::move(fallback));
            return ctx.NewCallable(originalNode.Pos(), "Coalesce", {std::move(result), std::move(fallback)});
        }
    }
    if (originalNode.GetTypeAnn()->GetKind() == ETypeAnnotationKind::Data &&
        (!NTypeAnnImpl::IsYqlInSubLink(originalNode) || originalNode.Child(3)->Tail().IsCallable({"JoinEquals", "OptAggrEquals"}))) {
        // Join-based evaluation can make a non-nullable predicate optional.
        // clang-format off
        return ctx.Builder(originalNode.Pos())
            .Callable("Coalesce")
                .Add(0, result)
                .Callable(1, "Bool")
                    .Atom(0, originalNode.Head().Content() == "all" ? "true" : "false")
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    }
    return result;
}

TExprNode::TPtr MapSubLinkValues(const TExprNode::TPtr& select, const TExprNode& testLambda,
                                 const TExprNode::TPtr& originalArg, TExprContext& ctx) {
    const auto value = testLambda.Tail().TailPtr();
    if (value == testLambda.Head().ChildPtr(1)) {
        return select;
    }
    // clang-format off
    return ctx.Builder(select->Pos())
        .Callable("OrderedMap")
            .Add(0, select)
            .Lambda(1)
                .Param("row")
                .Callable("AsStruct")
                    .List(0)
                        .Atom(0, "_yql_in_value")
                        .ApplyPartial(1, testLambda.HeadPtr(), value)
                            .With(0, originalArg)
                            .With(1)
                                .Callable("SingleMember").Arg(0, "row").Seal()
                            .Done()
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
        .Seal().Build();
    // clang-format on
}

std::pair<TExprNode::TPtr, TExprNode::TPtr> RewriteSubLinksPartial(
    TPositionHandle pos,
    const TExprNode::TPtr& list,
    const TExprNode::TPtr& root,
    const TExprNode::TPtr& originalArg,
    const TNodeMap<ui32>& subLinks,
    const THashMap<ui32, const TExprNode*>& originalSubLinks,
    const TVector<TString>& inputAliases,
    const TSubLinkInputs& cleanedInputs,
    TExprContext& ctx,
    TOptimizeContext& optCtx,
    bool isYql,
    const TString& leftPrefix,
    TVector<TString>* sublinkColumns)
{
    auto newRoot = root;
    auto newList = list;
    TNodeOnNodeOwnedMap deepClones;
    auto status = OptimizeExpr(newRoot, newRoot, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
        auto it = subLinks.find(node.Get());
        if (it != subLinks.end()) {
            auto linkType = node->Head().Content();
            auto testLambda = node->ChildPtr(3);
            auto extColumns = NTypeAnnImpl::ExtractExternalColumns(*node->Child(4));

            const auto subLinkId = it->second;
            const auto* originalNode = originalSubLinks.at(subLinkId);

            if (extColumns.empty()) {
                auto select = ExpandSqlSelectSublink(
                    node->ChildPtr(4), originalNode->ChildPtr(4),
                    ctx, optCtx, subLinkId,
                    cleanedInputs, inputAliases);

                if (linkType == "exists") {
                    // clang-format off
                    TExprNode::TPtr result = ctx.Builder(node->Pos())
                        .Callable(">")
                            .Callable(0, "Length")
                                .Callable(0, "Take")
                                    .Add(0, select)
                                    .Callable(1, "Uint64")
                                        .Atom(0, "1")
                                    .Seal()
                                .Seal()
                            .Seal()
                            .Callable(1, "Uint64")
                                .Atom(0, "0")
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on

                    return ctx.WrapByCallableIf(!isYql, "ToPg", std::move(result));
                } else if (linkType == "expr") {
                    // clang-format off
                    auto take2 = ctx.Builder(node->Pos())
                        .Callable("Take")
                            .Add(0, select)
                            .Callable(1, "Uint64")
                                .Atom(0, "2")
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on

                    // clang-format off
                    return ctx.Builder(node->Pos())
                        .Callable("Ensure")
                            .Callable(0, "SingleMember")
                                .Callable(0, "ToOptional")
                                    .Add(0, take2)
                                .Seal()
                            .Seal()
                            .Callable(1, "<=")
                                .Callable(0, "Length")
                                    .Add(0, take2)
                                .Seal()
                                .Callable(1, "Uint64")
                                    .Atom(0, "1")
                                .Seal()
                            .Seal()
                            .Callable(2, "String")
                                .Atom(0, "More than one row returned by a subquery used as an expression")
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on
                } else if (linkType == "array") {
                    auto typeNode = ctx.NewCallable(node->Pos(), "TypeOf", { select });
                    auto aggTraits = BuildArrayAggTraits(ctx, node->Pos(), typeNode);
                    // clang-format off
                    auto aggregate = ctx.Builder(node->Pos())
                        .Callable("Aggregate")
                            .Add(0, select)
                            .List(1)
                            .Seal()
                            .List(2)
                                .List(0)
                                    .Atom(0, "a")
                                    .Add(1, aggTraits)
                                .Seal()
                            .Seal()
                            .List(3)
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on

                    // clang-format off
                    return ctx.Builder(node->Pos())
                        .Callable("SingleMember")
                            .Callable(0, "ToOptional")
                                .Add(0, aggregate)
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on
                } else if (linkType == "any" || linkType == "all") {
                    if (isYql && NTypeAnnImpl::IsYqlInSubLink(*originalNode)) {
                        select = MapSubLinkValues(select, *testLambda, originalArg, ctx);
                        auto value = ctx.ReplaceNodes(testLambda->Tail().ChildPtr(0), {{testLambda->Head().Child(0), originalArg}});
                        auto options = node->ChildrenSize() == 6 ? node->ChildPtr(5) : ctx.NewList(node->Pos(), {});
                        options = RemoveSetting(*options, "unknownResultIfCorrelated", ctx);
                        if (HasSetting(*options, "ansiIn")) {
                            options = RemoveSetting(*options, "ansiIn", ctx);
                            options = AddSetting(*options, node->Pos(), "ansi", nullptr, ctx);
                        } else if (HasSetting(*options, "warnNoAnsiIn")) {
                            options = RemoveSetting(*options, "warnNoAnsiIn", ctx);
                            options = AddSetting(*options, node->Pos(), "warnNoAnsi", nullptr, ctx);
                        }
                        options = AddSetting(*options, node->Pos(), "tableSource", nullptr, ctx);

                        // clang-format off
                        auto result = ctx.Builder(node->Pos())
                            .Callable("SqlIn")
                                .Add(0, select)
                                .Add(1, value)
                                .Add(2, options)
                            .Seal()
                            .Build();
                        // clang-format on
                        return WrapSubLinkPredicateResult(*originalNode, std::move(result), ctx);
                    }

                    const bool useInPg = !isYql
                        && testLambda->Tail().IsCallable("PgResolvedOp")
                        && testLambda->Tail().Head().Content() == "="
                        && testLambda->Tail().Child(3) == testLambda->Head().Child(1)
                        && !IsDepended(*testLambda->Tail().Child(2), *testLambda->Head().Child(1));

                    if (useInPg) {
                        auto value = ctx.ReplaceNodes(testLambda->Tail().ChildPtr(2), {
                            {testLambda->Head().Child(0), originalArg},
                        });

                        // clang-format off
                        TExprNode::TPtr result = ctx.Builder(node->Pos())
                            .Callable("SqlIn")
                                .Add(0, select)
                                .Add(1, value)
                                .List(2)
                                    .List(0)
                                        .Atom(0, "ansi", TNodeFlags::Default)
                                    .Seal()
                                    .List(1)
                                        .Atom(0, "tableSource", TNodeFlags::Default)
                                    .Seal()
                                .Seal()
                            .Seal()
                            .Build();
                        // clang-format on

                        return ctx.WrapByCallableIf(!isYql, "ToPg", std::move(result));
                    }

                    auto foldArg = ctx.NewArgument(node->Pos(), "linkRow");
                    auto stateArg = ctx.NewArgument(node->Pos(), "state");
                    auto foldArgs = ctx.NewArguments(node->Pos(), { foldArg, stateArg });
                    // clang-format off
                    auto value = ctx.Builder(node->Pos())
                        .Callable("SingleMember")
                            .Add(0, foldArg)
                        .Seal()
                        .Build();
                    // clang-format on
                    value = ctx.WrapByCallableIf(
                        originalNode->Child(3)->Head().Child(1)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Optional,
                        "AsOptional", std::move(value));

                    auto foldExpr = ctx.ReplaceNodes(testLambda->TailPtr(), {
                        {testLambda->Head().Child(0), originalArg},
                        {testLambda->Head().Child(1), value},
                    });
                    foldExpr = ctx.WrapByCallableIf(isYql, "FromPg", std::move(foldExpr));

                    // clang-format off
                    foldExpr = ctx.Builder(node->Pos())
                        .Callable(isYql ? ((linkType == "all") ? "And" : "Or") : ((linkType == "all") ? "PgAnd" : "PgOr"))
                            .Add(0, foldExpr)
                            .Add(1, stateArg)
                        .Seal()
                        .Build();
                    // clang-format on

                    auto foldLambda = ctx.NewLambda(node->Pos(), std::move(foldArgs), std::move(foldExpr));

                    // clang-format off
                    auto initial = ctx.Builder(node->Pos())
                        .Callable(isYql ? "Bool" : "PgConst")
                            .Atom(0, (linkType == "all") ? "true" : "false")
                            .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                                if (!isYql) {
                                    parent.Callable(1, "PgType").Atom(0, "bool").Seal();
                                }
                                return parent;
                            })
                        .Seal()
                        .Build();
                    // clang-format on
                    initial = ctx.WrapByCallableIf(
                        isYql && originalNode->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Optional,
                        "Just", std::move(initial));
                    // clang-format off
                    return ctx.Builder(node->Pos())
                        .Callable("Fold")
                            .Callable(0, "Collect")
                                .Add(0, select)
                            .Seal()
                            .Add(1, initial)
                            .Add(2, foldLambda)
                        .Seal()
                        .Build();
                    // clang-format on
                }
            } else {
                // clang-format off
                auto fullColList = ctx.Builder(node->Pos())
                    .List()
                        .Do([&](TExprNodeBuilder &parent) -> TExprNodeBuilder & {
                            ui32 i = 0;
                            for (const auto& c : extColumns) {
                                parent.Atom(i++, c.first);
                            }

                            return parent;
                        })
                    .Seal()
                    .Build();
                // clang-format on

                auto select = ExpandSqlSelectSublink(
                    node->ChildPtr(4), originalNode->ChildPtr(4),
                    ctx, optCtx, subLinkId,
                    cleanedInputs, inputAliases);

                auto exportsPtr = optCtx.Types->Modules->GetModule("/lib/yql/aggregate.yqls");
                YQL_ENSURE(exportsPtr);
                const auto& exports = exportsPtr->Symbols();

                // clang-format off
                auto selectTypeNode = ctx.Builder(node->Pos())
                    .Callable("TypeOf")
                        .Add(0, select)
                    .Seal()
                    .Build();
                // clang-format on

                TExprNode::TPtr countAllTraits;
                TExprNode::TPtr someTraits;
                TExprNode::TPtr orTraits;
                TExprNode::TPtr andTraits;
                TExprNode::TPtr aggArrayTraits = BuildArrayAggTraits(ctx, node->Pos(), selectTypeNode);
                for (ui32 factoryIndex = 0; factoryIndex < 4; ++factoryIndex)
                {
                    TStringBuf name;
                    switch (factoryIndex) {
                    case 0:
                        name = "count_all_traits_factory";
                        break;
                    case 1:
                        if (linkType != "expr") {
                            continue;
                        }

                        name = "some_traits_factory";
                        break;
                    case 2:
                        if (linkType != "any") {
                            continue;
                        }

                        name = "or_traits_factory";
                        break;
                    case 3:
                        if (linkType != "all") {
                            continue;
                        }

                        name = "and_traits_factory";
                        break;
                    default:
                        ythrow yexception() << "unexpected factory index " << factoryIndex;
                    }

                    const auto ex = exports.find(name);
                    YQL_ENSURE(exports.cend() != ex);
                    auto lambda = ctx.DeepCopy(*ex->second, exportsPtr->ExprCtx(), deepClones, /*internStrings=*/true, /*copyTypes=*/false);
                    auto arg = ctx.NewArgument(node->Pos(), "row");
                    auto arguments = ctx.NewArguments(node->Pos(), { arg });
                    TExprNode::TPtr root;
                    switch (factoryIndex) {
                    case 0:
                        root = arg;
                        break;
                    case 1:
                        root = ctx.NewCallable(node->Pos(), "SingleMember", {
                            ctx.NewCallable(node->Pos(), "RemoveSystemMembers", { arg }) });
                        break;
                    case 2:
                    case 3:
                    {
                        auto value = ctx.NewCallable(node->Pos(), "SingleMember", {
                            ctx.NewCallable(node->Pos(), "RemoveSystemMembers", { arg }) });
                        value = ctx.WrapByCallableIf(
                            originalNode->Child(3)->Head().Child(1)->GetTypeAnn()->GetKind() == ETypeAnnotationKind::Optional,
                            "AsOptional", std::move(value));

                        auto filterExpr = ctx.ReplaceNodes(testLambda->TailPtr(), {
                            {testLambda->Head().Child(0), arg},
                            {testLambda->Head().Child(1), value},
                        });

                        auto status = OptimizeExpr(filterExpr, filterExpr, [&](const TExprNode::TPtr& node, TExprContext& ctx) -> TExprNode::TPtr {
                            if (node->IsCallable("Member") && node->Child(0) == arg.Get()) {
                                return ctx.ChangeChild(*node, 1, ctx.NewAtom(node->Pos(), TString("_yql_join_sublink_") + ToString(it->second) + "_" + node->Child(1)->Content()));
                            }

                            return node;
                        }, ctx, TOptimizeExprSettings(optCtx.Types));

                        YQL_ENSURE(status.Level != IGraphTransformer::TStatus::Error);

                        root = ctx.NewCallable(node->Pos(), "FromPg", { filterExpr });
                        break;
                    }
                    default:
                        ythrow yexception() << "unexpected factory index " << factoryIndex;
                    }

                    auto extractor = ctx.NewLambda(node->Pos(), std::move(arguments), std::move(root));

                    auto traits = ctx.ReplaceNodes(lambda->TailPtr(), {
                        {lambda->Head().Child(0), selectTypeNode},
                        {lambda->Head().Child(1), extractor}
                    });

                    ctx.Step.Repeat(TExprStep::ExpandApplyForLambdas);
                    auto status = ExpandApplyNoRepeat(traits, traits, ctx, *optCtx.Types);
                    YQL_ENSURE(status != IGraphTransformer::TStatus::Error);

                    switch (factoryIndex) {
                    case 0:
                        countAllTraits = traits;
                        break;
                    case 1:
                        someTraits = traits;
                        break;
                    case 2:
                        orTraits = traits;
                        break;
                    case 3:
                        andTraits = traits;
                        break;
                    default:
                        ythrow yexception() << "unexpected factory index " << factoryIndex;
                    }
                }

                auto columnName = "_yql_sublink_" + ToString(it->second);
                TExprNode::TListType aggregateItems;
                if (linkType == "exists") {
                    if (sublinkColumns) {
                        sublinkColumns->push_back(columnName);
                    }

                    // clang-format off
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName)
                            .Add(1, countAllTraits)
                        .Seal()
                        .Build());
                    // clang-format on
                } else if (linkType == "expr") {
                    if (sublinkColumns) {
                        sublinkColumns->push_back(columnName + "_count");
                        sublinkColumns->push_back(columnName + "_value");
                    }

                    // clang-format off
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName + "_count")
                            .Add(1, countAllTraits)
                        .Seal()
                        .Build());
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName + "_value")
                            .Add(1, someTraits)
                        .Seal()
                        .Build());
                    // clang-format on
                } else if (linkType == "array") {
                    if (sublinkColumns) {
                        sublinkColumns->push_back(columnName + "_value");
                    }

                    // clang-format off
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName + "_value")
                            .Add(1, aggArrayTraits)
                        .Seal()
                        .Build());
                    // clang-format on
                } else if (linkType == "any") {
                    if (sublinkColumns) {
                        sublinkColumns->push_back(columnName + "_count");
                        sublinkColumns->push_back(columnName + "_value");
                    }

                    // clang-format off
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName + "_count")
                            .Add(1, countAllTraits)
                        .Seal()
                        .Build());
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName + "_value")
                            .Add(1, orTraits)
                        .Seal()
                        .Build());
                    // clang-format on
                } else {
                    YQL_ENSURE(linkType == "all");
                    if (sublinkColumns) {
                        sublinkColumns->push_back(columnName + "_count");
                        sublinkColumns->push_back(columnName + "_value");
                    }

                    // clang-format off
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName + "_count")
                            .Add(1, countAllTraits)
                        .Seal()
                        .Build());
                    aggregateItems.push_back(ctx.Builder(node->Pos())
                        .List()
                            .Atom(0, columnName + "_value")
                            .Add(1, andTraits)
                        .Seal()
                        .Build());
                    // clang-format on
                }

                auto aggregates = ctx.NewList(node->Pos(), std::move(aggregateItems));
                // clang-format off
                auto groupedSublink = ctx.Builder(node->Pos())
                    .Callable("Aggregate")
                        .Add(0, select)
                        .List(1)
                            .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                                for (ui32 i = 0; i < fullColList->ChildrenSize(); ++i) {
                                    parent.Atom(i, TString("_yql_join_sublink_") + ToString(it->second) +
                                        "_" + fullColList->Child(i)->Content());
                                }

                                return parent;
                            })
                        .Seal()
                        .Add(2, aggregates)
                    .Seal()
                    .Build();
                // clang-format on

                THashSet<TString> nullableColumns;
                const auto setItems = GetSetting(originalNode->Child(4)->Head(), "set_items");
                YQL_ENSURE(setItems);
                for (const auto& setItem : setItems->Tail().Children()) {
                    const auto extTypes = GetSetting(setItem->Head(), "final_ext_types");
                    YQL_ENSURE(extTypes);
                    const auto columns = NullableCorrelationColumns(*extTypes);
                    nullableColumns.insert(columns.begin(), columns.end());
                }
                newList = JoinColumns(pos, newList, groupedSublink, fullColList, it->second, ctx, nullableColumns, leftPrefix);

                if (linkType == "exists") {
                    // clang-format off
                    TExprNode::TPtr result = ctx.Builder(node->Pos())
                        .Callable(">")
                            .Callable(0, "Coalesce")
                                .Callable(0, "Member")
                                    .Add(0, originalArg)
                                    .Atom(1, columnName)
                                .Seal()
                                .Callable(1, "Uint64")
                                    .Atom(0, "0")
                                .Seal()
                            .Seal()
                            .Callable(1, "Uint64")
                                .Atom(0, "0")
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on

                    return ctx.WrapByCallableIf(!isYql, "ToPg", std::move(result));
                } else if (linkType == "expr") {
                    // clang-format off
                    return ctx.Builder(node->Pos())
                        .Callable("Ensure")
                            .Callable(0, "Member")
                                .Add(0, originalArg)
                                .Atom(1, columnName + "_value")
                            .Seal()
                            .Callable(1, "<=")
                                .Callable(0, "Coalesce")
                                    .Callable(0, "Member")
                                        .Add(0, originalArg)
                                        .Atom(1, columnName + "_count")
                                    .Seal()
                                    .Callable(1, "Uint64")
                                        .Atom(0, "0")
                                    .Seal()
                                .Seal()
                                .Callable(1, "Uint64")
                                    .Atom(0, "1")
                                .Seal()
                            .Seal()
                            .Callable(2, "String")
                                .Atom(0, "More than one row returned by a subquery used as an expression")
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on
                } else if (linkType == "array") {
                    // clang-format off
                    return ctx.Builder(node->Pos())
                        .Callable("Member")
                            .Add(0, originalArg)
                            .Atom(1, columnName + "_value")
                        .Seal()
                        .Build();
                    // clang-format on
                } else if (linkType == "any") {
                    // clang-format off
                    TExprNode::TPtr result = ctx.Builder(node->Pos())
                        .Callable("And")
                            .Callable(0, "!=")
                                .Callable(0, "Coalesce")
                                    .Callable(0, "Member")
                                        .Add(0, originalArg)
                                        .Atom(1, columnName + "_count")
                                    .Seal()
                                    .Callable(1, "Uint64")
                                        .Atom(0, "0")
                                    .Seal()
                                .Seal()
                                .Callable(1, "Uint64")
                                    .Atom(0, "0")
                                .Seal()
                            .Seal()
                            .Callable(1, "Member")
                                .Add(0, originalArg)
                                .Atom(1, columnName + "_value")
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on

                    return WrapSubLinkPredicateResult(*originalNode, std::move(result), ctx, /*correlated=*/true);
                } else {
                    YQL_ENSURE(linkType == "all");

                    // clang-format off
                    TExprNode::TPtr result = ctx.Builder(node->Pos())
                        .Callable("Or")
                            .Callable(0, "==")
                                .Callable(0, "Coalesce")
                                    .Callable(0, "Member")
                                        .Add(0, originalArg)
                                        .Atom(1, columnName + "_count")
                                    .Seal()
                                    .Callable(1, "Uint64")
                                        .Atom(0, "0")
                                    .Seal()
                                .Seal()
                                .Callable(1, "Uint64")
                                    .Atom(0, "0")
                                .Seal()
                            .Seal()
                            .Callable(1, "Member")
                                .Add(0, originalArg)
                                .Atom(1, columnName + "_value")
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on

                    return WrapSubLinkPredicateResult(*originalNode, std::move(result), ctx, /*correlated=*/true);
                }
            }

            return node;
        }

        return node;
    }, ctx, TOptimizeExprSettings(optCtx.Types));
    YQL_ENSURE(status.Level != IGraphTransformer::TStatus::Error);

    return {
        newRoot,
        newList
    };
}

std::pair<TExprNode::TPtr, TExprNode::TPtr> RewriteSubLinks(
    TPositionHandle pos,
    const TExprNode::TPtr& list,
    const TExprNode::TPtr& lambda,
    const TNodeMap<ui32>& subLinks,
    const THashMap<ui32, const TExprNode*> subLinkAnns,
    const TVector<TString>& inputAliases,
    const TSubLinkInputs& cleanedInputs,
    TExprContext& ctx,
    TOptimizeContext& optCtx,
    bool isYql,
    const TString& leftPrefix = {},
    TVector<TString>* sublinkColumns = nullptr) {

    auto arg = ctx.NewArgument(pos, "row");
    auto arguments = ctx.NewArguments(pos, { arg });
    auto root = lambda->TailPtr();

    TExprNode::TPtr newList;
    TExprNode::TPtr newRoot;
    std::tie(newRoot, newList) = RewriteSubLinksPartial(
        pos, list, root, lambda->Head().HeadPtr(),
        subLinks, subLinkAnns, inputAliases,
        cleanedInputs, ctx, optCtx, /*isYql=*/isYql, leftPrefix, sublinkColumns);

    newRoot = ctx.ReplaceNode(std::move(newRoot), lambda->Head().Head(), arg);
    auto newLambda = ctx.NewLambda(pos, std::move(arguments), std::move(newRoot));

    return {
        newLambda,
        newList
    };
}

TExprNode::TPtr BuildFilter(
    TPositionHandle pos,
    const TExprNode::TPtr& list,
    const TExprNode::TPtr& filter,
    const TVector<TString>& inputAliases,
    const TSubLinkInputs& cleanedInputs,
    TExprContext& ctx,
    TOptimizeContext& optCtx,
    bool isYql)
{
    TExprNode::TPtr actualList = list;
    TExprNode::TPtr actualFilter = filter;
    auto [subLinks, subLinkAnns] = GatherSubLinksWithOriginal(filter, filter);
    if (!subLinks.empty()) {
        std::tie(actualFilter, actualList) = RewriteSubLinks(
            filter->Pos(), list, filter,
            subLinks, subLinkAnns, inputAliases, cleanedInputs,
            ctx, optCtx, /*isYql=*/isYql);
    }

    // clang-format off
    return ctx.Builder(pos)
        .Callable("OrderedFilter")
            .Add(0, actualList)
            .Lambda(1)
                .Param("row")
                .Callable("Coalesce")
                    .Callable(0, "FromPg")
                        .Apply(0, actualFilter)
                            .With(0, "row")
                        .Seal()
                    .Seal()
                    .Callable(1, "Bool")
                        .Atom(0, "0")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr NormalizeColumnOrder(const TExprNode::TPtr& node, const TColumnOrder& sourceColumnOrder,
    const TColumnOrder& targetColumnOrder, TExprContext& ctx) {
    if (sourceColumnOrder == targetColumnOrder) {
        return node;
    }

    YQL_ENSURE(sourceColumnOrder.Size() == targetColumnOrder.Size());
    TExprNode::TListType targetNames;
    for (const auto& column : targetColumnOrder) {
        targetNames.push_back(ctx.NewAtom(node->Pos(), column.PhysicalName));
    }

    // clang-format off
    return ctx.Builder(node->Pos())
        .Callable("OrderedMap")
            .Add(0, node)
            .Add(1, BuildSqlSourceRenameLambda(node->Pos(), sourceColumnOrder, targetNames, ctx))
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr ExpandPositionalSelectOp(const TExprNode& input, const TVector<TColumnOrder>& columnOrders,
    TExprNode::TListType children, TExprContext& ctx, TOptimizeContext& optCtx)
{
    YQL_ENSURE(input.IsCallable({"UnionAllPositional", "UnionMergePositional", "IntersectPositional", "IntersectAllPositional", "ExceptPositional", "ExceptAllPositional"}));
    auto targetColumnOrder = optCtx.Types->LookupColumnOrder(input);
    YQL_ENSURE(targetColumnOrder);

    for (ui32 childIndex = 0; childIndex < children.size(); ++childIndex) {
        const auto& childColumnOrder = columnOrders[childIndex];
        auto& child = children[childIndex];
        child = NormalizeColumnOrder(child, childColumnOrder, *targetColumnOrder, ctx);
    }

    TStringBuf callable = input.Content();
    YQL_ENSURE(callable.ChopSuffix("Positional"));
    auto res = ctx.NewCallable(input.Pos(), callable, std::move(children));
    return KeepColumnOrder(res, input, ctx, *optCtx.Types);
}

TExprNode::TPtr BuildValues(
    TPositionHandle pos,
    const TExprNode::TPtr& values,
    TExprContext& ctx
) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, values->ChildPtr(2))
            .Lambda(1)
                .Param("row")
                .Callable("AsStruct")
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    // clang-format on
                    for (ui32 index = 0; index < values->Child(1)->ChildrenSize(); ++index) {
                        TStringBuf alias = values->Child(1)->Child(index)->Content();
                        // clang-format off
                        parent
                            .List(index)
                                .Atom(0, alias)
                                .Callable(1, "Nth")
                                    .Arg(0, "row")
                                    .Atom(1, ToString(index))
                                .Seal()
                            .Seal();
                        // clang-format on
                    }

                    return parent;
                // clang-format off
                })
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildOneRow(TPositionHandle pos, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("AsList")
            .Callable(0, "AsStruct")
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

using TUsedColumns = TMap<TString, std::pair<ui32, TString>>;

void AddColumnsFromType(const TTypeAnnotationNode* type, TUsedColumns& columns) {
    auto structType = type->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
    for (auto item : structType->GetItems()) {
        columns.insert(std::make_pair(TString(item->GetName()), std::make_pair(Max<ui32>(), TString())));
    }
}

void AddColumnsFromSublinks(const TNodeMap<ui32>& subLinks, TUsedColumns& columns) {
    for (const auto& s : subLinks) {
        auto extColumns = NTypeAnnImpl::ExtractExternalColumns(*s.first->Child(4));
        for (const auto& c : extColumns) {
            columns.insert(std::make_pair(c.first, std::make_pair(Max<ui32>(), TString())));
        }

        if (!s.first->Child(2)->IsCallable("Void")) {
            AddColumnsFromType(s.first->Child(2)->GetTypeAnn(), columns);
        }
    }
}

struct TWindowsCtx {
    TVector<std::pair<TExprNode::TPtr, TExprNode::TPtr>> Funcs;
    TMap<ui32, TVector<ui32>> FuncIdsByWindowId;
    TNodeMap<ui32> FuncsId;
};

size_t GetWindowIndex(const TExprNode::TPtr& windowRef, const TExprNode::TPtr& windowSpecs) {
    YQL_ENSURE(windowRef);
    YQL_ENSURE(windowSpecs);

    size_t index;
    if (windowRef->IsCallable("PgAnonWindow")) {
        index = FromString<size_t>(windowRef->Head().Content());
    } else {
        TStringBuf name = windowRef->Content();
        index = FindIndexIf(windowSpecs->Tail().Children(), [&](const auto& child) {
            return child->Head().Content() == name;
        });
    }

    YQL_ENSURE(index < windowSpecs->Tail().ChildrenSize());
    return index;
}

void GatherUsedWindows(const TExprNode::TPtr& window, const TExprNode::TPtr& projectionLambda, TWindowsCtx& winCtx) {
    VisitExpr(projectionLambda, [&](const TExprNode::TPtr& node) {
        if (node->IsCallable({"PgWindowCall", "PgAggWindowCall", "YqlAggWin", "YqlWin"})) {
            const size_t index = GetWindowIndex(node->Child(1), window);
            winCtx.FuncIdsByWindowId[index].push_back(winCtx.Funcs.size());
            winCtx.FuncsId[node.Get()] = winCtx.Funcs.size();
            winCtx.Funcs.push_back({ node, projectionLambda->Head().HeadPtr() });
        }

        return true;
    });
}

TUsedColumns GatherUsedColumns(const TExprNode::TPtr& result, const TExprNode::TPtr& joinOps,
    const TExprNode::TPtr& filter, const TExprNode::TPtr& groupExprs, const TExprNode::TPtr& having, const TExprNode::TPtr& extraSortColumns,
    const TExprNode::TPtr& window, const TWindowsCtx& winCtx, TVector<std::pair<TString, TString>>& joinUsingColumns,
    bool explicitYqlUsing) {
    TUsedColumns usedColumns;
    for (const auto& x : result->Tail().Children()) {
        AddColumnsFromType(x->Child(1)->GetTypeAnn(), usedColumns);
        auto subLinks = GatherSubLinks(x->TailPtr());
        AddColumnsFromSublinks(subLinks, usedColumns);
    }

    for (ui32 groupNo = 0; groupNo < joinOps->Tail().ChildrenSize(); ++groupNo) {
        auto groupTuple = joinOps->Tail().Child(groupNo);
        THashSet<TString> implicitUsingNames;
        for (ui32 i = 0; i < groupTuple->ChildrenSize(); ++i) {
            auto join = groupTuple->Child(i);
            auto joinType = join->Child(0)->Content();
            if (joinType == "push") {
                continue;
            }

            YQL_ENSURE(
                (join->ChildrenSize() == 1 &&
                 join->Child(0)->IsAtom() &&
                 join->Child(0)->Content() == "cross") ||
                (join->ChildrenSize() >= 2 &&
                 (join->Child(1)->IsCallable({"PgWhere", "YqlWhere"}) ||
                  (join->Child(1)->IsAtom() && join->Child(1)->Content() == "using"))));

            if (join->ChildrenSize() > 2 && join->Child(1)->IsAtom()) {
                Y_ENSURE(join->ChildrenSize() > 3, "Excepted at least 4 args there");
                Y_ENSURE(join->Child(1)->IsAtom(), "Supported only USING clause there");
                Y_ENSURE(join->Child(1)->Content() == "using", "Supported only USING clause there");
                for (ui32 col = 0; col < join->Child(3)->ChildrenSize(); ++col) {
                    auto lr = join->Child(3)->Child(col);
                    const auto outputName = join->ChildrenSize() > 4
                        ? join->Child(4)->Child(col)->Content()
                        : join->Child(2)->Child(col)->Content();
                    // Retain native merged-key usage until columns from every clause have been collected.
                    if (!explicitYqlUsing) {
                        usedColumns.erase(TString(outputName));
                    }
                    if (lr->Child(0)->IsAtom()) {
                        usedColumns.insert(std::make_pair(TString(lr->Child(0)->Content()), std::make_pair(Max<ui32>(), TString())));
                    }
                    if (lr->Child(1)->IsAtom()) {
                        usedColumns.insert(std::make_pair(TString(lr->Child(1)->Content()), std::make_pair(Max<ui32>(), TString())));
                    }
                    joinUsingColumns.emplace_back(ToString(groupNo), outputName);
                }
                continue;
            }

            if (joinType != "cross") {
                AddColumnsFromType(join->Child(1)->Child(0)->GetTypeAnn(), usedColumns);
            }

            if (joinType != "cross" && 3 <= join->ChildrenSize()) {
                auto implicitUsing = join->Child(2);
                for (const auto& pair : implicitUsing->Children()) {
                    TString lhs(pair->Child(0)->Content());
                    TString rhs(pair->Child(1)->Content());
                    TString name(NTypeAnnImpl::RemoveAlias(lhs));

                    usedColumns.erase(TString(name));
                    usedColumns.insert(std::make_pair(std::move(lhs), std::make_pair(Max<ui32>(), TString())));
                    usedColumns.insert(std::make_pair(std::move(rhs), std::make_pair(Max<ui32>(), TString())));

                    if (implicitUsingNames.insert(name).second) {
                        joinUsingColumns.emplace_back(ToString(groupNo), std::move(name));
                    }
                }
            }
        }
    }

    if (filter) {
        AddColumnsFromType(filter->Tail().Head().GetTypeAnn(), usedColumns);
        auto subLinks = GatherSubLinks(filter->Tail().TailPtr());
        AddColumnsFromSublinks(subLinks, usedColumns);
    }

    if (groupExprs) {
        for (const auto& x : groupExprs->Tail().Children()) {
            AddColumnsFromType(x->Child(0)->GetTypeAnn(), usedColumns);
        }
    }

    if (having) {
        AddColumnsFromType(having->Tail().Head().GetTypeAnn(), usedColumns);
        auto subLinks = GatherSubLinks(having->Tail().TailPtr());
        AddColumnsFromSublinks(subLinks, usedColumns);
    }

    if (extraSortColumns) {
        for (ui32 inputIndex = 0; inputIndex < extraSortColumns->Tail().ChildrenSize(); ++inputIndex) {
            for (const auto& x : extraSortColumns->Tail().Child(inputIndex)->Children()) {
                auto from = x->Content();
                from.SkipPrefix("_yql_extra_");
                usedColumns.insert(std::make_pair(TString(from), std::make_pair(inputIndex, TString())));
            }
        }
    }

    if (window) {
        for (const auto& [windowId, _] : winCtx.FuncIdsByWindowId) {
            auto winDef = window->Tail().Child(windowId);
            for (auto group : winDef->Child(2)->Children()) {
                AddColumnsFromType(group->Head().GetTypeAnn(), usedColumns);
            }

            for (auto sort : winDef->Child(3)->Children()) {
                AddColumnsFromType(sort->Head().GetTypeAnn(), usedColumns);
            }
        }
    }

    return usedColumns;
}

void FillInputIndices(const TExprNode::TPtr& from, const TExprNode::TPtr& finalExtTypes,
    TUsedColumns& usedColumns, TOptimizeContext& optCtx) {
    for (auto& x : usedColumns) {
        TString alias;
        TStringBuf column = NTypeAnnImpl::RemoveAlias(x.first, alias);

        bool foundColumn = false;
        ui32 inputIndex = 0;
        for (; inputIndex < from->Tail().ChildrenSize(); ++inputIndex) {
            auto inputAlias = from->Tail().Child(inputIndex)->Child(1)->Content();
            const auto& read = from->Tail().Child(inputIndex)->Head();
            const auto& columns = *from->Tail().Child(inputIndex)->Child(2);
            if (x.second.first != Max<ui32>() && x.second.first != inputIndex) {
                continue;
            }

            if (read.IsCallable("PgResolvedCall")) {
                if (inputAlias.empty()) {
                    inputAlias = read.Head().Content();
                }

                auto itemType = GetSeqItemType(read.GetTypeAnn());
                if (!itemType) {
                    itemType = read.GetTypeAnn();
                }

                if (itemType->GetKind() == ETypeAnnotationKind::Struct) {
                    if (columns.ChildrenSize() == 0) {
                        auto structType = itemType->Cast<TStructExprType>();
                        for (const auto& item : structType->GetItems()) {
                            if (NTypeAnnImpl::MakeAliasedColumn(inputAlias, item->GetName()) == x.first) {
                                foundColumn = true;
                                break;
                            }
                        }
                    } else {
                        for (const auto& child : columns.Children()) {
                            if (NTypeAnnImpl::MakeAliasedColumn(inputAlias, child->Content()) == x.first) {
                                foundColumn = true;
                                break;
                            }
                        }
                    }
                } else {
                    Y_ENSURE(columns.ChildrenSize() == 0 || columns.ChildrenSize() == 1);
                    auto memberName = NTypeAnnImpl::MakeAliasedColumn(inputAlias,
                        (columns.ChildrenSize() == 1) ? columns.Head().Content() : inputAlias);
                    foundColumn = (memberName == x.first);
                }
            } else {
                if (alias && alias != inputAlias) {
                    continue;
                }

                if (auto flatten = NTypeAnnImpl::GetYqlFlattenSetting(*from->Tail().Child(inputIndex))) {
                    foundColumn = NTypeAnnImpl::GetYqlFlattenRowType(*flatten)->FindItem(column).Defined();
                } else if (columns.ChildrenSize() > 0) {
                    auto readOrder = optCtx.Types->LookupColumnOrder(read);
                    YQL_ENSURE(readOrder);
                    TColumnOrder aliases;
                    for (ui32 i = 0; i < columns.ChildrenSize(); ++i) {
                        if (aliases.AddColumn(TString(columns.Child(i)->Content())) == column) {
                            foundColumn = true;
                            x.second.second = readOrder->at(i).PhysicalName;
                            break;
                        }
                    }
                } else {
                    auto type = read.GetTypeAnn()->
                        Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
                    auto pos = type->FindItem(column);
                    foundColumn = pos.Defined();
                }
            }

            if (x.second.first != Max<ui32>()) {
                foundColumn = true;
                break;
            }

            if (foundColumn) {
                x.second.first = inputIndex;
                break;
            }
        }

        if (!foundColumn && finalExtTypes) {
            for (const auto& input : finalExtTypes->Tail().Children()) {
                const auto& inputAlias = input->Head().Content();
                if (alias && alias != inputAlias) {
                    continue;
                }

                auto type = input->Tail().GetTypeAnn()->
                    Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
                auto pos = type->FindItem(column);
                foundColumn = pos.Defined();
                if (foundColumn) {
                    x.second.first = inputIndex;
                    break;
                }

                ++inputIndex;
            }
        }

        YQL_ENSURE(foundColumn, "Missing column: " << x.first);
    }
}

TSubLinkInputs BuildCleanedColumns(TPositionHandle pos, const TExprNode::TPtr& from, const TUsedColumns& usedColumns,
                                   TVector<TString>& inputAliases, THashMap<TString, ui32>& memberToInput, TExprContext& ctx, const TTypeAnnotationContext& typeCtx, TOptimizeContext& optCtx) {
    TSubLinkInputs cleanedInputs;
    for (ui32 i = 0; i < from->Tail().ChildrenSize(); ++i) {
        const auto& source = *from->Tail().Child(i);
        auto list = source.HeadPtr();
        auto originalList = list;
        auto inputAlias = source.Child(1)->Content();
        TExprNode::TPtr renameLambda;
        inputAliases.push_back(TString(inputAlias));
        if (list->IsCallable("PgResolvedCall")) {
            const auto& columns = *source.Child(2);
            if (inputAlias.empty()) {
                inputAliases.back() = inputAlias = list->Head().Content();
            }

            auto itemType = GetSeqItemType(list->GetTypeAnn());
            if (!itemType) {
                itemType = list->GetTypeAnn();
            }

            if (itemType->GetKind() == ETypeAnnotationKind::Struct) {
                if (list->GetTypeAnn()->GetKind() != ETypeAnnotationKind::List) {
                    // clang-format off
                    list = ctx.Builder(pos)
                        .Callable("AsList")
                            .Add(0, list)
                        .Seal()
                        .Build();
                    // clang-format on
                }

                if (columns.ChildrenSize() != 0) {
                    const auto originalColumnOrder = typeCtx.LookupColumnOrder(*originalList);
                    YQL_ENSURE(originalColumnOrder);
                    auto sourceRenameLambda = BuildSqlSourceRenameLambda(pos, *originalColumnOrder, columns.ChildrenList(), ctx);
                    // clang-format off
                    list = ctx.Builder(pos)
                        .Callable("OrderedMap")
                            .Add(0, list)
                            .Add(1, std::move(sourceRenameLambda))
                        .Seal()
                        .Build();
                    // clang-format on
                }
            } else {
                Y_ENSURE(columns.ChildrenSize() == 0 || columns.ChildrenSize() == 1);
                auto memberName = (columns.ChildrenSize() == 1) ? columns.Head().Content() : inputAlias;
                if (list->GetTypeAnn()->GetKind() == ETypeAnnotationKind::List) {
                    // clang-format off
                    list = ctx.Builder(pos)
                        .Callable("OrderedMap")
                            .Add(0, list)
                            .Lambda(1)
                                .Param("item")
                                .Callable("AsStruct")
                                    .List(0)
                                        .Atom(0, memberName)
                                        .Arg(1, "item")
                                    .Seal()
                                .Seal()
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on
                } else {
                    // clang-format off
                    list = ctx.Builder(pos)
                        .Callable("AsList")
                            .Callable(0, "AsStruct")
                                .List(0)
                                    .Atom(0, memberName)
                                    .Add(1, list)
                                .Seal()
                            .Seal()
                        .Seal()
                        .Build();
                    // clang-format on
                }
            }
        } else if (const auto flatten = NTypeAnnImpl::GetYqlFlattenSetting(source)) {
            const auto& columns = *source.Child(2);
            if (columns.ChildrenSize() > 0) {
                const auto readOrder = typeCtx.LookupColumnOrder(source.Head());
                YQL_ENSURE(readOrder);
                TColumnOrder aliases;
                TExprNode::TListType targetNames;
                for (const auto& column : columns.Children()) {
                    targetNames.push_back(ctx.NewAtom(flatten->Pos(), aliases.AddColumn(TString(column->Content()))));
                }
                renameLambda = BuildSqlSourceRenameLambda(flatten->Pos(), *readOrder, targetNames, ctx);
            }
        }
        list = ExpandYqlFlatten(std::move(list), source, renameLambda, ctx, optCtx);
        TColumnOrder order;
        // clang-format off
        auto cleaned = ctx.Builder(pos)
            .Callable("OrderedMap")
                .Add(0, list)
                .Lambda(1)
                    .Param("row")
                    .Callable("AsStruct")
                        .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                            // clang-format on
                            ui32 index = 0;
                            for (const auto& x : usedColumns) {
                                if (x.second.first != i) {
                                    continue;
                                }

                                memberToInput[x.first] = i;
                                auto listBuilder = parent.List(index++);
                                listBuilder.Atom(0, x.first);
                                // clang-format off
                                listBuilder.Callable(1, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, order.AddColumn(TString(x.second.second ? x.second.second : NTypeAnnImpl::RemoveAlias(x.first))))
                                .Seal();
                                // clang-format on
                                listBuilder.Seal();
                            }

                            return parent;
                        // clang-format off
                        })
                    .Seal()
                .Seal()
            .Seal()
            .Build();
        // clang-format on

        cleanedInputs.push_back({.Rows = cleaned});
    }

    return cleanedInputs;
}

TExprNode::TPtr BuildMinus(TPositionHandle pos, const TExprNode::TPtr& left, const TExprNode::TPtr& right, const TExprNode::TPtr& predicate, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("OrderedFilter")
            .Add(0, left)
            .Lambda(1)
                .Param("x")
                .Callable(0, "Not")
                    .Callable(0, "HasItems")
                        .Callable(0, "Filter")
                            .Add(0, right)
                            .Lambda(1)
                                .Param("y")
                                .Callable("Coalesce")
                                    .Callable(0, "FromPg")
                                        .Apply(0, predicate)
                                            .With(0)
                                                .Callable("FlattenMembers")
                                                    .List(0)
                                                        .Atom(0, "")
                                                        .Arg(1,"x")
                                                    .Seal()
                                                    .List(1)
                                                        .Atom(0, "")
                                                        .Arg(1, "y")
                                                    .Seal()
                                                .Seal()
                                            .Done()
                                        .Seal()
                                    .Seal()
                                    .Callable(1, "Bool")
                                        .Atom(0, "0")
                                    .Seal()
                                .Seal()
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildScalarMinus(TPositionHandle pos, const TExprNode::TPtr& left, const TExprNode::TPtr& right,
    const TExprNode::TPtr& coalescedPredicate, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("If")
            .Callable(0, "Or")
                .Callable(0, "Not")
                    .Add(0, coalescedPredicate)
                .Seal()
                .Callable(1, "==")
                    .Callable(0, "Length")
                        .Add(0, right)
                    .Seal()
                    .Callable(1, "Uint64")
                        .Atom(0, "0")
                    .Seal()
                .Seal()
            .Seal()
            .Add(1, left)
            .Callable(2, "EmptyList")
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildConstPredicateJoin(TPositionHandle pos, TStringBuf joinType, const TExprNode::TPtr& predicate,
    const TExprNode::TPtr& cartesian, const TExprNode::TPtr& left, const TExprNode::TPtr& right, TExprContext& ctx) {
    auto coalescedPredicate = AsFilterPredicate(pos, predicate->TailPtr(), ctx);

    // clang-format off
    auto main = ctx.Builder(pos)
        .Callable("If")
            .Add(0, coalescedPredicate)
            .Add(1, cartesian)
            .Callable(2, "EmptyList")
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    if (joinType == "inner") {
        return main;
    } else if (joinType == "left") {
        // clang-format off
        return ctx.Builder(pos)
            .Callable("UnionAll")
                .Add(0, main)
                .Add(1, BuildScalarMinus(pos, left, right, coalescedPredicate, ctx))
            .Seal()
            .Build();
        // clang-format on
    } else if (joinType == "right") {
        // clang-format off
        return ctx.Builder(pos)
            .Callable("UnionAll")
                .Add(0, main)
                .Add(1, BuildScalarMinus(pos, right, left, coalescedPredicate, ctx))
            .Seal()
            .Build();
        // clang-format on
    } else {
        YQL_ENSURE(joinType == "full");
        // clang-format off
        return ctx.Builder(pos)
            .Callable("UnionAll")
            .Add(0, main)
            .Add(1, BuildScalarMinus(pos, left, right, coalescedPredicate, ctx))
            .Add(2, BuildScalarMinus(pos, right, left , coalescedPredicate, ctx))
            .Seal()
            .Build();
        // clang-format on
    }
}

TExprNode::TPtr BuildSingleInputPredicateJoin(TPositionHandle pos, TStringBuf joinType, const TExprNode::TPtr& predicate,
    const TExprNode::TPtr& left, const TExprNode::TPtr& right, TExprContext& ctx) {
    // clang-format off
    auto filteredLeft = ctx.Builder(pos)
        .Callable("OrderedFilter")
            .Add(0, left)
            .Lambda(1)
                .Param("row")
                .Callable("Coalesce")
                    .Callable(0, "FromPg")
                        .Apply(0, predicate)
                            .With(0, "row")
                        .Seal()
                    .Seal()
                    .Callable(1, "Bool")
                        .Atom(0, "0")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    auto main = JoinColumns(pos, filteredLeft, right, nullptr, {}, ctx);

    auto extraLeft = [&]() {
        // clang-format off
        return ctx.Builder(pos)
            .Callable("OrderedFilter")
                .Add(0, left)
                .Lambda(1)
                    .Param("row")
                    .Callable("Not")
                        .Callable(0, "Coalesce")
                            .Callable(0, "FromPg")
                                .Apply(0, predicate)
                                    .With(0, "row")
                                .Seal()
                            .Seal()
                            .Callable(1, "Bool")
                                .Atom(0, "0")
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    };

    auto extraRight = [&]() {
        // clang-format off
        return ctx.Builder(pos)
            .Callable("If")
                .Callable(0, "Not")
                    .Callable(0, "HasItems")
                        .Add(0, main)
                    .Seal()
                .Seal()
                .Add(1, right)
                .Callable(2, "EmptyList")
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    };

    if (joinType == "inner") {
        return main;
    } else if (joinType == "left") {
        // clang-format off
        return ctx.Builder(pos)
            .Callable("UnionAll")
                .Add(0, main)
                .Add(1, extraLeft())
            .Seal()
            .Build();
        // clang-format on
    } else if (joinType == "right") {
        // clang-format off
        return ctx.Builder(pos)
            .Callable("UnionAll")
                .Add(0, main)
                .Add(1, extraRight())
            .Seal()
            .Build();
        // clang-format on
    } else {
        YQL_ENSURE(joinType == "full");
        // clang-format off
        return ctx.Builder(pos)
            .Callable("UnionAll")
                .Add(0, main)
                .Add(1, extraLeft())
                .Add(2, extraRight())
            .Seal()
            .Build();
        // clang-format on
    }
}

bool GatherJoinInputs(const TExprNode& root, const TExprNode& row, const THashSet<ui32>& rightInputIndexes, const THashMap<TString, ui32>& memberToInput,
    bool& hasLeftInput, bool& hasRightInput) {
    hasLeftInput = false;
    hasRightInput = false;
    TParentsMap parents;
    GatherParents(root, parents);
    auto parentsOverRow = parents.find(&row);
    if (parentsOverRow == parents.end()) {
        return true;
    }

    for (const auto& p : parentsOverRow->second) {
        if (!p->IsCallable("Member")) {
            return false;
        }

        auto name = p->Child(1)->Content();
        auto inputPtr = memberToInput.FindPtr(name);
        YQL_ENSURE(inputPtr);
        if (rightInputIndexes.contains(*inputPtr)) {
            hasRightInput = true;
        } else {
            hasLeftInput = true;
        }
    }

    return true;
}

TExprNode::TPtr BuildEquiJoin(TPositionHandle pos, TStringBuf joinType, const TExprNode::TPtr& left, const TExprNode::TPtr& right,
    const TExprNode::TListType& leftColumns, const TExprNode::TListType& rightColumns, TExprContext& ctx) {
    // clang-format off
    auto join = ctx.Builder(pos)
        .Callable("EquiJoin")
            .List(0)
                .Add(0, left)
                .Atom(1, "a")
            .Seal()
            .List(1)
                .Add(0, right)
                .Atom(1, "b")
            .Seal()
            .List(2)
                .Atom(0, to_title(TString(joinType)))
                .Atom(1, "a")
                .Atom(2, "b")
                .List(3)
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                        for (ui32 i = 0; i < leftColumns.size(); ++i) {
                            parent.Atom(2 * i, "a");
                            parent.Add(2* i + 1, leftColumns[i]);
                        }

                        return parent;
                    })
                .Seal()
                .List(4)
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                        for (ui32 i = 0; i < rightColumns.size(); ++i) {
                            parent.Atom(2 * i, "b");
                            parent.Add(2 * i + 1, rightColumns[i]);
                        }

                        return parent;
                    })
                .Seal()
                .List(5)
                .Seal()
            .Seal()
            .List(3)
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    return ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, join)
            .Lambda(1)
                .Param("row")
                .Callable("DivePrefixMembers")
                    .Arg(0, "row")
                    .List(1)
                        .Atom(0, "a.")
                        .Atom(1, "b.")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildUsingCoalesceLambda(
    TPositionHandle pos,
    size_t size,
    std::invocable<size_t> auto usingEntry,
    TExprContext& ctx,
    TStringBuf joinType,
    const THashSet<TString>* requiredColumns = nullptr)
{
    // clang-format off
    return ctx.Builder(pos)
        .Lambda()
            .Param("row")
            .Callable("AsStruct")
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    size_t columnIndex = 0;
                    for (size_t i = 0; i < size; ++i) {
                        auto [name, lhs, rhs] = usingEntry(i);
                        // Join keys need not be coalescible when their merged value is unused.
                        if (requiredColumns && !requiredColumns->contains(name)) {
                            continue;
                        }
                        const auto outputIndex = columnIndex++;
                        if (joinType != "full") {
                            parent.List(outputIndex)
                                .Atom(0, name)
                                .Callable(1, "Member")
                                    .Arg(0, "row")
                                    .Add(1, joinType == "right" ? rhs : lhs)
                                .Seal()
                            .Seal();
                            continue;
                        }
                        parent.List(outputIndex)
                            .Atom(0, name)
                            .Callable(1, "Coalesce")
                                .Callable(0, "Member")
                                    .Arg(0, "row")
                                    .Add(1, lhs)
                                .Seal()
                                .Callable(1, "Member")
                                    .Arg(0, "row")
                                    .Add(1, rhs)
                                .Seal()
                            .Seal()
                        .Seal();
                    }
                    return parent;
                })
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildUsingMap(
    TPositionHandle pos,
    TExprNode::TPtr source,
    const TExprNode::TPtr& secondStruct,
    TExprNode::TListType toRemove,
    TExprContext& ctx)
{
    // clang-format off
    return ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, std::move(source))
            .Lambda(1)
                .Param("row")
                .Callable("FlattenMembers")
                    .List(0)
                        .Atom(0, "")
                        .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                            if (!toRemove.empty()) {
                                parent.Callable(1, "RemoveMembers")
                                    .Arg(0, "row")
                                    .Add(1, ctx.NewList(pos, std::move(toRemove)))
                                .Seal();
                            } else {
                                parent.Arg(1, "row");
                            }
                            return parent;
                        })
                    .Seal()
                    .List(1)
                        .Atom(0, "")
                        .Apply(1, secondStruct)
                            .With(0, "row")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

std::tuple<TVector<ui32>, TExprNode::TListType> BuildJoinGroups(
    TPositionHandle pos,
    TSubLinkInputs& cleanedInputs,
    const TExprNode::TPtr& joinOps,
    THashMap<TString, ui32> memberToInput,
    const THashSet<TString>& usedUsingColumns,
    TExprContext& ctx,
    TOptimizeContext& optCtx,
    bool isYql,
    bool ansiJoins)
{
    TVector<ui32> groupForIndex;
    TExprNode::TListType joinGroups;

    ui32 inputIndex = 0;
    for (ui32 groupNo = 0; groupNo < joinOps->Tail().ChildrenSize(); ++groupNo) {
        auto groupTuple = joinOps->Tail().Child(groupNo);
        if (groupTuple->ChildrenSize() == 0) {
            joinGroups.push_back(cleanedInputs[inputIndex++].Rows);
            continue;
        }
        TVector<TExprNode::TPtr> stack;
        TVector<THashSet<ui32>> stackInputIdxs;
        THashSet<TString> implicitUsingNames;
        for (ui32 i = 0; i < groupTuple->ChildrenSize(); ++i) {
            // current = join current & with
            auto join = groupTuple->Child(i);
            auto joinType = join->Child(0)->Content();
            if (joinType == "push") {
                stackInputIdxs.emplace_back();
                stackInputIdxs.back().emplace(inputIndex);
                stack.push_back(cleanedInputs[inputIndex++].Rows);
                groupForIndex.push_back(groupNo);
                continue;
            }
            auto with = stack.back();
            stack.pop_back();
            auto current = stack.back();
            stack.pop_back();

            auto rightIdxs = stackInputIdxs.back();
            stackInputIdxs.pop_back();
            auto leftIdxs = stackInputIdxs.back();
            stackInputIdxs.pop_back();

            THashSet<ui32> newIndexes = rightIdxs;
            for (auto e: leftIdxs) {
                newIndexes.emplace(e);
            }

            auto cartesian = JoinColumns(pos, current, with, nullptr, {}, ctx);
            if (joinType == "cross") {
                for (const auto index : newIndexes) {
                    cleanedInputs[index].CheckCrossJoinPresence = true;
                }
                stackInputIdxs.emplace_back(std::move(newIndexes));
                stack.push_back(cartesian);
                continue;
            }

            // Correlation needs the rows after a conditional join, including any added NULLs.
            // A CROSS JOIN leaves its two sides independent, so keep their existing sources.
            auto pushJoined = [&](TExprNode::TPtr joined) {
                if (isYql) {
                    for (const auto index : newIndexes) {
                        cleanedInputs[index] = {.Rows = joined};
                    }
                    if (joinType == "left" || joinType == "right") {
                        const bool left = joinType == "left";
                        for (const auto index : left ? leftIdxs : rightIdxs) {
                            cleanedInputs[index].Preserved = left ? current : with;
                        }
                    }
                }
                stackInputIdxs.emplace_back(std::move(newIndexes));
                stack.push_back(std::move(joined));
            };

            YQL_ENSURE(
                (join->ChildrenSize() == 1 &&
                 join->Child(0)->IsAtom() &&
                 join->Child(0)->Content() == "cross") ||
                (join->ChildrenSize() >= 2 &&
                 (join->Child(1)->IsCallable({"PgWhere", "YqlWhere"}) ||
                  (join->Child(1)->IsAtom() && join->Child(1)->Content() == "using"))));

            if (join->ChildrenSize() > 2 && join->Child(1)->IsAtom()) {
                Y_ENSURE(join->Child(1)->IsAtom(), "expected only USING clause when join_ops children size > 2");
                Y_ENSURE(join->Child(1)->Content() == "using", "expected only USING clause when join_ops children size > 2");
                Y_ENSURE(join->ChildrenSize() > 3 && join->Child(3)->IsList(), "Excepted list of aliased columns in USING join");
                auto left = current;
                auto right = with;
                TExprNode::TListType leftColumns;
                TExprNode::TListType rightColumns;
                TExprNode::TListType toRemove;
                THashSet<TStringBuf> renamedLeftKeys;
                THashSet<TStringBuf> renamedRightKeys;

                auto buildRenameLambda = [&ctx, &pos] (const TExprNode::TPtr& newName, const TExprNode::TPtr& oldName) {
                    // clang-format off
                    return ctx.Builder(pos)
                        .Lambda()
                            .Param("row")
                            .Callable(0, "RemoveMember")
                                .Callable(0, "AddMember")
                                    .Arg(0, "row")
                                    .Add(1, newName)
                                    .Callable(2, "Member")
                                        .Arg(0, "row")
                                        .Add(1, oldName)
                                    .Seal()
                                .Seal()
                                .Add(1, oldName)
                            .Seal()
                        .Seal().Build();
                    // clang-format on
                };

                for (auto& col: join->Child(3)->ChildrenList()) {
                    if (col->Child(0)->IsAtom()) {
                        leftColumns.emplace_back(col->Child(0));
                    } else {
                        auto pname = col->Child(0)->Child(0);
                        auto lname = ctx.Builder(pos).Atom(TString("_left_.") + pname->Content()).Build();
                        if (!ansiJoins || renamedLeftKeys.insert(pname->Content()).second) {
                            // clang-format off
                            left = ctx.Builder(pos)
                                .Callable("OrderedMap")
                                    .Add(0, left)
                                    .Add(1, buildRenameLambda(lname, pname))
                                .Seal().Build();
                            // clang-format on
                            toRemove.push_back(lname);
                        }
                        leftColumns.push_back(lname);
                    }

                    if (col->Child(1)->IsAtom()) {
                        rightColumns.emplace_back(col->Child(1));
                    } else {
                        auto pname = col->Child(1)->Child(0);
                        auto lname = ctx.Builder(pos).Atom(TString("_right_.") + pname->Content()).Build();
                        if (!ansiJoins || renamedRightKeys.insert(pname->Content()).second) {
                            // clang-format off
                            right = ctx.Builder(pos)
                                .Callable("OrderedMap")
                                    .Add(0, right)
                                    .Add(1, buildRenameLambda(lname, pname))
                                .Seal().Build();
                            // clang-format on
                            toRemove.push_back(lname);
                        }
                        rightColumns.push_back(lname);
                    }
                }

                auto joined = BuildEquiJoin(pos, joinType, left, right, leftColumns, rightColumns, ctx);

                const bool hasPhysicalUsingNames = join->ChildrenSize() > 4;
                auto secondStruct = BuildUsingCoalesceLambda(pos, leftColumns.size(), [&](size_t i) {
                    return std::make_tuple(
                        hasPhysicalUsingNames ? join->Child(4)->Child(i)->Content() : join->Child(2)->Child(i)->Content(),
                        leftColumns[i],
                        rightColumns[i]);
                }, ctx, ansiJoins ? joinType : "full", isYql && !ansiJoins ? &usedUsingColumns : nullptr);

                joined = BuildUsingMap(
                    pos,
                    std::move(joined),
                    secondStruct,
                    std::move(toRemove),
                    ctx);

                if (hasPhysicalUsingNames) {
                    for (const auto& column : join->Child(4)->Children()) {
                        memberToInput[TString(column->Content())] = *leftIdxs.begin();
                    }
                }

                pushJoined(std::move(joined));
                continue;
            }

            TExprNode::TPtr implicitUsing;
            if (join->ChildrenSize() > 2 && !join->Child(1)->IsAtom()) {
                Y_ENSURE(join->Child(1)->IsCallable("YqlWhere"));
                implicitUsing = join->ChildPtr(2);
            }

            auto applyImplicitUsing = [&](TExprNode::TPtr source) -> TExprNode::TPtr {
                if (!implicitUsing || implicitUsing->ChildrenSize() == 0) {
                    return source;
                }

                for (const auto& pair : implicitUsing->Children()) {
                    auto name = NTypeAnnImpl::RemoveAlias(pair->Child(0)->Content());
                    auto lhs = pair->ChildPtr(0);
                    auto rhs = pair->ChildPtr(1);
                    TExprNode::TListType toRemove;
                    if (!implicitUsingNames.insert(TString(name)).second) {
                        // Extend the key merged by an earlier equality in this join group.
                        lhs = ctx.NewAtom(pos, name);
                        toRemove.push_back(lhs);
                    }
                    auto secondStruct = BuildUsingCoalesceLambda(pos, 1, [&](size_t) {
                        return std::make_tuple(name, lhs, rhs);
                    }, ctx, "full");
                    source = BuildUsingMap(pos, std::move(source), secondStruct, std::move(toRemove), ctx);
                }
                return source;
            };

            auto predicate = join->Child(1)->TailPtr();
            if (!IsDepended(predicate->Tail(), predicate->Head().Head())) {
                auto joined = BuildConstPredicateJoin(pos, joinType, predicate, cartesian, current, with, ctx);
                // Legacy v1 encodes comma and CROSS joins as INNER JOIN ON TRUE.
                // Keep correlation keys on their original inputs so computing them
                // does not materialize the Cartesian product before WHERE filtering.
                if (isYql && !ansiJoins && joinType == "inner" && !implicitUsing &&
                    predicate->Tail().IsCallable("Bool") && FromString<bool>(predicate->Tail().Head().Content())) {
                    stackInputIdxs.emplace_back(std::move(newIndexes));
                    stack.push_back(std::move(joined));
                    continue;
                }
                joined = applyImplicitUsing(std::move(joined));
                pushJoined(std::move(joined));
                continue;
            }

            // collect inputs from predicate
            bool hasLeftInput;
            bool hasRightInput;
            if (GatherJoinInputs(predicate->Tail(), predicate->Head().Head(), rightIdxs, memberToInput, hasLeftInput, hasRightInput)) {
                if (hasLeftInput && !hasRightInput) {
                    auto joined = BuildSingleInputPredicateJoin(pos, joinType, predicate, current, with, ctx);
                    joined = applyImplicitUsing(std::move(joined));

                    pushJoined(std::move(joined));
                    continue;
                } else if (!hasLeftInput && hasRightInput) {
                    auto reverseJoinType = joinType;
                    if (reverseJoinType == "left") {
                        reverseJoinType = "right";
                    } else if (reverseJoinType == "right") {
                        reverseJoinType = "left";
                    }

                    auto joined = BuildSingleInputPredicateJoin(pos, reverseJoinType, predicate, with, current, ctx);
                    joined = applyImplicitUsing(std::move(joined));

                    pushJoined(std::move(joined));
                    continue;
                } else if (hasLeftInput && hasRightInput) {
                    TExprNode::TListType andTerms;
                    bool isPg;
                    GatherAndTerms(predicate->TailPtr(), andTerms, isPg, ctx);
                    bool bad = false;
                    TExprNode::TListType leftColumns;
                    TExprNode::TListType rightColumns;
                    TExprNode::TListType constPredicates;
                    TExprNode::TListType leftInputPredicates;
                    TExprNode::TListType rightInputPredicates;
                    for (auto& andTerm : andTerms) {
                        if (!IsDepended(*andTerm, predicate->Head().Head())) {
                            constPredicates.push_back(andTerm);
                            continue;
                        }

                        YQL_ENSURE(GatherJoinInputs(*andTerm, predicate->Head().Head(), rightIdxs, memberToInput, hasLeftInput, hasRightInput));
                        if (!hasLeftInput && !hasRightInput) {
                            bad = true;
                            break;
                        }

                        if (hasLeftInput && !hasRightInput) {
                            leftInputPredicates.push_back(andTerm);
                            continue;
                        }

                        if (!hasLeftInput && hasRightInput) {
                            rightInputPredicates.push_back(andTerm);
                            continue;
                        }

                        TExprNode::TPtr left;
                        TExprNode::TPtr right;
                        if (!IsMemberEquality(andTerm, predicate->Head().Head(), left, right, IsAggrEqualsJoinKeysEnabled(*optCtx.Types))) {
                            bad = true;
                            break;
                        }

                        bool leftOnLeft;
                        {
                            auto inputPtr = memberToInput.FindPtr(left->Child(1)->Content());
                            YQL_ENSURE(inputPtr);
                            leftOnLeft = leftIdxs.contains(*inputPtr);
                            (leftOnLeft ? leftColumns : rightColumns).push_back(left->ChildPtr(1));
                        }

                        bool rightOnRight;
                        {
                            auto inputPtr = memberToInput.FindPtr(right->Child(1)->Content());
                            YQL_ENSURE(inputPtr);
                            rightOnRight = rightIdxs.contains(*inputPtr);
                            (rightOnRight ? rightColumns : leftColumns).push_back(right->ChildPtr(1));
                        }

                        if (leftOnLeft != rightOnRight) {
                            bad = true;
                            break;
                        }
                    }

                    if (!bad) {
                        TExprNode::TPtr constPredicate;
                        if (!constPredicates.empty()) {
                            constPredicate = ctx.NewCallable(pos, "And", std::move(constPredicates));
                        }

                        TExprNode::TPtr leftInputPredicate;
                        if (!leftInputPredicates.empty()) {
                            leftInputPredicate = ctx.NewCallable(pos, "And", std::move(leftInputPredicates));
                        }

                        TExprNode::TPtr rightInputPredicate;
                        if (!rightInputPredicates.empty()) {
                            rightInputPredicate = ctx.NewCallable(pos, "And", std::move(rightInputPredicates));
                        }

                        auto left = current;
                        auto right = with;
                        TExprNode::TPtr notLeft;
                        TExprNode::TPtr notRight;
                        if (leftInputPredicate) {
                            std::tie(left, notLeft) = SplitByPredicate(pos, left, leftInputPredicate, predicate->HeadPtr(), ctx);
                        }

                        if (rightInputPredicate) {
                            std::tie(right, notRight) = SplitByPredicate(pos, right, rightInputPredicate, predicate->HeadPtr(), ctx);
                        }

                        auto joined = BuildEquiJoin(pos, joinType, left, right, leftColumns, rightColumns, ctx);
                        if (notLeft && (joinType == "left" || joinType == "full")) {
                            joined = ctx.NewCallable(pos, "UnionAll", { joined, notLeft });
                        }

                        if (notRight && (joinType == "right" || joinType == "full")) {
                            joined = ctx.NewCallable(pos, "UnionAll", { joined, notRight });
                        }

                        if (constPredicate) {
                            TExprNode::TPtr elseValue;
                            if (joinType == "inner") {
                                elseValue = ctx.NewCallable(pos, "EmptyList", {});
                            } else if (joinType == "left") {
                                elseValue = current;
                            } else if (joinType == "right") {
                                elseValue = with;
                            } else {
                                elseValue = ctx.NewCallable(pos, "UnionAll", { current, with });
                            }

                            // clang-format off
                            joined = ctx.Builder(pos)
                                .Callable("If")
                                    .Add(0, AsFilterPredicate(pos, constPredicate, ctx))
                                    .Add(1, joined)
                                    .Add(2, elseValue)
                                .Seal()
                                .Build();
                            // clang-format on
                        }

                        joined = applyImplicitUsing(std::move(joined));

                        pushJoined(std::move(joined));
                        continue;
                    }
                }
            }

            auto filteredCartesian = BuildFilter(pos, cartesian, predicate, {}, {}, ctx, optCtx, /*isYql=*/isYql);
            filteredCartesian = applyImplicitUsing(filteredCartesian);

            if (joinType == "inner") {
                pushJoined(filteredCartesian);
            } else if (joinType == "left") {
                // clang-format off
                pushJoined(ctx.Builder(pos)
                    .Callable("UnionAll")
                        .Add(0, filteredCartesian)
                        .Add(1, BuildMinus(pos, current, with, predicate, ctx))
                    .Seal()
                    .Build());
                // clang-format on
            } else if (joinType == "right") {
                // clang-format off
                pushJoined(ctx.Builder(pos)
                    .Callable("UnionAll")
                        .Add(0, filteredCartesian)
                        .Add(1, BuildMinus(pos, with, current, predicate, ctx))
                    .Seal()
                    .Build());
                // clang-format on
            } else {
                YQL_ENSURE(joinType == "full");
                // clang-format off
                pushJoined(ctx.Builder(pos)
                    .Callable("UnionAll")
                        .Add(0, filteredCartesian)
                        .Add(1, BuildMinus(pos, current, with, predicate, ctx))
                        .Add(2, BuildMinus(pos, with, current, predicate, ctx))
                    .Seal()
                    .Build());
                // clang-format on
            }
        }
        Y_ENSURE(stack.size() == 1, "Expected stack.size() == 1 after all joins");
        joinGroups.push_back(stack.back());
    }

    return { groupForIndex, joinGroups };
}

TExprNode::TPtr BuildCrossJoinsBetweenGroups(TPositionHandle pos, const TExprNode::TListType& joinGroups,
    const TUsedColumns& usedColumns, const TVector<ui32>& groupForIndex, TExprContext& ctx, const TVector<std::pair<TString, TString>>& joinUsingColumns) {
    TExprNode::TListType args;
    for (ui32 i = 0; i < joinGroups.size(); ++i) {
        // clang-format off
        args.push_back(ctx.Builder(pos)
            .List()
                .Add(0, joinGroups[i])
                .Atom(1, ToString(i))
            .Seal()
            .Build());
        // clang-format on
    }

    auto tree = MakeCrossJoin(pos, ctx.NewAtom(pos, "0"), ctx.NewAtom(pos, "1"), ctx);
    for (ui32 i = 2; i < joinGroups.size(); ++i) {
        tree = MakeCrossJoin(pos, tree, ctx.NewAtom(pos, ToString(i)), ctx);
    }

    args.push_back(tree);
    TExprNode::TListType settings;
    for (const auto& x : usedColumns) {
        if (x.second.first >= groupForIndex.size()) {
            // skip external columns here
            continue;
        }

        // clang-format off
        settings.push_back(ctx.Builder(pos)
            .List()
                .Atom(0, "rename")
                .Atom(1, ToString(groupForIndex[x.second.first]) + "." + x.first)
                .Atom(2, x.first)
            .Seal()
            .Build());
        // clang-format on
    }

    for (const auto& x: joinUsingColumns) {
        // clang-format off
        settings.push_back(ctx.Builder(pos)
            .List()
                .Atom(0, "rename")
                .Atom(1, x.first + "." + x.second)
                .Atom(2, x.second)
            .Seal()
            .Build());
        // clang-format on
    }

    auto settingsNode = ctx.NewList(pos, std::move(settings));
    args.push_back(settingsNode);
    return ctx.NewCallable(pos, "EquiJoin", std::move(args));
}

TExprNode::TPtr BuildProjectionLambda(
    TPositionHandle pos,
    const TExprNode::TPtr& result,
    const TExprNode::TPtr& originalResult,
    const TStructExprType* finalType,
    const TColumnOrder* nodeColumnOrder,
    const TColumnOrder* setItemColumnOrder,
    bool isExternalInputExist,
    bool emitPgStar,
    bool isYql,
    bool ansiJoins,
    TExprContext& ctx)
{
    TMap<TStringBuf, TStringBuf> columnNamesMap;
    for (size_t i = 0; !isYql && nodeColumnOrder && i < nodeColumnOrder->Size(); ++i) {
        YQL_ENSURE(nodeColumnOrder->Size() == setItemColumnOrder->Size());
        columnNamesMap[setItemColumnOrder->at(i).PhysicalName] = nodeColumnOrder->at(i).PhysicalName;
    }

    TColumnOrder order;

    // clang-format off
    return ctx.Builder(pos)
        .Lambda()
            .Param("row")
            .Callable("AsStruct")
            .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                // clang-format on
                auto addResultItem = [] (TExprNodeBuilder& builder, ui32 idx, TExprNode* resultItem) {
                    // clang-format off
                    builder.Apply(idx, resultItem->TailPtr())
                        .With(0, "row")
                    .Seal();
                    // clang-format on
                };

                auto addPgCast = [&finalType, &columnNamesMap, &pos, isYql, &ctx](
                    TExprNodeBuilder& builder,
                    ui32 idx,
                    const TStringBuf& columnName,
                    const TTypeAnnotationNode* actualTypeNode,
                    const std::function<void(TExprNodeBuilder&, ui32)>& buildCore)
                {
                    if (isYql) {
                        buildCore(builder, idx);
                        builder.Seal();
                        return;
                    }

                    const auto expectedTypeNode = finalType->FindItemType(columnNamesMap[columnName]);
                    Y_ENSURE(expectedTypeNode);
                    const auto expectedType = expectedTypeNode->Cast<TPgExprType>();

                    ui32 actualPgTypeId;
                    bool convertToPg;
                    bool isUniversal;
                    Y_ENSURE(ExtractPgType(actualTypeNode, actualPgTypeId, convertToPg, pos, ctx, isUniversal));
                    Y_ENSURE(!isUniversal);

                    auto needPgCast = (expectedType->GetId() != actualPgTypeId);

                    if (convertToPg) {
                        Y_ENSURE(!needPgCast, TStringBuilder()
                             << "Conversion to PG type is different at typization (" << expectedType->GetId()
                             << ") and optimization (" << actualPgTypeId << ") stages.");

                        auto wrapBuilder = builder.Callable(idx, "ToPg");
                        buildCore(wrapBuilder, 0);
                        wrapBuilder.Seal();
                    } else if (needPgCast) {
                        auto wrapBuilder = builder.Callable(idx, "PgCast");
                        buildCore(wrapBuilder, 0);
                        // clang-format off
                        wrapBuilder.Callable(1, "PgType")
                            .Atom(0, NPg::LookupType(expectedType->GetId()).Name)
                            .Seal();
                        // clang-format on
                        wrapBuilder.Seal();
                    } else {
                        buildCore(builder, idx);
                    }
                    builder.Seal();
                };

                ui32 index = 0;
                THashMap<TString, TExprNode*> overrideColumns;
                if (emitPgStar) {
                    for (const auto& x : result->Tail().Children()) {
                        if (x->HeadPtr()->IsAtom()) {
                            overrideColumns.emplace(TString(x->HeadPtr()->Content()), x.Get());
                        }
                    }
                }

                for (const auto& [x, originalX] : Zip(
                         result->Tail().Children(),
                         originalResult->Tail().Children()))
                {
                    if (x->HeadPtr()->IsAtom()) {
                        if (emitPgStar) {
                            continue;
                        }
                        const auto& columnName = x->Head().Content();
                        auto rightColumnName = order.AddColumn(TString(columnName));

                        auto listBuilder = parent.List(index++);
                        listBuilder.Add(0, ctx.NewAtom(x->Pos(), rightColumnName));
                        addPgCast(listBuilder, 1, rightColumnName, originalX->GetTypeAnn(),
                             [&addResultItem, &x] (TExprNodeBuilder& builder, ui32 idx) { addResultItem(builder, idx, x.Get()); });
                    } else {
                        auto type = isYql ? originalX->Tail().GetTypeAnn()->Cast<TStructExprType>()
                            : originalX->Child(1)->GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
                        Y_ENSURE(type);
                        TColumnOrder localOrder;
                        TString sourceAlias;
                        if (!isExternalInputExist && type->GetSize()) {
                            NTypeAnnImpl::RemoveAlias(type->GetItems().front()->GetName(), sourceAlias);
                        }
                        const auto resolveSource = [&](TStringBuf member, TMaybe<TStringBuf> outputName) {
                            return outputName ? TString(member) : NTypeAnnImpl::MakeAliasedColumn(sourceAlias, member);
                        };

                        for (const TSqlStarItem& starItem : GetSqlStarItems(*type, x->Head(), resolveSource, &localOrder)) {
                            const auto* item = starItem.Field;
                            TStringBuf column = item->GetName();
                            auto columnName = isExternalInputExist ? column : NTypeAnnImpl::RemoveAlias(column);
                            const TString logicalName = starItem.OutputName && (ansiJoins || starItem.HasExplicitOutputName)
                                ? TString(*starItem.OutputName)
                                : localOrder.Find(TString(columnName));
                            auto rightColumnName = order.AddColumn(logicalName);

                            auto listBuilder = parent.List(index++);
                            listBuilder.Add(0, ctx.NewAtom(x->Pos(), rightColumnName));
                            if (auto* columnNode = overrideColumns.FindPtr(columnName)) {
                                // we never get here while processing SELECTs,
                                // so no need to add PgCasts due to query combining with UNION ALL et al
                                addResultItem(listBuilder, 1, *columnNode);
                            } else if (isYql && !item->GetItemType()->IsPersistable()) {
                                auto args = x->Tail().HeadPtr();
                                auto member = ctx.NewCallable(x->Pos(), "Member", {x->Tail().TailPtr(), ctx.NewAtom(x->Pos(), column)});
                                auto repr = NTypeAnnImpl::MakeRepr(member, item->GetItemType(), ctx).first;
                                listBuilder.ApplyPartial(1, args, repr ? repr : member).With(0, "row").Seal();
                                listBuilder.Seal();
                            } else {
                                addPgCast(listBuilder, 1, rightColumnName, item->GetItemType(),
                                    [&x, &column, isYql] (TExprNodeBuilder& builder, ui32 idx) {
                                        auto member = builder.Callable(idx, "Member");
                                        if (isYql) {
                                            member.Apply(0, x->TailPtr()).With(0, "row").Seal();
                                        } else {
                                            member.Arg(0, "row");
                                        }
                                        member.Atom(1, column).Seal();
                                    });
                            }
                        }
                    }
                }

                return parent;
            // clang-format off
            })
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

void GatherAggregationsFromLambda(const TExprNode::TPtr& lambda, TAggs& aggs, TAggregationMap& aggId, bool testExpr) {
    VisitExpr(lambda->TailPtr(), [&](const TExprNode::TPtr& node) {
        if (node->IsCallable({"PgSubLink", "YqlSubLink"})) {
            if (!node->Child(3)->IsCallable("Void")) {
                YQL_ENSURE(node->Child(3)->IsLambda());
                GatherAggregationsFromLambda(node->ChildPtr(3), aggs, aggId, /*testExpr=*/true);
            }

            return false;
        }

        if (node->IsCallable({"PgAgg", "YqlAgg"})) {
            aggId[node.Get()] = { aggs.size(), testExpr };
            aggs.push_back({ node, lambda->Head().HeadPtr() });
        }

        return true;
    });
}

TExprNode::TPtr BuildAggregationTraits(
    TPositionHandle pos,
    bool onWindow,
    const TString& distinctColumnName,
    const std::pair<TExprNode::TPtr, TExprNode::TPtr>& agg,
    const TExprNode::TPtr& listTypeNode,
    const TAggregationMap* aggId,
    TExprContext& ctx,
    TOptimizeContext& optCtx)
{
    const bool isYqlAgg = agg.first->IsCallable({"YqlAgg", "YqlAggWin"});

    // clang-format off
    TExprNode::TPtr type = ctx.Builder(pos)
        .Callable("ListItemType")
            .Add(0, listTypeNode)
        .Seal()
        .Build();
    // clang-format on

    TExprNode::TPtr extractor;
    TExprNode::TListType extractors;
    if (distinctColumnName) {
        // clang-format off
        type = ctx.Builder(pos)
            .Callable("StructMemberType")
                .Add(0, type)
                .Atom(1, distinctColumnName)
            .Seal()
            .Build();
        // clang-format on

        // clang-format off
        extractor = ctx.Builder(pos)
            .Lambda()
                .Param("value")
                .Arg("value")
            .Seal()
            .Build();
        // clang-format on
    } else {
        auto arg = ctx.NewArgument(pos, "row");
        auto arguments = ctx.NewArguments(pos, { arg });

        TExprNode::TListType aggFuncArgs;
        for (ui32 j = 2 + onWindow + isYqlAgg; j < agg.first->ChildrenSize(); ++j) {
            auto root = agg.first->ChildPtr(j);
            if (aggId && onWindow) {
                RewriteAggsPartial(root, arg, *aggId, ctx, optCtx, /*testExpr=*/false);
            }

            aggFuncArgs.push_back(ctx.ReplaceNode(std::move(root), *agg.second, arg));
        }

        if (isYqlAgg) {
            for (auto& body : aggFuncArgs) {
                extractors.push_back(ctx.NewLambda(pos, TExprNode::TPtr(arguments), std::move(body)));
            }
        } else {
            extractor = ctx.NewLambda(pos, std::move(arguments), std::move(aggFuncArgs));
        }
    }

    if (isYqlAgg) {
        if (extractor) {
            extractors.push_back(std::move(extractor));
        }

        return BuildYqlAggregationTraits(
            agg.first,
            std::move(type),
            std::move(extractors),
            ctx,
            optCtx);
    }

    auto func = agg.first->Head().Content();
    const bool blockEngineEnabled = optCtx.Types->BlockEngineMode != EBlockEngineMode::Disable;
    if (optCtx.Types->PgEmitAggApply.GetOrElse(blockEngineEnabled) && !onWindow) {
        // clang-format off
        return ctx.Builder(pos)
            .Callable("AggApply")
                .Atom(0, TString("pg_") + func)
                .Add(1, type)
                .Add(2, extractor)
            .Seal()
            .Build();
        // clang-format on
    }

    // clang-format off
    return ctx.Builder(pos)
        .Callable(TString(onWindow ? "PgWindowTraits" : "PgAggregationTraits") + (distinctColumnName ? "Tuple" : ""))
            .Atom(0, func)
            .Add(1, type)
            .Add(2, extractor)
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr MakeAbsentGroupingKey(const TExprNode& group, TExprContext& ctx) {
    const TTypeAnnotationNode* type = group.Child(1)->GetTypeAnn().Get();
    if (type->GetKind() == ETypeAnnotationKind::Null) {
        return ctx.NewCallable(group.Pos(), "Null", {});
    }
    if (!type->IsOptionalOrNull()) {
        type = ctx.MakeType<TOptionalExprType>(type);
    }
    return ctx.NewCallable(group.Pos(), "Nothing", {ExpandType(group.Pos(), *type, ctx)});
}

TExprNode::TPtr BuildKeyExprsLambda(
    TPositionHandle pos,
    const TExprNode& groups,
    bool isAnyGroupByAliasPresent,
    TExprNode::TListType& groupKeysItems,
    TExprContext& ctx)
{
    if (!groups.ChildrenSize()) {
        return {};
    }

    auto arg = ctx.NewArgument(pos, "row");
    auto arguments = ctx.NewArguments(pos, {arg});

    TExprNode::TListType newColumns;
    for (ui32 i = 0; i < groups.ChildrenSize(); ++i) {
        const auto& group = groups.Child(i);
        const auto& lambda = *group->Child(1);
        TStringBuf columnName;

        if (!isAnyGroupByAliasPresent && NTypeAnnImpl::IsPlainMemberOverArg(lambda.Tail(), columnName)) {
            groupKeysItems.push_back(ctx.NewAtom(pos, columnName));
            continue;
        }

        auto name = "_yql_agg_key_" + ToString(i);
        groupKeysItems.push_back(ctx.NewAtom(pos, name));

        // clang-format off
        newColumns.push_back(ctx.Builder(pos)
            .List()
                .Atom(0, name)
                .Apply(1, lambda)
                    .With(0, arg)
                .Seal()
            .Seal()
            .Build());
        // clang-format on
    }

    auto newColumnsNode = ctx.NewCallable(pos, "AsStruct", std::move(newColumns));

    // clang-format off
    auto root = ctx.Builder(pos)
        .Callable("FlattenMembers")
            .List(0)
                .Atom(0, "")
                .Add(1, arg)
            .Seal()
            .List(1)
                .Atom(0, "")
                .Add(1, newColumnsNode)
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    return ctx.NewLambda(pos, std::move(arguments), std::move(root));
}

TExprNode::TPtr BuildGroup(
    TPositionHandle pos,
    TExprNode::TPtr list,
    const TAggs& aggs,
    const TExprNode::TPtr& groupExprs,
    const TExprNode::TListType& groupKeysItems,
    TExprNode::TPtr keyExprsLambda,
    const TExprNode::TPtr& groupSets,
    bool isCompact,
    const TExprNode::TPtr& finalExtTypes,
    const TExprNode::TPtr& joinedUniqueExt,
    bool isYql,
    TExprContext& ctx,
    TOptimizeContext& optCtx)
{
    bool needRemapForDistinct = false;
    for (const auto& agg : aggs) {
        if (GetSetting(*agg.first->Child(1), "distinct")) {
            needRemapForDistinct = true;
            break;
        }
    }

    if (needRemapForDistinct) {
        auto arg = ctx.NewArgument(pos, "row");
        auto arguments = ctx.NewArguments(pos, { arg });
        TExprNode::TListType newColumns;
        for (ui32 i = 0; i < aggs.size(); ++i) {
            const TExprNode::TPtr& agg = aggs[i].first;

            if (!GetSetting(*agg->Child(1), "distinct")) {
                continue;
            }


            YQL_ENSURE(agg->IsCallable({"YqlAgg", "PgAgg"}));
            const bool isYql = agg->IsCallable("YqlAgg");
            if (isYql) {
                YQL_ENSURE(
                    agg->ChildrenSize() == 4,
                    "Only 1-arg aggregations are supported for YqlSelect");

                TExprNode::TPtr arg0 = agg->Child(3);
                arg0 = ctx.ReplaceNode(std::move(arg0), *aggs[i].second, arg);

                // clang-format off
                newColumns.push_back(ctx.Builder(pos)
                    .List()
                        .Atom(0, "_yql_distinct_" + ToString(i))
                        .Add(1, std::move(arg0))
                    .Seal()
                    .Build());
                // clang-format on
                continue;
            }

            TExprNode::TListType tupleArgs;
            for (ui32 j = 2; j < agg->ChildrenSize(); ++j) {
                tupleArgs.push_back(ctx.ReplaceNode(agg->ChildPtr(j), *aggs[i].second, arg));
            }

            auto tuple = ctx.NewList(pos, std::move(tupleArgs));
            // clang-format off
            newColumns.push_back(ctx.Builder(pos)
                .List()
                    .Atom(0, "_yql_distinct_" + ToString(i))
                    .Add(1, tuple)
                .Seal()
                .Build());
            // clang-format on
        }

        auto newColumnsNode = ctx.NewCallable(pos, "AsStruct", std::move(newColumns));
        // clang-format off
        auto root = ctx.Builder(pos)
            .Callable("FlattenMembers")
                .List(0)
                    .Atom(0, "")
                    .Add(1, arg)
                .Seal()
                .List(1)
                    .Atom(0, "")
                    .Add(1, newColumnsNode)
                .Seal()
            .Seal()
            .Build();
        // clang-format on

        auto distinctLambda = ctx.NewLambda(pos, std::move(arguments), std::move(root));

        // clang-format off
        list = ctx.Builder(pos)
            .Callable("OrderedMap")
                .Add(0, list)
                .Add(1, distinctLambda)
            .Seal()
            .Build();
        // clang-format on
    }

    // clang-format off
    auto listTypeNode = ctx.Builder(pos)
        .Callable("TypeOf")
            .Add(0, list)
        .Seal()
        .Build();
    // clang-format on

    TExprNode::TListType payloadItems;
    TVector<ui32> nonNullDefAggs;
    for (ui32 i = 0; i < aggs.size(); ++i) {
        const auto& factory = aggs[i].first->Head();
        const auto& name = factory.IsCallable("YqlAggFactory") ? factory.Head() : factory;
        if (name.IsAtom("count") || name.IsAtom("count_if")) {
            nonNullDefAggs.push_back(i);
        }

        const bool distinct = GetSetting(*aggs[i].first->Child(1), "distinct") != nullptr;
        auto traits = BuildAggregationTraits(pos, /*onWindow=*/false, distinct ? "_yql_distinct_" + ToString(i) : "", aggs[i], listTypeNode, /*aggId=*/nullptr, ctx, optCtx);
        if (distinct) {
            // clang-format off
            payloadItems.push_back(ctx.Builder(pos)
                .List()
                .Atom(0, "_yql_agg_" + ToString(i))
                .Add(1, traits)
                .Atom(2, "_yql_distinct_" + ToString(i))
                .Seal()
                .Build());
            // clang-format on
        } else {
            // clang-format off
            payloadItems.push_back(ctx.Builder(pos)
                .List()
                .Atom(0, "_yql_agg_" + ToString(i))
                .Add(1, traits)
                .Seal()
                .Build());
            // clang-format on
        }
    }

    auto payloadsNode = ctx.NewList(pos, std::move(payloadItems));
    TExprNode::TListType extKeysItems;
    if (finalExtTypes) {
        for (const auto& x : finalExtTypes->Tail().Children()) {
            auto type = x->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
            for (const auto& i : type->GetItems()) {
                extKeysItems.push_back(ctx.NewAtom(pos, NTypeAnnImpl::MakeAliasedColumn(x->Head().Content(), i->GetName())));
            }
        }
    }

    if (keyExprsLambda) {
        list = ctx.NewCallable(pos, "OrderedMap", {std::move(list), std::move(keyExprsLambda)});
    }

    TVector<ui32> currentSetIndices;
    TVector<ui32> setCounts;
    THashSet<ui32> availableGroupKeys;
    currentSetIndices.resize(groupSets->Tail().ChildrenSize());
    for (ui32 i = 0; i < groupSets->Tail().ChildrenSize(); ++i) {
        auto set = groupSets->Tail().Child(i);
        YQL_ENSURE(set->ChildrenSize() >= 1);
        setCounts.push_back(set->ChildrenSize());
        for (const auto& group : set->Children()) {
            for (const auto& key : group->Children()) {
                availableGroupKeys.insert(FromString<ui32>(key->Content()));
            }
        }
    }

    TExprNode::TListType unionAllItems;
    for (;;) {
        TExprNode::TListType keysItems = extKeysItems;
        // calculate grouping set keys for current position
        TSet<ui32> currentKeys;
        for (ui32 i = 0; i < currentSetIndices.size(); ++i) {
            const auto& set = groupSets->Tail().Child(i)->Child(currentSetIndices[i]);
            YQL_ENSURE(set->IsList());
            for (const auto& atom : set->Children()) {
                YQL_ENSURE(atom->IsAtom());
                currentKeys.insert(FromString<ui32>(atom->Content()));
            }
        }

        for (auto keyIndex : currentKeys) {
            YQL_ENSURE(keyIndex < groupKeysItems.size());
            keysItems.push_back(groupKeysItems[keyIndex]);
        }

        auto keysNode = ctx.NewList(pos, std::move(keysItems));
        // clang-format off
        auto aggregate = ctx.Builder(pos)
            .Callable("Aggregate")
                .Add(0, list)
                .Add(1, keysNode)
                .Add(2, payloadsNode)
                .List(3) // options
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                        if (isCompact) {
                            parent.List(0)
                                .Atom(0, "compact")
                                .Seal();
                        }
                        return parent;
                    })
                .Seal()
            .Seal()
            .Build();
        // clang-format on

        if (!extKeysItems.empty() && currentKeys.empty() && !nonNullDefAggs.empty()) {
            // restore aggregation keys
            auto joinColumns = ctx.NewList(pos, TExprNode::TListType(extKeysItems));
            YQL_ENSURE(finalExtTypes);
            auto joined = JoinColumns(pos, joinedUniqueExt, aggregate, joinColumns, {}, ctx, NullableCorrelationColumns(*finalExtTypes));

            TExprNode::TPtr zero;
            if (isYql) {
                // clang-format off
                zero = ctx.Builder(pos)
                    .Callable("Uint64")
                        .Atom(0, "0")
                    .Seal()
                    .Build();
                // clang-format on
            } else {
                // clang-format off
                zero = ctx.Builder(pos)
                    .Callable("PgConst")
                        .Atom(0, "0")
                        .Callable(1, "PgType")
                            .Atom(0, "int8")
                        .Seal()
                    .Seal()
                    .Build();
                // clang-format on
            }

            auto arg = ctx.NewArgument(pos, "row");
            auto root = arg;
            for (ui32 nonNullDefAgg : nonNullDefAggs) {
                auto column = ToString("_yql_agg_") + ToString(nonNullDefAgg);
                // clang-format off
                root = ctx.Builder(pos)
                    .Callable("ReplaceMember")
                        .Add(0, root)
                        .Atom(1, column)
                        .Callable(2, "Coalesce")
                            .Callable(0, "Member")
                                .Add(0, root)
                                .Atom(1, column)
                            .Seal()
                            .Add(1, zero)
                        .Seal()
                    .Seal()
                    .Build();
                // clang-format on
            }

            auto coalesceLambda = ctx.NewLambda(pos, ctx.NewArguments(pos, { arg }), std::move(root));

            // replace nulls with def values
            // clang-format off
            aggregate = ctx.Builder(pos)
                .Callable("OrderedMap")
                    .Add(0, joined)
                    .Add(1, coalesceLambda)
                .Seal()
                .Build();
            // clang-format on
        }

        if (currentKeys.size() < groupExprs->Tail().ChildrenSize()) {
            // mark missing columns
            // clang-format off
            aggregate = ctx.Builder(pos)
                .Callable("OrderedMap")
                    .Add(0, aggregate)
                    .Lambda(1)
                        .Param("row")
                        .Callable("FlattenMembers")
                            .List(0)
                                .Atom(0, "")
                                .Arg(1, "row")
                            .Seal()
                            .List(1)
                                .Atom(0, "")
                                .Callable(1, "AsStruct")
                                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                                        // clang-format on
                                        ui32 j = 0;
                                        for (ui32 i = 0; i < groupExprs->Tail().ChildrenSize(); ++i) {
                                            if (!currentKeys.contains(i)) {
                                                TStringBuf type = isYql ? "Uint64" : "Int32";

                                                // clang-format off
                                                parent.List(j++)
                                                    .Atom(0, "_yql_grouping_" + ToString(i))
                                                    .Callable(1, type)
                                                        .Atom(0, "1")
                                                    .Seal()
                                                    .Seal();
                                                // clang-format on
                                                // Union fills keys present in another set; declared-only keys need an explicit NULL.
                                                if (isYql && !availableGroupKeys.contains(i)) {
                                                    parent.Add(j++, ctx.NewList(pos, {groupKeysItems[i],
                                                        MakeAbsentGroupingKey(*groupExprs->Tail().Child(i), ctx)}));
                                                }
                                            }
                                        }

                                        return parent;
                                    // clang-format off
                                    })
                                .Seal()
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        }

        unionAllItems.push_back(aggregate);
        // shift iterator
        ui32 i = 0;
        while (i < currentSetIndices.size()) {
            ++currentSetIndices[i];
            if (currentSetIndices[i] < setCounts[i]) {
                break;
            }

            currentSetIndices[i] = 0;
            ++i;
        }

        if (i == currentSetIndices.size()) {
            break;
        }
    }

    return ctx.NewCallable(pos, "UnionAll", std::move(unionAllItems));
}

TExprNode::TPtr BuildHaving(
    TPositionHandle pos,
    TExprNode::TPtr list,
    const TExprNode::TPtr& having,
    const TAggregationMap& aggId,
    const TVector<TString>& inputAliases,
    const TSubLinkInputs& cleanedInputs,
    bool isYql,
    TExprContext& ctx,
    TOptimizeContext& optCtx)
{
    auto havingLambda = having->TailPtr();
    auto havingLambdaRoot = havingLambda->TailPtr();
    auto originalHavingLambdaRoot = havingLambdaRoot;
    RewriteAggsPartial(havingLambdaRoot, havingLambda->Head().HeadPtr(), aggId, ctx, optCtx, /*testExpr=*/false);
    auto [havingSubLinks, originalHavingSubLinks] =
        GatherSubLinksWithOriginal(havingLambdaRoot, originalHavingLambdaRoot);
    if (!havingSubLinks.empty()) {
        std::tie(havingLambdaRoot, list) = RewriteSubLinksPartial(
            havingLambda->Pos(), list, havingLambdaRoot,
            havingLambda->Head().HeadPtr(),
            havingSubLinks, originalHavingSubLinks,
            inputAliases, cleanedInputs, ctx, optCtx, /*isYql=*/isYql);
    }

    // clang-format off
    return ctx.Builder(pos)
        .Callable("OrderedFilter")
            .Add(0, list)
            .Lambda(1)
                .Param("row")
                .Callable("Coalesce")
                    .Callable(0, "FromPg")
                        .ApplyPartial(0, havingLambda->HeadPtr(), havingLambdaRoot)
                            .With(0, "row")
                        .Seal()
                    .Seal()
                    .Callable(1, "Bool")
                        .Atom(0, "0")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

std::tuple<TExprNode::TPtr, TExprNode::TPtr> BuildRowsFrame(TPositionHandle pos, const TExprNode& frameSettings, TExprContext& ctx) {
    YQL_ENSURE(GetSetting(frameSettings, "type")->Tail().Content() == "rows");

    TExprNode::TPtr begin;
    TExprNode::TPtr end;
    const auto& from = GetSetting(frameSettings, "from");
    const auto& fromValue = GetSetting(frameSettings, "from_value");

    auto fromName = from->Tail().Content();
    if (fromName == "up") {
        begin = ctx.NewCallable(pos, "Void", {});
    } else if (fromName == "p") {
        auto val = FromString<i32>(fromValue->Tail().Head().Content());
        begin = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, ToString(-val)) });
    } else if (fromName == "c") {
        begin = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, "0") });
    } else {
        YQL_ENSURE(fromName == "f");
        auto val = FromString<i32>(fromValue->Tail().Head().Content());
        begin = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, ToString(val)) });
    }

    const auto& to = GetSetting(frameSettings, "to");
    const auto& toValue = GetSetting(frameSettings, "to_value");

    auto toName = to->Tail().Content();
    if (toName == "p") {
        auto val = FromString<i32>(toValue->Tail().Head().Content());
        end = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, ToString(-val)) });
    } else if (toName == "c") {
        end = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, "0") });
    } else if (toName == "f") {
        auto val = FromString<i32>(toValue->Tail().Head().Content());
        end = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, ToString(val)) });
    } else {
        YQL_ENSURE(toName == "uf");
        end = ctx.NewCallable(pos, "Void", {});
    }

    return { begin, end };
}

/// @param value nullable
TExprNode::TPtr BuildRangeFrameBound(
    TPositionHandle pos,
    TStringBuf name,
    TExprNode::TPtr value,
    TExprContext& ctx)
{
    if (name == "up") {
        YQL_ENSURE(!value);
        // clang-format off
        return ctx.Builder(pos)
            .List()
                .Atom(0, "preceding")
                .Atom(1, "unbounded")
            .Seal()
            .Build();
        // clang-format on
    }

    if (name == "p") {
        YQL_ENSURE(value);
        // clang-format off
        return ctx.Builder(pos)
            .List()
                .Atom(0, "preceding")
                .Add(1, std::move(value))
            .Seal()
            .Build();
        // clang-format on
    }

    if (name == "c") {
        YQL_ENSURE(!value);
        // clang-format off
        return ctx.Builder(pos)
            .List()
                .Atom(0, "currentRow")
            .Seal()
            .Build();
        // clang-format on
    }

    if (name == "f") {
        YQL_ENSURE(value);
        // clang-format off
        return ctx.Builder(pos)
            .List()
                .Atom(0, "following")
                .Add(1, std::move(value))
            .Seal()
            .Build();
        // clang-format on
    }

    if (name == "uf") {
        YQL_ENSURE(!value);
        // clang-format off
        return ctx.Builder(pos)
            .List()
                .Atom(0, "following")
                .Atom(1, "unbounded")
            .Seal()
            .Build();
        // clang-format on
    }

    YQL_ENSURE(false, "Unknown range frame bound name: " << name);
}

std::tuple<TStringBuf, TExprNode::TPtr> UnpackRangeFrameBound(TString direction, const TExprNode& frameSettings) {
    TStringBuf name = GetSetting(frameSettings, direction)->Tail().Content();

    direction += "_value";
    TExprNode::TPtr value = GetSetting(frameSettings, direction);

    value = value ? value->TailPtr() : nullptr;

    return { name, std::move(value) };
}

std::tuple<TExprNode::TPtr, TExprNode::TPtr> BuildRangeFrame(TPositionHandle pos, const TExprNode& frameSettings, TExprContext& ctx) {
    YQL_ENSURE(GetSetting(frameSettings, "type")->Tail().Content() == "range");

    auto [from, fromValue] = UnpackRangeFrameBound("from", frameSettings);
    auto [to, toValue] = UnpackRangeFrameBound("to", frameSettings);

    return {
        BuildRangeFrameBound(pos, from, std::move(fromValue), ctx),
        BuildRangeFrameBound(pos, to, std::move(toValue), ctx),
    };
}

TExprNode::TPtr BuildSingletonSortTraits(
    TPositionHandle pos,
    TExprNode::TPtr column,
    const TExprNode::TPtr& list,
    const TAggregationMap* aggId,
    TExprContext& ctx,
    TOptimizeContext& optCtx)
{
    auto lambda = column->ChildPtr(1);
    if (aggId) {
        RewriteAggs(lambda, *aggId, ctx, optCtx, /*testExpr=*/false);
    }

    // clang-format off
    return ctx.Builder(pos)
        .Callable("SortTraits")
            .Callable(0, "TypeOf")
                .Add(0, list)
            .Seal()
            .Callable(1, "Bool")
                .Atom(0, column->Child(2)->Content() == "asc" ? "true" : "false")
            .Seal()
            .Lambda(2)
                .Param("row")
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    if (column->ChildPtr(3)->Content() == "last") {
                        return parent
                            .List()
                                .Callable(0, "Not")
                                    .Callable(0, "Exists")
                                        .Apply(0, lambda)
                                            .With(0, "row")
                                        .Seal()
                                    .Seal()
                                .Seal()
                                .Apply(1, lambda)
                                    .With(0, "row")
                                .Seal()
                            .Seal();
                    }

                    return parent
                        .Apply(lambda)
                            .With(0, "row")
                        .Seal();
                })
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildSortTraits(
    TPositionHandle pos,
    const TExprNode& sortColumns,
    const TExprNode::TPtr& list,
    const TAggregationMap* aggId,
    bool isYql,
    TExprContext& ctx,
    TOptimizeContext& optCtx)
{
    // RANGE over a tuple was not supported
    if (sortColumns.ChildrenSize() == 1 && isYql) {
        return BuildSingletonSortTraits(pos, sortColumns.ChildPtr(0), list, aggId, ctx, optCtx);
    }

    // clang-format off
    return ctx.Builder(pos)
        .Callable("SortTraits")
            .Callable(0, "TypeOf")
                .Add(0, list)
            .Seal()
            .List(1)
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                    for (ui32 i = 0; i < sortColumns.ChildrenSize(); ++i) {
                        parent.Callable(i, "Bool")
                            .Atom(0, sortColumns.Child(i)->Child(2)->Content() == "asc" ? "true" : "false")
                            .Seal();
                    }
                    return parent;
                })
            .Seal()
            .Lambda(2)
                .Param("row")
                .List()
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder& {
                        for (ui32 i = 0; i < sortColumns.ChildrenSize(); ++i) {
                            auto lambda = sortColumns.Child(i)->ChildPtr(1);
                            if (aggId) {
                                RewriteAggs(lambda, *aggId, ctx, optCtx, /*testExpr=*/false);
                            }

                            if (sortColumns.Child(i)->ChildPtr(3)->Content() == "last") {
                                parent.List(i)
                                    .Callable(0, "Not")
                                        .Callable(0, "Exists")
                                            .Apply(0, lambda)
                                                .With(0, "row")
                                            .Seal()
                                        .Seal()
                                    .Seal()
                                    .Apply(1, lambda)
                                        .With(0, "row")
                                    .Seal()
                                .Seal();
                            } else {
                                parent.Apply(i, lambda)
                                    .With(0, "row")
                                    .Seal();
                            }
                        }

                        return parent;
                    })
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr ExpandWindowCall(
    const TExprNode::TPtr& call,
    const TExprNode& expr,
    TExprNode::TPtr listType,
    TExprNode::TPtr keyLambda,
    const TAggregationMap& aggId,
    TExprContext& ctx,
    TOptimizeContext& optCtx)
{
    YQL_ENSURE(call->IsCallable({"PgWindowCall", "YqlWin"}));

    auto rewrite = [&](TExprNode::TPtr arg, TExprNode::TPtr row) -> TExprNode::TPtr {
        RewriteAggsPartial(arg, row, aggId, ctx, optCtx, /*testExpr=*/false);
        return ctx.ReplaceNode(std::move(arg), expr, std::move(row));
    };

    return ExpandSqlWindowCall(call, listType, keyLambda, rewrite, ctx, *optCtx.Types);
}

TExprNode::TPtr FixupPgWindowCall(
    TPositionHandle pos,
    TStringBuf name,
    TExprNode::TPtr ret,
    TExprContext& ctx)
{
    if (name == "row_number" || name == "rownumber" ||
        name == "rank" || name == "dense_rank" || name == "denserank")
    {
        // clang-format off
        ret = ctx.Builder(pos)
            .Callable("ToPg")
                .Callable(0, "SafeCast")
                    .Add(0, std::move(ret))
                    .Atom(1, "Int64")
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    } else if (name == "ntile") {
        // clang-format off
        ret = ctx.Builder(pos)
            .Callable("ToPg")
                .Callable(0, "SafeCast")
                    .Add(0, std::move(ret))
                    .Atom(1, "Int32")
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    } else if (name == "cume_dist" || name == "cumedist" ||
               name == "percent_rank" || name == "percentrank")
    {
        if (name == "percent_rank" || name == "percentrank") {
            // clang-format off
            ret = ctx.Builder(pos)
                .Callable("Nanvl")
                    .Add(0, std::move(ret))
                    .Callable(1, "Double")
                        .Atom(0, "0.0")
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        }

        // clang-format off
        ret = ctx.Builder(pos)
            .Callable("ToPg")
                .Add(0, std::move(ret))
            .Seal()
            .Build();
        // clang-format on
    }

    return ret;
}

TNodeOnNodeOwnedMap WindowResultReferences(const TWindowsCtx& windows, const TExprNode::TPtr& row, TExprContext& ctx) {
    TNodeOnNodeOwnedMap replacements;
    for (const auto& [call, index] : windows.FuncsId) {
        auto member = ctx.NewCallable(call->Pos(), "Member", {row, ctx.NewAtom(call->Pos(), "_yql_win_" + ToString(index))});
        if (call->IsCallable({"PgWindowCall", "PgAggWindowCall"})) {
            member = FixupPgWindowCall(call->Pos(), call->Head().Content(), std::move(member), ctx);
        }
        replacements.emplace(call, std::move(member));
    }
    return replacements;
}

TExprNode::TPtr RewriteWindowArguments(const TExprNode::TPtr& call, const TWindowsCtx& windows,
    const TExprNode::TPtr& row, TExprContext& ctx)
{
    const auto replacements = WindowResultReferences(windows, row, ctx);
    TExprNode::TListType children;
    for (const auto& child : call->Children()) {
        children.push_back(ctx.ReplaceNodes(TExprNode::TPtr(child), replacements));
    }
    return ctx.ChangeChildren(*call, std::move(children));
}

TExprNode::TPtr BuildWindows(
    TPositionHandle pos,
    const TExprNode::TPtr& list,
    const TExprNode::TPtr& window,
    const TWindowsCtx& winCtx,
    TExprNode::TPtr& projectionRoot,
    const TExprNode::TPtr& projectionArg,
    const TAggregationMap& aggId,
    bool isYql,
    TExprContext& ctx,
    TOptimizeContext& optCtx)
{
    auto ret = list;
    for (const auto& [windowId, funcIds] : winCtx.FuncIdsByWindowId) {
        auto listTypeNode = ctx.NewCallable(pos, "TypeOf", {ret});
        auto winDef = window->Tail().Child(windowId);
        const auto& frameSettings = winDef->Tail();

        TExprNode::TListType keysItems;
        if (winDef->Child(2)->ChildrenSize() != 0) {
            auto arg = ctx.NewArgument(pos, "row");
            auto arguments = ctx.NewArguments(pos, { arg });

            TExprNode::TListType newColumns;
            for (ui32 i = 0; i < winDef->Child(2)->ChildrenSize(); ++i) {
                const auto& group = winDef->Child(2)->Child(i);
                auto lambda = group->TailPtr();
                RewriteAggs(lambda, aggId, ctx, optCtx, /*testExpr=*/false);
                auto name = "_yql_partition_key_" + ToString(windowId) + "_" + ToString(i);
                keysItems.push_back(ctx.NewAtom(pos, name));
                // clang-format off
                newColumns.push_back(ctx.Builder(pos)
                    .List()
                        .Atom(0, name)
                        .Apply(1, *lambda)
                            .With(0, arg)
                        .Seal()
                    .Seal()
                    .Build());
                // clang-format on
            }

            auto newColumnsNode = ctx.NewCallable(pos, "AsStruct", std::move(newColumns));
            // clang-format off
            auto root = ctx.Builder(pos)
                .Callable("FlattenMembers")
                    .List(0)
                        .Atom(0, "")
                        .Add(1, arg)
                    .Seal()
                    .List(1)
                        .Atom(0, "")
                        .Add(1, newColumnsNode)
                    .Seal()
                .Seal()
                .Build();
            // clang-format on

            auto keyExprsLambda = ctx.NewLambda(pos, std::move(arguments), std::move(root));

            // clang-format off
            ret = ctx.Builder(pos)
                .Callable("OrderedMap")
                    .Add(0, ret)
                    .Add(1, keyExprsLambda)
                .Seal()
                .Build();
            // clang-format on
        }

        auto keysNode = ctx.NewList(pos, std::move(keysItems));
        auto sortNode = ctx.NewCallable(pos, "Void", {});
        TExprNode::TPtr keyLambda;
        if (winDef->Child(3)->ChildrenSize() > 0) {
            sortNode = BuildSortTraits(pos, *winDef->Child(3), ret, &aggId, isYql, ctx, optCtx);
            keyLambda = sortNode->TailPtr();
        } else {
            // clang-format off
            keyLambda = ctx.Builder(pos)
                .Lambda()
                    .Param("row")
                    .Callable("Void")
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        }

        TExprNode::TListType args;

        TExprNode::TPtr begin;
        TExprNode::TPtr end;
        bool useRange = false;
        if (auto setting = GetSetting(frameSettings, "type");
            setting && setting->Tail().Content() == "rows")
        {
            std::tie(begin, end) = BuildRowsFrame(pos, frameSettings, ctx);
        } else if (setting && setting->Tail().Content() == "range") {
            useRange = true;
            std::tie(begin, end) = BuildRangeFrame(pos, frameSettings, ctx);
        } else if (setting) {
            YQL_ENSURE(false, "Unknown frame type: " << setting->Tail().Content());
        } else {
            // default frame
            if (winDef->Child(3)->ChildrenSize() > 0) {
                useRange = true;
                begin = BuildRangeFrameBound(pos, "up", /*value=*/nullptr, ctx);
                end = BuildRangeFrameBound(pos, "c", /*value=*/nullptr, ctx);
            } else {
                begin = ctx.NewCallable(pos, "Void", {});
                end = begin;
            }
        }

        // clang-format off
        args.push_back(ctx.Builder(pos)
            .List()
                .List(0)
                    .Atom(0, "begin")
                    .Add(1, begin)
                .Seal()
                .List(1)
                    .Atom(0, "end")
                    .Add(1, end)
                .Seal()
                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                    // clang-format on
                    if (!IsWindowNewPipelineEnabled(*optCtx.Types)) {
                        return parent;
                    }
                    // clang-format off
                    parent.List(2)
                            .Atom(0, "sortSpec")
                            .Add(1, sortNode)
                        .Seal();
                    // clang-format on
                    return parent;
                // clang-format off
                })
            .Seal()
            .Build());
        // clang-format on

        for (const auto& index : funcIds) {
            auto p = winCtx.Funcs[index];
            p.first = RewriteWindowArguments(p.first, winCtx, p.second, ctx);

            TExprNode::TPtr value;
            if (p.first->IsCallable({"PgAggWindowCall", "YqlAggWin"})) {
                value = BuildAggregationTraits(
                    pos,
                    /*onWindow=*/true,
                    /*distinctColumnName=*/"",
                    /*agg=*/p,
                    listTypeNode,
                    &aggId,
                    ctx,
                    optCtx);
            } else {
                value = ExpandWindowCall(
                    /*call=*/p.first,
                    /*expr=*/*p.second,
                    listTypeNode,
                    keyLambda,
                    aggId,
                    ctx,
                    optCtx);
            }

            YQL_ENSURE(value, "failed to expand agg/win call");
            // clang-format off
            args.push_back(ctx.Builder(pos)
                .List()
                    .Atom(0, "_yql_win_" + ToString(index))
                    .Add(1, value)
                .Seal()
                .Build());
            // clang-format on
        }

        auto winOnRows = ctx.NewCallable(pos, useRange ? "WinOnRange" : "WinOnRows", std::move(args));

        // clang-format off
        auto frames = ctx.Builder(pos)
            .List()
                .Add(0, winOnRows)
            .Seal()
            .Build();
        // clang-format on

        // clang-format off
        ret = ctx.Builder(pos)
            .Callable("CalcOverWindow")
                .Add(0, ret)
                .Add(1, keysNode)
                .Add(2, sortNode)
                .Add(3, frames)
            .Seal()
            .Build();
        // clang-format on
    }

    projectionRoot = ctx.ReplaceNodes(std::move(projectionRoot), WindowResultReferences(winCtx, projectionArg, ctx));
    return ret;
}

TExprNode::TPtr BuildSortLambda(TPositionHandle pos, const TExprNode::TPtr& sort, TExprContext& ctx) {
    auto argNode = ctx.NewArgument(pos, "row");
    auto argsNode = ctx.NewArguments(pos, { argNode });
    TExprNode::TListType rootItems;
    const auto& keys = sort->Tail();
    for (const auto& key : keys.Children()) {
        auto keyLambda = key->ChildPtr(1);
        auto value = ctx.ReplaceNode(keyLambda->TailPtr(), keyLambda->Head().Head(), argNode);
        if (key->Child(3)->Content() == "last") {
            // clang-format off
            rootItems.push_back(ctx.Builder(pos)
                .List()
                    .Callable(0, "Not")
                        .Callable(0, "Exists")
                            .Add(0, value)
                        .Seal()
                    .Seal()
                    .Add(1, value)
                .Seal()
                .Build());
            // clang-format on
        } else {
            rootItems.push_back(value);
        }
    }

    auto root = ctx.NewList(pos, std::move(rootItems));
    auto lambda = ctx.NewLambda(pos, std::move(argsNode), std::move(root));
    return lambda;
}

TExprNode::TPtr BuildSortDirections(TPositionHandle pos, const TExprNode::TPtr& sort, TExprContext& ctx) {
    const auto& keys = sort->Tail();
    TExprNode::TListType dirItems;
    for (const auto& key : keys.Children()) {
        // clang-format off
        dirItems.push_back(ctx.Builder(pos)
            .Callable("Bool")
                .Atom(0, key->Child(2)->Content() == "asc" ? "true" : "false")
            .Seal()
            .Build());
        // clang-format on
    }

    return ctx.NewList(pos, std::move(dirItems));
}

TExprNode::TPtr BuildSort(TPositionHandle pos, const TExprNode::TPtr& list, const TExprNode::TPtr& directions,
    const TExprNode::TPtr& sortLambdaRoot, const TExprNode::TPtr& sortLambdaArgs, TExprContext& ctx) {

    // clang-format off
    return ctx.Builder(pos)
        .Callable("Sort")
            .Add(0, list)
            .Add(1, directions)
            .Lambda(2)
                .Param("row")
                .ApplyPartial(sortLambdaArgs, sortLambdaRoot)
                    .With(0, "row")
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildDistinctOn(TPositionHandle pos,
                                TExprNode::TPtr list,
                                const TExprNode::TPtr& distinctOn,
                                const TExprNode::TPtr& sort,
                                bool isYql,
                                const TStructExprType& outputType,
                                TExprContext& ctx,
                                TOptimizeContext& optCtx) {
    // filter by RowNumber() == 1

    // clang-format off
    const auto value = ctx.Builder(pos)
        .Callable("RowNumber")
            .Callable(0, "TypeOf")
                .Add(0, list)
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    bool rebuildKey = false;
    for (auto p : distinctOn->Children()) {
        YQL_ENSURE(p->IsCallable(isYql ? "YqlGroup" : "PgGroup"));
        NNodes::TCoLambda lambda(&p->Tail());
        if (!lambda.Body().Ref().IsCallable("Member") ||
            &lambda.Body().Ref().Head() != &lambda.Args().Arg(0).Ref()) {
            rebuildKey = true;
            break;
        }
    }

    TExprNode::TPtr keysNode;
    auto originalList = list;
    THashSet<TString> usedNames;
    for (const auto* field : outputType.GetItems()) {
        usedNames.emplace(field->GetName());
    }
    const auto allocateName = [&](const TString& pgName, size_t position) {
        return !isYql && usedNames.insert(pgName).second
            ? pgName : NTypeAnnImpl::AllocateSqlColumnName(position, usedNames);
    };
    const auto rowNumberName = allocateName("_yql_row_number", 0);
    if (!rebuildKey) {
        TExprNode::TListType keys;
        for (auto p : distinctOn->Children()) {
            NNodes::TCoLambda lambda(&p->Tail());
            const auto& member = lambda.Body().Ref();
            YQL_ENSURE(member.IsCallable("Member"));
            keys.push_back(member.TailPtr());
        }

        keysNode = ctx.NewList(pos, std::move(keys));
    } else {
        TExprNode::TListType keys;
        for (ui32 i = 0; i < distinctOn->ChildrenSize(); ++i) {
            keys.push_back(ctx.NewAtom(pos, allocateName("_yql_distinct_on_" + ToString(i), i)));
        }

        keysNode = ctx.NewList(pos, std::move(keys));

        // clang-format off
        list = ctx.Builder(pos)
            .Callable("OrderedMap")
                .Add(0, list)
                .Lambda(1)
                    .Param("row")
                    .Callable("FlattenMembers")
                        .List(0)
                            .Atom(0, "")
                            .Arg(1, "row")
                        .Seal()
                        .List(1)
                            .Atom(0, "")
                            .Callable(1, "AsStruct")
                                .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                                    // clang-format on
                                    for (ui32 i = 0; i < distinctOn->ChildrenSize(); ++i) {
                                        // clang-format off
                                        parent.List(i)
                                            .Add(0, keysNode->ChildPtr(i))
                                            .Apply(1, distinctOn->Child(i)->Tail())
                                                .With(0, "row")
                                             .Seal()
                                        .Seal();
                                        // clang-format on
                                    }

                                    return parent;
                                // clang-format off
                                })
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    }

    auto sortNode = ctx.NewCallable(pos, "Void", {});
    if (sort && sort->Tail().ChildrenSize() > 0) {
        sortNode = BuildSortTraits(pos, sort->Tail(), list, /*aggId=*/nullptr, isYql, ctx, optCtx);
    }

    const auto begin = ctx.NewCallable(pos, "Void", {});
    const auto end = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, "0") });

    TExprNode::TListType args;
    // clang-format off
    args.push_back(ctx.Builder(pos)
        .List()
            .List(0)
                .Atom(0, "begin")
                .Add(1, begin)
            .Seal()
            .List(1)
                .Atom(0, "end")
                .Add(1, end)
            .Seal()
            .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                // clang-format on
                if (!IsWindowNewPipelineEnabled(*optCtx.Types)) {
                    return parent;
                }
                // clang-format off
                parent.List(2)
                        .Atom(0, "sortSpec")
                        .Add(1, sortNode)
                      .Seal();
                // clang-format on
                return parent;
            // clang-format off
            })
        .Seal()
        .Build());
    // clang-format on

    // clang-format off
    args.push_back(ctx.Builder(pos)
        .List()
            .Atom(0, rowNumberName)
            .Add(1, value)
        .Seal()
        .Build());
    // clang-format on

    const auto winOnRows = ctx.NewCallable(pos, "WinOnRows", std::move(args));
    // clang-format off
    const auto frames = ctx.Builder(pos)
        .List()
            .Add(0, winOnRows)
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    auto ret = ctx.Builder(pos)
        .Callable("CalcOverWindow")
            .Add(0, list)
            .Add(1, keysNode)
            .Add(2, sortNode)
            .Add(3, frames)
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    ret = ctx.Builder(pos)
        .Callable("OrderedFilter")
            .Add(0, ret)
            .Lambda(1)
                .Param("row")
                .Callable("==")
                    .Callable(0, "Member")
                        .Arg(0, "row")
                        .Atom(1, rowNumberName)
                    .Seal()
                    .Callable(1, "Uint64")
                        .Atom(0, "1")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    ret = ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, ret)
            .Lambda(1)
                .Param("row")
                .Callable("CastStruct")
                    .Arg(0, "row")
                    .Callable(1, "ListItemType")
                        .Callable(0, "TypeOf")
                            .Add(0, originalList)
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    return ret;
}

TExprNode::TPtr BuildOffset(TPositionHandle pos, const TExprNode::TPtr& offset, const TExprNode::TPtr& list, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("Skip")
            .Add(0, list)
            .Callable(1, "Unwrap")
                .Callable(0, "SafeCast")
                    .Callable(0, "Coalesce")
                        .Callable(0,"FromPg")
                            .Add(0, offset->ChildPtr(1))
                        .Seal()
                        .Callable(1, "Int64")
                            .Atom(0, "0")
                        .Seal()
                    .Seal()
                    .Atom(1, "Uint64")
                .Seal()
                .Callable(1, "String")
                    .Atom(0, "Negative offset")
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr BuildLimit(TPositionHandle pos, const TExprNode::TPtr& limit, const TExprNode::TPtr& list, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(pos)
        .Callable("Take")
            .Add(0, list)
            .Callable(1, "Unwrap")
                .Callable(0, "SafeCast")
                    .Callable(0, "Coalesce")
                        .Callable(0,"FromPg")
                            .Add(0, limit->ChildPtr(1))
                        .Seal()
                        .Callable(1, "Int64")
                            .Atom(0, "9223372036854775807") // 2**63-1
                        .Seal()
                    .Seal()
                    .Atom(1, "Uint64")
                .Seal()
                .Callable(1, "String")
                    .Atom(0, "Negative limit")
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr EnumerateForExtColumns(TPositionHandle pos, const TExprNode::TPtr& list, ui32 sublinkId,
    const TMap<TString, ui32>& extColumns, const TExprNode::TPtr& directions, const TExprNode::TPtr& sortLambda,
    TExprContext& ctx, TOptimizeContext& optCtx) {
    TExprNode::TListType keysItems;
    for (const auto& x : extColumns) {
        keysItems.push_back(ctx.NewAtom(pos, TString("_yql_join_sublink_") + ToString(sublinkId) +
                                    "_" + x.first));
    }

    // clang-format off
    const auto value = ctx.Builder(pos)
        .Callable("RowNumber")
            .Callable(0, "TypeOf")
                .Add(0, list)
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    TExprNode::TListType args;
    const auto begin = ctx.NewCallable(pos, "Void", {});
    const auto end = ctx.NewCallable(pos, "Int32", { ctx.NewAtom(pos, "0") });
    auto sortNode = ctx.NewCallable(pos, "Void", {});
    if (directions) {
        YQL_ENSURE(sortLambda);
        // clang-format off
        sortNode = ctx.Builder(pos)
                        .Callable("SortTraits")
                            .Callable(0, "TypeOf")
                                .Add(0, list)
                            .Seal()
                            .Add(1, directions)
                            .Add(2, sortLambda)
                        .Seal()
                        .Build();
        // clang-format on
    }

    // clang-format off
    args.push_back(ctx.Builder(pos)
        .List()
            .List(0)
                .Atom(0, "begin")
                .Add(1, begin)
            .Seal()
            .List(1)
                .Atom(0, "end")
                .Add(1, end)
            .Seal()
            .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                // clang-format on
                if (!IsWindowNewPipelineEnabled(*optCtx.Types)) {
                    return parent;
                }
                // clang-format off
                parent.List(2)
                        .Atom(0, "sortSpec")
                        .Add(1, sortNode)
                      .Seal();
                // clang-format on
                return parent;
            // clang-format off
            })
        .Seal()
        .Build());
    // clang-format on

    // clang-format off
    args.push_back(ctx.Builder(pos)
        .List()
            .Atom(0, "_yql_row_number")
            .Add(1, value)
        .Seal()
        .Build());
    // clang-format on

    auto winOnRows = ctx.NewCallable(pos, "WinOnRows", std::move(args));

    // clang-format off
    auto frames = ctx.Builder(pos)
        .List()
            .Add(0, winOnRows)
        .Seal()
        .Build();
    // clang-format on

    auto keysNode = ctx.NewList(pos, std::move(keysItems));

    // clang-format off
    return ctx.Builder(pos)
        .Callable("CalcOverWindow")
            .Add(0, list)
            .Add(1, keysNode)
            .Add(2, sortNode)
            .Add(3, frames)
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr ApplyOffsetLimitOverEnumerated(TPositionHandle pos, const TExprNode::TPtr& list,
    const TExprNode::TPtr& offsetValue, const TExprNode::TPtr& limitValue, TExprContext& ctx) {
    auto arg = ctx.NewArgument(pos, "row");
    auto member = ctx.NewCallable(pos, "SafeCast", {
        ctx.NewCallable(pos, "Member", { arg, ctx.NewAtom(pos, "_yql_row_number") }),
        ctx.NewAtom(pos, "Int64")});
    auto int8type = ctx.NewCallable(pos, "PgType", { ctx.NewAtom(pos, "int8")});
    auto null = ctx.NewCallable(pos, "PgCast", { ctx.NewCallable(pos, "Null", {}), int8type});
    auto zero = ctx.NewCallable(pos, "PgConst", { ctx.NewAtom(pos, "0"), int8type });
    auto truth = ctx.NewCallable(pos, "PgConst", { ctx.NewAtom(pos, "true"), ctx.NewCallable(pos, "PgType", { ctx.NewAtom(pos, "bool")}) });
    auto replacedOffset = offsetValue ? ctx.NewCallable(pos, "Coalesce", { offsetValue, zero }) : zero;
    auto replacedLimit = limitValue ? limitValue : null;
    // enumeration values starts with 1
    // predicate: enumeration > offset and if(exists(limit), enumeration <= offset + limit, pgbool(true))
    // clang-format off
    auto root = ctx.Builder(pos)
        .Callable("Coalesce")
            .Callable(0, "FromPg")
                .Callable(0, "PgAnd")
                    .Callable(0, "PgOp")
                        .Atom(0, ">")
                        .Add(1, member)
                        .Add(2, replacedOffset)
                    .Seal()
                    .Callable(1, "If")
                        .Callable(0, "Exists")
                            .Add(0, replacedLimit)
                        .Seal()
                        .Callable(1, "PgOp")
                            .Atom(0, "<=")
                            .Add(1, member)
                            .Callable(2, "PgOp")
                                .Atom(0, "+")
                                .Add(1, replacedOffset)
                                .Add(2, replacedLimit)
                            .Seal()
                        .Seal()
                        .Add(2, truth)
                    .Seal()
                .Seal()
            .Seal()
            .Callable(1, "Bool")
                .Atom(0, "false")
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    auto lambda = ctx.NewLambda(pos, ctx.NewArguments(pos, { arg }), std::move(root));

    // clang-format off
    return ctx.Builder(pos)
        .Callable("Map")
            .Callable(0, "Filter")
                .Add(0, list)
                .Add(1, lambda)
            .Seal()
            .Lambda(1)
                .Param("row")
                .Callable("RemoveMember")
                    .Arg(0, "row")
                    .Atom(1, "_yql_row_number")
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr AddExtColumns(const TExprNode::TPtr& projectionRoot, const TExprNode::TPtr& projectionArg,
    const TExprNode::TPtr& finalExtTypes, ui32 subLinkId, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(projectionRoot->Pos())
        .Callable("FlattenMembers")
            .List(0)
                .Atom(0, "")
                .Add(1, projectionRoot)
            .Seal()
            .List(1)
                .Atom(0, "_yql_join_sublink_" + ToString(subLinkId) + "_")
                .Callable(1, "FilterMembers")
                    .Add(0, projectionArg)
                    .List(1)
                        .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                            // clang-format on
                            ui32 i = 0;
                            for (const auto& x : finalExtTypes->Children()) {
                                auto alias = x->Head().Content();
                                auto type = x->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
                                for (const auto& item : type->GetItems()) {
                                    auto withAlias = NTypeAnnImpl::MakeAliasedColumn(alias, item->GetName());
                                    parent.Atom(i++, withAlias);
                                }
                            }

                            return parent;
                        // clang-format off
                        })
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

void BuildExtraSortColumns(const TExprNode::TPtr& groupExprs,
    const TExprNode::TPtr& extraSortColumns, const TExprNode::TPtr& extraSortKeys,
    size_t aggIndexBegin, size_t aggIndexEnd, TVector<TString>& list) {
    if (extraSortColumns && !groupExprs) {
        for (const auto& x : extraSortColumns->Tail().Children()) {
            for (const auto& y : x->Children()) {
                list.push_back(TString(y->Content()));
            }
        }
    }

    if (extraSortKeys) {
        for (const auto& k : extraSortKeys->Tail().Children()) {
            list.push_back(TString(k->Content()));
        }
    }

    for (auto aggIndex = aggIndexBegin; aggIndex < aggIndexEnd; ++aggIndex) {
        list.push_back("_yql_agg_" + ToString(aggIndex));
    }
}

TExprNode::TPtr AddExtraSortColumns(const TExprNode::TPtr& root, const TExprNode::TPtr& originalArg, const TExprNode::TPtr& groupExprs,
    const TExprNode::TPtr& extraSortColumns, const TExprNode::TPtr& extraSortKeys,
    size_t aggIndexBegin, size_t aggIndexEnd, const THashMap<TString, TString>& keyRenames, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(root->Pos())
        .Callable("FlattenMembers")
            .List(0)
                .Atom(0, "")
                .Add(1, root)
            .Seal()
            .List(1)
                .Atom(0, "")
                .Callable(1, "AsStruct")
                    .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                        // clang-format on
                        TVector<TString> list;
                        BuildExtraSortColumns(groupExprs, extraSortColumns, extraSortKeys, aggIndexBegin, aggIndexEnd, list);
                        for (ui32 i = 0; i < list.size(); ++i) {
                            TStringBuf from = list[i];
                            from.SkipPrefix("_yql_extra_");
                            const auto* renamed = keyRenames.FindPtr(list[i]);
                            // clang-format off
                            parent.List(i)
                                .Atom(0, renamed ? *renamed : list[i])
                                .Callable(1, "Member")
                                    .Add(0, originalArg)
                                    .Atom(1, from)
                                .Seal()
                                .Seal();
                            // clang-format on
                        }

                        return parent;
                    // clang-format off
                    })
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr RemoveExtraSortColumns(const TExprNode::TPtr& list, const TExprNode::TPtr& groupExprs,
    const TExprNode::TPtr& extraSortColumns, const TExprNode::TPtr& extraSortKeys,
    size_t aggIndexBegin, size_t aggIndexEnd, const THashMap<TString, TString>& keyRenames,
    const TVector<TString>& sublinkColumns, TExprContext& ctx) {
    // clang-format off
    return ctx.Builder(list->Pos())
        .Callable("OrderedMap")
            .Add(0, list)
            .Lambda(1)
                .Param("row")
                .Callable("ForceRemoveMembers")
                    .Arg(0, "row")
                    .List(1)
                        .Do([&](TExprNodeBuilder& parent) -> TExprNodeBuilder & {
                            // clang-format on
                            TVector<TString> list;
                            BuildExtraSortColumns(groupExprs, extraSortColumns, extraSortKeys, aggIndexBegin, aggIndexEnd, list);
                            for (auto& name : list) {
                                if (const auto* renamed = keyRenames.FindPtr(name)) {
                                    name = *renamed;
                                }
                            }
                            list.insert(list.end(), sublinkColumns.begin(), sublinkColumns.end());
                            for (ui32 i = 0; i < list.size(); ++i) {
                                parent.Atom(i, list[i]);
                            }

                            return parent;
                        // clang-format off
                        })
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

std::pair<TExprNode::TPtr, TExprNode::TPtr> JoinOuter(const TExprNode::TPtr& select, TExprNode::TPtr list,
                                                      const TExprNode::TPtr& finalExtTypes, const TSubLinkInputs& outerInputs,
                                                      const TVector<TString>& outerInputAliases,
                                                      TSubLinkInputs& cleanedInputs, TVector<TString>& inputAliases, TExprContext& ctx) {
    const auto pos = select->Pos();
    YQL_ENSURE(finalExtTypes);
    YQL_ENSURE(outerInputs.size() == finalExtTypes->Tail().ChildrenSize());
    TExprNode::TListType unusedInputs;
    TExprNode::TPtr joinedUniqueExt;
    TExprNode::TPtr commonPreserved;
    TVector<TString> columns;
    for (ui32 index = 0; index < finalExtTypes->Tail().ChildrenSize(); ++index) {
        const auto& input = finalExtTypes->Tail().Child(index);
        const auto& inputAlias = input->Head().Content();
        YQL_ENSURE(inputAlias == outerInputAliases[index]);
        inputAliases.push_back(TString(inputAlias));
        const auto& outer = outerInputs[index];
        cleanedInputs.push_back(outer);

        auto type = input->Tail().GetTypeAnn()->Cast<TTypeExprType>()->GetType()->Cast<TStructExprType>();
        if (type->GetSize()) {
            if (columns.empty()) {
                commonPreserved = outer.Preserved;
            } else if (commonPreserved != outer.Preserved) {
                commonPreserved = nullptr;
            }
        }
        for (const auto& item : type->GetItems()) {
            columns.push_back(NTypeAnnImpl::MakeAliasedColumn(inputAlias, item->GetName()));
        }
        // Keep columns from the same row together instead of cross joining their domains.
        if (index + 1 < outerInputs.size() && outer.Rows == outerInputs[index + 1].Rows) {
            continue;
        }
        if (columns.empty()) {
            if (select->IsCallable("YqlSelect") && outer.CheckCrossJoinPresence) {
                unusedInputs.push_back(outer.Rows);
            }
            continue;
        }

        // clang-format off
        auto colList = ctx.Builder(pos)
            .List()
            .Do([&](TExprNodeBuilder &parent) -> TExprNodeBuilder & {
                ui32 i = 0;
                for (const auto& column : columns) {
                    parent.Atom(i++, column);
                }

                return parent;
            })
            .Seal()
            .Build();
        // clang-format on

        // Deduplicate before the outer join only when every key comes from the
        // same preserved input. Rows is the joined source shared by all aliases.
        const auto& keySource = commonPreserved ? commonPreserved : outer.Rows;
        columns.clear();
        // clang-format off
        auto outerInput = ctx.Builder(pos)
            .Callable("ExtractMembers")
            .Add(0, keySource)
            .Add(1, colList)
            .Seal()
            .Build();
        // clang-format on

        // clang-format off
        auto uniqueOuterInput = ctx.Builder(pos)
            .Callable("Aggregate")
            .Add(0, outerInput)
            .Add(1, colList)
            .List(2)
            .Seal()
            .Seal()
            .Build();
        // clang-format on

        if (!joinedUniqueExt) {
            joinedUniqueExt = uniqueOuterInput;
        } else {
            joinedUniqueExt = JoinColumns(pos, joinedUniqueExt, uniqueOuterInput, nullptr, {}, ctx);
        }
    }

    if (joinedUniqueExt) {
        // Extra keys cannot reach the result when a CROSS JOIN input is empty.
        // Only non-strict subqueries need a guard against errors on those keys.
        if (!unusedInputs.empty() && IsStrict(select)) {
            unusedInputs.clear();
        }
        for (const auto& input : unusedInputs) {
            // clang-format off
            joinedUniqueExt = ctx.Builder(pos)
                .Callable("If")
                    .Callable(0, "HasItems")
                        .Callable(0, "Take")
                            .Add(0, input)
                            .Callable(1, "Uint64")
                                .Atom(0, "1")
                            .Seal()
                        .Seal()
                    .Seal()
                    .Add(1, joinedUniqueExt)
                    .Callable(2, "EmptyList").Seal()
                .Seal()
                .Build();
            // clang-format on
        }
        list = JoinColumns(pos, list, joinedUniqueExt, nullptr, {}, ctx);
    }

    return { list, joinedUniqueExt };
}

TExprNode::TPtr CombineSetItems(TPositionHandle pos, const TExprNode::TPtr& left, const TExprNode::TPtr& right, const TStringBuf& op, TExprContext& ctx) {
    if (op == "union_all") {
        return ctx.NewCallable(pos, "UnionAll", { left, right });
    }

    // clang-format off
    auto leftSide = ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, left)
            .Lambda(1)
                .Param("row")
                .Callable("AddMember")
                    .Callable(0, "AddMember")
                        .Arg(0, "row")
                        .Atom(1, "_yql_count_right")
                        .Callable(2, "Null")
                        .Seal()
                    .Seal()
                    .Atom(1, "_yql_count_left")
                    .Callable(2, "Uint32")
                        .Atom(0, "1")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    auto rightSide = ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, right)
            .Lambda(1)
                .Param("row")
                .Callable("AddMember")
                    .Callable(0, "AddMember")
                        .Arg(0, "row")
                        .Atom(1, "_yql_count_right")
                        .Callable(2, "Uint32")
                            .Atom(0, "1")
                        .Seal()
                    .Seal()
                    .Atom(1, "_yql_count_left")
                    .Callable(2, "Null")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    auto both = ctx.NewCallable(pos, "UnionAll", { leftSide, rightSide });
    // clang-format off
    auto aggregated = ctx.Builder(pos)
        .Callable("CountedAggregateAll")
            .Add(0, both)
            .List(1)
                .Atom(0, "_yql_count_left")
                .Atom(1, "_yql_count_right")
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    TExprNode::TPtr ret;
    // clang-format off
    auto zero = ctx.Builder(pos)
        .Callable("Uint64")
            .Atom(0, "0")
        .Seal()
        .Build();
    // clang-format on

    if (!op.EndsWith("_all")) {
        if (op.StartsWith("union")) {
            // clang-format off
            ret = ctx.Builder(pos)
                .Callable("OrderedFilter")
                    .Add(0, aggregated)
                    .Lambda(1)
                        .Param("row")
                        .Callable("Or")
                            .Callable(0, ">")
                                .Callable(0, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, "_yql_count_left")
                                .Seal()
                                .Add(1, zero)
                            .Seal()
                            .Callable(1, ">")
                                .Callable(0, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, "_yql_count_right")
                                .Seal()
                                .Add(1, zero)
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        } else if (op.StartsWith("intersect")) {
            // clang-format off
            ret = ctx.Builder(pos)
                .Callable("OrderedFilter")
                    .Add(0, aggregated)
                    .Lambda(1)
                        .Param("row")
                        .Callable("And")
                            .Callable(0, ">")
                                .Callable(0, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, "_yql_count_left")
                                .Seal()
                                .Add(1, zero)
                            .Seal()
                            .Callable(1, ">")
                                .Callable(0, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, "_yql_count_right")
                                .Seal()
                                .Add(1, zero)
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        } else {
            YQL_ENSURE(op.StartsWith("except"));
            // clang-format off
            ret = ctx.Builder(pos)
                .Callable("OrderedFilter")
                    .Add(0, aggregated)
                    .Lambda(1)
                        .Param("row")
                        .Callable(0, "==")
                            .Callable(0, "Member")
                                .Arg(0, "row")
                                .Atom(1, "_yql_count_right")
                            .Seal()
                            .Add(1, zero)
                        .Seal()
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        }
    } else {
        YQL_ENSURE(!op.StartsWith("union"));
        if (op.StartsWith("intersect")) {
            // clang-format off
            ret = ctx.Builder(pos)
                .Callable("OrderedFlatMap")
                    .Add(0, aggregated)
                    .Lambda(1)
                        .Param("row")
                        .Callable("Replicate")
                            .Arg(0, "row")
                            .Callable(1, "Min")
                                .Callable(0, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, "_yql_count_left")
                                .Seal()
                                .Callable(1, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, "_yql_count_right")
                                .Seal()
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
        } else {
            YQL_ENSURE(op.StartsWith("except"));
            // clang-format off
            ret = ctx.Builder(pos)
                .Callable("OrderedFlatMap")
                    .Add(0, aggregated)
                    .Lambda(1)
                        .Param("row")
                        .Callable("Replicate")
                            .Arg(0, "row")
                            .Callable(1, "-")
                                .Callable(0, "Max")
                                    .Callable(0, "Member")
                                        .Arg(0, "row")
                                        .Atom(1, "_yql_count_left")
                                    .Seal()
                                    .Callable(1, "Member")
                                        .Arg(0, "row")
                                        .Atom(1, "_yql_count_right")
                                    .Seal()
                                .Seal()
                                .Callable(1, "Member")
                                    .Arg(0, "row")
                                    .Atom(1, "_yql_count_right")
                                .Seal()
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Build();
            // clang-format on
            }
    }

    // clang-format off
    ret = ctx.Builder(pos)
        .Callable("OrderedMap")
            .Add(0, ret)
            .Lambda(1)
                .Param("row")
                .Callable("RemoveMembers")
                    .Arg(0, "row")
                    .List(1)
                        .Atom(0, "_yql_count_left")
                        .Atom(1, "_yql_count_right")
                    .Seal()
                .Seal()
            .Seal()
        .Seal()
        .Build();
    // clang-format on
    return ret;
}

TExprNode::TPtr PreserveUnionExternalColumns(
    const TExprNode::TPtr& rename, const TColumnOrder& order, size_t externalCount, TExprContext& ctx)
{
    YQL_ENSURE(externalCount <= order.Size(), "External columns must be present in union output order");
    auto members = rename->Tail().ChildrenList();
    for (size_t index = order.Size() - externalCount; index < order.Size(); ++index) {
        auto name = ctx.NewAtom(rename->Pos(), order.at(index).PhysicalName);
        auto value = ctx.NewCallable(rename->Pos(), "Member", {rename->Head().HeadPtr(), name});
        members.push_back(ctx.NewList(rename->Pos(), {name, std::move(value)}));
    }
    return ctx.ChangeChild(*rename, 1, ctx.NewCallable(rename->Pos(), "AsStruct", std::move(members)));
}

/// @param originalNode is the fully-typed original node, see YQL-20895.
TExprNode::TPtr ExpandSqlSelectImpl(
    const TExprNode::TPtr& node,
    const TExprNode::TPtr& originalNode,
    TExprContext& ctx,
    TOptimizeContext& optCtx,
    TMaybe<ui32> subLinkId,
    const TSubLinkInputs& outerInputs,
    const TVector<TString>& outerInputAliases) {
    struct TColumnOrderInfo {
        TColumnOrder Node;
        TExprNode::TListType Items;
        TMap<TString, ui32> External;
        TColumnOrder Target;
        TExprNode::TPtr Assumption;
        TVector<TColumnOrder> BySetItems;
    };

    YQL_ENSURE(node->IsCallable({"YqlSelect", "PgSelect"}));
    const bool isYql = node->IsCallable("YqlSelect");

    const bool isOneRow = (outerInputAliases.size() == 1 && outerInputAliases[0].empty());
    const bool isExternalInputExist = !outerInputAliases.empty() && !isOneRow;

    TMaybe<TColumnOrderInfo> columnOrder;
    if (auto order = optCtx.Types->LookupColumnOrder(*originalNode)) {
        columnOrder.ConstructInPlace();
        columnOrder->Node = *order;
        columnOrder->Target = columnOrder->Node;

        for (const auto& [x, gen_x] : columnOrder->Node) {
            columnOrder->Items.push_back(ctx.NewAtom(node->Pos(), x));
        }

        if (subLinkId) {
            columnOrder->External = NTypeAnnImpl::ExtractExternalColumns(*node);
            for (const auto& x : columnOrder->External) {
                auto name = TString("_yql_join_sublink_") + ToString(*subLinkId) + "_" + x.first;
                columnOrder->Items.push_back(ctx.NewAtom(node->Pos(), name));
                columnOrder->Target.AddColumn(name);
            }
        }

        columnOrder->Assumption = ctx.NewList(node->Pos(), std::move(columnOrder->Items));
    }

    auto setItems = GetSetting(node->Head(), "set_items");
    const auto originalSetItems = GetSetting(originalNode->Head(), "set_items");

    auto setOps = GetSetting(node->Head(), "set_ops");
    YQL_ENSURE(setItems);
    YQL_ENSURE(setOps);
    const bool onlyOneSetItem = (setItems->Tail().ChildrenSize() == 1);

    TExprNode::TPtr finalSortLambda;
    TExprNode::TPtr finalSortDirections;

    TExprNode::TListType setItemNodes;
    for (auto [setItem, originalSetItem] : Zip(
             setItems->Tail().Children(),
             originalSetItems->Tail().Children()))
    {
        TMaybe<TColumnOrder> childOrder = optCtx.Types->LookupColumnOrder(*originalSetItem);
        if (columnOrder) {
            YQL_ENSURE(childOrder);

            columnOrder->BySetItems.push_back(*childOrder);
            if (subLinkId) {
                auto& setOrder = columnOrder->BySetItems.back();
                for (size_t i = columnOrder->Target.Size() - columnOrder->External.size();
                     i < columnOrder->Target.Size();
                     ++i)
                {
                    setOrder.AddColumn(columnOrder->Target.at(i).LogicalName);
                }
            }
        }

        auto finalExtTypes = GetSetting(setItem->Tail(), "final_ext_types");
        if (finalExtTypes && !subLinkId) {
            return node;
        }

        auto result = GetSetting(setItem->Tail(), "result");
        const auto originalResult = GetSetting(originalSetItem->Tail(), "result");
        auto values = GetSetting(setItem->Tail(), "values");
        auto from = GetSetting(setItem->Tail(), "from");
        auto filter = GetSetting(setItem->Tail(), "where");
        auto joinOps = GetSetting(setItem->Tail(), "join_ops");
        auto groupExprs = GetSetting(setItem->Tail(), "group_exprs");
        auto groupSets = GetSetting(setItem->Tail(), "group_sets");
        const bool isCompact = HasSetting(setItem->Tail(), "group_by_compact");
        auto having = GetSetting(setItem->Tail(), "having");
        auto window = GetSetting(setItem->Tail(), "window");
        auto distinctAll = GetSetting(setItem->Tail(), "distinct_all");
        auto distinctOn = GetSetting(setItem->Tail(), "distinct_on");
        auto sort = GetSetting(setItem->Tail(), "sort");
        auto extraSortColumns = GetSetting(setItem->Tail(), "final_extra_sort_columns");
        auto extraSortKeys = GetSetting(setItem->Tail(), "final_extra_sort_keys");
        bool emitPgStar = (GetSetting(setItem->Tail(), "emit_pg_star") != nullptr);
        bool unknownsAllowed = (GetSetting(setItem->Tail(), "unknowns_allowed") != nullptr);
        bool oneRow = !from;
        TExprNode::TPtr list;
        if (values) {
            YQL_ENSURE(!result);
            list = BuildValues(node->Pos(), values, ctx);

            if (!unknownsAllowed) {
                auto pos = node->Pos();
                list = ctx.NewCallable(pos, isYql ? "YqlReplaceUnknown" : "PgReplaceUnknown", { std::move(list), });
            }
        } else {
            YQL_ENSURE(result);
            auto finalType = originalNode->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
            Y_ENSURE(finalType);

            TExprNode::TPtr projectionLambda = BuildProjectionLambda(
                node->Pos(),
                result,
                originalResult,
                finalType,
                columnOrder ? &columnOrder->Node : nullptr,
                childOrder.Get(),
                isExternalInputExist,
                emitPgStar,
                isYql,
                isYql && HasSetting(setItem->Tail(), "ansi_joins"),
                ctx);

            TExprNode::TPtr projectionArg = projectionLambda->Head().HeadPtr();
            TExprNode::TPtr projectionRoot = projectionLambda->TailPtr();
            const TExprNode::TPtr originalProjectionRoot = originalResult->TailPtr();

            TVector<TString> inputAliases;
            TSubLinkInputs cleanedInputs;
            TWindowsCtx winCtx;
            if (window) {
                GatherUsedWindows(window, projectionLambda, winCtx);
            }

            if (oneRow) {
                list = BuildOneRow(node->Pos(), ctx);
                inputAliases.push_back("");
                cleanedInputs.push_back({.Rows = list});
            } else {
                // extract all used columns
                TVector<std::pair<TString, TString>> joinUsingColumns;
                const bool ansiJoins = isYql && HasSetting(setItem->Tail(), "ansi_joins");
                const bool explicitYqlUsing = isYql && !ansiJoins;
                auto usedColumns = GatherUsedColumns(result, joinOps, filter, groupExprs, having, extraSortColumns, window, winCtx,
                    joinUsingColumns, explicitYqlUsing);
                THashSet<TString> usedUsingColumns;
                for (const auto& [group, column] : joinUsingColumns) {
                    const auto* operations = joinOps->Tail().Child(FromString<ui32>(group));
                    if (ansiJoins || AnyOf(operations->Children(), [](const auto& join) {
                            return join->ChildrenSize() > 1 && join->Child(1)->IsAtom("using");
                        })) {
                        // Explicit USING keys are computed by the join, rather than read from a source.
                        if (usedColumns.erase(column) && explicitYqlUsing) {
                            usedUsingColumns.insert(column);
                        }
                    }
                }

                // fill index of input for each column
                FillInputIndices(from, finalExtTypes, usedColumns, optCtx);

                THashMap<TString, ui32> memberToInput;
                cleanedInputs = BuildCleanedColumns(node->Pos(), from, usedColumns, inputAliases, memberToInput, ctx, *optCtx.Types, optCtx);
                if (cleanedInputs.size() == 1) {
                    list = cleanedInputs.front().Rows;
                } else {
                    TVector<ui32> groupForIndex;
                    TExprNode::TListType joinGroups;
                    std::tie(groupForIndex, joinGroups) = BuildJoinGroups(node->Pos(), cleanedInputs, joinOps, memberToInput, usedUsingColumns, ctx, optCtx, /*isYql=*/isYql,
                        ansiJoins);
                    if (joinGroups.size() == 1) {
                        list = joinGroups.front();
                    } else {
                        list = BuildCrossJoinsBetweenGroups(node->Pos(), joinGroups, usedColumns, groupForIndex, ctx, joinUsingColumns);
                    }
                }
            }

            TExprNode::TPtr joinedUniqueExt;
            if (!outerInputs.empty() && finalExtTypes && 0 < finalExtTypes->Tail().ChildrenSize()) {
                std::tie(list, joinedUniqueExt) = JoinOuter(node, list, finalExtTypes, outerInputs, outerInputAliases, cleanedInputs, inputAliases, ctx);
            }

            TExprNode::TListType groupKeysItems;
            TExprNode::TPtr keyExprsLambda;
            const bool groupByExprBeforeWhere = HasSetting(setItem->Tail(), "group_by_expr_before_where");
            YQL_ENSURE(!groupByExprBeforeWhere || isYql);

            const bool isAnyGroupByAliasPresent = groupExprs && NTypeAnnImpl::HasAnyGroupByAlias(groupExprs->Tail());
            YQL_ENSURE(!isAnyGroupByAliasPresent || isYql);

            if (groupExprs) {
                keyExprsLambda = BuildKeyExprsLambda(node->Pos(), groupExprs->Tail(), isAnyGroupByAliasPresent, groupKeysItems, ctx);
            }

            if (filter && !groupByExprBeforeWhere) {
                list = BuildFilter(node->Pos(), list, filter->Tail().TailPtr(), inputAliases, cleanedInputs, ctx, optCtx, /*isYql=*/isYql);
            }

            if (keyExprsLambda && (groupByExprBeforeWhere || isAnyGroupByAliasPresent)) {
                // Aggregate arguments can read a named key, including during DISTINCT extraction.
                list = ctx.NewCallable(node->Pos(), "OrderedMap", {std::move(list), std::exchange(keyExprsLambda, nullptr)});
            }

            if (filter && groupByExprBeforeWhere) {
                list = BuildFilter(node->Pos(), list, filter->Tail().TailPtr(), inputAliases, cleanedInputs, ctx, optCtx, /*isYql=*/isYql);
            }

            TAggs aggs;
            TAggregationMap aggId;

            GatherAggregationsFromLambda(projectionLambda, aggs, aggId, /*testExpr=*/false);
            if (having) {
                GatherAggregationsFromLambda(having->Tail().TailPtr(), aggs, aggId, /*testExpr=*/false);
            }

            if (!winCtx.FuncIdsByWindowId.empty()) {
                YQL_ENSURE(window);
                for (const auto& [windowId, _] : winCtx.FuncIdsByWindowId) {
                    auto winDef = window->Tail().Child(windowId);
                    for (ui32 i = 0; i < winDef->Child(2)->ChildrenSize(); ++i) {
                        const auto& group = winDef->Child(2)->Child(i);
                        GatherAggregationsFromLambda(group->TailPtr(), aggs, aggId, /*testExpr=*/false);
                    }

                    for (ui32 i = 0; i < winDef->Child(3)->ChildrenSize(); ++i) {
                        const auto& sort = winDef->Child(3)->Child(i);
                        GatherAggregationsFromLambda(sort->ChildPtr(1), aggs, aggId, /*testExpr=*/false);
                    }
                }
            }

            TExprNode::TPtr sortLambda;
            auto aggsSizeBeforeSort = aggs.size();
            if (sort) {
                sortLambda = BuildSortLambda(node->Pos(), sort, ctx);
                GatherAggregationsFromLambda(sortLambda, aggs, aggId, /*testExpr=*/false);
            }

            if (groupExprs) {
                list = BuildGroup(node->Pos(), list, aggs, groupExprs, groupKeysItems, std::move(keyExprsLambda), groupSets, isCompact, finalExtTypes, joinedUniqueExt, /*isYql=*/isYql, ctx, optCtx);
            }

            if (having) {
                list = BuildHaving(node->Pos(), list, having->TailPtr(), aggId, inputAliases, cleanedInputs, /*isYql=*/isYql, ctx, optCtx);
            }

            if (!winCtx.Funcs.empty()) {
                list = BuildWindows(node->Pos(), list, window, winCtx, projectionRoot, projectionArg, aggId, isYql, ctx, optCtx);
            }

            RewriteAggsPartial(projectionRoot, projectionArg, aggId, ctx, optCtx, /*testExpr=*/false);

            auto [projectionSubLinks, originalProjectionSubLinks] =
                GatherSubLinksWithOriginal(projectionRoot, originalProjectionRoot);

            if (!projectionSubLinks.empty()) {
                std::tie(projectionRoot, list) = RewriteSubLinksPartial(
                    projectionLambda->Pos(), list,
                    projectionRoot, projectionArg,
                    projectionSubLinks, originalProjectionSubLinks, inputAliases,
                    cleanedInputs, ctx, optCtx, /*isYql=*/isYql);
            }

            if (finalExtTypes) {
                projectionRoot = AddExtColumns(projectionRoot, projectionArg, finalExtTypes->TailPtr(), *subLinkId, ctx);
            }

            bool hasExtraSortColumns = (extraSortColumns || extraSortKeys || (aggsSizeBeforeSort < aggs.size()));
            THashMap<TString, TString> sortKeyRenames;
            if (hasExtraSortColumns) {
                YQL_ENSURE(!distinctAll && !distinctOn);
                TVector<TString> extraColumns;
                BuildExtraSortColumns(groupExprs, extraSortColumns, extraSortKeys, aggsSizeBeforeSort, aggs.size(), extraColumns);
                const auto* projectionType = originalSetItem->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
                sortKeyRenames = BuildSortKeyRenames(*projectionType, extraSortKeys, extraColumns);
                projectionRoot = AddExtraSortColumns(projectionRoot, projectionArg, groupExprs, extraSortColumns, extraSortKeys,
                                                     aggsSizeBeforeSort, aggs.size(), sortKeyRenames, ctx);
            }

            // clang-format off
            list = ctx.Builder(node->Pos())
                .Callable("OrderedMap")
                    .Add(0, list)
                    .Lambda(1)
                        .Param("row")
                        .ApplyPartial(projectionLambda->HeadPtr(), projectionRoot)
                            .With(0, "row")
                        .Seal()
                    .Seal()
                .Seal()
                .Build();
            // clang-format on

            if (!unknownsAllowed) {
                auto pos = node->Pos();
                list = ctx.NewCallable(pos, isYql ? "YqlReplaceUnknown" : "PgReplaceUnknown", { std::move(list), });
            }

            if (distinctAll) {
                YQL_ENSURE(!extraSortColumns);
                list = ctx.NewCallable(node->Pos(), "SqlAggregateAll", { list });
            } else if (distinctOn) {
                YQL_ENSURE(!extraSortColumns);
                const auto& outputType = *setItem->GetTypeAnn()->Cast<TListExprType>()->GetItemType()->Cast<TStructExprType>();
                list = BuildDistinctOn(node->Pos(), list, distinctOn->TailPtr(), sort, isYql, outputType, ctx, optCtx);
            }

            TVector<TString> sublinkColumns;
            if (sort) {
                auto sortLambdaRoot = sortLambda->TailPtr();
                auto originalSortLambdaRoot = sortLambdaRoot;

                // Aggregate lookup uses node identity, which renaming inside a test lambda can change.
                RewriteAggsPartial(sortLambdaRoot, sortLambda->Head().HeadPtr(), aggId, ctx, optCtx, /*testExpr=*/false);
                if (!sortKeyRenames.empty()) {
                    sortLambdaRoot = RenameSortGroupRefs(sortLambdaRoot, sortKeyRenames, ctx);
                }

                auto [sortSubLinks, originalSortSubLinks] =
                    GatherSubLinksWithOriginal(sortLambdaRoot, originalSortLambdaRoot);

                if (!sortSubLinks.empty()) {
                    std::tie(sortLambdaRoot, list) = RewriteSubLinksPartial(
                        sortLambda->Pos(), list, sortLambdaRoot,
                        sortLambda->Head().HeadPtr(),
                        sortSubLinks, originalSortSubLinks,
                        inputAliases, cleanedInputs, ctx, optCtx,
                        /*isYql=*/isYql, "_yql_extra_", &sublinkColumns);
                }

                auto directions = BuildSortDirections(node->Pos(), sort, ctx);
                if (!finalExtTypes) {
                    list = BuildSort(node->Pos(), list, directions, sortLambdaRoot, sortLambda->HeadPtr(), ctx);
                } else if (onlyOneSetItem && finalExtTypes) {
                    finalSortDirections = directions;
                    finalSortLambda = sortLambda;
                }
            }

            if (hasExtraSortColumns) {
                list = RemoveExtraSortColumns(list, groupExprs, extraSortColumns, extraSortKeys,
                                              aggsSizeBeforeSort, aggs.size(), sortKeyRenames, sublinkColumns, ctx);
            }
        }

        setItemNodes.push_back(list);
    }

    const bool unionByName = isYql && HasSetting(node->Head(), "union_by_name");
    if (unionByName) {
        auto normalization = BuildYqlUnionByName(originalNode->Head(), originalSetItems->Tail().ChildrenList(), ctx, *optCtx.Types);
        YQL_ENSURE(normalization, "Validated UNION BY NAME inputs must normalize");
        for (size_t index = 0; index < setItemNodes.size(); ++index) {
            auto rename = normalization->Renames[index];
            if (columnOrder && !columnOrder->External.empty()) {
                rename = PreserveUnionExternalColumns(rename, columnOrder->Target, columnOrder->External.size(), ctx);
            }
            setItemNodes[index] = ctx.NewCallable(node->Pos(), "Map", {setItemNodes[index], std::move(rename)});
        }
    }

    TExprNode::TPtr list;
    if (onlyOneSetItem == 1) {
        list = setItemNodes.front();
    } else {
        if (!isYql || (optCtx.Types->PositionalUnionAll && !unionByName)) {
            YQL_ENSURE(columnOrder, "Positional set operations require column order");
            for (ui32 inputIndex = 0; inputIndex < setItemNodes.size(); ++inputIndex) {
                setItemNodes[inputIndex] = NormalizeColumnOrder(
                    setItemNodes[inputIndex], columnOrder->BySetItems[inputIndex], columnOrder->Target, ctx);
            }
        }

        bool hasNonUnionAll = false;
        for (const auto& x : setOps->Tail().Children()) {
            if (x->Content() != "push" && x->Content() != "union_all") {
                hasNonUnionAll = true;
                break;
            }
        }

        if (hasNonUnionAll) {
            TExprNode::TListType stack;
            ui32 inputIndex = 0;
            for (const auto& x : setOps->Tail().Children()) {
                if (x->Content() == "push") {
                    YQL_ENSURE(inputIndex < setItemNodes.size());

                    stack.push_back(setItemNodes[inputIndex]);
                    ++inputIndex;
                    continue;
                }

                YQL_ENSURE(stack.size() >= 2);
                auto left = stack[stack.size() - 2];
                auto right = stack[stack.size() - 1];
                stack.pop_back();
                stack.pop_back();
                auto combined = CombineSetItems(node->Pos(), left, right, x->Content(), ctx);
                stack.push_back(combined);
            }

            YQL_ENSURE(stack.size() == 1);

            list = stack.front();
            if (columnOrder) {
                list = KeepColumnOrder(columnOrder->Target, list, ctx);
            }
        } else {
            TExprNode::TListType children = setItemNodes;
            list = ctx.NewCallable(node->Pos(), "UnionAll", std::move(children));
            if (columnOrder) {
                list = KeepColumnOrder(columnOrder->Target, list, ctx);
            }
        }
    }

    auto finalSort = GetSetting(node->Head(), "sort");
    auto limit = GetSetting(node->Head(), "limit");
    auto offset = GetSetting(node->Head(), "offset");

    if (finalSort && finalSort->Tail().ChildrenSize() > 0) {
        finalSortLambda = BuildSortLambda(node->Pos(), finalSort, ctx);
        finalSortDirections = BuildSortDirections(node->Pos(), finalSort, ctx);
    }

    if (!columnOrder || columnOrder->External.empty()) {
        if (finalSortLambda) {
            list = BuildSort(node->Pos(), list, finalSortDirections, finalSortLambda->TailPtr(), finalSortLambda->HeadPtr(), ctx);
        }

        if (offset) {
            list = BuildOffset(node->Pos(), offset, list, ctx);
        }

        if (limit) {
            list = BuildLimit(node->Pos(), limit, list, ctx);
        }
    } else {
        if (offset || limit) {
            // sort doesn't matter in sublinks without limit/offset
            TExprNode::TPtr offsetValue = offset ? WrapWithNonNegativeCheck(node->Pos(), offset->ChildPtr(1), ctx, "OFFSET must not be negative") : nullptr;
            TExprNode::TPtr limitValue = limit ? WrapWithNonNegativeCheck(node->Pos(), limit->ChildPtr(1), ctx, "LIMIT must not be negative") : nullptr;

            // enumerate all rows for each external key
            auto enumerated = EnumerateForExtColumns(node->Pos(),
                                                     list,
                                                     *subLinkId,
                                                     columnOrder->External,
                                                     finalSortDirections,
                                                     finalSortLambda,
                                                     ctx,
                                                     optCtx);

            // apply limit & offset and drop a column used for enumeration
            list = ApplyOffsetLimitOverEnumerated(node->Pos(), enumerated, offsetValue, limitValue, ctx);
        }
    }

    if (!columnOrder) {
        return list;
    }

    // clang-format off
    return ctx.Builder(node->Pos())
        .Callable("AssumeColumnOrder")
            .Add(0, list)
            .Add(1, columnOrder->Assumption)
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr ExpandSqlSelect(const TExprNode::TPtr& node, TExprContext& ctx, TOptimizeContext& optCtx) {
    if (optCtx.Types != nullptr && optCtx.Types->IgnoreExpandPg) {
        return node;
    }
    return ExpandSqlSelectImpl(node, /*originalNode=*/node, ctx, optCtx, Nothing(), {}, {});
}

TExprNode::TPtr ExpandSqlSelectSublink(
    const TExprNode::TPtr& node,
    const TExprNode::TPtr& originalNode,
    TExprContext& ctx,
    TOptimizeContext& optCtx,
    ui32 subLinkId,
    const TSubLinkInputs& outerInputs,
    const TVector<TString>& outerInputAliases)
{
    return ExpandSqlSelectImpl(node, originalNode, ctx, optCtx, subLinkId, outerInputs, outerInputAliases);
}

TExprNode::TPtr ExpandSqlGroupRef(const TExprNode::TPtr& node, TExprContext& ctx, TOptimizeContext& optCtx) {
    Y_UNUSED(optCtx);
    // clang-format off
    return ctx.Builder(node->Pos())
        .Callable("Member")
            .Add(0, node->HeadPtr())
            .Atom(1, node->ChildrenSize() == 3 ? ("_yql_agg_key_" + ToString(node->Tail().Content())) : node->Tail().Content())
        .Seal()
        .Build();
    // clang-format on
}

TExprNode::TPtr ExpandSqlGrouping(const TExprNode::TPtr& node, TExprContext& ctx, TOptimizeContext& optCtx) {
    Y_UNUSED(optCtx);

    YQL_ENSURE(node->IsCallable({"YqlGrouping", "PgGrouping"}));
    const bool isYql = node->IsCallable("YqlGrouping");

    TStringBuf type = isYql ? "Uint64" : "Int32";

    TExprNode::TPtr sum;
    YQL_ENSURE(node->ChildrenSize() >= 1);
    for (ui32 i = 0; i < node->ChildrenSize(); ++i) {
        auto child = node->Child(i);
        YQL_ENSURE(child->IsCallable(isYql ? "YqlGroupRef" : "PgGroupRef"));

        auto row = child->HeadPtr();
        auto index = child->Child(2)->Content();

        // clang-format off
        auto value = ctx.Builder(node->Pos())
            .Callable("Coalesce")
                .Callable(0, "TryMember")
                    .Add(0, row)
                    .Atom(1, TString("_yql_grouping_") + index)
                    .Callable(2, "Null")
                    .Seal()
                .Seal()
                .Callable(1, type)
                    .Atom(0, "0")
                .Seal()
            .Seal()
            .Build();
        // clang-format on

        if (!sum) {
            sum = value;
        } else {
            // clang-format off
            sum = ctx.Builder(node->Pos())
                .Callable("+")
                    .Callable(0, "*")
                        .Add(0, sum)
                        .Callable(1, type)
                            .Atom(0, "2")
                        .Seal()
                    .Seal()
                    .Add(1, value)
                .Seal()
                .Build();
            // clang-format on
        }
    }

    if (!isYql) {
        // clang-format off
        sum = ctx.Builder(node->Pos())
            .Callable("ToPg")
                .Add(0, std::move(sum))
            .Seal()
            .Build();
        // clang-format on
    }

    return sum;
}

TExprNode::TPtr ExpandSqlIterate(const TExprNode::TPtr& node, TExprContext& ctx, TOptimizeContext& optCtx) {
    const bool all = node->Content().EndsWith("All");
    auto init = node->HeadPtr();
    init = ctx.WrapByCallableIf(!all, "ListUniq", std::move(init));
    auto lambda = node->TailPtr();
    const auto limit = optCtx.Types->PgIterateLimit;
    auto itemArg = ctx.NewArgument(node->Pos(), "item");
    auto stateArg = ctx.NewArgument(node->Pos(), "state");
    // clang-format off
    auto state = ctx.Builder(node->Pos())
        .Callable("Ensure")
            .Add(0, stateArg)
            .Callable(1, "<")
                .Add(0, itemArg)
                .Callable(1, "Uint32")
                    .Atom(0, limit)
                .Seal()
            .Seal()
            .Callable(2, "String")
                .Atom(0, "Too many CTE iterations: " + ToString(limit))
            .Seal()
        .Seal()
        .Build();
    // clang-format on

    auto currentIter = ctx.NewCallable(node->Pos(), "Nth", { state, ctx.NewAtom(node->Pos(), 1)});
    // clang-format off
    auto add = ctx.Builder(node->Pos())
        .Apply(lambda)
            .With(0, currentIter)
        .Seal()
        .Build();
    // clang-format on

    auto currentRes = ctx.NewCallable(node->Pos(), "Nth", { state, ctx.NewAtom(node->Pos(), 0)});
    add = ctx.WrapByCallableIf(!all, "ListUniq", std::move(add));
    if (!all) {
        // clang-format off
        auto id = ctx.Builder(node->Pos())
            .Lambda()
                .Param("x")
                .Arg("x")
            .Seal()
            .Build();
        // clang-format on

        // clang-format off
        add = ctx.Builder(node->Pos())
            .Callable("Filter")
                .Add(0, add)
                .Lambda(1)
                    .Param("item")
                    .Callable("Not")
                        .Callable(0, "Contains")
                            .Callable(0, "ToDict")
                                .Add(0, currentRes)
                                .Add(1, id)
                                .Add(2, id)
                                .List(3)
                                    .Atom(0, "Auto", TNodeFlags::Default)
                                    .Atom(1, "One", TNodeFlags::Default)
                                .Seal()
                            .Seal()
                            .Arg(1, "item")
                        .Seal()
                    .Seal()
                .Seal()
            .Seal()
            .Build();
        // clang-format on
    }

    auto res = ctx.NewCallable(node->Pos(), "Extend", { currentRes, add });
    auto p = ctx.NewList(node->Pos(), { res, add });
    auto foldLambdaBody = ctx.NewList(node->Pos(), { p, p});
    auto foldLambda = ctx.NewLambda(node->Pos(), ctx.NewArguments(node->Pos(), { itemArg, stateArg}), std::move(foldLambdaBody));
    // clang-format off
    auto foldMap = ctx.Builder(node->Pos())
        .Callable("FoldMap")
            .Callable(0, "ListFromRange")
                .Callable(0, "Uint32")
                    .Atom(0, 0)
                .Seal()
                .Callable(1, "Uint32")
                    .Atom(0, limit + 1)
                .Seal()
            .Seal()
            .List(1)
                .Add(0, init)
                .Add(1, init)
            .Seal()
            .Add(2, foldLambda)
        .Seal()
        .Build();
    // clang-format on

    // clang-format off
    return ctx.Builder(node->Pos())
        .Callable("Coalesce")
            .Callable(0, "Nth")
                .Callable(0, "ListLast")
                    .Callable(0, "ListTakeWhile")
                        .Callable(0, "ListExtend")
                            .Callable(0, "AsList")
                                .List(0)
                                    .Add(0, init)
                                    .Add(1, init)
                                .Seal()
                            .Seal()
                            .Add(1, foldMap)
                        .Seal()
                        .Lambda(1)
                            .Param("x")
                            .Callable("HasItems")
                                .Callable(0, "Nth")
                                    .Arg(0, "x")
                                    .Atom(1, 1)
                                .Seal()
                            .Seal()
                        .Seal()
                    .Seal()
                .Seal()
                .Atom(1, 0)
            .Seal()
            .Callable(1, "AsList")
            .Seal()
        .Seal()
        .Build();
    // clang-format on
}

} // namespace NYql
