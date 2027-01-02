#include "kqp_opt_equi_join_cbo.h"

#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_join_cost_based.h>
#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_make_join_hypergraph.h>
#include <ydb/library/yql/dq/opt/dq_opt.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_join.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <yql/essentials/utils/log/log.h>

namespace NKikimr::NKqp {

using namespace NYql::NNodes;
using NYql::TTypeAnnotationContext;
using NYql::TExprContext;
using NYql::TExprNode;
using NYql::TNodeFlags;
using NYql::TIssuesIds;
using NYql::NDq::BuildAtom;

void PropagateEquiJoinAliases(const TCoEquiJoin& equiJoin, TKqpStatsStore& kqpStats) {
    TTableAliasMap tableAliases;
    for (size_t i = 0; i + 2 < equiJoin.ArgCount(); ++i) {
        const auto input = equiJoin.Arg(i).Cast<TCoEquiJoinInput>();
        const auto scope = input.Scope().Maybe<TCoAtom>();
        if (!scope) {
            continue;
        }

        const auto stats = kqpStats.GetStats(input.List().Raw());
        if (!stats) {
            continue;
        }
        if (stats->Aliases) {
            stats->Aliases->insert(scope.Cast().StringValue());
        } else if (stats->TableAliases) {
            tableAliases.Merge(*stats->TableAliases);
        }
    }

    // Resolve names such as orders.id before applying the output renames.
    const auto settings = equiJoin.Arg(equiJoin.ArgCount() - 1);
    for (const auto& option : settings.Ref().Children()) {
        if (option->Head().IsAtom("rename")) {
            const TCoAtom from{option->Child(1)};
            const TCoAtom to{option->Child(2)};
            YQL_ENSURE(!from.Value().empty());
            if (!to.Value().empty()) {
                tableAliases.AddRename(from.StringValue(), to.StringValue());
            }
        }
    }

    if (tableAliases.Empty()) {
        return;
    }

    YQL_CLOG(TRACE, CoreDq) << "Propagate TableAliases for EquiJoin: " << tableAliases.ToString();
    auto stats = kqpStats.GetStats(equiJoin.Raw());
    if (!stats) {
        stats = std::make_shared<TOptimizerStatistics>();
        kqpStats.SetStats(equiJoin.Raw(), stats);
    }
    stats->TableAliases = MakeIntrusive<TTableAliasMap>(std::move(tableAliases));
}

bool KqpCollectJoinRelationsWithStats(
    TVector<std::shared_ptr<TRelOptimizerNode>>& rels,
    TKqpStatsStore& kqpStats,
    const TCoEquiJoin& equiJoin,
    const TJoinRelationFactory& makeRelation
) {
    if (equiJoin.ArgCount() < 3) {
        return false;
    }

    for (size_t i = 0; i < equiJoin.ArgCount() - 2; ++i) {
        auto input = equiJoin.Arg(i).Cast<TCoEquiJoinInput>();
        auto joinArg = input.List();

        auto stats = kqpStats.GetStats(joinArg.Raw());

        auto scope = input.Scope();
        if (!scope.Maybe<TCoAtom>()) {
            return false;
        }

        if (!stats) {
            YQL_CLOG(TRACE, CoreDq) << "Didn't find statistics for scope " << input.Scope().Cast<TCoAtom>().StringValue() << "\n";
            return false;
        }

        TStringBuf label = scope.Cast<TCoAtom>();
        auto rel = makeRelation(label, joinArg.Ptr(), *stats);
        rel->InputType = joinArg.Ref().GetTypeAnn();
        rels.push_back(std::move(rel));
    }
    return true;
}

namespace {

TString RelsToString(const TVector<std::shared_ptr<TRelOptimizerNode>>& rels) {
    TVector<TString> strs;
    strs.reserve(rels.size());

    for (const auto& rel : rels) {
        strs.push_back(rel->Label);
    }

    return "[" + JoinSeq(", ", strs) + "]";
}

// Resolve each EquiJoin scope against the same leaves used for statistics.
// CBO computes the intermediate estimates when it considers a join.
std::shared_ptr<TJoinOptimizerNode> ConvertToJoinTree(
    const TCoEquiJoinTuple& joinTuple,
    const TVector<std::shared_ptr<TRelOptimizerNode>>& rels
) {
    auto input = [&](const TExprBase& child) -> std::shared_ptr<IBaseOptimizerNode> {
        if (child.Maybe<TCoEquiJoinTuple>()) {
            return ConvertToJoinTree(child.Cast<TCoEquiJoinTuple>(), rels);
        }
        const auto scope = child.Cast<TCoAtom>().StringValue();
        const auto it = std::find_if(rels.begin(), rels.end(), [&](const auto& rel) {
            return scope == rel->Label;
        });
        Y_ENSURE(it != rels.end(), "Unknown EquiJoin scope " << scope << " in " << RelsToString(rels));
        return *it;
    };
    const auto left = input(joinTuple.LeftScope());
    const auto right = input(joinTuple.RightScope());

    TVector<TJoinColumn> leftKeys;
    TVector<TJoinColumn> rightKeys;

    size_t joinKeysCount = joinTuple.LeftKeys().Size() / 2;
    for (size_t i = 0; i < joinKeysCount; ++i) {
        size_t keyIndex = i * 2;

        auto leftScope = joinTuple.LeftKeys().Item(keyIndex).StringValue();
        auto leftColumn = joinTuple.LeftKeys().Item(keyIndex + 1).StringValue();
        leftKeys.push_back(TJoinColumn(leftScope, leftColumn));

        auto rightScope = joinTuple.RightKeys().Item(keyIndex).StringValue();
        auto rightColumn = joinTuple.RightKeys().Item(keyIndex + 1).StringValue();
        rightKeys.push_back(TJoinColumn(rightScope, rightColumn));
    }

    const auto linkSettings = GetEquiJoinLinkSettings(joinTuple.Options().Ref());
    return std::make_shared<TJoinOptimizerNode>(left, right, leftKeys, rightKeys, ConvertToJoinKind(joinTuple.Type().StringValue()), EJoinAlgoType::Undefined,
        linkSettings.LeftHints.contains("any"), linkSettings.RightHints.contains("any"));
}

TExprBase BuildPostJoinFilter(const TExprBase& input, const TJoinOptimizerNode& join, TExprContext& ctx) {
    if (join.PostJoinConditions.empty()) {
        return input;
    }
    auto row = ctx.NewArgument(input.Pos(), "row");
    TExprNode::TListType conditions;
    for (const auto& [left, right] : join.PostJoinConditions) {
        auto member = [&](const TJoinColumn& column) {
            return ctx.NewCallable(input.Pos(), "Member", {row,
                ctx.NewAtom(input.Pos(), NYql::FullColumnName(column.RelName, column.AttributeNameWithAliases))});
        };
        conditions.push_back(ctx.NewCallable(input.Pos(), IsEqualNullsKey(left, right) ? "IsNotDistinctFrom" : "==",
            {member(left), member(right)}));
    }
    auto predicate = conditions.size() == 1 ? conditions.front() : ctx.NewCallable(input.Pos(), "And", std::move(conditions));
    predicate = ctx.NewCallable(input.Pos(), "Coalesce", {predicate,
        ctx.NewCallable(input.Pos(), "Bool", {ctx.NewAtom(input.Pos(), "false")})});
    // Pushing this filter back into ON would change the key used to select an ANY row.
    predicate = ctx.WrapByCallableIf(join.LeftAny || join.RightAny, "NoPush", std::move(predicate));
    auto body = ctx.NewCallable(input.Pos(), "OptionalIf", {std::move(predicate), row});
    return TExprBase(ctx.NewCallable(input.Pos(), "FlatMap", {input.Ptr(),
        ctx.NewLambda(input.Pos(), ctx.NewArguments(input.Pos(), {row}), std::move(body))}));
}

/**
 * Build a join tree that will replace the original join tree in equiJoin
 * TODO: Add join implementations here
*/
TExprBase BuildTree(
    TTypeAnnotationContext& typeCtx,
    TExprContext& ctx,
    const TCoEquiJoin& equiJoin,
    std::shared_ptr<TJoinOptimizerNode>& reorderResult,
    TVector<TExprBase>& inputs,
    TKqpStatsStore& kqpStats
) {
    auto buildArg = [&](const std::shared_ptr<IBaseOptimizerNode>& node) -> TExprBase {
        if (node->Kind == RelNodeType) {
            return BuildAtom(std::static_pointer_cast<TRelOptimizerNode>(node)->Label, equiJoin.Pos(), ctx);
        }
        auto join = std::static_pointer_cast<TJoinOptimizerNode>(node);
        auto tree = BuildTree(typeCtx, ctx, equiJoin, join, inputs, kqpStats);
        if (join->PostJoinConditions.empty()) {
            return tree;
        }
        // A filtered subtree becomes an EquiJoin input with the same qualified columns.
        TVector<TExprBase> childInputs;
        const auto subtreeLabels = join->Labels();
        EraseIf(inputs, [&](const TExprBase& input) {
            const auto scope = input.Cast<TCoEquiJoinInput>().Scope();
            const auto label = scope.Ref().IsAtom() ? scope.Ref().Content() : scope.Ref().Head().Content();
            if (Find(subtreeLabels, label) == subtreeLabels.end()) {
                return false;
            }
            childInputs.push_back(input);
            return true;
        });
        childInputs.push_back(tree);
        childInputs.emplace_back(ctx.NewList(equiJoin.Pos(), {}));
        auto child = Build<TCoEquiJoin>(ctx, equiJoin.Pos()).Add(childInputs).Done();
        join->StatsBeforeFilter->CBOFired = true;
        kqpStats.SetStats(child.Raw(), join->StatsBeforeFilter);
        auto filtered = BuildPostJoinFilter(child, *join, ctx);
        kqpStats.SetStats(filtered.Raw(), std::make_shared<TOptimizerStatistics>(join->Stats));
        TExprNode::TListType labels;
        for (const auto& label : subtreeLabels) {
            labels.push_back(ctx.NewAtom(equiJoin.Pos(), label));
        }
        inputs.emplace_back(ctx.NewList(equiJoin.Pos(), {filtered.Ptr(), ctx.NewList(equiJoin.Pos(), std::move(labels))}));
        return BuildAtom(subtreeLabels.front(), equiJoin.Pos(), ctx);
    };
    auto leftArg = buildArg(reorderResult->LeftArg);
    auto rightArg = buildArg(reorderResult->RightArg);

    TVector<TExprBase> leftJoinColumns;
    TVector<TExprBase> rightJoinColumns;

    // Build join conditions
    for (const auto& leftKey : reorderResult->LeftJoinKeys) {
        leftJoinColumns.push_back(BuildAtom(leftKey.RelName, equiJoin.Pos(), ctx));
        leftJoinColumns.push_back(BuildAtom(leftKey.AttributeNameWithAliases, equiJoin.Pos(), ctx));
    }
    for (const auto& rightKey : reorderResult->RightJoinKeys) {
        rightJoinColumns.push_back(BuildAtom(rightKey.RelName, equiJoin.Pos(), ctx));
        rightJoinColumns.push_back(BuildAtom(rightKey.AttributeNameWithAliases, equiJoin.Pos(), ctx));
    }

    TExprNode::TListType options(1U,
        ctx.Builder(equiJoin.Pos())
            .List()
                .Atom(0, "join_algo", TNodeFlags::Default)
                .Atom(1, ToString(reorderResult->JoinAlgo), TNodeFlags::Default)
            .Seal()
        .Build()
    );

    if (reorderResult->LeftAny) {
        options.emplace_back(ctx.Builder(equiJoin.Pos())
            .List()
                .Atom(0, "left", TNodeFlags::Default)
                .Atom(1, "any", TNodeFlags::Default)
            .Seal()
        .Build());
    }

    if (reorderResult->RightAny) {
        options.emplace_back(ctx.Builder(equiJoin.Pos())
            .List()
                .Atom(0, "right", TNodeFlags::Default)
                .Atom(1, "any", TNodeFlags::Default)
            .Seal()
        .Build());
    }

    // Omit the per-side EquiJoin option for a reused input.
    auto addShuffle = [&](const TVector<TJoinColumn>& shuffleBy, TStringBuf optName) {
        if (shuffleBy.empty()) {
            return;
        }
        TExprNode::TListType shuffleByExpr;
        shuffleByExpr.reserve(shuffleBy.size());
        for (const auto& column : shuffleBy) {
            shuffleByExpr.emplace_back(
                ctx.Builder(equiJoin.Pos())
                    .List()
                        .Atom(0, column.RelName)
                        .Atom(1, column.AttributeName)
                    .Seal()
                .Build()
            );
        }
        options.emplace_back(
            Build<TExprList>(ctx, equiJoin.Pos())
                .Add<TCoAtom>()
                    .Build(optName)
                .Add(std::move(shuffleByExpr))
            .Done().Ptr()
        );
    };

    addShuffle(reorderResult->ShuffleLeftSideBy, "shuffle_lhs_by");
    addShuffle(reorderResult->ShuffleRightSideBy, "shuffle_rhs_by");

    kqpStats.JoinShufflings.Add(reorderResult->Labels(), reorderResult->Stats.LogicalOrderings);

    // Build the final output
    return Build<TCoEquiJoinTuple>(ctx,equiJoin.Pos())
        .Type(BuildAtom(ConvertToJoinString(reorderResult->JoinType),equiJoin.Pos(),ctx))
        .LeftScope(leftArg)
        .RightScope(rightArg)
        .LeftKeys()
            .Add(leftJoinColumns)
            .Build()
        .RightKeys()
            .Add(rightJoinColumns)
            .Build()
        .Options()
            .Add(std::move(options))
            .Build()
        .Done();
}

/**
 * Rebuild the equiJoinOperator with a new tree, that was obtained by optimizing join order
*/
TExprBase RearrangeEquiJoinTree(
    TTypeAnnotationContext& typeCtx,
    TExprContext& ctx, const TCoEquiJoin& equiJoin,
    std::shared_ptr<TJoinOptimizerNode> reorderResult,
    TKqpStatsStore& kqpStats
) {
    TVector<TExprBase> joinArgs;
    for (size_t i = 0; i < equiJoin.ArgCount() - 2; i++){
        joinArgs.push_back(equiJoin.Arg(i));
    }
    auto tree = BuildTree(typeCtx, ctx, equiJoin, reorderResult, joinArgs, kqpStats);
    joinArgs.push_back(tree);
    const bool filter = !reorderResult->PostJoinConditions.empty();
    const auto settings = equiJoin.Arg(equiJoin.ArgCount() - 1);
    joinArgs.emplace_back(filter ? RemoveSetting(settings.Ref(), "rename", ctx) : settings.Ptr());
    auto rebuilt = Build<TCoEquiJoin>(ctx, equiJoin.Pos()).Add(joinArgs).Done();
    if (!filter) {
        return rebuilt;
    }
    reorderResult->StatsBeforeFilter->CBOFired = true;
    kqpStats.SetStats(rebuilt.Raw(), reorderResult->StatsBeforeFilter);
    auto result = BuildPostJoinFilter(rebuilt, *reorderResult, ctx);
    const auto renames = LoadJoinRenameMap(settings.Ref());
    if (!renames.empty()) {
        // Project last because the residual may need a column removed by the projection.
        const auto type = equiJoin.Ref().GetTypeAnn()->Cast<NYql::TListExprType>()->GetItemType()->Cast<NYql::TStructExprType>();
        result = Build<TCoMap>(ctx, equiJoin.Pos()).Input(result)
            .Lambda(BuildJoinRenameLambda(equiJoin.Pos(), renames, *type, ctx)).Done();
    }
    return result;
}

} // namespace

void CollectInterestingOrderingsFromJoinTree(
    const NYql::NNodes::TExprBase& equiJoinNode,
    TFDStorage& fdStorage,
    TKqpStatsStore& kqpStats
) {
    Y_ENSURE(equiJoinNode.Maybe<TCoEquiJoin>());

    auto equiJoin = equiJoinNode.Cast<TCoEquiJoin>();
    auto stats = kqpStats.GetStats(equiJoinNode.Raw());
    TTableAliasMap* tableAliases = nullptr;
    if (stats) {
        tableAliases = stats->TableAliases.Get();
    }

    TVector<std::shared_ptr<TRelOptimizerNode>> rels;
    for (size_t i = 0; i < equiJoin.ArgCount() - 2; ++i) {
        auto input = equiJoin.Arg(i).Cast<TCoEquiJoinInput>();

        auto scope = input.Scope();
        if (!scope.Maybe<TCoAtom>()) {
            continue;
        }

        TString label = scope.Cast<TCoAtom>().StringValue();
        TOptimizerStatistics dummy;
        rels.emplace_back(std::make_shared<TRelOptimizerNode>(label, std::move(dummy)));
        rels.back()->InputType = input.List().Ref().GetTypeAnn();
    }

    auto joinTuple = equiJoin.Arg(equiJoin.ArgCount() - 2).Cast<TCoEquiJoinTuple>();
    std::shared_ptr<TJoinOptimizerNode> joinTree;

    try {
        joinTree = ConvertToJoinTree(joinTuple, rels);
    } catch (const std::exception& e) {
        YQL_CLOG(TRACE, CoreDq) << "Error while converting join tree: " << e.what();
        return;
    }

    auto hypergraph = MakeJoinHypergraph<std::bitset<256>>(joinTree, {}, false);
    THashSet<TString> interestingOrderingIdxes;
    interestingOrderingIdxes.reserve(hypergraph.GetEdges().size());
    for (const auto& edge: hypergraph.GetEdges()) {
        for (const auto& [lhs, rhs]: Zip(edge.LeftJoinKeys, edge.RightJoinKeys)) {
            fdStorage.AddFD(lhs, rhs, TFunctionalDependency::EEquivalence, false, tableAliases);
        }

        TString idx;
        idx = ToString(fdStorage.AddInterestingOrdering(edge.LeftJoinKeys, TOrdering::EShuffle, tableAliases));
        interestingOrderingIdxes.insert(std::move(idx));
        idx = ToString(fdStorage.AddInterestingOrdering(edge.RightJoinKeys, TOrdering::EShuffle, tableAliases));
        interestingOrderingIdxes.insert(std::move(idx));
    }

    YQL_CLOG(TRACE, CoreDq) << "Collected EquiJoin interesting ordering idxes: " << JoinSeq(", ", interestingOrderingIdxes);
}

TExprBase KqpOptimizeEquiJoinWithCosts(
    const TExprBase& node,
    TExprContext& ctx,
    TTypeAnnotationContext& typesCtx,
    TKqpStatsStore& kqpStats,
    IProviderContext& provider,
    const TJoinRelationFactory& makeRelation,
    const TEquiJoinCBOOptions& options
) {
    if (options.OptLevel <= 1) {
        return node;
    }

    if (!node.Maybe<TCoEquiJoin>()) {
        return node;
    }
    auto equiJoin = node.Cast<TCoEquiJoin>();
    YQL_ENSURE(equiJoin.ArgCount() >= 4);

    auto stats = kqpStats.GetStats(equiJoin.Raw());
    if (stats && stats->CBOFired) {
        return node;
    }

    if (options.CBOStats) {
        ++options.CBOStats->TreesTotal;
    }

    if (stats && stats->TableAliases) {
        YQL_CLOG(TRACE, CoreDq) << "EquiJoin propagated aliases: " << stats->TableAliases->ToString();
    }

    YQL_CLOG(TRACE, CoreDq) << "Optimizing join with costs for equijoin(" << reinterpret_cast<uintptr_t>(equiJoin.Raw()) << ")";

    TVector<std::shared_ptr<TRelOptimizerNode>> rels;

    if (!KqpCollectJoinRelationsWithStats(rels, kqpStats, equiJoin, makeRelation)) {
        ctx.AddWarning(
            YqlIssue(ctx.GetPosition(equiJoin.Pos()), TIssuesIds::CBO_MISSING_TABLE_STATS,
            "Cost Based Optimizer could not be applied to this query: couldn't load statistics"
            )
        );
        return node;
    }

    YQL_CLOG(TRACE, CoreDq) << "All statistics for join in place";

    // Level 2 only optimizes column-store joins. Higher levels can include
    // row stores, but this pass still disables shuffle reuse for them.
    const bool hasRowStorage = std::any_of(rels.begin(), rels.end(), [](const auto& rel) {
        return rel->Stats.StorageType == EStorageType::RowStorage;
    });
    if (options.OptLevel == 2 && hasRowStorage) {
        return node;
    }

    if (options.EquiJoinCounter) {
        ++*options.EquiJoinCounter;
    }
    const auto optimizer = std::unique_ptr<IOptimizerNew>(MakeNativeOptimizerNew(
        provider, options.Settings, ctx, options.EnableShuffleElimination && !hasRowStorage,
        kqpStats.ShufflingsFSM, stats ? stats->TableAliases.Get() : nullptr));

    auto joinTuple = equiJoin.Arg(equiJoin.ArgCount() - 2).Cast<TCoEquiJoinTuple>();

    auto joinTree = ConvertToJoinTree(joinTuple, rels);

    if (NYql::NLog::YqlLogger().NeedToLog(NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE)) {
        std::stringstream str;
        str << "Converted join tree:\n";
        joinTree->Print(str);
        YQL_CLOG(TRACE, CoreDq) << str.str();
    }

    const auto search = [&] {
        YQL_PROFILE_SCOPE(TRACE, "CBO");
        joinTree = optimizer->JoinSearch(joinTree, options.Hints, options.CBOStats);
    };
    if (options.RunSearch) {
        options.RunSearch(search);
    } else {
        search();
    }

    if (NYql::NLog::YqlLogger().NeedToLog(NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE)) {
        std::stringstream str;
        str << "Optimized join tree:\n";
        joinTree->Print(str);
        YQL_CLOG(TRACE, CoreDq) << str.str();
    }

    TExprBase res = RearrangeEquiJoinTree(typesCtx, ctx, equiJoin, joinTree, kqpStats);
    joinTree->Stats.CBOFired = true;
    kqpStats.SetStats(res.Raw(), std::make_shared<TOptimizerStatistics>(joinTree->Stats));
    YQL_CLOG(TRACE, CoreDq) << kqpStats.JoinShufflings.ToString();
    return res;
}

} // namespace NKikimr::NKqp
