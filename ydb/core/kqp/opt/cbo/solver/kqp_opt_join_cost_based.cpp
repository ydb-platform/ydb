#include "kqp_opt_join_cost_based.h"
#include "kqp_opt_join_condition_completion.h"
#include "kqp_opt_dphyp_solver.h"
#include "kqp_opt_make_join_hypergraph.h"
#include "kqp_opt_cbo_latency_predictor.h"

#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/yql_join.h>
#include <yql/essentials/core/yql_opt_utils.h>
#include <yql/essentials/core/yql_expr_optimize.h>
#include <ydb/library/yql/dq/opt/dq_opt.h>
#include <yql/essentials/utils/log/log.h>

#include <chrono>

namespace NKikimr::NKqp {

using namespace NYql::NNodes;
using NYql::TTypeAnnotationContext;
using NYql::TExprContext;
using NYql::TExprNode;
using NYql::TNodeFlags;
using NYql::TIssuesIds;
using NYql::NDq::BuildAtom;

/*
 * Collects EquiJoin inputs with statistics for cost based optimization
 */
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
        if (!scope.Maybe<TCoAtom>()){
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

TString RelsToString(const TVector<std::shared_ptr<TRelOptimizerNode>>& rels) {
    TVector<TString> strs;
    strs.reserve(rels.size());

    for (const auto& rel: rels) {
        strs.push_back(rel->Label);
    }

    return "[" + JoinSeq(", ", strs) + "]";
}

/**
 * Convert JoinTuple from AST into an internal representation of a optimizer plan
 * This procedure also hooks up rels with statistics to the leaf nodes of the plan
 * Statistics for join nodes are not computed
*/
std::shared_ptr<TJoinOptimizerNode> ConvertToJoinTree(
    const TCoEquiJoinTuple& joinTuple,
    const TVector<std::shared_ptr<TRelOptimizerNode>>& rels
) {

    std::shared_ptr<IBaseOptimizerNode> left;
    std::shared_ptr<IBaseOptimizerNode> right;

    if (joinTuple.LeftScope().Maybe<TCoEquiJoinTuple>()) {
        left = ConvertToJoinTree(joinTuple.LeftScope().Cast<TCoEquiJoinTuple>(), rels);
    }
    else {
        auto scope = joinTuple.LeftScope().Cast<TCoAtom>().StringValue();
        auto it = find_if(rels.begin(), rels.end(), [scope] (const std::shared_ptr<TRelOptimizerNode>& n) {
            return scope == n->Label;
        } );
        Y_ENSURE(it != rels.end(), "Left scope not found in rels, scope: " << scope << ", rels: " << RelsToString(rels));
        left = *it;
    }

    if (joinTuple.RightScope().Maybe<TCoEquiJoinTuple>()) {
        right = ConvertToJoinTree(joinTuple.RightScope().Cast<TCoEquiJoinTuple>(), rels);
    }
    else {
        auto scope = joinTuple.RightScope().Cast<TCoAtom>().StringValue();
        auto it = find_if(rels.begin(), rels.end(), [scope] (const std::shared_ptr<TRelOptimizerNode>& n) {
            return scope == n->Label;
        });

        Y_ENSURE(it != rels.end(), TStringBuilder{} << "Right scope not found in rels, scope: " << scope << ", rels: " << RelsToString(rels));
        right =  *it;
    }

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

static bool HasMixedJoinKeyTypes(const TCoEquiJoinTuple& tuple, const NYql::TJoinLabels& labels) {
    for (size_t i = 0; i < tuple.LeftKeys().Size(); i += 2) {
        const auto leftType = labels.FindColumn(tuple.LeftKeys().Item(i).Value(), tuple.LeftKeys().Item(i + 1).Value());
        const auto rightType = labels.FindColumn(tuple.RightKeys().Item(i).Value(), tuple.RightKeys().Item(i + 1).Value());
        if (!leftType || !rightType || !IsSameAnnotation(*RemoveOptionalType(*leftType), *RemoveOptionalType(*rightType))) {
            return true;
        }
    }

    const auto left = tuple.LeftScope().Maybe<TCoEquiJoinTuple>();
    const auto right = tuple.RightScope().Maybe<TCoEquiJoinTuple>();
    return (left && HasMixedJoinKeyTypes(left.Cast(), labels)) || (right && HasMixedJoinKeyTypes(right.Cast(), labels));
}

static bool HasMixedJoinKeyTypes(const TCoEquiJoin& join, TExprContext& ctx) {
    NYql::TJoinLabels labels;
    for (size_t i = 0; i < join.ArgCount() - 2; ++i) {
        const auto input = join.Arg(i).Cast<TCoEquiJoinInput>();
        const auto* type = GetSeqItemType(input.List().Ref().GetTypeAnn())->Cast<NYql::TStructExprType>();
        if (labels.Add(ctx, *input.Scope().Ptr(), type)) {
            return true;
        }
    }
    return HasMixedJoinKeyTypes(join.Arg(join.ArgCount() - 2).Cast<TCoEquiJoinTuple>(), labels);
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
    TShufflingOrderingsByJoinLabels* shufflingOrderingsByJoinLabels,
    TVector<TExprBase>& inputs,
    TKqpStatsStore& kqpStats
) {
    auto buildArg = [&](const std::shared_ptr<IBaseOptimizerNode>& node) -> TExprBase {
        if (node->Kind == RelNodeType) {
            return BuildAtom(std::static_pointer_cast<TRelOptimizerNode>(node)->Label, equiJoin.Pos(), ctx);
        }
        auto join = std::static_pointer_cast<TJoinOptimizerNode>(node);
        auto tree = BuildTree(typeCtx, ctx, equiJoin, join, shufflingOrderingsByJoinLabels, inputs, kqpStats);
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
        auto stats = std::make_shared<TOptimizerStatistics>(join->Stats);
        stats->CBOFired = true;
        kqpStats.SetStats(child.Raw(), stats);
        auto filtered = BuildPostJoinFilter(child, *join, ctx);
        kqpStats.SetStats(filtered.Raw(), stats);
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

    // Emit "shuffle_lhs_by"/"shuffle_rhs_by" equi-join options from the join node's per-side
    // shuffle-by requirements. Empty => no option emitted => shuffle eliminated.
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

    if (shufflingOrderingsByJoinLabels) {
        shufflingOrderingsByJoinLabels->Add(
            reorderResult->Labels(),
            reorderResult->Stats.LogicalOrderings
        );
    }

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
    TShufflingOrderingsByJoinLabels* shufflingOrderingsByJoinLabels,
    TKqpStatsStore& kqpStats
) {
    TVector<TExprBase> joinArgs;
    for (size_t i = 0; i < equiJoin.ArgCount() - 2; i++){
        joinArgs.push_back(equiJoin.Arg(i));
    }
    auto tree = BuildTree(typeCtx, ctx, equiJoin, reorderResult, shufflingOrderingsByJoinLabels, joinArgs, kqpStats);
    joinArgs.push_back(tree);
    const bool filter = !reorderResult->PostJoinConditions.empty();
    const auto settings = equiJoin.Arg(equiJoin.ArgCount() - 1);
    joinArgs.emplace_back(filter ? RemoveSetting(settings.Ref(), "rename", ctx) : settings.Ptr());
    auto rebuilt = Build<TCoEquiJoin>(ctx, equiJoin.Pos()).Add(joinArgs).Done();
    if (!filter) {
        return rebuilt;
    }
    auto stats = std::make_shared<TOptimizerStatistics>(reorderResult->Stats);
    stats->CBOFired = true;
    kqpStats.SetStats(rebuilt.Raw(), stats);
    auto result = BuildPostJoinFilter(rebuilt, *reorderResult, ctx);
    const auto renames = LoadJoinRenameMap(settings.Ref());
    if (!renames.empty()) {
        // Projection may remove columns used by the residual; perform it last.
        const auto type = equiJoin.Ref().GetTypeAnn()->Cast<NYql::TListExprType>()->GetItemType()->Cast<NYql::TStructExprType>();
        result = Build<TCoMap>(ctx, equiJoin.Pos()).Input(result)
            .Lambda(BuildJoinRenameLambda(equiJoin.Pos(), renames, *type, ctx)).Done();
    }
    return result;
}

/*
 * Recursively computes statistics for a join tree
 */
void ComputeStatistics(const std::shared_ptr<TJoinOptimizerNode>& join, IProviderContext& ctx) {
    if (join->LeftArg->Kind == EOptimizerNodeKind::JoinNodeType) {
        ComputeStatistics(static_pointer_cast<TJoinOptimizerNode>(join->LeftArg), ctx);
    }
    if (join->RightArg->Kind == EOptimizerNodeKind::JoinNodeType) {
        ComputeStatistics(static_pointer_cast<TJoinOptimizerNode>(join->RightArg), ctx);
    }
    join->Stats = TOptimizerStatistics(
        ctx.ComputeJoinStatsV2(
            join->LeftArg->Stats,
            join->RightArg->Stats,
            join->LeftJoinKeys,
            join->RightJoinKeys,
            EJoinAlgoType::GraceJoin,
            join->JoinType,
            nullptr,
            false,
            false,
            nullptr
        )
    );
}

class TOptimizerNativeNew: public IOptimizerNew {
public:
    TOptimizerNativeNew(
        IProviderContext& ctx,
        const TCBOSettings& optimizerSettings,
        TExprContext& exprCtx,
        bool enableShuffleElimination,
        TSimpleSharedPtr<TOrderingsStateMachine> orderingsFSM,
        TTableAliasMap* tableAliases
    )
        : IOptimizerNew(ctx)
        , OptimizerSettings_(optimizerSettings)
        , ExprCtx(exprCtx)
        , EnableShuffleElimination(enableShuffleElimination && orderingsFSM != nullptr)
        , OrderingsFSM(orderingsFSM)
        , TableAliases(tableAliases)
    {}

    std::shared_ptr<TJoinOptimizerNode> JoinSearch(
        const std::shared_ptr<TJoinOptimizerNode>& joinTree,
        const TOptimizerHints& hints = {},
        TCBOOptimizerStats* stats = nullptr
    ) override {
        auto relsCount = joinTree->Labels().size();

        if (EnableShuffleElimination && relsCount <= OptimizerSettings_.ShuffleEliminationJoinNumCutoff) {
            return JoinSearchImpl<TNodeSet64, TDPHypSolverShuffleElimination<TNodeSet64>>(joinTree, false, hints, stats);
        } else if (relsCount <= 64) { // The algorithm is more efficient.
            return JoinSearchImpl<TNodeSet64, TDPHypSolverClassic<TNodeSet64>>(joinTree, EnableShuffleElimination, hints, stats);
        } else if (64 < relsCount && relsCount <= 128) {
            return JoinSearchImpl<TNodeSet128, TDPHypSolverClassic<TNodeSet128>>(joinTree, EnableShuffleElimination, hints, stats);
        } else if (128 < relsCount && relsCount <= 192) {
            return JoinSearchImpl<TNodeSet192, TDPHypSolverClassic<TNodeSet192>>(joinTree, EnableShuffleElimination, hints, stats);
        }

        ComputeStatistics(joinTree, this->Pctx);
        return joinTree;
    }

    void DisableShuffleElimination() {
        EnableShuffleElimination = false;
    }

private:
    using TNodeSet64 = std::bitset<64>;
    using TNodeSet128 = std::bitset<128>;
    using TNodeSet192 = std::bitset<192>;

    template <typename TNodeSet, typename TDpHypImpl>
    auto GetDPHypImpl(TJoinHypergraph<TNodeSet>& hypergraph) {
        if (EnableShuffleElimination) {
            TOrderingStatesAssigner<TNodeSet> assigner(hypergraph, TableAliases);
            assigner.Assign(*OrderingsFSM);
        }

        auto hardTimeout = std::chrono::milliseconds(OptimizerSettings_.CBOHardTimeout);
        if constexpr (std::is_same_v<TDpHypImpl, TDPHypSolverClassic<TNodeSet>>) {
            return TDPHypSolverClassic<TNodeSet>(hypergraph, this->Pctx, hardTimeout);
        } else if constexpr (std::is_same_v<TDpHypImpl, TDPHypSolverShuffleElimination<TNodeSet>>) {
            return TDPHypSolverShuffleElimination<TNodeSet>(hypergraph, this->Pctx, *OrderingsFSM, hardTimeout);
        } else {
            static_assert(false, "No such DPHyp implementation");
        }
    }

    template <typename TNodeSet, typename TDPHypImpl>
    std::shared_ptr<TJoinOptimizerNode> JoinSearchImpl(
        const std::shared_ptr<TJoinOptimizerNode>& joinTree,
        bool postEnumerationShuffleElimination /* we eliminate shuffles during enum algo only in case of TDPHypSolverShuffleElimination */,
        const TOptimizerHints& hints = {},
        TCBOOptimizerStats* stats = nullptr
    ) {
        TJoinHypergraph<TNodeSet> hypergraph = MakeJoinHypergraph<TNodeSet>(joinTree, hints);
        TDPHypImpl solver = GetDPHypImpl<TNodeSet, TDPHypImpl>(hypergraph);
        YQL_CLOG(TRACE, CoreDq) << "Enumeration algorithm chosen: " << solver.Type();

        // Use fast ML model to predict approximately how long it would take to run full CBO
        // on this query and find the optimal plan
        ui64 approxNanosToOptimize = PredictCBOTime(hypergraph);
        ui64 approxMillisToOptimize = static_cast<ui64>(std::ceil(approxNanosToOptimize / 1'000'000.0));
        ui64 timeBudgetNanos = OptimizerSettings_.CBOTimeout /* Millis */ * 1'000'000ULL;

        std::string timeBudgetStr = FormatTime(timeBudgetNanos);
        std::string predictedCBOTimeStr = FormatTime(approxNanosToOptimize);

        YQL_CLOG(TRACE, CoreDq) << "CBO is predicted to take " << predictedCBOTimeStr
                                << " (" << approxNanosToOptimize << ")";

        if (approxNanosToOptimize > timeBudgetNanos) {
            YQL_CLOG(TRACE, CoreDq) << "CBO time budget exceeded: "
                                    << predictedCBOTimeStr << " > " << timeBudgetStr
                                    << " - CBO disabled for this query";

            TStringBuilder message;
            message << "Cost based optimizer was disabled for this query because predicted "
                    << "optimization time (it will take approximately " << predictedCBOTimeStr << ") "
                    << "exceeds given time budget (" << timeBudgetStr << "). "
                    << "Use PRAGMA ydb.CBOTimeout='" << approxMillisToOptimize << "' "
                    << "or higher to run CBO for this query anyway.";

            ExprCtx.AddWarning(
                YqlIssue(
                    {}, TIssuesIds::CBO_ENUM_LIMIT_REACHED,
                    message
                )
            );
            ComputeStatistics(joinTree, this->Pctx);
            return joinTree;
        }

        std::shared_ptr<TJoinOptimizerNodeInternal> bestJoinOrder;
        try {
            bestJoinOrder = solver.Solve(hints);
        } catch (const std::exception& e) {
            YQL_CLOG(WARN, CoreDq) << "CBO hard timeout exceeded, falling back to default join order: " << e.what();
            ExprCtx.AddWarning(YqlIssue(
                {}, TIssuesIds::CBO_ENUM_LIMIT_REACHED,
                TStringBuilder() << "Cost based optimizer timed out and was disabled for this query. "
                                 << "Use PRAGMA ydb.CBOHardTimeout='"
                                 << OptimizerSettings_.CBOHardTimeout << "' or higher to extend the time budget."
            ));
            ComputeStatistics(joinTree, this->Pctx);
            return joinTree;
        }
        if (postEnumerationShuffleElimination) {
            Y_ENSURE(OrderingsFSM != nullptr);

            EliminateShuffles(hypergraph, bestJoinOrder, *OrderingsFSM);
        }

        auto resTree = ConvertFromInternal(bestJoinOrder, EnableShuffleElimination, OrderingsFSM? &OrderingsFSM->FDStorage: nullptr);

        AddMissingConditions(hypergraph, resTree);
        if (stats) {
            ++stats->TreesOptimized;
        }
        return resTree;
    }

    // If enumeration algorithm doesn't support shuffle elimination (dphyp classic for ex.) - we do post eliminate with this function.
    template <typename TNodeSet>
    void EliminateShuffles(
        TJoinHypergraph<TNodeSet>& graph,
        const std::shared_ptr<IBaseOptimizerNode>& node,
        TOrderingsStateMachine& fsm
    ) {
        if (node->Kind != EOptimizerNodeKind::JoinNodeType) {
            return;
        }

        auto joinNode = std::static_pointer_cast<TJoinOptimizerNodeInternal>(node);

        auto& left = joinNode->LeftArg;
        EliminateShuffles(graph, left, fsm);
        auto& right = joinNode->RightArg;
        EliminateShuffles(graph, right, fsm);

        TNodeSet lhsNodes = graph.GetNodesByRelNames(joinNode->LeftArg->Labels());
        TNodeSet rhsNodes = graph.GetNodesByRelNames(joinNode->RightArg->Labels());
        auto edge = graph.FindEdgeBetween(lhsNodes, rhsNodes);
        Y_ASSERT(edge != nullptr);

        std::int64_t leftJoinKeysOrderingIdx = edge->LeftJoinKeysShuffleOrderingIdx;
        std::int64_t rightJoinKeysOrderingIdx = edge->RightJoinKeysShuffleOrderingIdx;

        joinNode->Stats.LogicalOrderings = fsm.CreateState();
        switch (joinNode->JoinAlgo) {
            case EJoinAlgoType::GraceJoin:
            case EJoinAlgoType::ReverseBlockJoin:
            {
                /* look at dphyp shuffle elimination EmitCsgCmp function. it has the same logic. */

                bool lhsShuffled =
                    left->Stats.LogicalOrderings.HasState() &&
                    left->Stats.LogicalOrderings.ContainsShuffle(leftJoinKeysOrderingIdx) &&
                    left->Stats.LogicalOrderings.GetShuffleHashFuncArgsCount() == static_cast<std::int64_t>(edge->LeftJoinKeys.size());

                bool rhsShuffled =
                    right->Stats.LogicalOrderings.HasState() &&
                    right->Stats.LogicalOrderings.ContainsShuffle(rightJoinKeysOrderingIdx) &&
                    right->Stats.LogicalOrderings.GetShuffleHashFuncArgsCount() == static_cast<std::int64_t>(edge->RightJoinKeys.size());

                if (lhsShuffled && rhsShuffled /* we don't support not shuffling two inputs in the execution, so we must shuffle at least one*/) {
                    if (left->Stats.ByteSize < right->Stats.ByteSize) {
                        lhsShuffled = false;
                    } else {
                        rhsShuffled = false;
                    }
                }

                joinNode->ShuffleLeftSideByOrderingIdx = lhsShuffled
                    ? TJoinOptimizerNodeInternal::DontShuffle : leftJoinKeysOrderingIdx;
                joinNode->ShuffleRightSideByOrderingIdx = rhsShuffled
                    ? TJoinOptimizerNodeInternal::DontShuffle : rightJoinKeysOrderingIdx;

                joinNode->Stats.LogicalOrderings.SetOrdering(leftJoinKeysOrderingIdx);

                break;
            }
            case EJoinAlgoType::MapJoin:
            case EJoinAlgoType::LookupJoin: {
                joinNode->Stats.LogicalOrderings = left->Stats.LogicalOrderings;
                break;
            }
            case EJoinAlgoType::LookupJoinReverse: {
                joinNode->Stats.LogicalOrderings = right->Stats.LogicalOrderings;
                break;
            }
            default:
                Y_UNUSED(joinNode->JoinAlgo);
        }

        joinNode->Stats.LogicalOrderings.InduceNewOrderings(
            left->Stats.LogicalOrderings.GetFDs() | right->Stats.LogicalOrderings.GetFDs() | edge->FDs
        );
    }

private:
    TCBOSettings OptimizerSettings_;
    TExprContext& ExprCtx;
    bool EnableShuffleElimination;

    TSimpleSharedPtr<TOrderingsStateMachine> OrderingsFSM;
    TTableAliasMap* TableAliases;
};

IOptimizerNew* MakeNativeOptimizerNew(
    IProviderContext& pctx,
    const TCBOSettings& settings,
    TExprContext& ectx,
    bool enableShuffleElimination,
    TSimpleSharedPtr<TOrderingsStateMachine> orderingsFSM,
    TTableAliasMap* tableAliases
) {
    return new TOptimizerNativeNew(pctx, settings, ectx, enableShuffleElimination, orderingsFSM, tableAliases);
}

void CollectInterestingOrderingsFromJoinTree(
    const NYql::NNodes::TExprBase& equiJoinNode,
    TFDStorage& fdStorage,
    TTypeAnnotationContext& /*typeCtx*/,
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
        if (!scope.Maybe<TCoAtom>()){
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
    } catch (std::exception& e) {
        YQL_CLOG(TRACE, CoreDq) << "Error while converting join tree: " << e.what();
    }

    if (!joinTree) {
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
    ui32 optLevel,
    IOptimizerNew& opt,
    const TJoinRelationFactory& makeRelation,
    const TOptimizerHints& hints,
    bool enableShuffleElimination,
    TShufflingOrderingsByJoinLabels* shufflingOrderingsByJoinLabels,
    TCBOOptimizerStats* cboStats
) {
    int dummyEquiJoinCounter = 0;
    return KqpOptimizeEquiJoinWithCosts(
        node,
        ctx,
        typesCtx,
        kqpStats,
        optLevel,
        opt,
        makeRelation,
        dummyEquiJoinCounter,
        hints,
        enableShuffleElimination,
        shufflingOrderingsByJoinLabels,
        cboStats
    );
}

TExprBase KqpOptimizeEquiJoinWithCosts(
    const TExprBase& node,
    TExprContext& ctx,
    TTypeAnnotationContext& typesCtx,
    TKqpStatsStore& kqpStats,
    ui32 optLevel,
    IOptimizerNew& opt,
    const TJoinRelationFactory& makeRelation,
    int& equiJoinCounter,
    const TOptimizerHints& hints,
    bool enableShuffleElimination,
    TShufflingOrderingsByJoinLabels* shufflingOrderingsByJoinLabels,
    TCBOOptimizerStats* cboStats,
    const TJoinSearchRunner& runSearch
) {
    if (optLevel <= 1) {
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

    if (cboStats) {
        ++cboStats->TreesTotal;
    }

    if (stats && stats->TableAliases) {
        YQL_CLOG(TRACE, CoreDq) << "EquiJoin propogated aliases: " << stats->TableAliases->ToString();
    }

    YQL_CLOG(TRACE, CoreDq) << "Optimizing join with costs for equijoin(" << reinterpret_cast<uintptr_t>(equiJoin.Raw()) << ")";

    TVector<std::shared_ptr<TRelOptimizerNode>> rels;

    // Check that statistics for all inputs of equiJoin were computed
    // The arguments of the EquiJoin are 1..n-2, n-2 is the  join tree
    // of the EquiJoin and n-1 argument are the parameters to EquiJoin

    if (!KqpCollectJoinRelationsWithStats(rels, kqpStats, equiJoin, makeRelation)) {
        ctx.AddWarning(
            YqlIssue(ctx.GetPosition(equiJoin.Pos()), TIssuesIds::CBO_MISSING_TABLE_STATS,
            "Cost Based Optimizer could not be applied to this query: couldn't load statistics"
            )
        );
        return node;
    }

    YQL_CLOG(TRACE, CoreDq) << "All statistics for join in place";

    bool allRowStorage = std::any_of(
        rels.begin(),
        rels.end(),
        [](std::shared_ptr<TRelOptimizerNode>& r) {return r->Stats.StorageType==EStorageType::RowStorage; });

    if (optLevel == 2 && allRowStorage) {
        return node;
    }

    // Physical lowering shuffles mixed keys after conversion. No shuffle in this
    // tree can rely on the original keys still describing that partitioning.
    if (auto optimizer = dynamic_cast<TOptimizerNativeNew*>(&opt);
        optimizer && (allRowStorage || (enableShuffleElimination && HasMixedJoinKeyTypes(equiJoin, ctx)))) {
        optimizer->DisableShuffleElimination();
    }

    equiJoinCounter++;

    auto joinTuple = equiJoin.Arg(equiJoin.ArgCount() - 2).Cast<TCoEquiJoinTuple>();

    // Generate an initial tree
    auto joinTree = ConvertToJoinTree(joinTuple, rels);

    if (NYql::NLog::YqlLogger().NeedToLog(NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE)) {
        std::stringstream str;
        str << "Converted join tree:\n";
        joinTree->Print(str);
        YQL_CLOG(TRACE, CoreDq) << str.str();
    }

    const auto search = [&] {
        YQL_PROFILE_SCOPE(TRACE, "CBO");
        joinTree = opt.JoinSearch(joinTree, hints, cboStats);
    };
    if (runSearch) {
        runSearch(search);
    } else {
        search();
    }

    if (NYql::NLog::YqlLogger().NeedToLog(NYql::NLog::EComponent::CoreDq, NYql::NLog::ELevel::TRACE)) {
        std::stringstream str;
        str << "Optimizied join tree:\n";
        joinTree->Print(str);
        YQL_CLOG(TRACE, CoreDq) << str.str();
    }


    // rewrite the join tree and record the output statistics
    TExprBase res = RearrangeEquiJoinTree(typesCtx, ctx, equiJoin, joinTree, shufflingOrderingsByJoinLabels, kqpStats);
    joinTree->Stats.CBOFired = true;
    kqpStats.SetStats(res.Raw(), std::make_shared<TOptimizerStatistics>(joinTree->Stats));
    if (shufflingOrderingsByJoinLabels) {
        YQL_CLOG(TRACE, CoreDq) << shufflingOrderingsByJoinLabels->ToString();
    }
    return res;

}

} // namespace NKikimr::NKqp
