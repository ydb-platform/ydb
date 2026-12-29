#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <ydb/core/kqp/opt/cbo/kqp_statistics.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/expr_nodes_gen/yql_expr_nodes_gen.h>
#include <yql/essentials/core/yql_type_annotation.h>

#include <bitset>
#include <memory>
#include <optional>
#include <string>
#include <variant>

namespace NKikimr::NKqp {

using TJoinRelationFactory = std::function<std::shared_ptr<TRelOptimizerNode>(
    TStringBuf label, const NYql::TExprNode::TPtr& input, const TOptimizerStatistics& stats)>;

// Runs the join order search it is given, so that a caller can measure it.
using TJoinSearchRunner = std::function<void(const std::function<void()>& search)>;

bool KqpCollectJoinRelationsWithStats(
    TVector<std::shared_ptr<TRelOptimizerNode>>& rels,
    TKqpStatsStore& kqpStats,
    const NYql::NNodes::TCoEquiJoin& equiJoin,
    const TJoinRelationFactory& makeRelation
);

/*
 * Main routine that checks:
 * 1. Do we have an equiJoin
 * 2. Is the cost already computed
 * 3. Are all the costs of equiJoin inputs computed?
 *
 * Then it optimizes the join tree.
*/
NYql::NNodes::TExprBase KqpOptimizeEquiJoinWithCosts(
    const NYql::NNodes::TExprBase& node,
    NYql::TExprContext& ctx,
    NYql::TTypeAnnotationContext& typesCtx,
    TKqpStatsStore& kqpStats,
    ui32 optLevel,
    IOptimizerNew& opt,
    const TJoinRelationFactory& makeRelation,
    const TOptimizerHints& hints = {},
    bool enableShuffleElimination = false,
    TShufflingOrderingsByJoinLabels* shufflingOrderingsByJoinLabels = nullptr,
    TCBOOptimizerStats* cboStats = nullptr
);

NYql::NNodes::TExprBase KqpOptimizeEquiJoinWithCosts(
    const NYql::NNodes::TExprBase& node,
    NYql::TExprContext& ctx,
    NYql::TTypeAnnotationContext& typesCtx,
    TKqpStatsStore& kqpStats,
    ui32 optLevel,
    IOptimizerNew& opt,
    const TJoinRelationFactory& makeRelation,
    int& equiJoinCounter,
    const TOptimizerHints& hints = {},
    bool enableShuffleElimination = false,
    TShufflingOrderingsByJoinLabels* shufflingOrderingsByJoinLabels = nullptr,
    TCBOOptimizerStats* cboStats = nullptr,
    const TJoinSearchRunner& runSearch = {}
);

void CollectInterestingOrderingsFromJoinTree(
    const NYql::NNodes::TExprBase& equiJoinNode,
    TFDStorage& fdStorage,
    NYql::TTypeAnnotationContext& typeCtx,
    TKqpStatsStore& kqpStats
);

template <typename TNodeSet>
class TJoinHypergraph;

// Optional diagnostics for the last native search. The caller owns this
// object and must keep it alive for the lifetime of the optimizer.
struct TJoinSearchTrace {
    enum class EOutcome {
        NotStarted,
        TooManyRelations,
        OverBudget,
        Fallback,
        Completed
    };

    // Retain the solver's actual input until the caller has the final
    // operator bindings. Reconstructing it would apply join hints twice.
    template <typename TNodeSet>
    TJoinHypergraph<TNodeSet>& Retain(TJoinHypergraph<TNodeSet>&& graph) {
        auto owned = std::make_shared<TJoinHypergraph<TNodeSet>>(std::move(graph));
        Hypergraph = owned;
        return *owned;
    }

    template <size_t Size>
    using TGraph = std::shared_ptr<const TJoinHypergraph<std::bitset<Size>>>;
    std::variant<TGraph<64>, TGraph<128>, TGraph<192>> Hypergraph;
    std::string Algorithm;
    std::optional<ui64> PredictedTimeNs;
    EOutcome Outcome = EOutcome::NotStarted;
};

IOptimizerNew* MakeNativeOptimizerNew(
    IProviderContext& ctx,
    const TCBOSettings& settings,
    NYql::TExprContext& ectx,
    bool enableShuffleElimination,
    TSimpleSharedPtr<TOrderingsStateMachine> orderingsFSM = nullptr,
    TTableAliasMap* tableAliases = nullptr,
    TJoinSearchTrace* searchTrace = nullptr
);

} // namespace NKikimr::NKqp
