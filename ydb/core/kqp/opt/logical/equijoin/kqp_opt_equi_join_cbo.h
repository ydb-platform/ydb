#pragma once

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <ydb/core/kqp/opt/legacy_stats/kqp_stats_store.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>
#include <yql/essentials/core/expr_nodes_gen/yql_expr_nodes_gen.h>
#include <yql/essentials/core/yql_type_annotation.h>

namespace NKikimr::NKqp {

using TJoinRelationFactory = std::function<std::shared_ptr<TRelOptimizerNode>(
    TStringBuf label, const NYql::TExprNode::TPtr& input, const TOptimizerStatistics& stats)>;

// Runs the join order search it is given, so that a caller can measure it.
using TJoinSearchRunner = std::function<void(const std::function<void()>& search)>;

// Record input scopes and output renames before collecting interesting orderings.
void PropagateEquiJoinAliases(const NYql::NNodes::TCoEquiJoin& equiJoin, TKqpStatsStore& kqpStats);

bool KqpCollectJoinRelationsWithStats(
    TVector<std::shared_ptr<TRelOptimizerNode>>& rels,
    TKqpStatsStore& kqpStats,
    const NYql::NNodes::TCoEquiJoin& equiJoin,
    const TJoinRelationFactory& makeRelation
);

// Everything specific to the legacy EquiJoin pass stays here. Both KQP
// optimizers submit a TJoinOptimizerNode to the same join search.
struct TEquiJoinCBOOptions {
    ui32 OptLevel;
    TCBOSettings Settings;
    bool EnableShuffleElimination = false;
    TOptimizerHints Hints;
    int* EquiJoinCounter = nullptr;
    TCBOOptimizerStats* CBOStats = nullptr;
    TJoinSearchRunner RunSearch;
};

NYql::NNodes::TExprBase KqpOptimizeEquiJoinWithCosts(
    const NYql::NNodes::TExprBase& node,
    NYql::TExprContext& ctx,
    NYql::TTypeAnnotationContext& typesCtx,
    TKqpStatsStore& kqpStats,
    IProviderContext& provider,
    const TJoinRelationFactory& makeRelation,
    const TEquiJoinCBOOptions& options
);

void CollectInterestingOrderingsFromJoinTree(
    const NYql::NNodes::TExprBase& equiJoinNode,
    TFDStorage& fdStorage,
    TKqpStatsStore& kqpStats
);

} // namespace NKikimr::NKqp
