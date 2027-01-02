#pragma once

#include "kqp_stats_store.h"

#include <ydb/core/kqp/opt/cbo/cbo_optimizer_new.h>
#include <yql/essentials/core/expr_nodes/yql_expr_nodes.h>

namespace NKikimr::NKqp {

using NYql::TExprNode;

void InferStatisticsForFlatMap(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForFilter(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForSkipNullMembers(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForExtendBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForAggregateBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForAggregateMergeFinalize(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForCombiner(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void PropagateStatisticsToLambdaArgument(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForStage(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForDqSource(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForDqMerge(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForGraceJoin(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats, const IProviderContext& ctx, TOptimizerHints hints = {});
void InferStatisticsForBlockHashJoin(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats, const IProviderContext& ctx, TOptimizerHints hints = {});
void InferStatisticsForMapJoin(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats, const IProviderContext& ctx, TOptimizerHints hints = {});
void InferStatisticsForDqJoinBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats, const IProviderContext& ctx, TOptimizerHints hints = {});
void InferStatisticsForDqPhyCrossJoin(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForAsList(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForAsStruct(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForTopBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForSortBase(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
bool InferStatisticsForListParam(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
void InferStatisticsForUnionAll(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);

template <typename TAggregationCallable>
void InferStatisticsForAggregationCallable(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);
extern template void InferStatisticsForAggregationCallable<NYql::NNodes::TCoShuffleByKeys>(const TExprNode::TPtr& input, TKqpStatsStore* kqpStats);

std::shared_ptr<TOptimizerStatistics> RemoveSorting(const std::shared_ptr<TOptimizerStatistics>& stats);
std::shared_ptr<TOptimizerStatistics> RemoveSorting(const std::shared_ptr<TOptimizerStatistics>& stats, const TExprNode::TPtr& input);
std::shared_ptr<TOptimizerStatistics> RemoveShuffling(const std::shared_ptr<TOptimizerStatistics>& stats);
std::shared_ptr<TOptimizerStatistics> RemoveShuffling(const std::shared_ptr<TOptimizerStatistics>& stats, const TExprNode::TPtr& input);

std::shared_ptr<TOptimizerStatistics> RemoveOrderings(const std::shared_ptr<TOptimizerStatistics>& stats, const TExprNode::TPtr& input);

struct TOrderingInfo {
    std::int64_t OrderingIdx = -1;
    std::vector<TOrdering::TItem::EDirection> Directions{};
    TVector<TJoinColumn> Ordering{};
};

TOrderingInfo GetTopBaseSortingOrderingInfo(const NYql::NNodes::TCoTopBase&, const TSimpleSharedPtr<TOrderingsStateMachine>& sortingsFSM, TTableAliasMap*);
TOrderingInfo GetSortBaseSortingOrderingInfo(const NYql::NNodes::TCoSortBase&, const TSimpleSharedPtr<TOrderingsStateMachine>& sortingsFSM, TTableAliasMap*);
TOrderingInfo GetAggregationBaseShuffleOrderingInfo(const NYql::NNodes::TCoAggregateBase&, const TSimpleSharedPtr<TOrderingsStateMachine>& shufflingsFSM, TTableAliasMap*);
TVector<TJoinColumn> GetKeySelectorOrdering(const NYql::NNodes::TCoLambda& keySelector);

} // namespace NKikimr::NKqp
