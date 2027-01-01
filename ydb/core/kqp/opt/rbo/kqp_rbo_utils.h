#pragma once

#include "kqp_info_unit.h"
#include "kqp_rbo_context.h"
#include "kqp_plan_props.h"

#include <algorithm>

namespace NKikimr {
namespace NKqp {

using namespace NYql;

class IOperator;
class TOpRoot;
class TOpJoin;
struct TJoinKey;
class TOpAggregate;
class TExpression;

// Transfer properties to a newly constructed root, rebind expressions in both
// the operator graph and scalar subplans, then refresh outputs and parent links.
// Expressions must not retain pointers to the previous owner after this call.
void FinalizeRoot(TOpRoot& root, TPlanProps&& props);

bool ReferencesUnresolvedSubplan(const TExpression& expr, const TPlanProps& props);
// Stage propagation and DISTINCT expansion must split aggregates identically.
bool IsSupportedRboAggregation(const TString& function);
std::pair<TString, TString> SplitAggregationFunction(const TString& function);

// Ordered keys for a new aggregation shuffle, expressed in input/output column IDs.
// Positions correspond; preserved input partitioning may use a different order or subset.
TOrderedIUs<> GetAggregateInputShuffle(const TOpAggregate& aggregate);
TOrderedIUs<> GetAggregateOutputShuffle(const TOpAggregate& aggregate);
std::optional<TOrderedIUs<>> GetAggregatePreservedShuffling(const TOpAggregate& aggregate, const TRBOContext& ctx);
// Translate an actual input partitioning to the grouping columns exposed by the aggregate.
std::optional<TOrderedIUs<>> GetAggregatePreservedShuffling(const TOpAggregate& aggregate, const std::optional<TOrderedIUs<>>& shuffledBy);
bool CanEliminateAggregateShuffle(const TOpAggregate& aggregate, const TRBOContext& ctx);

void AddConstantJoinKeys(TOpJoin& join, bool match, TRBOContext& ctx, TPlanProps& props);
bool JoinOutputsLeft(const TString& joinKind);
bool JoinOutputsRight(const TString& joinKind);
TString GetValidJoinKind(const TString& joinKind);
EJoinAlgoType GetPhysicalJoinAlgo(const TOpJoin& join, const TRBOContext& ctx);
// Filter inlining and stage assignment must agree on the physical implementation.
bool CanUseBlockHashJoin(const TOpJoin& join, const TRBOContext& ctx);

// Required partition keys at the join, regardless of how the inputs get there.
std::pair<TOrderedIUs<>, TOrderedIUs<>> GetInputPartitioning(const TOpJoin& join, bool allowReuse);

struct TJoinKeyTypes {
    const TTypeAnnotationNode* Left;
    const TTypeAnnotationNode* Right;
    const TTypeAnnotationNode* Common; // Null if the keys have no common type.
};

// Partitioning and comparison must use the same conversion for each key pair.
TJoinKeyTypes GetJoinKeyTypes(const TOpJoin& join, const TJoinKey& key, TExprContext& ctx, const TTypeAnnotationContext& typesCtx);

const TIndexDescription* FindIndexByImplTable(const TKikimrTableMetadata& mainMeta, const TString& indexTable);
bool IsVectorSearchMetric(const TExprNode::TPtr& node);
bool CanEvaluateRowReadLimit(const TExpression& limit, TUdfDeterminism& udfs);
// Number of consecutive keys needed after the fixed prefix. Zero means all rows tie, nullopt means the order does not match.
std::optional<size_t> MatchSortToKey(const TVector<TString>& sortColumns, const TVector<TString>& keyColumns, size_t pointPrefixLen);
bool SortMatchesKeyOrder(const TVector<TString>& sortColumns, const TVector<TString>& keyColumns, size_t pointPrefixLen);
// Whether a sort orders all its keys in one direction, as a datashard read in the key order (true) or in the reverse
// order (false) returns rows; nothing if the sort has no keys or mixes the directions.
std::optional<bool> GetKeyReadDirection(const TSortIUs& sortElements);

bool IsCostBasedIndexSelectionEnabled(const NOpt::TKqpOptimizeContext& kqpCtx);
bool IsCostBasedLookupJoinSelectionEnabled(const NOpt::TKqpOptimizeContext& kqpCtx);

}
}
