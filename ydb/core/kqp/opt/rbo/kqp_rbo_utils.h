#pragma once

#include "kqp_info_unit.h"
#include "kqp_rbo_context.h"
#include "kqp_plan_props.h"

#include <algorithm>

namespace NKikimr {
namespace NKqp {

using namespace NYql;

class IOperator;
class TOpJoin;
struct TJoinKey;
class TOpAggregate;
class TExpression;

bool ReferencesUnresolvedSubplan(const TExpression& expr, const TPlanProps& props);
// Ordered keys for a new aggregation shuffle, expressed in input/output column IDs.
// Positions correspond; preserved input partitioning may use a different order or subset.
TOrderedIUs<> GetAggregateInputShuffle(const TOpAggregate& aggregate);
TOrderedIUs<> GetAggregateOutputShuffle(const TOpAggregate& aggregate);
TOrderedIUs<> GetAggregatePreservedShuffling(const TOpAggregate& aggregate, const TRBOContext& ctx);
bool CanEliminateAggregateShuffle(const TOpAggregate& aggregate, const TRBOContext& ctx);

bool JoinOutputsLeft(const TString& joinKind);
bool JoinOutputsRight(const TString& joinKind);
TString GetValidJoinKind(const TString& joinKind);

struct TJoinKeyTypes {
    const TTypeAnnotationNode* Left;
    const TTypeAnnotationNode* Right;
    const TTypeAnnotationNode* Common; // Null if the keys have no common type.
};

// Partitioning and comparison must use the same conversion for each key pair.
TJoinKeyTypes GetJoinKeyTypes(const TOpJoin& join, const TJoinKey& key, TExprContext& ctx, const TTypeAnnotationContext& typesCtx);

bool SortMatchesKeyOrder(const TVector<TString>& sortColumns, const TVector<TString>& keyColumns, size_t pointPrefixLen);

}
}
