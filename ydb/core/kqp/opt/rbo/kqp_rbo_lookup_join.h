#pragma once

#include "kqp_operator.h"

namespace NKikimr::NKqp {

std::optional<TExpression> BuildFetchedRowFilter(const TOpRead& read, TOpFilter* filter, TUdfDeterminism& udfs, bool& supported);

// A table which a lookup join probes instead of the right side read: the read table itself, or the main
// table or an index the read is redirected to.
struct TLookupJoinTarget {
    TIntrusivePtr<NYql::TKikimrTableMetadata> Metadata;
    // Leading key columns pinned by the read predicate, they become a constant prefix of the lookup keys.
    const TOpRead::TPointPrefix* PointPrefix = nullptr;
    // Set when the target is a non-covering index of this main table: rows found in the index are fetched
    // from the main table by its primary key.
    TIntrusivePtr<NYql::TKikimrTableMetadata> MainTable;
    // Estimated cost of the lookups for one left row, set when the target is chosen by cost
    double CostPerLeftRow = 0;
};

double EstimateRowsPerKeyPrefix(const NYql::TKikimrTableMetadata& meta, size_t prefixLen, double rows, const TString& statsTable,
                                const NYql::TTypeAnnotationContext* typeCtx);

// lookupsPerLeftRow: the lookups one left row makes, one per point of the point prefix (a IN (3, 7) makes 2)
// pointPrefixSelectivity: the share of the target's rows under its point prefix of pointPrefixLen columns, if estimated
double EstimateLookupCostPerLeftRow(const NYql::TKikimrTableMetadata& target, const NYql::TKikimrTableMetadata& mainTableMeta,
                                    bool covering, size_t lookupPrefixLen, double lookupsPerLeftRow, const NYql::TTypeAnnotationContext* typeCtx,
                                    size_t pointPrefixLen = 0, TMaybe<double> pointPrefixSelectivity = Nothing());

// A lookup key goes to storage as a value of its key column, so a join key of another type is cast to the column type.
// Only casts which keep equality are allowed: an integer to another integer and Utf8 to String. A value out of the range
// of the column casts to null, which equals no key. A fractional number would be rounded and find a key it does not
// equal. Both types are without Optional.
bool IsLookupKeyTypeCastable(const NYql::TTypeAnnotationNode* keyType, const NYql::TTypeAnnotationNode* columnType);

// The right side of a lookup join: a read and an optional filter above it.
struct TLookupJoinRightSide {
    TIntrusivePtr<TOpRead> Read;
    TIntrusivePtr<TOpFilter> Filter;
};

// Matches the right side of a lookup join: Read or Filter -> Read. A read redirected to a non-covering
// index, TableLookup -> Filter -> Read(index), is matched as the read it replaced, if the lookup kept
// its description in SourceRead.
std::optional<TLookupJoinRightSide> MatchLookupJoinRightSide(const TIntrusivePtr<IOperator>& input);

// Maps the right side join keys to physical columns of the read. Read output units carry the physical
// source column as their name, so the mapping is a registry lookup.
std::optional<THashSet<TString>> GetLookupJoinKeyColumns(const TOpRead& read, const TUnorderedIUs& rightJoinKeys,
                                                         const TInfoUnitRegistry& registry);

// Chooses a table to probe for the read: the one whose key has the longest prefix of point prefix columns
// followed by join keys. A non-covering index can serve inner and left joins via a second lookup.
// CBO and the rewrite rule both use it, so the rule can rewrite every lookup join the CBO chose.
// readColumns are the physical columns the read produces; callers name them from whatever they have
// at hand - the unit registry in the rewrite rule, the column lineage in the CBO.
// With cost-based lookup join enabled the cheapest target per left row wins instead, which does not depend on the left
// side, so the CBO and the rule still agree. The choice is cost-based where index selection is; typeCtx gives the column
// statistics of the costs, if any.
// The cost of a lookup join which probes its target for every left row at costPerLeftRow, instead of reading the right
// side; joinCostModel gives the cost of the join itself.
double EstimateLookupJoinCost(const NOpt::TKqpProviderContext& joinCostModel, const TOptimizerStatistics& leftStats,
                              const TOptimizerStatistics& rightStats, double outputRows, double outputByteSize, double costPerLeftRow);

// What the points of a predicted prefix are built with
struct TLookupPointsContext {
    NYql::TExprContext& ExprCtx;
    NYql::TTypeAnnotationContext& TypeCtx;
};

// With pointsCtx, the points of the winner's prefix are built before it is taken. A prediction which does not hold, for
// example more points than the limit, drops the winner and the next best target is taken instead.
std::optional<TLookupJoinTarget> ChooseLookupJoinTarget(const TOpRead& read, const TVector<TString>& readColumns,
                                                        const THashSet<TString>& joinKeyColumns, EJoinKind joinKind,
                                                        const NOpt::TKqpOptimizeContext& kqpCtx,
                                                        const NYql::TTypeAnnotationContext* typeCtx,
                                                        const TLookupPointsContext* pointsCtx = nullptr);

TExprNode::TPtr BuildTableCallable(const NYql::TKikimrTableMetadata& meta, NYql::TPositionHandle pos, NYql::TExprContext& ctx);

} // namespace NKikimr::NKqp
