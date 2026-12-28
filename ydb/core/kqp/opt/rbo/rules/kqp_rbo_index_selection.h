#pragma once

#include <ydb/core/kqp/opt/cbo/solver/kqp_opt_predicate_normalize.h>
#include <ydb/core/kqp/opt/rbo/kqp_operator.h>

#include <yql/essentials/core/extract_predicate/extract_predicate.h>

namespace NKikimr::NKqp {

// The rule-based order of candidates, compared as a tuple: greater is better.
struct TIndexScore {
    bool SortMatchesAndNoResidual = false;
    bool PointCoversKey = false;
    size_t PointPrefixLen = 0;
    bool UsedCoversKey = false;
    size_t UsedPrefixLen = 0;
    bool SortMatches = false;

    std::tuple<bool, bool, size_t, bool, size_t> AsTuple() const {
        return std::make_tuple(SortMatchesAndNoResidual, PointCoversKey, PointPrefixLen, UsedCoversKey, UsedPrefixLen);
    }

    bool operator<(const TIndexScore& other) const { return AsTuple() < other.AsTuple(); }
};

struct TReadCandidate {
    TIntrusivePtr<NYql::TKikimrTableMetadata> IndexMeta;
    TString IndexName;
    TVector<TString> KeyColumns;
    TKeyRangeMatch Match;
    bool Covering = true;
    TIndexScore Score;

    double TableRows = 0;
    double TableBytes = 0;
    double SelRange = 1.0;
    double SelTotal = 1.0;
    double SelIndex = 1.0;
    double Cost = 0;
};

TIndexScore ScoreKeyOrder(const TKeyRangeMatch& result, const TVector<TString>& sortColumns,
                          const TVector<TString>& keyColumns, bool canUseKeyOrder, bool preservesColumns);

void SetTableSize(TReadCandidate& candidate, const NYql::TKikimrTableMetadata& mainMeta);

double EstimateAccessPathCost(const TReadCandidate& candidate, double mainRows);

// Fills the selectivities and costs of the candidates.
bool EstimateCandidateCosts(TVector<TReadCandidate>& candidates, TOpRead& read, const std::shared_ptr<TTreeNode>& predicate,
                            double mainRows, TRBOContext& rboCtx, TPlanProps& props);

// The share of the main table's rows each predicate selects, estimated as the candidate costs are.
// Nothing for a null predicate or without statistics.
TVector<TMaybe<double>> EstimatePredicateSelectivities(const TVector<std::shared_ptr<TTreeNode>>& predicates, TOpRead& read,
                                                       double mainRows, TRBOContext& rboCtx, TPlanProps& props);

// The candidates from best to worst, by cost or by score. The main table wins ties.
TVector<size_t> OrderCandidates(const TVector<TReadCandidate>& candidates, bool costBased);

void LogCandidates(const TVector<TReadCandidate>& candidates, const TVector<size_t>& order, bool costBased);

} // namespace NKikimr::NKqp
