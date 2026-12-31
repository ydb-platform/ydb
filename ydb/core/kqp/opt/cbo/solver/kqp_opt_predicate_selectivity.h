#pragma once

#include "kqp_opt_predicate_normalize.h"

namespace NKikimr::NKqp {

bool IsEqWidthHistogramPointEstimateType(const TString& columnType);

// Estimate a column equality even when the join result no longer carries
// column statistics. The two columns can come from different inputs.
double EstimateColumnEquality(const TOptimizerStatistics& left, const TString& leftName,
                              const TOptimizerStatistics& right, const TString& rightName, bool negated = false);

// Estimates predicate selectivity on the predicate tree built by TPredicateTreeBuilder.
class TPredicateSelectivityComputer {
public:
    using TColumnStatisticsUsedMembers = NKikimr::NKqp::TColumnStatisticsUsedMembers;

    TPredicateSelectivityComputer(
        std::shared_ptr<TOptimizerStatistics> stats,
        bool collectColumnsStatUsedMembers = false,
        bool collectMemberEqualities = false,
        bool collectConstantMembers = false
    )
        : TPredicateSelectivityComputer({}, std::move(stats), collectColumnsStatUsedMembers, collectMemberEqualities, collectConstantMembers)
    {}

    TPredicateSelectivityComputer(
        TUdfFoldingCheck canFoldUdfs,
        std::shared_ptr<TOptimizerStatistics> stats,
        bool collectColumnsStatUsedMembers = false,
        bool collectMemberEqualities = false,
        bool collectConstantMembers = false
    )
        : Stats(std::move(stats))
        , Builder(std::move(canFoldUdfs), Stats, collectColumnsStatUsedMembers, collectMemberEqualities, collectConstantMembers)
    {}

    // TPredicateTreeBuilder::Build, TPredicateTreeBuilder::Normalize, then ComputeSelectivity
    double Compute(const TExprBase& input);

    // Estimates the selectivity of a predicate tree with this computer's statistics
    double ComputeSelectivity(const std::shared_ptr<TTreeNode>& node);

    TColumnStatisticsUsedMembers GetColumnStatsUsedMembers() {
        return Builder.GetColumnStatsUsedMembers();
    }

    TVector<std::pair<TCoMember, TCoMember>> GetMemberEqualities() {
        return Builder.GetMemberEqualities();
    }

    TVector<TCoMember> GetConstantMembers() {
        return Builder.GetConstantMembers();
    }

protected:
    double ComputeEqualitySelectivity(
        const TExprBase& left,
        const TExprBase& right
    );

    double ComputeInequalitySelectivity(
        const TExprBase& left,
        const TExprBase& right,
        EInequalityPredicateType predicate
    );

    double ComputeComparisonSelectivity(
        const TExprBase& left,
        const TExprBase& right,
        bool containString
    );

    double ComputeLeafSelectivity(const TTreeNode& leaf);

    // The selectivity of the And's children over the leading columns of a tuple equi-height histogram, estimated
    // together. covered receives the children it accounts for.
    TMaybe<double> ComputeTupleSelectivity(const TTreeNode& andNode, THashSet<const TTreeNode*>& covered);

    double ReComputeEstimation(
        const TString& attributeName,
        const TPredicateRange& mergedRange,
        bool distinctPreserved = true
    );

private:
    std::shared_ptr<TOptimizerStatistics> Stats;
    TPredicateTreeBuilder Builder;
};

} // namespace NKikimr::NKqp
