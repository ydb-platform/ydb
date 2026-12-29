#include "cbo_provider_context.h"

#include <util/generic/algorithm.h>

#include <cmath>

namespace NYql::NDqs {
namespace {

bool HasJoinKeyStatistics(const TOptimizerStatistics& stats, const TVector<NDq::TJoinColumn>& keys) {
    if (stats.KeyColumns && !stats.KeyColumns->Data.empty() &&
        AllOf(stats.KeyColumns->Data, [&](const auto& column) {
            return AnyOf(keys, [&](const auto& key) { return key.AttributeName == column; });
        }))
    {
        return true;
    }

    return stats.ColumnStatistics && !keys.empty() && AllOf(keys, [&](const auto& key) {
        const auto* column = stats.ColumnStatistics->Data.FindPtr(key.AttributeName);
        return column && column->NumUniqueVals && std::isfinite(*column->NumUniqueVals) && *column->NumUniqueVals > 0;
    });
}

} // namespace

TDqCBOProviderContext::TDqCBOProviderContext(const TDqConfiguration::TPtr& config, bool restrictBushyJoins)
    : Config_(config)
    , RestrictBushyJoins_(restrictBushyJoins)
{
}

bool TDqCBOProviderContext::IsJoinOrderApplicable(
    const std::shared_ptr<IBaseOptimizerNode>& left,
    const std::shared_ptr<IBaseOptimizerNode>& right,
    const TVector<NDq::TJoinColumn>& leftJoinKeys,
    const TVector<NDq::TJoinColumn>& rightJoinKeys,
    EJoinKind joinKind) const
{
    // Without key statistics, the multiplicative cardinality fallback makes
    // bushy plans look preferable even when they introduce enormous intermediate
    // results. Keep exploring connected linear orders instead. The caller only
    // enables this restriction for freely reorderable inner joins.
    if (RestrictBushyJoins_ && joinKind == EJoinKind::InnerJoin &&
        left->Stats.Nrows > 0 && right->Stats.Nrows > 0 &&
        left->Kind == EOptimizerNodeKind::JoinNodeType && right->Kind == EOptimizerNodeKind::JoinNodeType &&
        (!HasJoinKeyStatistics(left->Stats, leftJoinKeys) || !HasJoinKeyStatistics(right->Stats, rightJoinKeys)))
    {
        return false;
    }

    return true;
}

bool TDqCBOProviderContext::IsJoinApplicable(
    const std::shared_ptr<IBaseOptimizerNode>& left,
    const std::shared_ptr<IBaseOptimizerNode>& right,
    const TVector<NDq::TJoinColumn>& leftJoinKeys,
    const TVector<NDq::TJoinColumn>& rightJoinKeys,
    EJoinAlgoType joinAlgo,
    EJoinKind joinKind)
{
    Y_UNUSED(left);
    Y_UNUSED(right);
    Y_UNUSED(leftJoinKeys);
    Y_UNUSED(rightJoinKeys);

    switch (joinAlgo) {
        case EJoinAlgoType::MapJoin: {
            const auto mode = Config_->HashJoinMode.Get().GetOrElse(NDq::EHashJoinMode::Off);
            return joinKind != EJoinKind::OuterJoin && joinKind != EJoinKind::Exclusion &&
                (mode == NDq::EHashJoinMode::Off || mode == NDq::EHashJoinMode::Map);
        }
        case EJoinAlgoType::GraceJoin:
            return true;
        default:
            return false;
    }
}

double TDqCBOProviderContext::ComputeJoinCost(
    const TOptimizerStatistics& leftStats,
    const TOptimizerStatistics& rightStats,
    double outputRows,
    double outputByteSize,
    EJoinAlgoType joinAlgo) const
{
    Y_UNUSED(outputByteSize);
    switch (joinAlgo) {
        case EJoinAlgoType::MapJoin:
            return 1.5 * (leftStats.ByteSize + 1.8 * rightStats.ByteSize + outputRows);
        case EJoinAlgoType::GraceJoin:
            return 1.5 * (leftStats.ByteSize + 2.0 * rightStats.ByteSize + outputRows);
        default:
            Y_ENSURE(false, "Illegal join type encountered");
            return 0;
    }
}

} // namespace NYql::NDqs
