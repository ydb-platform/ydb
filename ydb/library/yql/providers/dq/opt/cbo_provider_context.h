#pragma once

#include <ydb/library/yql/providers/dq/common/yql_dq_settings.h>
#include <yql/essentials/core/cbo/cbo_optimizer_new.h>

namespace NYql::NDqs {

class TDqCBOProviderContext : public TBaseProviderContext {
public:
    TDqCBOProviderContext(const TDqConfiguration::TPtr& config, bool restrictBushyJoins);

    bool IsJoinOrderApplicable(
        const std::shared_ptr<IBaseOptimizerNode>& left,
        const std::shared_ptr<IBaseOptimizerNode>& right,
        const TVector<NDq::TJoinColumn>& leftJoinKeys,
        const TVector<NDq::TJoinColumn>& rightJoinKeys,
        EJoinKind joinKind) const override;

    bool IsJoinApplicable(
        const std::shared_ptr<IBaseOptimizerNode>& left,
        const std::shared_ptr<IBaseOptimizerNode>& right,
        const TVector<NDq::TJoinColumn>& leftJoinKeys,
        const TVector<NDq::TJoinColumn>& rightJoinKeys,
        EJoinAlgoType joinAlgo,
        EJoinKind joinKind) override;

    double ComputeJoinCost(
        const TOptimizerStatistics& leftStats,
        const TOptimizerStatistics& rightStats,
        double outputRows,
        double outputByteSize,
        EJoinAlgoType joinAlgo) const override;

private:
    const TDqConfiguration::TPtr Config_;
    const bool RestrictBushyJoins_;
};

} // namespace NYql::NDqs
