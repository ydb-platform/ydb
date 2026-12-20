#include <ydb/core/kqp/opt/rbo/kqp_rbo_rules.h>
#include <ydb/core/kqp/provider/yql_kikimr_settings.h>

#include <yql/essentials/core/yql_type_annotation.h>

namespace NKikimr::NKqp {

bool TDisableBlocksOnColumnsLimitRule::QuickMatch(const TIntrusivePtr<IOperator>& input) const {
    return input->Kind == EOperator::Limit || input->Kind == EOperator::Window;
}

bool TDisableBlocksOnColumnsLimitRule::MatchAndApply(TIntrusivePtr<IOperator>& input, TRBOContext& ctx, TPlanProps& props) {
    Y_UNUSED(props);
    if (!QuickMatch(input) || ctx.TypeCtx.BlockEngineMode == NYql::EBlockEngineMode::Disable) {
        return false;
    }

    const auto& config = *ctx.KqpCtx.Config;
    if (input->Kind == EOperator::Window) {
        if (!config.GetWindowFunctionsV2()) {
            return false;
        }
    } else {
        const auto limit = config.GetDisableOlapBlocksOnColumnsLimit();
        if (!limit || input->GetOutputIUs().Size() < limit) {
            return false;
        }
    }

    ctx.TypeCtx.BlockEngineMode = NYql::EBlockEngineMode::Disable;
    return true;
}

} // namespace NKikimr::NKqp
