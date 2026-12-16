#include "collection.h"
#include "execution.h"
#include "projection.h"

namespace NKikimr::NArrow::NSSA {

TConclusion<TExecutionResult> TProjectionProcessor::DoExecute(
    const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const {
    context.MutableResources().RemainOnly(TColumnChainInfo::ExtractColumnIds(GetInput()), true);
    if (context.GetLimit()) {
        const auto status =
            context.MutableResources().CutFilter(context.GetResources().GetRecordsCountRobustVerified(), *context.GetLimit(), context.GetReverse());
        if (status.IsFail()) {
            return status;
        }
    }
    return TExecutionResult::Done();
}

}   // namespace NKikimr::NArrow::NSSA
