#include "deduplication.h"
#include "execution.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/accessor/sparsed/accessor.h>

namespace NKikimr::NArrow::NSSA {

TConclusion<TExecutionResult> TDeduplicationProcessor::DoExecute(
    const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const {
    return context.GetDataSource().StartDeduplication(context, GetOutputColumnIdOnce());
}

TConclusionStatus TDeduplicationProcessor::SetResult(TAccessorsCollection& resources, const ui32 outputId, TColumnFilter filter) {
    if (const auto& appliedFilter = resources.GetAppliedFilter()) {
        filter = filter.ApplyFilterFrom(*appliedFilter);
    }
    const ui32 recordsCount = resources.GetRecordsCountRobustVerified();
    if (const auto count = filter.GetRecordsCount(); count && *count != recordsCount) {
        return TConclusionStatus::Fail("deduplication mask row count does not match the current arrays");
    }
    if (filter.IsTotalAllowFilter()) {
        resources.AddVerified(outputId, NAccessor::TSparsedArray::BuildTrueArrayUI8(recordsCount), false);
    } else if (filter.IsTotalDenyFilter()) {
        resources.AddVerified(outputId, NAccessor::TSparsedArray::BuildFalseArrayUI8(recordsCount), false);
    } else {
        NAccessor::TTrivialArray::TPlainBuilder<arrow::UInt8Type> builder(recordsCount);
        const auto& values = filter.BuildSimpleFilter();
        for (ui32 i = 0; i < recordsCount; ++i) {
            builder.AddValue(i, static_cast<ui8>(values[i]));
        }
        resources.AddVerified(outputId, builder.Finish(recordsCount), false);
    }
    return TConclusionStatus::Success();
}

}   // namespace NKikimr::NArrow::NSSA
