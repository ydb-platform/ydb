#include "execution.h"
#include "index.h"

#include <ydb/core/formats/arrow/accessor/sparsed/accessor.h>

#include <ydb/library/conclusion/verify/verify.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD_SCAN

namespace NKikimr::NArrow::NSSA {

TConclusion<TExecutionResult> TIndexCheckerProcessor::DoExecute(
    const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const {
    const ui32 constantId = GetInput().back().GetColumnId();
    const auto& scalarConst = context.GetResources().GetConstantScalarOptional(constantId);
    YDB_LOG_VERIFY_OR_FAIL(!!scalarConst,
        {"event", "index_check_constant_not_found"},
        {"column_id", constantId});

    auto& source = context.GetDataSource();
    auto conclusion = source.CheckIndex(context, IndexContext, scalarConst);
    if (conclusion.IsFail()) {
        return conclusion;
    }
    if (conclusion->IsTotalDenyFilter()) {
        context.MutableResources().AddVerified(GetOutputColumnIdOnce(),
            NAccessor::TSparsedArray::BuildFalseArrayUI8(context.GetResources().GetRecordsCountRobustVerified()), false);
    } else if (conclusion->IsTotalAllowFilter() || !ApplyToFilterFlag) {
        context.MutableResources().AddVerified(GetOutputColumnIdOnce(),
            NAccessor::TSparsedArray::BuildTrueArrayUI8(context.GetResources().GetRecordsCountRobustVerified()), false);
    } else {
        context.MutableResources().AddFilter(*conclusion);
    }
    return TExecutionResult::Done();
}

}   // namespace NKikimr::NArrow::NSSA
