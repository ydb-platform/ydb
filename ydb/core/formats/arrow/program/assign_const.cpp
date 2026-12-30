#include "assign_const.h"
#include "collection.h"
#include "execution.h"

#include <ydb/core/formats/arrow/accessor/plain/accessor.h>

#include <ydb/library/formats/arrow/validation/validation.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/api.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/api.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NSSA {

TConclusion<TExecutionResult> TConstProcessor::DoExecute(
    const TProcessorContext& context, const TExecutionNodeContext& /*nodeContext*/) const {
<<<<<<< HEAD
    AFL_VERIFY(GetInput().empty());
=======
    YDB_LOG_VERIFY_OR_THROW(GetInput().empty());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    context.MutableResources().AddConstantVerified(GetOutputColumnIdOnce(), ScalarConstant);
    return TExecutionResult::Done();
}

NJson::TJsonValue TConstProcessor::DoDebugJson() const {
    NJson::TJsonValue result = NJson::JSON_MAP;
<<<<<<< HEAD
    AFL_VERIFY(ScalarConstant);
=======
    YDB_LOG_VERIFY_OR_THROW(ScalarConstant);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    result.InsertValue("v", ScalarConstant->ToString());
    return result;
}

}   // namespace NKikimr::NArrow::NSSA
