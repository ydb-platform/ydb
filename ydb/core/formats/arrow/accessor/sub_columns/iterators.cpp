#include "iterators.h"
#include <ydb/core/formats/arrow/accessor/common/types.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

NJson::TJsonValue TGeneralIterator::GetValue() const {
<<<<<<< HEAD
    AFL_VERIFY(IsValidFlag);
    AFL_VERIFY(CurrentValue);
=======
    YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
    YDB_LOG_VERIFY_OR_THROW(CurrentValue);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return CurrentValue->ToJsonValue();
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
