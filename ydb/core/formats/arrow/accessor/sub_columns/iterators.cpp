#include "iterators.h"
<<<<<<< HEAD
#include "types.h"
=======
#include <ydb/core/formats/arrow/accessor/common/types.h>
#include <ydb/library/conclusion/verify/verify.h>
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

namespace NKikimr::NArrow::NAccessor::NSubColumns {

NJson::TJsonValue TGeneralIterator::GetValue() const {
<<<<<<< HEAD
    AFL_VERIFY(IsValidFlag);
    return ArrayElementToJsonValueView(*CurrentArray, LocalIndex, ValueType).ToJsonValue();
=======
    YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
    YDB_LOG_VERIFY_OR_THROW(CurrentValue);
    return CurrentValue->ToJsonValue();
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
