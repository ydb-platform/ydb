#include "iterators.h"
#include <ydb/core/formats/arrow/accessor/common/types.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSubColumns {

NJson::TJsonValue TGeneralIterator::GetValue() const {
    YDB_LOG_VERIFY_OR_THROW(IsValidFlag);
    YDB_LOG_VERIFY_OR_THROW(CurrentValue);
    return CurrentValue->ToJsonValue();
}

}   // namespace NKikimr::NArrow::NAccessor::NSubColumns
