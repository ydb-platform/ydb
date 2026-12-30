#include "validation.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow {

void TStatusValidator::Validate(const arrow::Status& status) {
    AFL_VERIFY(status.ok())("problem", status.ToString().c_str());
}

void TStatusValidator::ValidateOrThrow(const arrow::Status& status) {
    YDB_LOG_VERIFY_OR_THROW(status.ok(),
        {"problem", status});
}

}
