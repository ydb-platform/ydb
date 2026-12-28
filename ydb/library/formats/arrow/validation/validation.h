#pragma once

#include <contrib/libs/apache/arrow/cpp/src/arrow/status.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <util/system/yassert.h>

namespace NKikimr::NArrow {

class TStatusValidator {
public:
    static void Validate(const arrow::Status& status);
    // Abort in debug builds, NKikimr::NConclusion::TVerifyFailedException in release builds: the request fails instead
    // of the process.
    static void ValidateOrThrow(const arrow::Status& status);

    template <class T>
    static T GetValidOrThrow(const arrow::Result<T>& result) {
        ValidateOrThrow(result.status());
        return *result;
    }

    template <class T>
    static T GetValidOrThrow(arrow::Result<T>&& result) {
        ValidateOrThrow(result.status());
        return std::move(*result);
    }

    template <class T>
    static T GetValid(const arrow::Result<T>& result) {
        Validate(result.status());
        return *result;
    }

    template <class T>
    static T GetValid(arrow::Result<T>&& result) {
        Validate(result.status());
        return std::move(*result);
    }
};

}
