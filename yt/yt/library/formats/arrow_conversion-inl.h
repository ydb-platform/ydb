#ifndef ARROW_CONVERSION_INL_H_
#error "Direct inclusion of this file is not allowed, include arrow_conversion.h"
// For the sake of sane code completion.
#include "arrow_conversion.h"
#endif

#include <yt/yt/library/decimal/decimal.h>

#include <yt/yt/core/misc/error.h>

#include <algorithm>
#include <cstring>

namespace NYT::NFormats::NArrowConversion {

////////////////////////////////////////////////////////////////////////////////

template <class TYtType>
void CheckArrowType(
    TYtType ytTypeOrMetatype,
    std::initializer_list<arrow20::Type::type> allowedArrowTypes,
    const std::string& arrowTypeName,
    arrow20::Type::type arrowType)
{
    if (std::ranges::find(allowedArrowTypes, arrowType) == allowedArrowTypes.end()) {
        THROW_ERROR_EXCEPTION("Unexpected Arrow type %Qv for YT metatype %Qlv",
            arrowTypeName,
            ytTypeOrMetatype);
    }
}

////////////////////////////////////////////////////////////////////////////////

template <class TUnderlyingValue>
TStringBuf SerializeDecimalBinary(
    TStringBuf value,
    int precision,
    char* buffer,
    size_t bufferLength)
{
    // Arrow decimals are little-endian; YT decimals are big-endian with the sign bit flipped.
    TUnderlyingValue decimalValue;

    YT_VERIFY(value.size() == sizeof(decimalValue));

    std::memcpy(&decimalValue, value.data(), value.size());
    if constexpr (std::is_same_v<TUnderlyingValue, NDecimal::TDecimal::TValue128>) {
        return NDecimal::TDecimal::WriteBinary128Variadic(
            precision,
            decimalValue,
            buffer,
            bufferLength);
    } else {
        static_assert(std::is_same_v<TUnderlyingValue, NDecimal::TDecimal::TValue256>);
        return NDecimal::TDecimal::WriteBinary256Variadic(
            precision,
            decimalValue,
            buffer,
            bufferLength);
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats::NArrowConversion
