#pragma once

#include <yt/yt/client/table_client/public.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/type.h>

#include <initializer_list>

namespace NYT::NFormats::NArrowConversion {

////////////////////////////////////////////////////////////////////////////////

void ThrowOnError(const arrow20::Status& status);

template <class TYtType>
void CheckArrowType(
    TYtType ytTypeOrMetatype,
    std::initializer_list<arrow20::Type::type> allowedArrowTypes,
    const std::string& arrowTypeName,
    arrow20::Type::type arrowType);

void CheckArrowTypeMatch(
    NTableClient::ESimpleLogicalValueType columnType,
    const std::string& arrowTypeName,
    const std::shared_ptr<arrow20::DataType>& arrowDataType);

void CheckArrowTypeMatch(
    NTableClient::ESimpleLogicalValueType columnType,
    const std::shared_ptr<arrow20::Array>& column);

////////////////////////////////////////////////////////////////////////////////

template <class TUnderlyingValue>
TStringBuf SerializeDecimalBinary(
    TStringBuf value,
    int precision,
    char* buffer,
    size_t bufferLength);

////////////////////////////////////////////////////////////////////////////////

i64 CheckAndTransformDate(i64 arrowValue, i64 minAllowedDate, i64 maxAllowedDate);

i64 CheckAndTransformDateToDatetime(i64 arrowValue, i64 minAllowedDate, i64 maxAllowedDate);

i64 CheckAndTransformDatetime(
    i64 arrowValue,
    arrow20::TimeUnit::type timeUnit,
    i64 minAllowedDate,
    i64 maxAllowedDate);

i64 CheckAndTransformTimestamp(
    i64 arrowValue,
    arrow20::TimeUnit::type timeUnit,
    i64 minAllowedTimestamp,
    i64 maxAllowedTimestamp);

////////////////////////////////////////////////////////////////////////////////

bool HasEmptyStructTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField);
bool HasNestedOptionalTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField);
bool HasYsonTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField);

void ValidateYsonValue(TStringBuf value);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats::NArrowConversion

#define ARROW_CONVERSION_INL_H_
#include "arrow_conversion-inl.h"
#undef ARROW_CONVERSION_INL_H_
