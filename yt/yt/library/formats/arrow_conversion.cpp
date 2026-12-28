#include "arrow_conversion.h"

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/validate_logical_type.h>

#include <yt/yt/library/arrow_metadata/constants.h>
#include <yt/yt/library/arrow_metadata/find_yt_type.h>

#include <yt/yt/library/numeric/util.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/api.h>

namespace NYT::NFormats::NArrowConversion {

using namespace NArrow;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

constexpr i64 SecondsToMicroCoefficient = 1'000'000;
constexpr i64 MilliToMicroCoefficient = 1'000;
constexpr i64 MicroToNanoCoefficient = 1'000;

constexpr i64 SecondsToMilliCoefficient = 1'000;
constexpr i64 SecondsToNanoCoefficient = 1'000'000'000;

////////////////////////////////////////////////////////////////////////////////

void ValidateTzArrowType(
    ESimpleLogicalValueType columnType,
    const std::string& arrowTypeName,
    const std::shared_ptr<arrow20::DataType>& arrowDataType)
{
    CheckArrowType(
        columnType,
        {
            arrow20::Type::BINARY,
            arrow20::Type::STRUCT,
            arrow20::Type::DICTIONARY,
        },
        arrowTypeName,
        arrowDataType->id());

    if (arrowDataType->id() != arrow20::Type::STRUCT) {
        return;
    }

    if (arrowDataType->num_fields() != 2) {
        THROW_ERROR_EXCEPTION("An Arrow struct for a YT time zone type must have two fields");
    }

    auto timestampType = arrowDataType->field(0)->type();
    auto tzIndexType = arrowDataType->field(1)->type();
    if (tzIndexType->id() != arrow20::Type::UINT16 && tzIndexType->id() != arrow20::Type::BINARY) {
        THROW_ERROR_EXCEPTION("The second field of the Arrow struct must be uint16 or binary");
    }

    using TArrowType = arrow20::Type;
    auto validateTimestampType = [&] (TArrowType::type expectedType) {
        CheckArrowType(columnType, {expectedType}, arrowTypeName, timestampType->id());
    };

    switch (columnType) {
        case ESimpleLogicalValueType::TzDate:
            return validateTimestampType(TArrowType::UINT16);

        case ESimpleLogicalValueType::TzDatetime:
            return validateTimestampType(TArrowType::UINT32);

        case ESimpleLogicalValueType::TzTimestamp:
            return validateTimestampType(TArrowType::UINT64);

        case ESimpleLogicalValueType::TzDate32:
            return validateTimestampType(TArrowType::INT32);

        case ESimpleLogicalValueType::TzDatetime64:
        case ESimpleLogicalValueType::TzTimestamp64:
            return validateTimestampType(TArrowType::INT64);
        default:
            YT_ABORT();
    }
}

} // namespace

////////////////////////////////////////////////////////////////////////////////

void ThrowOnError(const arrow20::Status& status)
{
    if (!status.ok()) {
        THROW_ERROR_EXCEPTION("Arrow error [%v]: %Qv",
            status.CodeAsString(),
            status.message());
    }
}

////////////////////////////////////////////////////////////////////////////////

void CheckArrowTypeMatch(
    ESimpleLogicalValueType columnType,
    const std::string& arrowTypeName,
    const std::shared_ptr<arrow20::DataType>& arrowDataType)
{
    using TArrowType = arrow20::Type;
    auto validate = [&] (std::initializer_list<TArrowType::type> allowedTypes) {
        CheckArrowType(columnType, allowedTypes, arrowTypeName, arrowDataType->id());
    };

    switch (columnType) {
        case ESimpleLogicalValueType::Int8:
            return validate({TArrowType::INT8});

        case ESimpleLogicalValueType::Int16:
            return validate({TArrowType::INT8, TArrowType::INT16});

        case ESimpleLogicalValueType::Int32:
            return validate({
                TArrowType::INT8,
                TArrowType::INT16,
                TArrowType::INT32,
                TArrowType::DATE32,
                TArrowType::TIME32,
            });

        case ESimpleLogicalValueType::Int64:
            return validate({
                TArrowType::INT8,
                TArrowType::INT16,
                TArrowType::INT32,
                TArrowType::INT64,
                TArrowType::DATE32,
                TArrowType::DATE64,
                TArrowType::TIMESTAMP,
                TArrowType::TIME32,
                TArrowType::TIME64,
            });

        case ESimpleLogicalValueType::Interval:
            return validate({
                TArrowType::INT8,
                TArrowType::INT16,
                TArrowType::INT32,
                TArrowType::INT64,
            });

        case ESimpleLogicalValueType::Uint8:
            return validate({TArrowType::UINT8});

        case ESimpleLogicalValueType::Uint16:
            return validate({TArrowType::UINT8, TArrowType::UINT16});

        case ESimpleLogicalValueType::Uint32:
            return validate({TArrowType::UINT8, TArrowType::UINT16, TArrowType::UINT32});

        case ESimpleLogicalValueType::Uint64:
            return validate({
                TArrowType::UINT8,
                TArrowType::UINT16,
                TArrowType::UINT32,
                TArrowType::UINT64,
            });

        case ESimpleLogicalValueType::Date:
            return validate({TArrowType::UINT32, TArrowType::DATE32});

        case ESimpleLogicalValueType::Datetime:
            return validate({
                TArrowType::UINT32,
                TArrowType::UINT64,
                TArrowType::DATE64,
                TArrowType::TIMESTAMP,
            });

        case ESimpleLogicalValueType::Timestamp:
            return validate({TArrowType::UINT64, TArrowType::TIMESTAMP});

        case ESimpleLogicalValueType::TzDate:
        case ESimpleLogicalValueType::TzDatetime:
        case ESimpleLogicalValueType::TzTimestamp:
        case ESimpleLogicalValueType::TzDate32:
        case ESimpleLogicalValueType::TzDatetime64:
        case ESimpleLogicalValueType::TzTimestamp64:
            return ValidateTzArrowType(columnType, arrowTypeName, arrowDataType);

        case ESimpleLogicalValueType::Date32:
            return validate({TArrowType::INT32, TArrowType::DATE32});

        case ESimpleLogicalValueType::Datetime64:
            return validate({
                TArrowType::INT32,
                TArrowType::INT64,
                TArrowType::DATE64,
                TArrowType::TIMESTAMP,
            });

        case ESimpleLogicalValueType::Timestamp64:
            return validate({TArrowType::INT32, TArrowType::INT64, TArrowType::TIMESTAMP});

        case ESimpleLogicalValueType::String:
            return validate({
                TArrowType::STRING,
                TArrowType::BINARY,
                TArrowType::LARGE_STRING,
                TArrowType::LARGE_BINARY,
                TArrowType::FIXED_SIZE_BINARY,
                TArrowType::DECIMAL128,
                TArrowType::DECIMAL256,
            });

        case ESimpleLogicalValueType::Json:
        case ESimpleLogicalValueType::Utf8:
            return validate({
                TArrowType::STRING,
                TArrowType::LARGE_STRING,
                TArrowType::BINARY,
                TArrowType::LARGE_BINARY,
            });

        case ESimpleLogicalValueType::Float:
        case ESimpleLogicalValueType::Double:
            return validate({TArrowType::HALF_FLOAT, TArrowType::FLOAT, TArrowType::DOUBLE});

        case ESimpleLogicalValueType::Boolean:
            return validate({TArrowType::BOOL});

        case ESimpleLogicalValueType::Any:
            return validate({
                TArrowType::INT8,
                TArrowType::INT16,
                TArrowType::INT32,
                TArrowType::INT64,
                TArrowType::DATE32,
                TArrowType::DATE64,
                TArrowType::TIMESTAMP,
                TArrowType::TIME32,
                TArrowType::TIME64,
                TArrowType::UINT8,
                TArrowType::UINT16,
                TArrowType::UINT32,
                TArrowType::UINT64,
                TArrowType::HALF_FLOAT,
                TArrowType::FLOAT,
                TArrowType::DOUBLE,
                TArrowType::STRING,
                TArrowType::BINARY,
                TArrowType::LARGE_STRING,
                TArrowType::LARGE_BINARY,
                TArrowType::FIXED_SIZE_BINARY,
                TArrowType::BOOL,
                TArrowType::NA,
            });

        case ESimpleLogicalValueType::Null:
        case ESimpleLogicalValueType::Void:
            return validate({TArrowType::NA});

        case ESimpleLogicalValueType::Uuid:
            return validate({
                TArrowType::STRING,
                TArrowType::BINARY,
                TArrowType::LARGE_STRING,
                TArrowType::LARGE_BINARY,
                TArrowType::FIXED_SIZE_BINARY,
            });

        case ESimpleLogicalValueType::Interval64:
            THROW_ERROR_EXCEPTION("Unexpected column type %Qlv",
                columnType);
    }
}

////////////////////////////////////////////////////////////////////////////////

void CheckArrowTypeMatch(
    ESimpleLogicalValueType columnType,
    const std::shared_ptr<arrow20::Array>& column)
{
    CheckArrowTypeMatch(columnType, column->type()->name(), column->type());
}

////////////////////////////////////////////////////////////////////////////////

i64 CheckAndTransformDate(i64 arrowValue, i64 minAllowedDate, i64 maxAllowedDate)
{
    if (arrowValue < minAllowedDate || arrowValue > maxAllowedDate) {
        THROW_ERROR_EXCEPTION("Arrow date32 value %v is incompatible with the YT date type; "
            "expected range [%v, %v]",
            arrowValue,
            minAllowedDate,
            maxAllowedDate);
    }
    return arrowValue;
}

////////////////////////////////////////////////////////////////////////////////

i64 CheckAndTransformDateToDatetime(i64 arrowValue, i64 minAllowedDate, i64 maxAllowedDate)
{
    auto minArrowValue = SignedSaturationArithmeticMultiply(
        minAllowedDate,
        SecondsToMilliCoefficient);
    auto maxArrowValue = SignedSaturationArithmeticMultiply(
        maxAllowedDate,
        SecondsToMilliCoefficient);
    if (arrowValue < minArrowValue || arrowValue > maxArrowValue) {
        THROW_ERROR_EXCEPTION("Arrow date64 value %v is incompatible with the YT datetime type; "
            "expected range [%v, %v]",
            arrowValue,
            minArrowValue,
            maxArrowValue);
    }
    return arrowValue / SecondsToMilliCoefficient;
}

////////////////////////////////////////////////////////////////////////////////

i64 CheckAndTransformDatetime(
    i64 arrowValue,
    arrow20::TimeUnit::type timeUnit,
    i64 minAllowedDate,
    i64 maxAllowedDate)
{
    i64 resultValue;
    i64 minArrowAllowedDatetime;
    i64 maxArrowAllowedDatetime;

    switch (timeUnit) {
        case arrow20::TimeUnit::type::SECOND:
            resultValue = arrowValue;
            minArrowAllowedDatetime = minAllowedDate;
            maxArrowAllowedDatetime = maxAllowedDate;
            break;

        case arrow20::TimeUnit::type::MILLI:
            resultValue = arrowValue / SecondsToMilliCoefficient;
            minArrowAllowedDatetime = SignedSaturationArithmeticMultiply(
                minAllowedDate,
                SecondsToMilliCoefficient);
            maxArrowAllowedDatetime = SignedSaturationArithmeticMultiply(
                maxAllowedDate,
                SecondsToMilliCoefficient);
            break;

        case arrow20::TimeUnit::type::MICRO:
            resultValue = arrowValue / SecondsToMicroCoefficient;
            minArrowAllowedDatetime = SignedSaturationArithmeticMultiply(
                minAllowedDate,
                SecondsToMicroCoefficient);
            maxArrowAllowedDatetime = SignedSaturationArithmeticMultiply(
                maxAllowedDate,
                SecondsToMicroCoefficient);
            break;

        case arrow20::TimeUnit::type::NANO:
            resultValue = arrowValue / SecondsToNanoCoefficient;
            minArrowAllowedDatetime = SignedSaturationArithmeticMultiply(
                minAllowedDate,
                SecondsToNanoCoefficient);
            maxArrowAllowedDatetime = SignedSaturationArithmeticMultiply(
                maxAllowedDate,
                SecondsToNanoCoefficient);
            break;

        default:
            THROW_ERROR_EXCEPTION("Unexpected Arrow time unit %v",
                static_cast<int>(timeUnit));
    }

    // TODO(coteeq): Compare arrowValue with the scaled bounds instead of resultValue.
    // Preserve the horizontal parser's current behavior until both parsers are fixed.
    if (resultValue < minArrowAllowedDatetime || resultValue > maxArrowAllowedDatetime) {
        THROW_ERROR_EXCEPTION("Arrow timestamp value %v is incompatible with the YT datetime type; "
            "expected range [%v, %v]",
            arrowValue,
            minArrowAllowedDatetime,
            maxArrowAllowedDatetime);
    }

    return resultValue;
}

////////////////////////////////////////////////////////////////////////////////

i64 CheckAndTransformTimestamp(
    i64 arrowValue,
    arrow20::TimeUnit::type timeUnit,
    i64 minAllowedTimestamp,
    i64 maxAllowedTimestamp)
{
    i64 resultValue;
    i64 minArrowAllowedTimestamp;
    i64 maxArrowAllowedTimestamp;

    switch (timeUnit) {
        case arrow20::TimeUnit::type::NANO:
            resultValue = arrowValue / MicroToNanoCoefficient;
            minArrowAllowedTimestamp = SignedSaturationArithmeticMultiply(
                minAllowedTimestamp,
                MicroToNanoCoefficient);
            maxArrowAllowedTimestamp = SignedSaturationArithmeticMultiply(
                maxAllowedTimestamp,
                MicroToNanoCoefficient);
            break;

        case arrow20::TimeUnit::type::SECOND:
            resultValue = SignedSaturationArithmeticMultiply(arrowValue, SecondsToMicroCoefficient);
            minArrowAllowedTimestamp = minAllowedTimestamp / SecondsToMicroCoefficient;
            maxArrowAllowedTimestamp = maxAllowedTimestamp / SecondsToMicroCoefficient;
            break;

        case arrow20::TimeUnit::type::MILLI:
            resultValue = SignedSaturationArithmeticMultiply(arrowValue, MilliToMicroCoefficient);
            minArrowAllowedTimestamp = minAllowedTimestamp / MilliToMicroCoefficient;
            maxArrowAllowedTimestamp = maxAllowedTimestamp / MilliToMicroCoefficient;
            break;

        case arrow20::TimeUnit::type::MICRO:
            resultValue = arrowValue;
            minArrowAllowedTimestamp = minAllowedTimestamp;
            maxArrowAllowedTimestamp = maxAllowedTimestamp;
            break;

        default:
            THROW_ERROR_EXCEPTION("Unexpected Arrow time unit %v",
                static_cast<int>(timeUnit));
    }

    if (resultValue < minAllowedTimestamp || resultValue > maxAllowedTimestamp) {
        THROW_ERROR_EXCEPTION("Arrow timestamp value %v is incompatible with the YT "
            "timestamp type; expected range [%v, %v]",
            arrowValue,
            minArrowAllowedTimestamp,
            maxArrowAllowedTimestamp);
    }

    return resultValue;
}

////////////////////////////////////////////////////////////////////////////////

bool HasEmptyStructTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField)
{
    return FindYTTypeInMetadata(schemaField) == YTTypeMetadataValueEmptyStruct;
}

////////////////////////////////////////////////////////////////////////////////

bool HasNestedOptionalTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField)
{
    return FindYTTypeInMetadata(schemaField) == YTTypeMetadataValueNestedOptional;
}

////////////////////////////////////////////////////////////////////////////////

bool HasYsonTypeInMetadata(const std::shared_ptr<arrow20::Field>& schemaField)
{
    return FindYTTypeInMetadata(schemaField) == YTTypeMetadataValueYson;
}

////////////////////////////////////////////////////////////////////////////////

void ValidateYsonValue(TStringBuf value)
{
    try {
        ValidateAnyValue(value);
    } catch (const std::exception& ex) {
        THROW_ERROR_EXCEPTION("Value of a column with metadata %Qv=%Qv is not a valid YSON",
            YTTypeMetadataKey,
            YTTypeMetadataValueYson)
            .With(TError(ex));
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats::NArrowConversion
