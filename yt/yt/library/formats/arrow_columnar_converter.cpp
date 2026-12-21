#include "arrow_columnar_converter.h"

#include "arrow_columnar_batch.h"
#include "arrow_conversion.h"
#include "arrow_parser.h"

#include <yt/yt/client/table_client/helpers.h>
#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>
#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>
#include <yt/yt/client/table_client/validate_logical_type.h>

#include <yt/yt/core/misc/bitmap.h>

#include <library/cpp/yt/memory/chunked_memory_pool.h>
#include <library/cpp/yt/memory/chunked_memory_pool_output.h>
#include <library/cpp/yt/memory/non_null_ptr.h>

#include <util/generic/hash.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/api.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <type_traits>
#include <variant>

namespace NYT::NFormats {

using namespace NArrowConversion;
using namespace NDecimal;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

void ValidateValueCount(i64 valueCount, const TArrowParserOptions& options)
{
    if (valueCount < 0 || valueCount > std::numeric_limits<ui32>::max() ||
        (options.MaxAllocationBytes && static_cast<ui64>(valueCount) >
            static_cast<ui64>(*options.MaxAllocationBytes) / sizeof(TUnversionedValue)))
    {
        THROW_ERROR_EXCEPTION("Arrow column values are too large")
            .With("value_count", valueCount);
    }
}

////////////////////////////////////////////////////////////////////////////////

void AccumulateWeight(TNonNullPtr<i64> total, i64 weight)
{
    if (weight < 0 || *total > std::numeric_limits<i64>::max() - weight) {
        THROW_ERROR_EXCEPTION("Arrow columnar data weight overflow");
    }

    *total += weight;
}

////////////////////////////////////////////////////////////////////////////////

template <class TArrowType, class TConverted>
struct TNumericTraits
{
    using TArray = typename arrow20::TypeTraits<TArrowType>::ArrayType;
    using TValue = TConverted;

    static TValue Read(const TArray& array, i64 index)
    {
        return static_cast<TValue>(array.Value(index));
    }
};

template <class TArrowType>
struct TArrowConversionTraits;

#define DEFINE_NUMERIC_TRAITS(arrowType, valueType) \
    template <> \
    struct TArrowConversionTraits<arrow20::arrowType> \
        : public TNumericTraits<arrow20::arrowType, valueType> \
    { };

DEFINE_NUMERIC_TRAITS(Int8Type, i64)
DEFINE_NUMERIC_TRAITS(Int16Type, i64)
DEFINE_NUMERIC_TRAITS(Int32Type, i64)
DEFINE_NUMERIC_TRAITS(Int64Type, i64)
DEFINE_NUMERIC_TRAITS(UInt8Type, ui64)
DEFINE_NUMERIC_TRAITS(UInt16Type, ui64)
DEFINE_NUMERIC_TRAITS(UInt32Type, ui64)
DEFINE_NUMERIC_TRAITS(UInt64Type, ui64)
// TODO(coteeq): Half-float bits are cast numerically instead of decoded.
DEFINE_NUMERIC_TRAITS(HalfFloatType, double)
DEFINE_NUMERIC_TRAITS(FloatType, double)
DEFINE_NUMERIC_TRAITS(DoubleType, double)
DEFINE_NUMERIC_TRAITS(BooleanType, bool)
DEFINE_NUMERIC_TRAITS(Date32Type, i64)
DEFINE_NUMERIC_TRAITS(Date64Type, i64)
DEFINE_NUMERIC_TRAITS(Time32Type, i64)
DEFINE_NUMERIC_TRAITS(Time64Type, i64)
DEFINE_NUMERIC_TRAITS(TimestampType, i64)

#undef DEFINE_NUMERIC_TRAITS

template <class TArrowType>
struct TBinaryTraits
{
    using TArray = typename arrow20::TypeTraits<TArrowType>::ArrayType;
    using TValue = TStringBuf;

    static TValue Read(const TArray& array, i64 index)
    {
        auto value = array.GetView(index);
        return TStringBuf(value.data(), value.size());
    }
};

#define DEFINE_BINARY_TRAITS(arrowType) \
    template <> \
    struct TArrowConversionTraits<arrow20::arrowType> \
        : public TBinaryTraits<arrow20::arrowType> \
    { };

DEFINE_BINARY_TRAITS(StringType)
DEFINE_BINARY_TRAITS(LargeStringType)
DEFINE_BINARY_TRAITS(BinaryType)
DEFINE_BINARY_TRAITS(LargeBinaryType)
DEFINE_BINARY_TRAITS(FixedSizeBinaryType)
DEFINE_BINARY_TRAITS(Decimal128Type)
DEFINE_BINARY_TRAITS(Decimal256Type)

#undef DEFINE_BINARY_TRAITS

////////////////////////////////////////////////////////////////////////////////

TUnversionedValue MakeScalar(i64 value)
{
    return MakeUnversionedInt64Value(value);
}

TUnversionedValue MakeScalar(ui64 value)
{
    return MakeUnversionedUint64Value(value);
}

TUnversionedValue MakeScalar(double value)
{
    return MakeUnversionedDoubleValue(value);
}

TUnversionedValue MakeScalar(bool value)
{
    return MakeUnversionedBooleanValue(value);
}

TUnversionedValue MakeScalar(TStringBuf value)
{
    return MakeUnversionedStringValue(value);
}

////////////////////////////////////////////////////////////////////////////////

struct TArrowColumnStringBuilderTag
{ };

struct TArrowColumnStringBlobTag
{ };

class TColumnStringBuilder
{
public:
    ui32 GetSize() const
    {
        return Size_;
    }

    void Write(TStringBuf value)
    {
        if (value.size() > std::numeric_limits<ui32>::max() - Size_) {
            THROW_ERROR_EXCEPTION("Columnar string buffer exceeds the 32-bit offset limit");
        }

        Output_.Write(value.data(), value.size());
        Size_ += value.size();
    }

    TBlob Finish()
    {
        auto chunks = Output_.Finish();
        TBlob blob(
            GetRefCountedTypeCookie<TArrowColumnStringBlobTag>(),
            Size_,
            /*initializeStorage*/ false);
        auto* destination = blob.Begin();
        for (const auto& chunk : chunks) {
            std::memcpy(destination, chunk.Begin(), chunk.Size());
            destination += chunk.Size();
        }
        return blob;
    }

private:
    TChunkedMemoryPool Pool_{TArrowColumnStringBuilderTag{}};
    TChunkedMemoryPoolOutput Output_{&Pool_};
    ui32 Size_ = 0;
};

////////////////////////////////////////////////////////////////////////////////

template <class TValue, bool EncodeAny>
class TColumnOutput
{
public:
    explicit TColumnOutput(TNonNullPtr<TArrowColumnStorage> storage)
        : Storage_(storage)
    { }

    void WriteNull(i64 index)
    {
        TMutableBitmap(Storage_->Nulls.data()).Set(index);
        if constexpr (WritesStrings) {
            Storage_->Offsets[index] = Strings_.GetSize();
        }
    }

    //! Returns the data weight of the written value in bytes.
    i64 WriteValue(i64 index, TValue value)
    {
        if constexpr (EncodeAny) {
            // TODO(coteeq): Encode directly into |Strings_|.
            auto encoded = EncodeUnversionedAnyValue(MakeScalar(value), &Pool_);
            auto weight = WriteBytes(index, encoded.AsStringBuf());
            Pool_.Clear();
            return weight;
        } else if constexpr (std::is_same_v<TValue, TStringBuf>) {
            return WriteBytes(index, value);
        } else if constexpr (std::is_same_v<TValue, bool>) {
            if (value) {
                TMutableBitmap(Storage_->Values.data()).Set(index);
            }
            return 1;
        } else {
            if constexpr (std::is_same_v<TValue, double>) {
                Storage_->Values[index] = std::bit_cast<ui64>(value);
            } else {
                Storage_->Values[index] = static_cast<ui64>(value);
            }
            return sizeof(ui64);
        }
    }

    void Finish()
    {
        if constexpr (WritesStrings) {
            Storage_->Strings = Strings_.Finish();
        }
    }

private:
    struct TNoStringBuilder
    { };

    static constexpr bool WritesStrings = EncodeAny || std::is_same_v<TValue, TStringBuf>;

    const TNonNullPtr<TArrowColumnStorage> Storage_;
    std::conditional_t<WritesStrings, TColumnStringBuilder, TNoStringBuilder> Strings_;
    TChunkedMemoryPool Pool_;

    i64 WriteBytes(i64 index, TStringBuf value)
    {
        Strings_.Write(value);
        Storage_->Offsets[index] = Strings_.GetSize();
        return value.size();
    }
};

////////////////////////////////////////////////////////////////////////////////

struct TSelectAll
{ };

using TColumnSelection = std::variant<TSelectAll, TRange<i64>>;

////////////////////////////////////////////////////////////////////////////////

template <class TArrowType, class TTransform, class TOutput>
void ConvertValues(
    const typename TArrowConversionTraits<TArrowType>::TArray& array,
    const TColumnSelection& selection,
    const TTransform& transform,
    TNonNullPtr<TOutput> output,
    TMutableRange<i64> weights,
    TNonNullPtr<i64> maxValueWeight)
{
    using TTraits = TArrowConversionTraits<TArrowType>;
    auto writeValue = [&] (i64 index, i64 sourceIndex) {
        auto value = transform(TTraits::Read(array, sourceIndex));
        auto weight = output->WriteValue(index, value);
        AccumulateWeight(&weights[index], weight);
        *maxValueWeight = std::max(*maxValueWeight, weight);
    };

    if (const auto* selectedIndices = std::get_if<TRange<i64>>(&selection)) {
        for (i64 index = 0; index < std::ssize(*selectedIndices); ++index) {
            writeValue(index, (*selectedIndices)[index]);
        }
    } else {
        for (i64 index = 0; index < array.length(); ++index) {
            if (array.IsNull(index)) {
                output->WriteNull(index);
            } else {
                writeValue(index, index);
            }
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

template <class TArrowType, class TTransform>
void ConvertTypedColumn(
    const arrow20::Array& array,
    TNonNullPtr<TArrowColumnStorage> storage,
    const TColumnSelection& selection,
    TMutableRange<i64> weights,
    TNonNullPtr<i64> maxValueWeight,
    bool encodeAny,
    const TTransform& transform)
{
    using TTraits = TArrowConversionTraits<TArrowType>;
    using TValue = decltype(transform(std::declval<typename TTraits::TValue>()));
    const auto& typed = static_cast<const typename TTraits::TArray&>(array);
    auto run = [&] <class TOutput> (TNonNullPtr<TOutput> output) {
        ConvertValues<TArrowType>(
            typed,
            selection,
            transform,
            output,
            weights,
            maxValueWeight);
        output->Finish();
    };

    if (encodeAny) {
        TColumnOutput<TValue, true> output(storage);
        run(GetPtr(output));
    } else {
        TColumnOutput<TValue, false> output(storage);
        run(GetPtr(output));
    }
}

////////////////////////////////////////////////////////////////////////////////

struct TColumnConverter
{
    const arrow20::Array& Array;
    TNonNullPtr<TArrowColumnStorage> Storage;
    TColumnSelection Selection;
    TMutableRange<i64> Weights;
    TNonNullPtr<i64> MaxValueWeight;
    bool EncodeAny = false;
    bool ValidateYson = false;

    template <class TArrowType, class TTransform>
    void Run(const TTransform& transform) const
    {
        ConvertTypedColumn<TArrowType>(
            Array,
            Storage,
            Selection,
            Weights,
            MaxValueWeight,
            EncodeAny,
            transform);
    }

    template <class TArrowType>
    void Run() const
    {
        using TValue = typename TArrowConversionTraits<TArrowType>::TValue;
        if constexpr (std::is_same_v<TValue, TStringBuf>) {
            if (ValidateYson) {
                return Run<TArrowType>([] (TStringBuf value) {
                    ValidateYsonValue(value);
                    return value;
                });
            }
        }
        Run<TArrowType>([] (auto value) { return value; });
    }
};

////////////////////////////////////////////////////////////////////////////////

template <arrow20::TimeUnit::type Unit>
void ConvertTimestamp(const TColumnConverter& conversion, ESimpleLogicalValueType type)
{
    switch (type) {
        case ESimpleLogicalValueType::Timestamp:
            return conversion.Run<arrow20::TimestampType>([] (i64 value) {
                return static_cast<ui64>(CheckAndTransformTimestamp(
                    value,
                    Unit,
                    /*minAllowedTimestamp*/ 0,
                    TimestampUpperBound));
            });

        case ESimpleLogicalValueType::Timestamp64:
            return conversion.Run<arrow20::TimestampType>([] (i64 value) {
                return CheckAndTransformTimestamp(
                    value,
                    Unit,
                    Timestamp64LowerBound,
                    Timestamp64UpperBound);
            });

        case ESimpleLogicalValueType::Datetime:
            return conversion.Run<arrow20::TimestampType>([] (i64 value) {
                return static_cast<ui64>(CheckAndTransformDatetime(
                    value,
                    Unit,
                    /*minAllowedDate*/ 0,
                    DatetimeUpperBound));
            });

        case ESimpleLogicalValueType::Datetime64:
            // TODO(coteeq): Use Datetime64UpperBound for timestamps and date64 in both
            // parsers together. Keep the horizontal parser's current bound for now.
            return conversion.Run<arrow20::TimestampType>([] (i64 value) {
                return CheckAndTransformDatetime(
                    value,
                    Unit,
                    Datetime64LowerBound,
                    DatetimeUpperBound);
            });

        default:
            return conversion.Run<arrow20::TimestampType>();
    }
}

////////////////////////////////////////////////////////////////////////////////

void ConvertTimestamp(const TColumnConverter& conversion, ESimpleLogicalValueType type)
{
    auto unit = static_cast<const arrow20::TimestampType&>(*conversion.Array.type()).unit();
    switch (unit) {
        case arrow20::TimeUnit::SECOND:
            return ConvertTimestamp<arrow20::TimeUnit::SECOND>(conversion, type);

        case arrow20::TimeUnit::MILLI:
            return ConvertTimestamp<arrow20::TimeUnit::MILLI>(conversion, type);

        case arrow20::TimeUnit::MICRO:
            return ConvertTimestamp<arrow20::TimeUnit::MICRO>(conversion, type);

        case arrow20::TimeUnit::NANO:
            return ConvertTimestamp<arrow20::TimeUnit::NANO>(conversion, type);

        default:
            THROW_ERROR_EXCEPTION("Unexpected Arrow time unit %v",
                static_cast<int>(unit));
    }
}

////////////////////////////////////////////////////////////////////////////////

void ConvertDate(const TColumnConverter& conversion, ESimpleLogicalValueType type)
{
    if (conversion.Array.type_id() == arrow20::Type::DATE32) {
        if (type == ESimpleLogicalValueType::Date) {
            return conversion.Run<arrow20::Date32Type>([] (i64 value) {
                return static_cast<ui64>(CheckAndTransformDate(
                    value,
                    /*minAllowedDate*/ 0,
                    DateUpperBound));
            });
        }

        if (type == ESimpleLogicalValueType::Date32) {
            return conversion.Run<arrow20::Date32Type>([] (i64 value) {
                return CheckAndTransformDate(value, Date32LowerBound, Date32UpperBound);
            });
        }

        return conversion.Run<arrow20::Date32Type>();
    }

    if (type == ESimpleLogicalValueType::Datetime) {
        return conversion.Run<arrow20::Date64Type>([] (i64 value) {
            return static_cast<ui64>(CheckAndTransformDateToDatetime(
                value,
                /*minAllowedDate*/ 0,
                DatetimeUpperBound));
        });
    }

    if (type == ESimpleLogicalValueType::Datetime64) {
        // Match the horizontal parser's current Datetime64 upper bound.
        return conversion.Run<arrow20::Date64Type>([] (i64 value) {
            return CheckAndTransformDateToDatetime(
                value,
                Datetime64LowerBound,
                DatetimeUpperBound);
        });
    }

    return conversion.Run<arrow20::Date64Type>();
}

////////////////////////////////////////////////////////////////////////////////

template <class TArrowType, class TDecimalValue>
void ConvertDecimal(const TColumnConverter& conversion)
{
    auto precision = static_cast<const TArrowType&>(*conversion.Array.type()).precision();
    std::array<char, sizeof(TDecimalValue)> scratch;
    conversion.Run<TArrowType>([&] (TStringBuf value) {
        return SerializeDecimalBinary<TDecimalValue>(
            value,
            precision,
            scratch.data(),
            scratch.size());
    });
}

////////////////////////////////////////////////////////////////////////////////

void ConvertColumnValues(const TColumnConverter& conversion, ESimpleLogicalValueType type)
{
    switch (conversion.Array.type_id()) {
#define CONVERT_ARROW(typeId, arrowType) \
        case arrow20::Type::typeId: \
            return conversion.Run<arrow20::arrowType>();
        CONVERT_ARROW(INT8, Int8Type)
        CONVERT_ARROW(INT16, Int16Type)
        CONVERT_ARROW(INT32, Int32Type)
        CONVERT_ARROW(INT64, Int64Type)
        CONVERT_ARROW(UINT8, UInt8Type)
        CONVERT_ARROW(UINT16, UInt16Type)
        CONVERT_ARROW(UINT32, UInt32Type)
        CONVERT_ARROW(UINT64, UInt64Type)
        CONVERT_ARROW(HALF_FLOAT, HalfFloatType)
        CONVERT_ARROW(FLOAT, FloatType)
        CONVERT_ARROW(DOUBLE, DoubleType)
        CONVERT_ARROW(BOOL, BooleanType)
        CONVERT_ARROW(STRING, StringType)
        CONVERT_ARROW(LARGE_STRING, LargeStringType)
        CONVERT_ARROW(BINARY, BinaryType)
        CONVERT_ARROW(LARGE_BINARY, LargeBinaryType)
        CONVERT_ARROW(FIXED_SIZE_BINARY, FixedSizeBinaryType)
        CONVERT_ARROW(TIME32, Time32Type)
        CONVERT_ARROW(TIME64, Time64Type)
#undef CONVERT_ARROW
        case arrow20::Type::DATE32:
        case arrow20::Type::DATE64:
            return ConvertDate(conversion, type);

        case arrow20::Type::TIMESTAMP:
            return ConvertTimestamp(conversion, type);

        case arrow20::Type::DECIMAL128:
            return ConvertDecimal<arrow20::Decimal128Type, TDecimal::TValue128>(conversion);

        case arrow20::Type::DECIMAL256:
            return ConvertDecimal<arrow20::Decimal256Type, TDecimal::TValue256>(conversion);

        case arrow20::Type::NA:
            std::ranges::fill(conversion.Storage->Nulls, std::numeric_limits<ui64>::max());
            return;

        default:
            THROW_ERROR_EXCEPTION("Arrow type %Qv is not supported in columnar mode",
                conversion.Array.type()->name());
    }
}

////////////////////////////////////////////////////////////////////////////////

ESimpleLogicalValueType ValidateColumnType(
    const TColumnSchema& schema,
    const arrow20::Array& array,
    const std::shared_ptr<arrow20::Field>& field)
{
    auto logicalType = DenullifyLogicalType(schema.LogicalType());
    if (logicalType->GetMetatype() == ELogicalMetatype::Simple) {
        auto type = logicalType->AsSimpleTypeRef().GetElement();
        CheckArrowTypeMatch(type, array.type()->name(), array.type());
        return type;
    }

    if (logicalType->GetMetatype() == ELogicalMetatype::Decimal) {
        // TODO(coteeq): Reject mismatched decimal scales to avoid changing values.
        CheckArrowType(
            ELogicalMetatype::Decimal,
            {arrow20::Type::DECIMAL128, arrow20::Type::DECIMAL256},
            array.type()->name(),
            array.type_id());
    } else if (array.type_id() != arrow20::Type::BINARY ||
        (!HasYsonTypeInMetadata(field) && array.null_count() != array.length()))
    {
        THROW_ERROR_EXCEPTION("Arrow type %Qv or its metadata cannot represent a YSON column",
            array.type()->name());
    }

    return ESimpleLogicalValueType::Null;
}

////////////////////////////////////////////////////////////////////////////////

struct TDictionarySelection
{
    std::vector<ui32> RowIndices;
    std::vector<i64> SelectedValueIndices;
};

TDictionarySelection SelectDictionaryValues(
    const arrow20::DictionaryArray& array,
    const TArrowParserOptions& options)
{
    THashMap<i64, ui32> remappedIndices;
    TDictionarySelection selection;
    selection.RowIndices.resize(array.length());

    for (i64 rowIndex = 0; rowIndex < array.length(); ++rowIndex) {
        if (array.IsNull(rowIndex)) {
            continue;
        }

        auto sourceIndex = array.GetValueIndex(rowIndex);
        if (array.dictionary()->IsNull(sourceIndex)) {
            continue;
        }

        auto [indexIt, inserted] = remappedIndices.emplace(
            sourceIndex,
            std::ssize(remappedIndices) + 1);
        if (inserted) {
            ValidateValueCount(std::ssize(remappedIndices), options);
            selection.SelectedValueIndices.push_back(sourceIndex);
        }
        selection.RowIndices[rowIndex] = indexIt->second;
    }

    return selection;
}

////////////////////////////////////////////////////////////////////////////////

bool IsOpaqueYsonColumn(
    arrow20::Type::type arrowType,
    const std::shared_ptr<arrow20::Field>& field)
{
    if (!HasYsonTypeInMetadata(field)) {
        return false;
    }

    switch (arrowType) {
        case arrow20::Type::BINARY:
        case arrow20::Type::STRING:
        case arrow20::Type::LARGE_BINARY:
        case arrow20::Type::LARGE_STRING:
        case arrow20::Type::FIXED_SIZE_BINARY:
            return true;

        default:
            return false;
    }
}

////////////////////////////////////////////////////////////////////////////////

void AccumulateDictionaryWeights(
    TMutableRange<i64> rowWeights,
    TRange<ui32> dictionaryIndices,
    TRange<i64> dictionaryWeights)
{
    for (i64 rowIndex = 0; rowIndex < std::ssize(dictionaryIndices); ++rowIndex) {
        auto dictionaryIndex = dictionaryIndices[rowIndex];
        if (dictionaryIndex != 0) {
            AccumulateWeight(&rowWeights[rowIndex], dictionaryWeights[dictionaryIndex - 1]);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////

TArrowColumnStorage ConvertColumn(
    const arrow20::Array& array,
    const std::shared_ptr<arrow20::Field>& field,
    const TColumnSchema& schema,
    int columnId,
    TMutableRange<i64> rowWeights,
    TNonNullPtr<i64> maxValueWeight,
    const TArrowParserOptions& options)
{
    ThrowOnError(array.ValidateFull());

    TNonNullPtr<const arrow20::Array> values = &array;
    std::optional<TDictionarySelection> dictionarySelection;
    if (array.type_id() == arrow20::Type::DICTIONARY) {
        const auto& dictionary = static_cast<const arrow20::DictionaryArray&>(array);
        values = dictionary.dictionary().get();
        dictionarySelection = SelectDictionaryValues(dictionary, options);
    }

    auto arrowType = values->type_id();
    if (arrowType == arrow20::Type::DICTIONARY ||
        values->type()->num_fields() != 0 ||
        arrowType == arrow20::Type::RUN_END_ENCODED)
    {
        THROW_ERROR_EXCEPTION("Native nested Arrow arrays are not supported in columnar mode");
    }

    auto type = ValidateColumnType(schema, *values, field);
    auto valueCount = dictionarySelection
        ? std::ssize(dictionarySelection->SelectedValueIndices)
        : values->length();
    ValidateValueCount(valueCount, options);

    auto storage = CreateArrowColumnStorage(schema, columnId, valueCount);
    auto wireType = schema.GetWireType();
    bool opaqueYson = (wireType == EValueType::Any || wireType == EValueType::Composite) &&
        IsOpaqueYsonColumn(arrowType, field);

    std::vector<i64> dictionaryWeights(dictionarySelection ? valueCount : 0);
    TColumnConverter conversion{
        .Array = *values,
        .Storage = &storage,
        .Selection = dictionarySelection
            ? TColumnSelection(TRange(dictionarySelection->SelectedValueIndices))
            : TColumnSelection(TSelectAll{}),
        .Weights = dictionarySelection ? TMutableRange(dictionaryWeights) : rowWeights,
        .MaxValueWeight = maxValueWeight,
        .EncodeAny = wireType == EValueType::Any && !opaqueYson,
        .ValidateYson = opaqueYson,
    };
    ConvertColumnValues(conversion, type);
    if (dictionarySelection) {
        AccumulateDictionaryWeights(
            rowWeights,
            TRange(dictionarySelection->RowIndices),
            TRange(dictionaryWeights));
        storage.DictionaryIndices = std::move(dictionarySelection->RowIndices);
    }

    return storage;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void ValidateArrowColumnarSchema(const TTableSchemaPtr& schema)
{
    if (!schema->IsStrict()) {
        THROW_ERROR_EXCEPTION("Arrow columnar parsing requires a strict schema");
    }

    if (schema->IsSorted()) {
        THROW_ERROR_EXCEPTION("Arrow columnar parsing does not support sorted schemas");
    }

    if (schema->HasComputedColumns()) {
        THROW_ERROR_EXCEPTION("Arrow columnar parsing does not support computed columns");
    }

    if (schema->HasHunkColumns()) {
        THROW_ERROR_EXCEPTION("Arrow columnar parsing does not support hunk columns");
    }
}

////////////////////////////////////////////////////////////////////////////////

IUnversionedColumnarRowBatchPtr ConvertArrowColumnarBatch(
    const std::shared_ptr<arrow20::RecordBatch>& batch,
    const TTableSchemaPtr& schema,
    const TNameTablePtr& nameTable,
    const TArrowParserOptions& options)
{
    ValidateArrowColumnarSchema(schema);
    ThrowOnError(batch->Validate());

    auto rowCount = batch->num_rows();
    if (rowCount < 0 || rowCount > std::numeric_limits<int>::max()) {
        THROW_ERROR_EXCEPTION("Arrow columnar batch row count exceeds the supported limit")
            .With("row_count", rowCount);
    }

    auto columnCount = schema->GetColumnCount();
    auto valueCount = rowCount * std::max(columnCount, 1);
    if (options.MaxAllocationBytes && static_cast<ui64>(valueCount) >
        static_cast<ui64>(*options.MaxAllocationBytes) / sizeof(TUnversionedValue))
    {
        THROW_ERROR_EXCEPTION("Arrow columnar batch exceeds the allocation limit")
            .With("row_count", rowCount)
            .With("column_count", columnCount)
            .With("allocation_limit", *options.MaxAllocationBytes);
    }

    std::vector<i64> rowWeights(rowCount, /*value*/ 1);
    i64 maxValueWeight = 0;
    std::vector<TArrowColumnStorage> columns(columnCount);
    for (int arrowColumnIndex = 0; arrowColumnIndex < batch->num_columns(); ++arrowColumnIndex) {
        const auto& columnName = batch->column_name(arrowColumnIndex);
        const auto* columnSchema = schema->FindColumn(columnName);
        if (!columnSchema) {
            THROW_ERROR_EXCEPTION("Unknown column %Qv in Arrow columnar batch",
                columnName);
        }

        auto& column = columns[schema->GetColumnIndex(*columnSchema)];
        if (column.Column.Type) {
            THROW_ERROR_EXCEPTION("Duplicate column %Qv in Arrow columnar batch",
                columnName);
        }

        try {
            column = ConvertColumn(
                *batch->column(arrowColumnIndex),
                batch->schema()->field(arrowColumnIndex),
                *columnSchema,
                nameTable->GetIdOrRegisterName(columnName),
                TMutableRange(rowWeights),
                &maxValueWeight,
                options);
        } catch (const std::exception& ex) {
            THROW_ERROR_EXCEPTION("Failed to parse Arrow column %Qv",
                columnName)
                .With(TError(ex));
        }
    }

    std::erase_if(columns, [] (const auto& storage) {
        return !storage.Column.Type;
    });

    return CreateArrowRowBatch(
        std::move(columns),
        std::move(rowWeights),
        maxValueWeight);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
