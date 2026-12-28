#include "row_batch.h"

#include "columnar.h"
#include "logical_type.h"
#include "unversioned_row.h"
#include "versioned_row.h"

#include <atomic>
#include <cstring>
#include <limits>

namespace NYT::NTableClient {

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using TColumn = IUnversionedColumnarRowBatch::TColumn;

////////////////////////////////////////////////////////////////////////////////

ui64 ReadInteger(const TColumn& column, i64 index)
{
    switch (column.Values->BitWidth) {
        case 8:
            return column.GetTypedValues<ui8>()[index];

        case 16:
            return column.GetTypedValues<ui16>()[index];

        case 32:
            return column.GetTypedValues<ui32>()[index];

        case 64:
            return column.GetTypedValues<ui64>()[index];

        default:
            THROW_ERROR_EXCEPTION("Unsupported columnar integer bit width %v",
                column.Values->BitWidth);
    }
}

////////////////////////////////////////////////////////////////////////////////

double ReadDouble(const TColumn& column, i64 index)
{
    const auto& values = *column.Values;
    if (values.BitWidth == 32) {
        float value;
        std::memcpy(&value, values.Data.Begin() + index * sizeof(value), sizeof(value));
        return value;
    }

    YT_VERIFY(values.BitWidth == 64);

    double value;
    // The buffer may hold integer bit patterns rather than double objects.
    std::memcpy(&value, values.Data.Begin() + index * sizeof(value), sizeof(value));
    return value;
}

////////////////////////////////////////////////////////////////////////////////

TUnversionedValue ReadDenseColumnarValue(const TColumn& column, i64 index, EValueType type)
{
    if (IsStringLikeType(type)) {
        const auto& strings = *column.Strings;
        const auto offsets = column.GetTypedValues<ui32>();
        auto [begin, end] = strings.AvgLength
            ? DecodeStringRange(offsets, *strings.AvgLength, index)
            : std::pair<i64, i64>(index == 0 ? 0 : offsets[index - 1], offsets[index]);
        if (begin < 0 || end < begin || end > std::ssize(strings.Data)) {
            THROW_ERROR_EXCEPTION("Invalid columnar string offsets");
        }
        auto value = MakeUnversionedStringValue(
            TStringBuf(strings.Data.Begin() + begin, end - begin),
            column.Id);
        value.Type = type;
        return value;
    }

    switch (type) {
        case EValueType::Int64:
            return MakeUnversionedInt64Value(
                DecodeIntegerValue<i64>(
                    ReadInteger(column, index),
                    column.Values->BaseValue,
                    column.Values->ZigZagEncoded),
                column.Id);

        case EValueType::Uint64:
            return MakeUnversionedUint64Value(
                DecodeIntegerValue<ui64>(
                    ReadInteger(column, index),
                    column.Values->BaseValue,
                    column.Values->ZigZagEncoded),
                column.Id);

        case EValueType::Double:
            return MakeUnversionedDoubleValue(ReadDouble(column, index), column.Id);

        case EValueType::Boolean:
            return MakeUnversionedBooleanValue(GetBit(column.GetBitmapValues(), index), column.Id);

        case EValueType::Null:
            return MakeUnversionedNullValue(column.Id);

        default:
            THROW_ERROR_EXCEPTION("Unsupported columnar value type %Qlv",
                type);
    }
}

////////////////////////////////////////////////////////////////////////////////

bool IsValidColumnarBitWidth(int width, EValueType type, bool isDictionary)
{
    if (isDictionary || type == EValueType::Int64 || type == EValueType::Uint64) {
        return width == 8 || width == 16 || width == 32 || width == 64;
    }

    switch (type) {
        case EValueType::Double:
            return width == 32 || width == 64;

        case EValueType::Boolean:
            return width == 1;

        default:
            return IsStringLikeType(type) && width == 32;
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

void ValidateColumnForWrite(const TColumn& column, i64 rowCount)
{
    if (!column.Type ||
        column.StartIndex < 0 ||
        rowCount < 0 ||
        column.ValueCount < rowCount ||
        column.StartIndex > std::numeric_limits<i64>::max() - column.ValueCount)
    {
        THROW_ERROR_EXCEPTION("Invalid columnar column range or type")
            .With("start_index", column.StartIndex)
            .With("value_count", column.ValueCount)
            .With("row_count", rowCount);
    }

    // TODO(coteeq): Support RLE columns.
    if (column.Rle) {
        THROW_ERROR_EXCEPTION("RLE columns are not supported by columnar writes");
    }

    if (column.Dictionary) {
        const auto* values = column.Dictionary->ValueColumn;
        if (!values || values->Dictionary || values->Rle) {
            THROW_ERROR_EXCEPTION("Nested dictionary and RLE columns are not supported");
        }
        ValidateColumnForWrite(*values, values->ValueCount);
        if (GetWireType(column.Type) != GetWireType(values->Type)) {
            THROW_ERROR_EXCEPTION("Columnar dictionary value type does not match the column type");
        }
    }

    auto endIndex = column.StartIndex + column.ValueCount;
    bool useNullBitmap = !column.Dictionary || !column.Dictionary->ZeroMeansNull;
    if (useNullBitmap &&
        column.NullBitmap &&
        endIndex > std::ssize(column.NullBitmap->Data) * 8)
    {
        THROW_ERROR_EXCEPTION("Columnar null bitmap is too short");
    }

    if (!column.Values) {
        return;
    }

    auto type = GetWireType(column.Type);
    auto width = column.Values->BitWidth;
    if (!IsValidColumnarBitWidth(width, type, column.Dictionary.has_value()) ||
        endIndex > std::ssize(column.Values->Data) * 8 / width)
    {
        THROW_ERROR_EXCEPTION("Invalid columnar value buffer size or bit width")
            .With("bit_width", width)
            .With("buffer_size", column.Values->Data.Size())
            .With("end_index", endIndex);
    }

    bool allowIntegerEncoding = !column.Dictionary &&
        (type == EValueType::Int64 || type == EValueType::Uint64);
    if (!allowIntegerEncoding && (column.Values->BaseValue != 0 || column.Values->ZigZagEncoded)) {
        THROW_ERROR_EXCEPTION("Unsupported columnar base or zig-zag encoding");
    }

    if (!column.Dictionary && IsStringLikeType(type) && !column.Strings) {
        THROW_ERROR_EXCEPTION("Missing columnar string buffer");
    }
}

////////////////////////////////////////////////////////////////////////////////

TUnversionedValue ReadColumnarValue(const TColumn& column, i64 index, EValueType type)
{
    YT_VERIFY(index >= 0 && index < column.ValueCount);

    if (column.Rle) {
        THROW_ERROR_EXCEPTION("RLE columns are not supported by columnar writes");
    }

    index += column.StartIndex;
    bool useNullBitmap = !column.Dictionary || !column.Dictionary->ZeroMeansNull;
    if (!column.Values ||
        (useNullBitmap && column.NullBitmap && GetBit(column.NullBitmap->Data, index)))
    {
        return MakeUnversionedNullValue(column.Id);
    }

    if (!column.Dictionary) {
        return ReadDenseColumnarValue(column, index, type);
    }

    const auto& dictionary = *column.Dictionary;
    auto dictionaryIndex = ReadInteger(column, index);
    if (dictionary.ZeroMeansNull && dictionaryIndex == 0) {
        return MakeUnversionedNullValue(column.Id);
    }

    dictionaryIndex -= dictionary.ZeroMeansNull;
    const auto& values = *dictionary.ValueColumn;
    if (values.Dictionary || values.Rle) {
        THROW_ERROR_EXCEPTION("Nested dictionary and RLE columns are not supported");
    }

    if (dictionaryIndex >= static_cast<ui64>(values.ValueCount)) {
        THROW_ERROR_EXCEPTION("Columnar dictionary index is out of range")
            .With("dictionary_index", dictionaryIndex)
            .With("value_count", values.ValueCount);
    }

    auto value = ReadColumnarValue(values, dictionaryIndex, type);
    value.Id = column.Id;
    return value;
}

////////////////////////////////////////////////////////////////////////////////

TUnversionedValue ReadColumnarValue(const TColumn& column, i64 index)
{
    const auto& valueColumn = column.Dictionary ? *column.Dictionary->ValueColumn : column;
    return ReadColumnarValue(column, index, GetWireType(valueColumn.Type));
}

////////////////////////////////////////////////////////////////////////////////

bool IUnversionedRowBatch::IsEmpty() const
{
    return GetRowCount() == 0;
}

IUnversionedColumnarRowBatchPtr IUnversionedRowBatch::TryAsColumnar()
{
    return dynamic_cast<IUnversionedColumnarRowBatch*>(this);
}

////////////////////////////////////////////////////////////////////////////////

const TRowBatchDataWeights* IUnversionedColumnarRowBatch::FindDataWeights() const
{
    return nullptr;
}

IUnversionedColumnarRowBatch::TDictionaryId IUnversionedColumnarRowBatch::GenerateDictionaryId()
{
    static std::atomic<TDictionaryId> CurrentId;
    return ++CurrentId;
}

////////////////////////////////////////////////////////////////////////////////

IUnversionedRowBatchPtr CreateBatchFromUnversionedRows(
    TSharedRange<TUnversionedRow> rows)
{
    class TUnversionedRowBatch
        : public IUnversionedRowBatch
    {
    public:
        explicit TUnversionedRowBatch(TSharedRange<TUnversionedRow> rows)
            : Rows_(std::move(rows))
        { }

        int GetRowCount() const override
        {
            return std::ssize(Rows_);
        }

        TSharedRange<TUnversionedRow> MaterializeRows() override
        {
            return Rows_;
        }

    private:
        const TSharedRange<TUnversionedRow> Rows_;
    };

    return New<TUnversionedRowBatch>(rows);
}

////////////////////////////////////////////////////////////////////////////////

IUnversionedRowBatchPtr CreateEmptyUnversionedRowBatch()
{
    class TUnversionedRowBatch
        : public IUnversionedRowBatch
    {
    public:
        int GetRowCount() const override
        {
            return 0;
        }

        TSharedRange<TUnversionedRow> MaterializeRows() override
        {
            return {};
        }

    };

    return New<TUnversionedRowBatch>();
}

////////////////////////////////////////////////////////////////////////////////

bool IVersionedRowBatch::IsEmpty() const
{
    return GetRowCount() == 0;
}

////////////////////////////////////////////////////////////////////////////////

IVersionedRowBatchPtr CreateBatchFromVersionedRows(
    TSharedRange<TVersionedRow> rows)
{
    class TVersionedRowBatch
        : public IVersionedRowBatch
    {
    public:
        explicit TVersionedRowBatch(TSharedRange<TVersionedRow> rows)
            : Rows_(std::move(rows))
        { }

        int GetRowCount() const override
        {
            return std::ssize(Rows_);
        }

        TSharedRange<TVersionedRow> MaterializeRows() override
        {
            return Rows_;
        }

    private:
        const TSharedRange<TVersionedRow> Rows_;
    };

    return New<TVersionedRowBatch>(rows);
}

////////////////////////////////////////////////////////////////////////////////

IVersionedRowBatchPtr CreateEmptyVersionedRowBatch()
{
    class TVersionedRowBatch
        : public IVersionedRowBatch
    {
    public:
        int GetRowCount() const override
        {
            return 0;
        }

        TSharedRange<TVersionedRow> MaterializeRows() override
        {
            return {};
        }

    };

    return New<TVersionedRowBatch>();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NTableClient
