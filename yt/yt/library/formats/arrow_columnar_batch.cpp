#include "arrow_columnar_batch.h"

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/row_buffer.h>
#include <yt/yt/client/table_client/schema.h>

#include <yt/yt/core/misc/bitmap.h>

#include <library/cpp/yt/memory/non_null_ptr.h>

#include <util/system/align.h>

#include <utility>

namespace NYT::NFormats {

using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

namespace {

////////////////////////////////////////////////////////////////////////////////

using TColumn = IUnversionedColumnarRowBatch::TColumn;

////////////////////////////////////////////////////////////////////////////////

void BindColumnBuffers(TNonNullPtr<TArrowColumnStorage> storage)
{
    if (storage->Nulls.empty()) {
        return;
    }

    auto& column = storage->Column;
    auto type = GetWireType(column.Type);
    column.NullBitmap = IUnversionedColumnarRowBatch::TBitmap{
        .Data = TRef(storage->Nulls.data(), storage->Nulls.size() * sizeof(ui64)),
    };
    if (IsStringLikeType(type)) {
        column.Values = IUnversionedColumnarRowBatch::TValueBuffer{
            .BitWidth = 32,
            .Data = TRef(storage->Offsets.data(), storage->Offsets.size() * sizeof(ui32)),
        };
        column.Strings = IUnversionedColumnarRowBatch::TStringBuffer{
            .Data = storage->Strings.ToRef(),
        };
    } else if (type != EValueType::Null) {
        column.Values = IUnversionedColumnarRowBatch::TValueBuffer{
            .BitWidth = type == EValueType::Boolean ? 1 : 64,
            .Data = TRef(storage->Values.data(), storage->Values.size() * sizeof(ui64)),
        };
    }
}

////////////////////////////////////////////////////////////////////////////////

class TArrowColumnarRowBatch
    : public IUnversionedColumnarRowBatch
{
public:
    TArrowColumnarRowBatch(
        std::vector<TArrowColumnStorage> columns,
        std::vector<i64> rowWeights,
        i64 maxValueWeight)
        : RowCount_(std::ssize(rowWeights))
        , RowWeights_(std::move(rowWeights))
        , DataWeights_{
            .RowWeights = TRange(RowWeights_),
            .MaxValueWeight = maxValueWeight,
        }
        , Storage_(std::move(columns))
        , DictionaryStorage_(Storage_.size())
    {
        Columns_.reserve(Storage_.size());
        for (int columnIndex = 0; columnIndex < std::ssize(Storage_); ++columnIndex) {
            auto& storage = Storage_[columnIndex];
            if (storage.DictionaryIndices) {
                BindDictionaryColumn(columnIndex);
            } else {
                YT_VERIFY(storage.Column.ValueCount == RowCount_);

                BindColumnBuffers(&storage);
            }
            Columns_.push_back(&storage.Column);
        }
    }

    const TRowBatchDataWeights* FindDataWeights() const override
    {
        return &DataWeights_;
    }

    int GetRowCount() const override
    {
        return RowCount_;
    }

    TSharedRange<TUnversionedRow> MaterializeRows() override
    {
        YT_VERIFY(!ColumnsMaterialized_);

        if (RowsMaterialized_) {
            return Rows_;
        }

        std::vector<EValueType> wireTypes;
        wireTypes.reserve(Columns_.size());
        for (const auto* column : Columns_) {
            wireTypes.push_back(GetWireType(column->Type));
        }

        auto buffer = New<TRowBuffer>();
        std::vector<TUnversionedRow> rows;
        rows.reserve(RowCount_);
        for (int rowIndex = 0; rowIndex < RowCount_; ++rowIndex) {
            auto row = buffer->AllocateUnversioned(Columns_.size());
            for (int columnIndex = 0; columnIndex < std::ssize(Columns_); ++columnIndex) {
                row[columnIndex] = buffer->CaptureValue(
                    ReadColumnarValue(
                        *Columns_[columnIndex],
                        rowIndex,
                        wireTypes[columnIndex]));
            }
            rows.push_back(row);
        }

        Rows_ = MakeSharedRange(std::move(rows), std::move(buffer));
        RowsMaterialized_ = true;
        return Rows_;
    }

    TRange<const TColumn*> MaterializeColumns() override
    {
        YT_VERIFY(!RowsMaterialized_);

        ColumnsMaterialized_ = true;
        return Columns_;
    }

    TRange<TDictionaryId> GetRetiringDictionaryIds() const override
    {
        return RetiringDictionaryIds_;
    }

private:
    const int RowCount_;
    const std::vector<i64> RowWeights_;
    const TRowBatchDataWeights DataWeights_;

    std::vector<TArrowColumnStorage> Storage_;
    std::vector<TArrowColumnStorage> DictionaryStorage_;
    std::vector<TDictionaryId> RetiringDictionaryIds_;
    std::vector<const TColumn*> Columns_;

    TSharedRange<TUnversionedRow> Rows_;
    bool RowsMaterialized_ = false;
    bool ColumnsMaterialized_ = false;

    void BindDictionaryColumn(int columnIndex)
    {
        auto& storage = Storage_[columnIndex];
        auto& dictionary = DictionaryStorage_[columnIndex];
        dictionary = std::move(storage);

        auto indices = std::move(*dictionary.DictionaryIndices);
        dictionary.DictionaryIndices.reset();
        auto columnId = std::exchange(dictionary.Column.Id, -1);
        BindColumnBuffers(&dictionary);

        YT_VERIFY(std::ssize(indices) == RowCount_);

        auto dictionaryId = GenerateDictionaryId();
        storage = {
            .Column = {
                .Id = columnId,
                .StartIndex = 0,
                .ValueCount = RowCount_,
                .Type = dictionary.Column.Type,
                .Dictionary = TDictionaryEncoding{
                    .DictionaryId = dictionaryId,
                    .ZeroMeansNull = true,
                    .ValueColumn = &dictionary.Column,
                },
            },
            .Offsets = std::move(indices),
        };
        storage.Column.Values = TValueBuffer{
            .BitWidth = 32,
            .Data = TRef(storage.Offsets.data(), storage.Offsets.size() * sizeof(ui32)),
        };
        RetiringDictionaryIds_.push_back(dictionaryId);
    }
};

////////////////////////////////////////////////////////////////////////////////

} // namespace

////////////////////////////////////////////////////////////////////////////////

TArrowColumnStorage CreateArrowColumnStorage(
    const TColumnSchema& schema,
    int columnId,
    i64 valueCount)
{
    auto bitmapByteSize = NBitmapDetail::GetByteSize(valueCount);
    auto bitmapWordCount = AlignUp(bitmapByteSize, sizeof(ui64)) / sizeof(ui64);
    TArrowColumnStorage storage{
        .Column = {
            .Id = columnId,
            .StartIndex = 0,
            .ValueCount = valueCount,
            .Type = schema.LogicalType(),
        },
        .Nulls = std::vector<ui64>(bitmapWordCount),
    };

    auto wireType = schema.GetWireType();
    if (IsStringLikeType(wireType)) {
        storage.Offsets.resize(valueCount);
    } else if (wireType == EValueType::Boolean) {
        storage.Values.resize(bitmapWordCount);
    } else if (wireType != EValueType::Null) {
        storage.Values.resize(valueCount);
    }

    return storage;
}

////////////////////////////////////////////////////////////////////////////////

IUnversionedColumnarRowBatchPtr CreateArrowRowBatch(
    std::vector<TArrowColumnStorage> columns,
    std::vector<i64> rowWeights,
    i64 maxValueWeight)
{
    return New<TArrowColumnarRowBatch>(
        std::move(columns),
        std::move(rowWeights),
        maxValueWeight);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
