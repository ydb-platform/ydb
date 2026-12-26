#include "versioned_writer.h"

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>

namespace NYT::NFormats {

using namespace NComplexTypes;
using namespace NYson;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TVersionedEncoder::TVersionedEncoder(
    TBlobOutput* output,
    TTableSchemaPtr schema,
    std::unique_ptr<IFlushableYsonConsumer> consumer)
    : Output_(output)
    , Schema_(std::move(schema))
    , Consumer_(std::move(consumer))
{
    auto nameTable = TNameTable::FromSchema(*Schema_);

    for (const auto& column : Schema_->Columns()) {
        if (IsV3Composite(column.LogicalType())) {
            auto id = nameTable->GetIdOrThrow(column.Name());
            TComplexTypeFieldDescriptor descriptor(column.Name(), column.LogicalType());
            auto converter = CreateYsonServerToClientConverter(descriptor, /*config*/ {});
            if (converter) {
                ColumnConverters_.emplace(id, std::move(converter));
            }
        }
    }
}

void TVersionedEncoder::ConsumeUnversionedValue(const TUnversionedValue& value)
{
    switch (value.Type) {
        case EValueType::Int64:
            Consumer_->OnInt64Scalar(value.Data.Int64);
            return;
        case EValueType::Uint64:
            Consumer_->OnUint64Scalar(value.Data.Uint64);
            return;
        case EValueType::Double:
            Consumer_->OnDoubleScalar(value.Data.Double);
            return;
        case EValueType::Boolean:
            Consumer_->OnBooleanScalar(value.Data.Boolean);
            return;
        case EValueType::String:
            Consumer_->OnStringScalar(value.AsStringBuf());
            return;
        case EValueType::Null:
            Consumer_->OnEntity();
            return;
        case EValueType::Any:
            Consumer_->OnRaw(value.AsStringBuf(), EYsonType::Node);
            return;
        case EValueType::Composite: {
            if (auto it = ColumnConverters_.find(value.Id); it != ColumnConverters_.end()) {
                it->second(value, Consumer_.get());
            } else {
                Consumer_->OnRaw(value.AsStringBuf(), EYsonType::Node);
            }
            return;
        }
        case EValueType::Min:
        case EValueType::Max:
        case EValueType::TheBottom:
            break;
    }
    ThrowUnexpectedValueType(value.Type);
}

ssize_t TVersionedEncoder::Write(TRange<TVersionedRow> rows, ssize_t startIndex, i64 byteLimit)
{
    return EncodeRows(rows, startIndex, byteLimit, *Output_, [&] (TVersionedRow row) {
        ConsumeRow(row);
    });
}

void TVersionedEncoder::Finish()
{ }

void TVersionedEncoder::ConsumeRow(TVersionedRow row)
{
    if (!row) {
        Consumer_->OnEntity();
    } else {
        Consumer_->OnBeginAttributes();
        {
            Consumer_->OnKeyedItem("write_timestamps");
            Consumer_->OnBeginList();
            for (auto timestamp : row.WriteTimestamps()) {
                Consumer_->OnListItem();
                Consumer_->OnUint64Scalar(timestamp.Underlying());
            }
            Consumer_->OnEndList();
        }
        {
            Consumer_->OnKeyedItem("delete_timestamps");
            Consumer_->OnBeginList();
            for (auto timestamp : row.DeleteTimestamps()) {
                Consumer_->OnListItem();
                Consumer_->OnUint64Scalar(timestamp.Underlying());
            }
            Consumer_->OnEndList();
        }
        Consumer_->OnEndAttributes();

        Consumer_->OnBeginMap();
        for (const auto& value : row.Keys()) {
            const auto& column = Schema_->Columns()[value.Id];
            Consumer_->OnKeyedItem(column.Name());
            ConsumeUnversionedValue(value);
        }
        for (auto valuesBeginIt = row.BeginValues(), valuesEndIt = row.EndValues(); valuesBeginIt != valuesEndIt; /**/) {
            auto columnBeginIt = valuesBeginIt;
            auto columnEndIt = columnBeginIt;
            while (columnEndIt < valuesEndIt && columnEndIt->Id == columnBeginIt->Id) {
                ++columnEndIt;
            }

            const auto& column = Schema_->Columns()[columnBeginIt->Id];
            Consumer_->OnKeyedItem(column.Name());
            Consumer_->OnBeginList();
            while (columnBeginIt != columnEndIt) {
                Consumer_->OnListItem();
                Consumer_->OnBeginAttributes();
                Consumer_->OnKeyedItem("timestamp");
                Consumer_->OnUint64Scalar(columnBeginIt->Timestamp.Underlying());
                Consumer_->OnKeyedItem("aggregate");
                Consumer_->OnBooleanScalar(Any(columnBeginIt->Flags & EValueFlags::Aggregate));
                Consumer_->OnEndAttributes();
                ConsumeUnversionedValue(*columnBeginIt);
                ++columnBeginIt;
            }
            Consumer_->OnEndList();

            valuesBeginIt = columnEndIt;
        }
        Consumer_->OnEndMap();
    }
    Consumer_->Flush();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
