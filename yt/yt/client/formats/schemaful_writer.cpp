#include "schemaful_writer.h"

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>

namespace NYT::NFormats {

using namespace NComplexTypes;
using namespace NTableClient;
using namespace NYson;

////////////////////////////////////////////////////////////////////////////////

TSchemafulEncoder::TSchemafulEncoder(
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

ssize_t TSchemafulEncoder::Write(TRange<TUnversionedRow> rows, ssize_t startIndex, i64 byteLimit)
{
    return EncodeRows(rows, startIndex, byteLimit, *Output_, [&] (TUnversionedRow row) {
        ConsumeRow(row);
    });
}

void TSchemafulEncoder::Finish()
{ }

void TSchemafulEncoder::ConsumeRow(TUnversionedRow row)
{
    if (!row) {
        Consumer_->OnEntity();
    } else {
        int columnCount = Schema_->GetColumnCount();
        YT_ASSERT(static_cast<int>(row.GetCount()) >= columnCount);
        Consumer_->OnBeginMap();
        for (int index = 0; index < columnCount; ++index) {
            const auto& value = row[index];

            const auto& column = Schema_->Columns()[index];
            Consumer_->OnKeyedItem(column.Name());

            switch (value.Type) {
                case EValueType::Int64:
                    Consumer_->OnInt64Scalar(value.Data.Int64);
                    break;
                case EValueType::Uint64:
                    Consumer_->OnUint64Scalar(value.Data.Uint64);
                    break;
                case EValueType::Double:
                    Consumer_->OnDoubleScalar(value.Data.Double);
                    break;
                case EValueType::Boolean:
                    Consumer_->OnBooleanScalar(value.Data.Boolean);
                    break;
                case EValueType::String:
                    Consumer_->OnStringScalar(value.AsStringBuf());
                    break;
                case EValueType::Null:
                    Consumer_->OnEntity();
                    break;
                case EValueType::Any:
                    Consumer_->OnRaw(value.AsStringBuf(), EYsonType::Node);
                    break;

                case EValueType::Composite: {
                    if (auto it = ColumnConverters_.find(value.Id); it != ColumnConverters_.end()) {
                        it->second(value, Consumer_.get());
                    } else {
                        Consumer_->OnRaw(value.AsStringBuf(), EYsonType::Node);
                    }
                    break;
                }

                case EValueType::Min:
                case EValueType::Max:
                case EValueType::TheBottom:
                    ThrowUnexpectedValueType(value.Type);
            }
        }
        Consumer_->OnEndMap();
    }
    Consumer_->Flush();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
