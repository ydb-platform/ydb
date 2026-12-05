#include "versioned_writer.h"
#include "config.h"

#include <yt/yt/client/table_client/logical_type.h>
#include <yt/yt/client/table_client/name_table.h>

#include <yt/yt/core/concurrency/async_stream.h>
#include <yt/yt/core/concurrency/async_stream_helpers.h>

namespace NYT::NFormats {

using namespace NComplexTypes;
using namespace NConcurrency;
using namespace NYson;
using namespace NTableClient;

////////////////////////////////////////////////////////////////////////////////

TVersionedWriter::TVersionedWriter(
    NConcurrency::IAsyncOutputStreamPtr stream,
    NTableClient::TTableSchemaPtr schema,
    const std::function<std::unique_ptr<IFlushableYsonConsumer>(IZeroCopyOutput*)>& consumerBuilder)
    : Stream_(CreateZeroCopyAdapter(std::move(stream)))
    , Schema_(std::move(schema))
    , Consumer_(consumerBuilder(&Buffer_))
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

TFuture<void> TVersionedWriter::Close()
{
    return Result_;
}

bool TVersionedWriter::Write(TRange<TVersionedRow> rows)
{
    if (!Result_.IsSet() || !Result_.GetOrCrash().IsOK()) {
        return false;
    }

    Buffer_.Clear();

    auto consumeUnversionedData = [&] (const TUnversionedValue& value) {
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
    };

    auto consumeRow = [&] (TVersionedRow row) {
        if (!row) {
            Consumer_->OnEntity();
            return;
        }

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
            consumeUnversionedData(value);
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
                consumeUnversionedData(*columnBeginIt);
                ++columnBeginIt;
            }
            Consumer_->OnEndList();

            valuesBeginIt = columnEndIt;
        }
        Consumer_->OnEndMap();
    };

    try {
        for (auto row : rows) {
            consumeRow(row);
            Consumer_->Flush();
            if (Buffer_.Size() > RowBufferFlushThreshold) {
                Result_ = Stream_->Write(Buffer_.Flush());
            }
        }

        if (Buffer_.Size() > 0) {
            Result_ = Stream_->Write(Buffer_.Flush());
        }
    } catch (const std::exception& ex) {
        Result_ = Result_.Apply(BIND([error = TError(ex)] (const TError& writeError) {
            return error.With(writeError);
        }));
        return false;
    }

    return Result_.IsSet() && Result_.GetOrCrash().IsOK();
}

TFuture<void> TVersionedWriter::GetReadyEvent()
{
    return Result_;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
