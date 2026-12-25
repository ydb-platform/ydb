#pragma once

#include "format_encoder.h"

#include <yt/yt/client/complex_types/yson_format_conversion.h>

#include <yt/yt/client/table_client/schema.h>
#include <yt/yt/client/table_client/unversioned_row.h>

#include <yt/yt/core/yson/consumer.h>

#include <memory>

namespace NYT::NFormats {

////////////////////////////////////////////////////////////////////////////////

class TSchemafulEncoder
    : public IFormatEncoder<NTableClient::TUnversionedRow>
{
public:
    TSchemafulEncoder(
        TBlobOutput* output,
        NTableClient::TTableSchemaPtr schema,
        std::unique_ptr<NYson::IFlushableYsonConsumer> consumer);

    [[nodiscard]] ssize_t Write(TRange<NTableClient::TUnversionedRow> rows, ssize_t startIndex, i64 byteLimit) override;
    void Finish() override;

private:
    TBlobOutput* const Output_;
    const NTableClient::TTableSchemaPtr Schema_;
    const std::unique_ptr<NYson::IFlushableYsonConsumer> Consumer_;

    THashMap<int, NComplexTypes::TYsonServerToClientConverter> ColumnConverters_;

    void ConsumeRow(NTableClient::TUnversionedRow row);
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
