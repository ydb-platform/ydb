#pragma once

#include <yt/yt/client/table_client/public.h>

#include <contrib/libs/apache/arrow_next/cpp/src/arrow/type_fwd.h>

namespace NYT::NFormats {

////////////////////////////////////////////////////////////////////////////////

struct TArrowParserOptions;

////////////////////////////////////////////////////////////////////////////////

void ValidateArrowColumnarSchema(const NTableClient::TTableSchemaPtr& schema);

NTableClient::IUnversionedColumnarRowBatchPtr ConvertArrowColumnarBatch(
    const std::shared_ptr<arrow20::RecordBatch>& batch,
    const NTableClient::TTableSchemaPtr& schema,
    const NTableClient::TNameTablePtr& nameTable,
    const TArrowParserOptions& options);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
