#pragma once

#include <yt/yt/client/table_client/row_batch.h>

#include <library/cpp/yt/memory/blob.h>

namespace NYT::NFormats {

////////////////////////////////////////////////////////////////////////////////

struct TArrowColumnStorage
{
    NTableClient::IUnversionedColumnarRowBatch::TColumn Column;
    std::vector<ui64> Values;
    std::vector<ui32> Offsets;
    std::vector<ui64> Nulls;
    TBlob Strings{};
    std::optional<std::vector<ui32>> DictionaryIndices;
};

////////////////////////////////////////////////////////////////////////////////

TArrowColumnStorage CreateArrowColumnStorage(
    const NTableClient::TColumnSchema& schema,
    int columnId,
    i64 valueCount);

NTableClient::IUnversionedColumnarRowBatchPtr CreateArrowRowBatch(
    std::vector<TArrowColumnStorage> columns,
    std::vector<i64> rowWeights,
    i64 maxValueWeight);

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NFormats
