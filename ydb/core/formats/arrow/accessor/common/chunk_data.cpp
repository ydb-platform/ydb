#include "chunk_data.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

TChunkConstructionData::TChunkConstructionData(const ui32 recordsCount, const std::shared_ptr<arrow::Scalar>& defaultValue,
    const std::shared_ptr<arrow::DataType>& columnType, const std::shared_ptr<NSerialization::ISerializer>& defaultSerializer,
    const std::optional<ui32>& notNullRecordsCount, std::shared_ptr<IAdditionalAccessorData> additionalAccessorData)
    : RecordsCount(recordsCount)
    , NotNullRecordsCount(notNullRecordsCount)
    , DefaultValue(defaultValue)
    , ColumnType(columnType)
    , DefaultSerializer(defaultSerializer)
    , AdditionalAccessorData(std::move(additionalAccessorData)) {
<<<<<<< HEAD
    AFL_VERIFY(ColumnType);
    AFL_VERIFY(RecordsCount);
    AFL_VERIFY(!NotNullRecordsCount || *NotNullRecordsCount <= RecordsCount)("records", RecordsCount)("not_null", NotNullRecordsCount);
    AFL_VERIFY(!!DefaultSerializer);
}

TChunkConstructionData TChunkConstructionData::GetSubset(const ui32 recordsCount, const std::optional<ui32>& notNullRecordsCount) const {
    AFL_VERIFY(recordsCount <= RecordsCount)("sub", recordsCount)("global", RecordsCount);
=======
    YDB_LOG_VERIFY_OR_THROW(ColumnType);
    YDB_LOG_VERIFY_OR_THROW(RecordsCount);
    YDB_LOG_VERIFY_OR_THROW(!NotNullRecordsCount || *NotNullRecordsCount <= RecordsCount,
        {"records", RecordsCount},
        {"notNull", NotNullRecordsCount});
    YDB_LOG_VERIFY_OR_THROW(!!DefaultSerializer);
}

TChunkConstructionData TChunkConstructionData::GetSubset(const ui32 recordsCount, const std::optional<ui32>& notNullRecordsCount) const {
    YDB_LOG_VERIFY_OR_THROW(recordsCount <= RecordsCount,
        {"sub", recordsCount},
        {"global", RecordsCount});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return TChunkConstructionData(recordsCount, DefaultValue, ColumnType, DefaultSerializer, notNullRecordsCount, AdditionalAccessorData);
}

TChunkConstructionData TChunkConstructionData::WithAdditionalAccessorData(std::shared_ptr<IAdditionalAccessorData> additionalAccessorData) const {
    return TChunkConstructionData(RecordsCount, DefaultValue, ColumnType, DefaultSerializer, NotNullRecordsCount, std::move(additionalAccessorData));
}

ui32 TChunkConstructionData::GetNullRecordsCountVerified() const {
<<<<<<< HEAD
    AFL_VERIFY(NotNullRecordsCount);
=======
    YDB_LOG_VERIFY_OR_THROW(NotNullRecordsCount);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return RecordsCount - *NotNullRecordsCount;
}

}   // namespace NKikimr::NArrow::NAccessor
