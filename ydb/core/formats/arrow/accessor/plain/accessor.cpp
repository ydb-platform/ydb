#include "accessor.h"

#include <ydb/core/formats/arrow/arrow_helpers.h>
#include <ydb/core/formats/arrow/save_load/loader.h>
#include <ydb/core/formats/arrow/size_calcer.h>
#include <ydb/core/formats/arrow/splitter/simple.h>

#include <ydb/library/formats/arrow/simple_arrays_cache.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

std::optional<ui64> TTrivialArray::DoGetRawSize() const {
    return NArrow::GetArrayDataSize(Array);
}


TMinMax TTrivialArray::DoGetMinMaxScalars() const {
    return TMinMax::Compute(Array);
}

ui32 TTrivialArray::DoGetValueRawBytes() const {
    return NArrow::GetArrayDataSize(Array);
}

std::shared_ptr<TTrivialArray> TTrivialArray::BuildEmpty(const std::shared_ptr<arrow::DataType>& type) {
    return std::make_shared<TTrivialArray>(TThreadSimpleArraysCache::GetNull(type, 0));
}

void TTrivialArray::Reallocate() {
    Array = NArrow::ReallocateArray(Array);
}

std::shared_ptr<arrow::Array> TTrivialArray::BuildArrayFromOptionalScalar(
    const std::shared_ptr<arrow::Scalar>& scalar, const std::shared_ptr<arrow::DataType>& typePtr) {
<<<<<<< HEAD
    AFL_VERIFY(!!typePtr);
    if (scalar) {
        AFL_VERIFY(scalar->type->id() == typePtr->id());
=======
    YDB_LOG_VERIFY_OR_THROW(!!typePtr);
    if (scalar) {
        YDB_LOG_VERIFY_OR_THROW(scalar->type->id() == typePtr->id());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        return BuildArrayFromScalar(scalar);
    } else {
        return TStatusValidator::GetValidOrThrow(arrow::MakeArrayOfNull(typePtr, 1));
    }
}

std::optional<bool> TTrivialArray::DoCheckOneValueAccessor(std::shared_ptr<arrow::Scalar>& value) const {
    if (Array->length() == 1) {
        value = TStatusValidator::GetValidOrThrow(Array->GetScalar(0));
        return true;
    }
    return {};
}

namespace {
class TChunkAccessor {
private:
    std::shared_ptr<arrow::ChunkedArray> ChunkedArray;
    std::optional<IChunkedArray::TLocalDataAddress>* Result;

public:
    TChunkAccessor(const std::shared_ptr<arrow::ChunkedArray>& chunkedArray, std::optional<IChunkedArray::TLocalDataAddress>& result)
        : ChunkedArray(chunkedArray)
        , Result(&result)
    {
    }
    ui64 GetChunksCount() const {
        return (ui64)ChunkedArray->num_chunks();
    }
    ui64 GetChunkLength(const ui32 idx) const {
        return (ui64)ChunkedArray->chunks()[idx]->length();
    }
    void OnArray(const ui32 idx, const ui32 startPosition) const {
        *Result = IChunkedArray::TLocalDataAddress(ChunkedArray->chunk(idx), startPosition, idx);
    }
};

}   // namespace

IChunkedArray::TLocalDataAddress TTrivialChunkedArray::DoGetLocalData(
    const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const {
    std::optional<IChunkedArray::TLocalDataAddress> result;
    TChunkAccessor accessor(Array, result);
    SelectChunk(chunkCurrent, position, accessor);
<<<<<<< HEAD
    AFL_VERIFY(result);
=======
    YDB_LOG_VERIFY_OR_THROW(result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return *result;
}

std::optional<ui64> TTrivialChunkedArray::DoGetRawSize() const {
    ui64 result = 0;
    for (auto&& i : Array->chunks()) {
        result += NArrow::GetArrayDataSize(i);
    }
    return result;
}

TMinMax TTrivialChunkedArray::DoGetMinMaxScalars() const {
    return TMinMax::Compute(Array);
}


ui32 TTrivialChunkedArray::DoGetValueRawBytes() const {
    ui32 result = 0;
    for (auto&& i : Array->chunks()) {
        result += NArrow::GetArrayDataSize(i);
    }
    return result;
}

}   // namespace NKikimr::NArrow::NAccessor
