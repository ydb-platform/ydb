#include "accessor.h"

#include <ydb/core/formats/arrow/filter/filter.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>
#include <ydb/library/conclusion/verify/verify.h>
namespace NKikimr::NArrow::NAccessor {

namespace {
class TCompositeChunkAccessor {
private:
    const std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>>& Chunks;
    std::optional<IChunkedArray::TLocalChunkedArrayAddress>* ResultArrayAddress = nullptr;

public:
    TCompositeChunkAccessor(const std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>>& chunks,
        std::optional<IChunkedArray::TLocalChunkedArrayAddress>& result)
        : Chunks(chunks)
        , ResultArrayAddress(&result) {
    }
    ui64 GetChunksCount() const {
        return Chunks.size();
    }
    ui64 GetChunkLength(const ui32 idx) const {
        return Chunks[idx]->GetRecordsCount();
    }
    void OnArray(const ui32 chunkIdx, const ui32 startPosition) const {
        if (ResultArrayAddress) {
            *ResultArrayAddress = NArrow::NAccessor::IChunkedArray::TLocalChunkedArrayAddress(Chunks[chunkIdx], startPosition, chunkIdx);
        }
    }
};

}   // namespace

std::shared_ptr<IChunkedArray> ICompositeChunkedArray::DoISlice(const ui32 offset, const ui32 count) const {
    ui32 currentIndex = 0;
    std::optional<IChunkedArray::TFullChunkedArrayAddress> arrAddress;
    std::vector<std::shared_ptr<IChunkedArray>> chunks;
    if (!count) {
        return std::make_shared<TCompositeChunkedArray>(std::move(chunks), count, GetDataType());
    }
    while (currentIndex < offset + count) {
        arrAddress = GetArray(arrAddress, currentIndex, nullptr);
        const auto& arr = arrAddress->GetArray();
        if (currentIndex + arr->GetRecordsCount() <= offset) {
        } else if (currentIndex >= offset && currentIndex + arr->GetRecordsCount() <= offset + count) {
            chunks.emplace_back(arr);
        } else {
            const ui32 localStart = std::max<ui32>(offset, currentIndex);
            const ui32 localFinish = std::min<ui32>(offset + count, currentIndex + arr->GetRecordsCount());
<<<<<<< HEAD
            AFL_VERIFY(localStart < localFinish)("start", localStart)("finish", localFinish);
=======
            YDB_LOG_VERIFY_OR_THROW(localStart < localFinish,
                {"start", localStart},
                {"finish", localFinish});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
            chunks.emplace_back(arrAddress->GetArray()->ISlice(localStart - currentIndex, localFinish - localStart));
        }
        currentIndex += arr->GetRecordsCount();
    }
    if (chunks.size() == 1) {
        return chunks.front();
    } else {
        return std::make_shared<TCompositeChunkedArray>(std::move(chunks), count, GetDataType());
    }
}

std::shared_ptr<IChunkedArray> ICompositeChunkedArray::DoApplyFilter(const TColumnFilter& filter) const {
    std::optional<IChunkedArray::TFullChunkedArrayAddress> arrAddress;
    std::vector<std::shared_ptr<IChunkedArray>> chunks;
    ui32 currentIndex = 0;
    while (currentIndex < GetRecordsCount()) {
        arrAddress = GetArray(arrAddress, currentIndex, nullptr);
        if (filter.CheckSlice(currentIndex, arrAddress->GetArray()->GetRecordsCount())) {
            auto sliceFilter = filter.Slice(currentIndex, arrAddress->GetArray()->GetRecordsCount());
            chunks.emplace_back(sliceFilter.Apply(arrAddress->GetArray()));
        }
        currentIndex += arrAddress->GetArray()->GetRecordsCount();
    }
    if (chunks.size() == 1) {
        return chunks.front();
    } else {
        return std::make_shared<TCompositeChunkedArray>(std::move(chunks), filter.GetFilteredCountVerified(), GetDataType());
    }
}

IChunkedArray::TLocalDataAddress TCompositeChunkedArray::DoGetLocalData(
    const std::optional<TCommonChunkAddress>& /*chunkCurrent*/, const ui64 /*position*/) const {
<<<<<<< HEAD
    AFL_VERIFY(false);
=======
    YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return IChunkedArray::TLocalDataAddress(nullptr, 0, 0);
}

IChunkedArray::TLocalChunkedArrayAddress TCompositeChunkedArray::DoGetLocalChunkedArray(
    const std::optional<TCommonChunkAddress>& chunkCurrent, const ui64 position) const {
    std::optional<IChunkedArray::TLocalChunkedArrayAddress> result;
    TCompositeChunkAccessor accessor(Chunks, result);
    SelectChunk(chunkCurrent, position, accessor);
<<<<<<< HEAD
    AFL_VERIFY(result);
=======
    YDB_LOG_VERIFY_OR_THROW(result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return *result;
}

std::optional<bool> TCompositeChunkedArray::DoCheckOneValueAccessor(std::shared_ptr<arrow::Scalar>& value) const {
    std::shared_ptr<arrow::Scalar> result;
    for (auto&& i : Chunks) {
        std::shared_ptr<arrow::Scalar> valLocal;
        auto res = i->CheckOneValueAccessor(valLocal);
        if (!res || !*res) {
            return res;
        }
        if (!result) {
            result = valLocal;
        } else if (!result->Equals(*valLocal)) {
            return false;
        }
    }
<<<<<<< HEAD
    AFL_VERIFY(result);
=======
    YDB_LOG_VERIFY_OR_THROW(result);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    value = result;
    return true;
}

std::optional<bool> TCompositeChunkedArray::DoHasNulls() const {
    if (Chunks.empty()) {
        return false;
    }
    bool unknown = false;
    for (const auto& chunk : Chunks) {
        const std::optional<bool> hasNulls = chunk->HasNulls();
        if (hasNulls == true) {
            return true;
        }
        if (!hasNulls) {
            // May still get a definite `true` later
            unknown = true;
        }
    }
    return unknown ? std::optional<bool>() : std::optional<bool>(false);
}

std::shared_ptr<arrow::ChunkedArray> TCompositeChunkedArray::DoGetChunkedArray(const TColumnConstructionContext& context) const {
    ui32 pos = 0;
    std::vector<std::shared_ptr<arrow::Array>> chunks;
    for (auto&& i : Chunks) {
        auto sliceCtx = context.Slice(pos, i->GetRecordsCount());
        if (!sliceCtx) {
            if (chunks.size()) {
                break;
            } else {
                pos += i->GetRecordsCount();
                continue;
            }
        }
        std::shared_ptr<arrow::ChunkedArray> arr = i->GetChunkedArray(*sliceCtx);
        chunks.insert(chunks.end(), arr->chunks().begin(), arr->chunks().end());
        pos += i->GetRecordsCount();
    }
    return std::make_shared<arrow::ChunkedArray>(std::move(chunks), GetDataType());
}

}   // namespace NKikimr::NArrow::NAccessor
