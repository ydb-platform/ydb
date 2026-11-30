#include "logic.h"

#include <ydb/core/formats/arrow/accessor/composite/accessor.h>
#include <ydb/core/formats/arrow/accessor/dictionary/constructor.h>
#include <ydb/core/formats/arrow/accessor/plain/accessor.h>
#include <ydb/core/formats/arrow/filter/filter.h>
#include <ydb/core/formats/arrow/switch/switch_type.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/column.h>

#include <ydb/library/formats/arrow/simple_arrays_cache.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/array/concatenate.h>

namespace NKikimr::NOlap::NCompaction::NDictionary {

void TMerger::EnsureDictionaryNullMarked(std::vector<bool>& mask, ui32& maskSize) {
    if (NullIndex.has_value()) {
        if (!mask[*NullIndex]) {
            mask[*NullIndex] = true;
            ++maskSize;
        }
        return;
    }

    const ui32 nullIdx = static_cast<ui32>(ArrayVariantsFull->length());
    auto nullOne = NArrow::TThreadSimpleArraysCache::GetNull(ArrayVariantsFull->type(), 1);
    arrow::ArrayVector parts;
    parts.reserve(2);
    parts.push_back(ArrayVariantsFull);
    parts.push_back(nullOne);
    ArrayVariantsFull = NArrow::TStatusValidator::GetValid(arrow::Concatenate(parts));

    NullIndex = nullIdx;
    mask.resize(ArrayVariantsFull->length(), false);
    if (!mask[nullIdx]) {
        mask[nullIdx] = true;
        ++maskSize;
    }
}

void TMerger::DoStart(const std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>>& input, TMergingContext& /*mergingContext*/) {
    bool hasEmptyInput = false;
    for (auto&& i : input) {
        if (!i) {
            hasEmptyInput = true;
            Iterators.emplace_back(TIterator(nullptr, Context.GetLoader()));
            continue;
        }
        std::vector<std::shared_ptr<NArrow::NAccessor::IChunkedArray>> arrList;
        NArrow::NAccessor::IChunkedArray::VisitDataOwners<bool>(i, [&arrList](const std::shared_ptr<NArrow::NAccessor::IChunkedArray>& arr) {
            arrList.emplace_back(arr);
            return false;
        });
        Iterators.emplace_back(TIterator(std::make_shared<NArrow::NAccessor::TCompositeChunkedArray>(
                                             std::move(arrList), i->GetRecordsCount(), i->GetDataType()), Context.GetLoader()));
    }

    RemapIndexes.resize(input.size());
    DictionaryOffsets.resize(input.size());
    NullIndex.reset();
    AFL_VERIFY(NArrow::SwitchType(Context.GetResultField()->type()->id(), [&](const auto type) {
        if constexpr (type.IsAppropriate) {
            using ValueType = std::optional<typename decltype(type)::ValueType>;
            std::map<ValueType, ui32> globalDecoder;
            for (ui32 idx = 0; idx < input.size(); ++idx) {
                if (Iterators[idx].IsValid()) {
                    while (true) {
                        AFL_VERIFY(Iterators[idx].GetCurrentDataChunk().GetType() == NArrow::NAccessor::IChunkedArray::EType::Dictionary);
                        const auto* dict = static_cast<const NArrow::NAccessor::TDictionaryArray*>(&Iterators[idx].GetCurrentDataChunk());
                        const auto* arrDictionary = type.CastArray(dict->GetDictionary().get());
                        YDB_LOG_VERIFY(Iterators[idx].GetCurrentChunkIndex() == DictionaryOffsets[idx].size());
                        // Each chunk's positions start at zero in its own dictionary.
                        DictionaryOffsets[idx].emplace_back(RemapIndexes[idx].size());
                        for (ui32 r = 0; r < (ui32)arrDictionary->length(); ++r) {
                            auto it = globalDecoder
                                          .emplace(arrDictionary->IsNull(r) ? ValueType(std::nullopt) : type.GetValue(*arrDictionary, r),
                                              globalDecoder.size())
                                          .first;
                            RemapIndexes[idx].emplace_back(it->second);
                        }
                        if (!Iterators[idx].MoveFurther(Iterators[idx].GetCurrentDataChunk().GetRecordsCount())) {
                            break;
                        }
                    }
                }
            }

            if (hasEmptyInput) {
                globalDecoder.emplace(ValueType(std::nullopt), globalDecoder.size());
            }

            std::vector<i32> remap(globalDecoder.size(), -1);
            {
                ui32 decodeIdx = 0;
                for (auto&& i : globalDecoder) {
                    remap[i.second] = decodeIdx++;
                }
            }

            for (auto&& remapInput : RemapIndexes) {
                for (auto&& v : remapInput) {
                    AFL_VERIFY(remap[v] >= 0);
                    AFL_VERIFY((ui32)remap[v] < globalDecoder.size());
                    v = remap[v];
                }
            }

            auto builder = NArrow::MakeBuilder(Context.GetResultField()->type());
            auto* builderImpl = type.CastBuilder(builder.get());
            ui32 buildIdx = 0;
            for (auto&& i : globalDecoder) {
                if (i.first.has_value()) {
                    NArrow::TStatusValidator::Validate(builderImpl->Append(*i.first));
                } else {
                    AFL_VERIFY(!NullIndex.has_value());
                    NArrow::TStatusValidator::Validate(builderImpl->AppendNull());
                    NullIndex = buildIdx;
                }
                ++buildIdx;
            }

            ArrayVariantsFull = NArrow::FinishBuilder(std::move(builder));
            return true;
        }
        return false;
    }));

    for (auto&& i : Iterators) {
        i.Reset();
    }
}

TColumnPortionResult TMerger::DoExecute(const TChunkMergeContext& chunkContext, TMergingContext& /*mergeContext*/) {
    std::vector<bool> mask(ArrayVariantsFull->length(), false);
    ui32 maskSize = 0;
    std::vector<i32> records;
    records.reserve(chunkContext.GetRemapper().GetRecordsCount());
    for (ui32 resultRecordIdx = 0; resultRecordIdx < chunkContext.GetRemapper().GetRecordsCount(); ++resultRecordIdx) {
        const ui32 inputIdx = chunkContext.GetRemapper().GetIdxArray().Value(resultRecordIdx);
        const ui32 inputRecordIdx = chunkContext.GetRemapper().GetRecordIdxArray().Value(resultRecordIdx);
        if (Iterators[inputIdx].IsEmpty()) {
            EnsureDictionaryNullMarked(mask, maskSize);
            records.emplace_back(-1);
            continue;
        }

        AFL_VERIFY(Iterators[inputIdx].MoveToPosition(inputRecordIdx));
        AFL_VERIFY(NArrow::SwitchType(Iterators[inputIdx].GetCurrentRecordsType(), [&](const auto type) {
            const auto* arr = type.CastArray(Iterators[inputIdx].GetCurrentDataChunk().GetPositions().get());
            if constexpr (type.IsIndexType()) {
                if (arr->IsNull(Iterators[inputIdx].GetLocalPosition())) {
                    EnsureDictionaryNullMarked(mask, maskSize);
                    records.emplace_back(-1);
                } else {
                    const ui32 dictIdx = type.GetValue(*arr, Iterators[inputIdx].GetLocalPosition());
                    AFL_VERIFY(inputIdx < RemapIndexes.size());
                    AFL_VERIFY(dictIdx < RemapIndexes[inputIdx].size())("size", RemapIndexes[inputIdx].size())("idx", dictIdx);
                    const ui32 finalValueIndex = RemapIndexes[inputIdx][dictIdx];
                    if (finalValueIndex == NullIndex) {
                        records.emplace_back(-1);
                    } else {
<<<<<<< HEAD
                        records.emplace_back(finalValueIndex);
                    }
                    AFL_VERIFY(finalValueIndex < mask.size());
                    if (!mask[finalValueIndex]) {
                        mask[finalValueIndex] = true;
                        ++maskSize;
=======
                        const ui32 dictIdx = type.GetValue(*arr, Iterators[inputIdx].GetLocalPosition());
                        YDB_LOG_VERIFY(inputIdx < RemapIndexes.size());
                        const ui32 chunkIdx = Iterators[inputIdx].GetCurrentChunkIndex();
                        const auto& dictionaryOffsets = DictionaryOffsets[inputIdx];
                        YDB_LOG_VERIFY(chunkIdx < dictionaryOffsets.size());
                        YDB_LOG_VERIFY(dictionaryOffsets[chunkIdx] + dictIdx < RemapIndexes[inputIdx].size(),
                        {"size", RemapIndexes[inputIdx].size()},
                        {"offset", dictionaryOffsets[chunkIdx]},
                        {"idx", dictIdx});
                        const ui32 finalValueIndex = RemapIndexes[inputIdx][dictionaryOffsets[chunkIdx] + dictIdx];
                        if (finalValueIndex == NullIndex) {
                            records.emplace_back(-1);
                        } else {
                            records.emplace_back(finalValueIndex);
                        }
                        YDB_LOG_VERIFY(finalValueIndex < mask.size());
                        if (!mask[finalValueIndex]) {
                            mask[finalValueIndex] = true;
                            ++maskSize;
                        }
>>>>>>> 9155270f668 (dictionary merger has been fixed with chunks (#61206))
                    }
                }
                return true;
            }
            return false;
        }))("type", Iterators[inputIdx].GetCurrentDataChunk().GetDataType()->ToString());
    }

    std::shared_ptr<NArrow::NAccessor::TDictionaryArray> dictArr;
    auto rBuilder = NArrow::MakeBuilder(NArrow::NAccessor::NDictionary::TConstructor::GetTypeByVariantsCount(maskSize));
    if (maskSize == ArrayVariantsFull->length()) {
        AFL_VERIFY(NArrow::SwitchType(rBuilder->type()->id(), [&](const auto type) {
            if constexpr (type.IsIndexType()) {
                auto* builderImpl = type.CastBuilder(rBuilder.get());
                for (auto&& r : records) {
                    if (r >= 0) {
                        NArrow::TStatusValidator::Validate(builderImpl->Append(r));
                    } else {
                        NArrow::TStatusValidator::Validate(builderImpl->AppendNull());
                    }
                }
                return true;
            }
            return false;
        }));

        dictArr = std::make_shared<NArrow::NAccessor::TDictionaryArray>(ArrayVariantsFull, NArrow::FinishBuilder(std::move(rBuilder)));
    } else {
        std::vector<i32> remap;
        remap.resize(mask.size(), -1);
        ui32 approveIdx = 0;
        for (ui32 i = 0; i < mask.size(); ++i) {
            if (mask[i]) {
                remap[i] = approveIdx++;
            }
        }

        auto rBuilder = NArrow::MakeBuilder(NArrow::NAccessor::NDictionary::TConstructor::GetTypeByVariantsCount(maskSize));
        AFL_VERIFY(NArrow::SwitchType(rBuilder->type()->id(), [&](const auto type) {
            if constexpr (type.IsIndexType()) {
                auto* builderImpl = type.CastBuilder(rBuilder.get());
                for (auto&& r : records) {
                    if (r < 0) {
                        NArrow::TStatusValidator::Validate(builderImpl->AppendNull());
                    } else {
                        AFL_VERIFY((ui32)r < remap.size());
                        AFL_VERIFY(remap[r] >= 0);
                        NArrow::TStatusValidator::Validate(builderImpl->Append(remap[r]));
                    }
                }
                return true;
            }
            return false;
            }));

        auto filtered = NArrow::TColumnFilter(std::move(mask))
                            .Apply(std::make_shared<NArrow::NAccessor::TTrivialArray>(ArrayVariantsFull))
                            ->GetChunkedArray();
        std::shared_ptr<arrow::Array> dictArray;
        if (!filtered || filtered->num_chunks() == 0) {
            dictArray = NArrow::TThreadSimpleArraysCache::GetNull(ArrayVariantsFull->type(), 0);
        } else {
            arrow::ArrayVector parts;
            for (int i = 0; i < filtered->num_chunks(); ++i) {
                parts.push_back(filtered->chunk(i));
            }
            dictArray = NArrow::TStatusValidator::GetValid(arrow::Concatenate(parts));
        }
        dictArr = std::make_shared<NArrow::NAccessor::TDictionaryArray>(dictArray, NArrow::FinishBuilder(std::move(rBuilder)));
    }

    IColumnMerger::TPortionColumnChunkWriter<NArrow::NAccessor::TDictionaryArray, NArrow::NAccessor::NDictionary::TConstructor> col(
        NArrow::NAccessor::NDictionary::TConstructor(), Context.GetColumnId());
    auto accContext = Context.GetLoader()->BuildAccessorContext(dictArr->GetRecordsCount());
    auto blobAndMeta = NArrow::NAccessor::NDictionary::TConstructor().SerializeToBlobAndMeta(dictArr, accContext);
    col.AddPreparedChunk(
        std::make_shared<NChunks::TChunkPreparation>(std::move(blobAndMeta.Blob), dictArr, TChunkAddress(Context.GetColumnId(), 0),
            Context.GetIndexInfo().GetColumnFeaturesVerified(Context.GetColumnId()), std::move(blobAndMeta.Meta)));
    return col;
}

}   // namespace NKikimr::NOlap::NCompaction::NDictionary
