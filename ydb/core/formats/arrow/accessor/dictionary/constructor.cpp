#include "accessor.h"
#include "constructor.h"

#include <ydb/core/formats/arrow/accessor/common/additional_data.h>
#include <ydb/core/formats/arrow/accessor/abstract/accessor.h>
#include <ydb/core/formats/arrow/serializer/abstract.h>

#include <ydb/library/formats/arrow/arrow_helpers.h>
#include <ydb/library/formats/arrow/simple_arrays_cache.h>
#include <ydb/library/formats/arrow/switch/switch_type.h>

#include <contrib/libs/apache/arrow/cpp/src/arrow/compute/cast.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/record_batch.h>
#include <contrib/libs/apache/arrow/cpp/src/arrow/table.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NDictionary {

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoDeserializeFromString(
    const TString& originalData, const TChunkConstructionData& externalInfo) const {
    if (!externalInfo.HasAdditionalAccessorData()) {
        return TConclusionStatus::Fail("dictionary blob requires additional accessor data in chunk metadata");
    }
    const TDictionaryAccessorData* dictData = dynamic_cast<const TDictionaryAccessorData*>(externalInfo.GetAdditionalAccessorData().get());
    if (!dictData) {
        return TConclusionStatus::Fail("dictionary blob requires TDictionaryAccessorData in chunk metadata");
    }
    const ui32 dictionaryBlobSize = dictData->DictionaryBlobSize;
    const ui32 positionsBlobSize = dictData->PositionsBlobSize;
    if (!dictionaryBlobSize || !positionsBlobSize) {
        return TConclusionStatus::Fail("dictionary blob requires non-zero DictionaryBlobSize and PositionsBlobSize in chunk metadata");
    }
    TStringBuf sbOriginal(originalData.data(), originalData.size());

    if (sbOriginal.size() < dictionaryBlobSize) {
        return TConclusionStatus::Fail("cannot read dictionary blob for dictionary accessor");
    }
    const TStringBuf blobDictionary(sbOriginal.data(), dictionaryBlobSize);
    sbOriginal.Skip(dictionaryBlobSize);

    if (sbOriginal.size() < positionsBlobSize) {
        return TConclusionStatus::Fail("cannot read positions blob for dictionary accessor");
    }
    const TStringBuf blobPositions(sbOriginal.data(), positionsBlobSize);
    sbOriginal.Skip(positionsBlobSize);

    auto schemaDictionary =
        std::make_shared<arrow::Schema>(arrow::FieldVector({ std::make_shared<arrow::Field>("val", externalInfo.GetColumnType()) }));
    auto resultDictionary = externalInfo.GetDefaultSerializer()->Deserialize(TString(blobDictionary.data(), blobDictionary.size()), schemaDictionary);
    if (!resultDictionary.ok()) {
        return TConclusionStatus::Fail(TStringBuilder{}
            << "Internal deserialization error. type: dictionary (schema dictionary), schema: " << schemaDictionary->ToString()
            << " records count: " << externalInfo.GetRecordsCount()
            << " not null records count: " << (externalInfo.GetNotNullRecordsCount() ? ToString(*externalInfo.GetNotNullRecordsCount()) :  TString{"unknown"})
            << " reason: " << resultDictionary.status().ToString()
            << " original data: " << Base64Encode(TString(blobDictionary.data(), blobDictionary.size())));
    }
<<<<<<< HEAD
    auto rbDictionary = TStatusValidator::GetValid(resultDictionary);
    AFL_VERIFY(rbDictionary->num_columns() == 1);
=======
    auto rbDictionary = TStatusValidator::GetValidOrThrow(resultDictionary);
    YDB_LOG_VERIFY_OR_THROW(rbDictionary->num_columns() == 1);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

    const std::shared_ptr<arrow::DataType> type = GetTypeByVariantsCount(rbDictionary->num_rows());
    auto schemaPositions = std::make_shared<arrow::Schema>(arrow::FieldVector({ std::make_shared<arrow::Field>("val", type) }));
    auto resultPositions = externalInfo.GetDefaultSerializer()->Deserialize(TString(blobPositions.data(), blobPositions.size()), schemaPositions);
    if (!resultPositions.ok()) {
        return TConclusionStatus::Fail(TStringBuilder{}
            << "Internal deserialization error. type: dictionary (schema positions), schema: " << schemaPositions->ToString()
            << " records count: " << externalInfo.GetRecordsCount()
            << " not null records count: " << (externalInfo.GetNotNullRecordsCount() ? ToString(*externalInfo.GetNotNullRecordsCount()) :  TString{"unknown"})
            << " dictionary count: " << rbDictionary->num_rows()
            << " reason: " << resultPositions.status().ToString()
            << " original data: " << Base64Encode(TString(blobPositions.data(), blobPositions.size())));
    }
<<<<<<< HEAD
    auto rbPositions = TStatusValidator::GetValid(resultPositions);
    AFL_VERIFY(rbPositions->num_columns() == 1);
=======
    auto rbPositions = TStatusValidator::GetValidOrThrow(resultPositions);
    YDB_LOG_VERIFY_OR_THROW(rbPositions->num_columns() == 1);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))

    return std::make_shared<NArrow::NAccessor::TDictionaryArray>(rbDictionary->column(0), rbPositions->column(0));
}

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoConstructDefault(const TChunkConstructionData& externalInfo) const {
    auto dictionary = NArrow::TThreadSimpleArraysCache::Get(externalInfo.GetColumnType(), externalInfo.GetDefaultValue(), 1);
    auto positions = dictionary->IsNull(0)
                         ? NArrow::TThreadSimpleArraysCache::GetNull(arrow::uint8(), externalInfo.GetRecordsCount())
                         : NArrow::TThreadSimpleArraysCache::GetConst(
                               arrow::uint8(), std::make_shared<arrow::UInt8Scalar>(0), externalInfo.GetRecordsCount());
    return std::make_shared<NArrow::NAccessor::TDictionaryArray>(dictionary, positions);
}

NKikimrArrowAccessorProto::TConstructor TConstructor::DoSerializeToProto() const {
    NKikimrArrowAccessorProto::TConstructor result;
    result.MutableDictionary();
    return result;
}

bool TConstructor::DoDeserializeFromProto(const NKikimrArrowAccessorProto::TConstructor& /*proto*/) {
    return true;
}

TBlobWithAdditionalAccessorData TConstructor::DoSerializeToBlobAndMeta(
    const std::shared_ptr<IChunkedArray>& columnData, const TChunkConstructionData& externalInfo) const {
    const TDictionaryArray* arr = static_cast<const TDictionaryArray*>(columnData.get());
    auto arrDictionary = arr->GetDictionary();
    std::shared_ptr<arrow::Array> arrPositions = arr->GetPositions();
    const std::shared_ptr<arrow::DataType> requiredPositionsType = GetTypeByVariantsCount(arrDictionary->length());
    if (!arrPositions->type()->Equals(*requiredPositionsType)) {
        auto castResult = arrow::compute::Cast(*arrPositions, requiredPositionsType);
<<<<<<< HEAD
        AFL_VERIFY(castResult.ok())("error", castResult.status().ToString());
=======
        YDB_LOG_VERIFY_OR_THROW(castResult.ok(),
            {"error", castResult.status()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        arrPositions = std::move(*castResult);
    }
    auto schemaDictionary = NArrow::BuildFakeSchema({ arrDictionary });
    auto schemaPositions = NArrow::BuildFakeSchema({ arrPositions });
    const TString blobDictionary =
        externalInfo.GetDefaultSerializer()->SerializePayload(arrow::RecordBatch::Make(schemaDictionary, arrDictionary->length(), { arrDictionary }));
    const TString blobPositions =
        externalInfo.GetDefaultSerializer()->SerializePayload(arrow::RecordBatch::Make(schemaPositions, arrPositions->length(), { arrPositions }));

    auto meta = std::make_shared<TDictionaryAccessorData>(blobDictionary.size(), blobPositions.size());
    TString blob;
    blob.reserve(blobDictionary.size() + blobPositions.size());
    blob.append(blobDictionary);
    blob.append(blobPositions);
    return {std::move(blob), std::move(meta)};
}

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoConstruct(
    const std::shared_ptr<IChunkedArray>& originalArray, const TChunkConstructionData& externalInfo) const {
    if (!originalArray->GetDataType()->Equals(externalInfo.GetColumnType())) {
        return TConclusionStatus::Fail("dictionary accessor cannot convert types for transfer: " + originalArray->GetDataType()->ToString() +
                                       " to " + externalInfo.GetColumnType()->ToString());
    }
    auto schema = std::make_shared<arrow::Schema>(arrow::FieldVector({ std::make_shared<arrow::Field>("val", externalInfo.GetColumnType()) }));
    auto chunked = originalArray->GetChunkedArray();
<<<<<<< HEAD
    AFL_VERIFY(chunked->type()->id() == originalArray->GetDataType()->id());
=======
    YDB_LOG_VERIFY_OR_THROW(chunked->type()->id() == originalArray->GetDataType()->id());
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    std::unique_ptr<arrow::ArrayBuilder> builderRecords;
    std::unique_ptr<arrow::ArrayBuilder> builderVariants = NArrow::MakeBuilder(originalArray->GetDataType());
    std::vector<i32> records;
    std::vector<i32> remap;
<<<<<<< HEAD
    AFL_VERIFY(SwitchType(chunked->type()->id(), [&](const auto type) {
=======
    YDB_LOG_VERIFY_OR_THROW(SwitchType(chunked->type()->id(), [&](const auto type) {
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        if constexpr (type.IsAppropriate) {
            bool hasNulls = false;
            std::map<typename decltype(type)::ValueType, ui32> indexByValue;
            for (ui32 chunk = 0; chunk < (ui32)chunked->num_chunks(); ++chunk) {
                auto chunkArr = chunked->chunk(chunk);
                auto typedArray = type.CastArray(chunkArr);
                for (ui32 pos = 0; pos < typedArray->length(); ++pos) {
                    if (typedArray->IsNull(pos)) {
                        records.emplace_back(-1);
                        hasNulls = true;
                        continue;
                    }
                    auto sv = type.GetValue(*typedArray, pos);
                    auto it = indexByValue.find(sv);
                    if (it == indexByValue.end()) {
                        it = indexByValue.emplace(sv, indexByValue.size()).first;
                    }
                    records.emplace_back(it->second);
                }
            }
            {
                auto* builder = type.CastBuilder(builderVariants.get());
                for (auto&& i : indexByValue) {
                    TStatusValidator::ValidateOrThrow(builder->Append(i.first));
                }
                if (hasNulls) {
                    TStatusValidator::ValidateOrThrow(builder->AppendNull());
                }
            }
            const ui32 variantsCount = indexByValue.size() + (hasNulls ? 1 : 0);
            auto recordsType = GetTypeByVariantsCount(variantsCount);
            builderRecords = NArrow::MakeBuilder(recordsType);
            remap.resize(indexByValue.size(), -1);
            ui32 idx = 0;
            for (auto&& i : indexByValue) {
                remap[i.second] = idx++;
            }
            return true;
        }
<<<<<<< HEAD
        AFL_VERIFY(false)("type", originalArray->GetDataType()->ToString());
        return false;
    }));
    AFL_VERIFY(records.size() == originalArray->GetRecordsCount());
    AFL_VERIFY(SwitchType(builderRecords->type()->id(), [&](const auto type) {
=======
        YDB_LOG_VERIFY_OR_THROW(false,
            {"type", originalArray->GetDataType()->ToString()});
        return false;
    }));
    YDB_LOG_VERIFY_OR_THROW(records.size() == originalArray->GetRecordsCount());
    YDB_LOG_VERIFY_OR_THROW(SwitchType(builderRecords->type()->id(), [&](const auto type) {
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
        auto* builder = type.CastBuilder(builderRecords.get());
        if constexpr (type.IsIndexType()) {
            using CType = typename decltype(type)::ValueType;
            for (auto&& r : records) {
                if (r < 0) {
                    TStatusValidator::ValidateOrThrow(builder->AppendNull());
                } else {
<<<<<<< HEAD
                    AFL_VERIFY((ui32)r < remap.size());
                    AFL_VERIFY(remap[r] >= 0);
                    TStatusValidator::Validate(builder->Append((CType)remap[r]));
=======
                    YDB_LOG_VERIFY_OR_THROW((ui32)r < remap.size());
                    YDB_LOG_VERIFY_OR_THROW(remap[r] >= 0);
                    TStatusValidator::ValidateOrThrow(builder->Append((CType)remap[r]));
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
                }
            }
            return true;
        }
        return false;
    }))("type", builderRecords->type()->ToString());
    auto arrVariants = NArrow::FinishBuilder(std::move(builderVariants));
    auto arrRecords = NArrow::FinishBuilder(std::move(builderRecords));
    return std::make_shared<TDictionaryArray>(arrVariants, arrRecords);
}

TConclusion<std::shared_ptr<arrow::Array>> TConstructor::BuildDictionaryOnlyReader(
    const TString& dictionaryBlob, const TChunkConstructionData& externalInfo) {
    if (!externalInfo.HasAdditionalAccessorData()) {
        return TConclusionStatus::Fail("dictionary-only reader requires additional accessor data in chunk metadata");
    }
    const TDictionaryAccessorData* dictData = dynamic_cast<const TDictionaryAccessorData*>(externalInfo.GetAdditionalAccessorData().get());
    if (!dictData) {
        return TConclusionStatus::Fail("dictionary-only reader requires TDictionaryAccessorData in chunk metadata");
    }
    if (dictionaryBlob.size() < dictData->DictionaryBlobSize) {
        return TConclusionStatus::Fail(TStringBuilder{}
            << "dictionary blob too small: need at least " << dictData->DictionaryBlobSize << ", got " << dictionaryBlob.size());
    }
    // Use only the dictionary prefix; blob may be full (dictionary + positions) when e.g. cached or read for other purposes.
    TStringBuf dictionaryPrefix(dictionaryBlob.data(), dictData->DictionaryBlobSize);
    auto schemaDictionary = std::make_shared<arrow::Schema>(arrow::FieldVector(
        {std::make_shared<arrow::Field>("val", externalInfo.GetColumnType(), true)}));
    auto result = externalInfo.GetDefaultSerializer()->Deserialize(TString(dictionaryPrefix), schemaDictionary);
    if (!result.ok()) {
        return TConclusionStatus::Fail(TStringBuilder{}
            << "dictionary-only deserialization failed: " << result.status().ToString());
    }
<<<<<<< HEAD
    auto rb = TStatusValidator::GetValid(result);
    AFL_VERIFY(rb->num_columns() == 1);
=======
    auto rb = TStatusValidator::GetValidOrThrow(result);
    YDB_LOG_VERIFY_OR_THROW(rb->num_columns() == 1);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return rb->column(0);
}

std::shared_ptr<arrow::FixedWidthType> TConstructor::GetTypeByVariantsCount(const ui32 count) {
    if (count <= Max<ui8>()) {
        return std::static_pointer_cast<arrow::FixedWidthType>(arrow::uint8());
    }
    if (count <= Max<ui16>()) {
        return std::static_pointer_cast<arrow::FixedWidthType>(arrow::uint16());
    }
    if (count <= Max<ui32>()) {
        return std::static_pointer_cast<arrow::FixedWidthType>(arrow::uint32());
    }
<<<<<<< HEAD
    AFL_VERIFY(false);
=======
    YDB_LOG_VERIFY_OR_THROW(false);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    return nullptr;
}

}   // namespace NKikimr::NArrow::NAccessor::NDictionary
