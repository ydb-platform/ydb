#include "accessor.h"
#include "constructor.h"

#include <ydb/core/formats/arrow/serializer/abstract.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor::NSparsed {

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoConstructDefault(const TChunkConstructionData& externalInfo) const {
    return std::make_shared<TSparsedArray>(externalInfo.GetDefaultValue(), externalInfo.GetColumnType(), externalInfo.GetRecordsCount());
}

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoDeserializeFromString(
    const TString& originalData, const TChunkConstructionData& externalInfo) const {
    arrow::FieldVector fields = { std::make_shared<arrow::Field>("index", arrow::uint32()),
        std::make_shared<arrow::Field>("value", externalInfo.GetColumnType()) };
    auto schema = std::make_shared<arrow::Schema>(fields);
    auto rbParsed = externalInfo.GetDefaultSerializer()->Deserialize(originalData, schema);
    if (!rbParsed.ok()) {
        return TConclusionStatus::Fail(TStringBuilder{}
            << "Internal deserialization error. type: sparsed, schema: " << schema->ToString()
            << " records count: " << externalInfo.GetRecordsCount()
            << " not null records count: " << (externalInfo.GetNotNullRecordsCount() ? ToString(*externalInfo.GetNotNullRecordsCount()) :  TString{"unknown"})
            << " reason: " << rbParsed.status().ToString()
            << " original data: " << Base64Encode(originalData));
    }
    auto rb = *rbParsed;
<<<<<<< HEAD
    AFL_VERIFY(rb->num_columns() == 2)("count", rb->num_columns())("schema", rb->schema()->ToString());
=======
    YDB_LOG_VERIFY_OR_THROW(rb->num_columns() == 2,
        {"count", rb->num_columns()},
        {"schema", rb->schema()->ToString()});
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
    NArrow::NAccessor::TSparsedArray::TBuilder builder(externalInfo.GetDefaultValue(), externalInfo.GetColumnType());
    builder.AddChunk(externalInfo.GetRecordsCount(), rb);
    return builder.Finish();
}

NKikimrArrowAccessorProto::TConstructor TConstructor::DoSerializeToProto() const {
    NKikimrArrowAccessorProto::TConstructor result;
    *result.MutableSparsed() = {};
    return result;
}

bool TConstructor::DoDeserializeFromProto(const NKikimrArrowAccessorProto::TConstructor& /*proto*/) {
    return true;
}

TBlobWithAdditionalAccessorData TConstructor::DoSerializeToBlobAndMeta(
    const std::shared_ptr<IChunkedArray>& columnData, const TChunkConstructionData& externalInfo) const {
    std::shared_ptr<TSparsedArray> sparsed = std::static_pointer_cast<TSparsedArray>(columnData);
    return { externalInfo.GetDefaultSerializer()->SerializePayload(sparsed->GetRecordBatchVerified()),
        std::make_shared<TEmptyAdditionalData>() };
}

TConclusion<std::shared_ptr<IChunkedArray>> TConstructor::DoConstruct(
    const std::shared_ptr<IChunkedArray>& originalArray, const TChunkConstructionData& externalInfo) const {
    if (!externalInfo.GetColumnType()->Equals(originalArray->GetDataType())) {
        return TConclusionStatus::Fail("sparsed accessor cannot convert types for transfer: " + originalArray->GetDataType()->ToString() + " to " +
                                       externalInfo.GetColumnType()->ToString());
    }
    return TSparsedArray::Make(*originalArray, externalInfo.GetDefaultValue());
}

}   // namespace NKikimr::NArrow::NAccessor::NSparsed
