#include "constructor.h"
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/library/conclusion/verify/verify.h>

#include <google/protobuf/util/message_differencer.h>

namespace NKikimr::NArrow::NAccessor {

TConstructorContainer TConstructorContainer::GetDefaultConstructor() {
    static std::shared_ptr<IConstructor> result = std::make_shared<NPlain::TConstructor>();
    return result;
}

<<<<<<< HEAD
bool IConstructor::IsEqualWithSameTypeTo(const IConstructor& item) const {
    return google::protobuf::util::MessageDifferencer::Equivalent(SerializeToProto(), item.SerializeToProto());
}

TConclusion<std::shared_ptr<IChunkedArray>> IConstructor::Reconstruct(
    const std::shared_ptr<IChunkedArray>& originalArray, const TChunkConstructionData& externalInfo) const {
    AFL_VERIFY(originalArray);
    auto result = DoConstruct(originalArray, externalInfo);
    if (result.IsFail()) {
        return result;
    }
    AFL_VERIFY(result.GetResult()->GetRecordsCount() == originalArray->GetRecordsCount())("result", result.GetResult()->GetRecordsCount())(
                                                          "original", originalArray->GetRecordsCount());
    return result;
}

TString IConstructor::SerializeToString(const std::shared_ptr<IChunkedArray>& columnData, const TChunkConstructionData& externalInfo) const {
    AFL_VERIFY(columnData);
    AFL_VERIFY(columnData->GetType() == Type)("column", columnData->GetType())("current", Type);
    AFL_VERIFY(columnData->GetDataType()->Equals(externalInfo.GetColumnType()))("column", columnData->GetDataType()->ToString())(
        "external", externalInfo.GetColumnType()->ToString());
    return DoSerializeToString(columnData, externalInfo);
=======
TBlobWithAdditionalAccessorData IConstructor::SerializeToBlobAndMeta(
    const std::shared_ptr<IChunkedArray>& columnData, const TChunkConstructionData& externalInfo) const {
    YDB_LOG_VERIFY_OR_THROW(columnData);
    YDB_LOG_VERIFY_OR_THROW(columnData->GetType() == Type,
        {"column", columnData->GetType()},
        {"current", Type});
    YDB_LOG_VERIFY_OR_THROW(columnData->GetDataType()->Equals(externalInfo.GetColumnType()),
        {"column", columnData->GetDataType()->ToString()},
        {"external", externalInfo.GetColumnType()->ToString()});
    return DoSerializeToBlobAndMeta(columnData, externalInfo);
>>>>>>> a940084a2c6 (Arrow: propagate verification failures through TConclusion (#63493))
}

}
