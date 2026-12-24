#include "constructor.h"
#include <ydb/core/formats/arrow/accessor/plain/constructor.h>
#include <ydb/library/conclusion/verify/verify.h>

namespace NKikimr::NArrow::NAccessor {

TConstructorContainer TConstructorContainer::GetDefaultConstructor() {
    static std::shared_ptr<IConstructor> result = std::make_shared<NPlain::TConstructor>();
    return result;
}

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
}

}
