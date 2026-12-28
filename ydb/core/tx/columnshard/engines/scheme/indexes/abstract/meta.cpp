#include "meta.h"

#include <ydb/core/tx/columnshard/engines/portions/index_chunk.h>
#include <ydb/core/tx/columnshard/engines/storage/chunks/data.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COLUMNSHARD

namespace NKikimr::NOlap::NIndexes {

TConclusionStatus IIndexMeta::DeserializeFromProto(const NKikimrSchemeOp::TOlapIndexDescription& proto) {
    if (!proto.GetId()) {
        YDB_LOG_ERROR("",
            {"error", "cannot parse secondary data builder"},
            {"reason", "incorrect id - 0"});
        return TConclusionStatus::Fail("Index id cannot be zero");
    }
    if (!proto.GetName()) {
        YDB_LOG_ERROR("",
            {"error", "cannot parse secondary data builder"},
            {"reason", "incorrect name - empty string"});
        return TConclusionStatus::Fail("Index name cannot be empty");
    }
    IndexId = proto.GetId();
    IndexName = proto.GetName();
    DefaultStorageId = proto.GetStorageId() ? proto.GetStorageId() : IStoragesManager::DefaultStorageId;
    InheritPortionStorage = proto.GetInheritPortionStorage();
    return DoDeserializeFromProto(proto);
}

void IIndexMeta::SerializeToProto(NKikimrSchemeOp::TOlapIndexDescription& proto) const {
    YDB_LOG_VERIFY(IndexId);
    proto.SetId(IndexId);
    YDB_LOG_VERIFY(IndexName);
    proto.SetName(IndexName);
    if (DefaultStorageId) {
        proto.SetStorageId(DefaultStorageId);
    }
    proto.SetInheritPortionStorage(GetInheritPortionStorage());
    return DoSerializeToProto(proto);
}

NJson::TJsonValue IIndexMeta::SerializeDataToJson(const TString& iChunk, const TIndexInfo& indexInfo) const {
    NJson::TJsonValue result = NJson::JSON_MAP;
    // Legacy index chunks may lack the column metadata required to decode their data.
    auto data = DoSerializeDataToJson(iChunk, indexInfo);
    if (data.IsDefined()) {
        result.InsertValue("data", std::move(data));
    }
    return result;
}

std::optional<ui64> IIndexMeta::CalcCategory(const NArrow::NAccessor::NSubColumns::TCanonicalSubColumnName& subColumnName) const {
    return DoCalcCategory(subColumnName);
}

TConclusion<std::vector<std::shared_ptr<NChunks::TPortionIndexChunk>>> IIndexMeta::BuildIndexOptional(
    const THashMap<ui32, std::vector<std::shared_ptr<IPortionDataChunk>>>& data, const ui32 recordsCount, const TIndexInfo& indexInfo) const {
    auto conclusion = DoBuildIndexOptional(data, recordsCount, indexInfo);
    if (conclusion.IsFail()) {
        return conclusion;
    }
    ui32 checkRecordsCount = 0;
    for (auto&& i : *conclusion) {
        checkRecordsCount += i->GetRecordsCountVerified();
    }
    YDB_LOG_VERIFY(checkRecordsCount == recordsCount);
    return conclusion;
}

}   // namespace NKikimr::NOlap::NIndexes
