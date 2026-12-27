#include "additional_data.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/conclusion/verify/verify.h>

#include <util/generic/hash_set.h>

namespace NKikimr::NArrow::NAccessor {

std::optional<TDictionaryRequest> IAdditionalAccessorData::GetDictionaryRequest() const {
    return std::nullopt;
}

TConclusion<std::shared_ptr<IAdditionalAccessorData>> IAdditionalAccessorData::BindDictionary(ui64, const std::vector<ui64>&) const {
    return TConclusionStatus::Fail("Accessor metadata does not support dictionary binding");
}

NJson::TJsonValue TDictionaryAccessorData::DebugJson() const {
    NJson::TJsonValue result = NJson::JSON_MAP;
    result.InsertValue("dictionary_blob_size", DictionaryBlobSize);
    result.InsertValue("positions_blob_size", PositionsBlobSize);
    return result;
}

std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> TDictionaryAccessorData::SerializeToProto() const {
    NKikimrArrowAccessorProto::TAdditionalAccessorData result;
    auto* acc = result.MutableDictionaryAccessorData();
    acc->SetDictionaryBlobSize(DictionaryBlobSize);
    acc->SetPositionsBlobSize(PositionsBlobSize);
    return result;
}

TSubColumnsAccessorData::TSubColumnsAccessorData(
    NKikimrArrowAccessorProto::TSubColumnsAccessorData proto, std::optional<TPathNames> pathNames, const bool dictionaryPending)
    : Proto(std::move(proto))
    , PathNames(std::move(pathNames))
    , DictionaryPending(dictionaryPending)
{
    if (DictionaryPending) {
        YDB_LOG_ENSURE(PathNames && !Proto.GetDictionaryId());
    }
    if (PathNames) {
        YDB_LOG_VERIFY(PathNames->KeyPaths.size() == static_cast<size_t>(Proto.GetKeySubColumns().size()));
        YDB_LOG_VERIFY(PathNames->OtherPaths.size() == static_cast<size_t>(Proto.GetOtherSubColumns().size()));
        for (const auto& path : PathNames->KeyPaths) {
            YDB_LOG_VERIFY(path);
        }
        for (const auto& path : PathNames->OtherPaths) {
            YDB_LOG_VERIFY(path);
        }
    }
}

const NKikimrArrowAccessorProto::TSubColumnsAccessorData& TSubColumnsAccessorData::GetProto() const {
    return Proto;
}

const std::optional<TSubColumnsAccessorData::TPathNames>& TSubColumnsAccessorData::GetPathNames() const {
    return PathNames;
}

bool TSubColumnsAccessorData::IsDictionaryPending() const {
    return DictionaryPending;
}

std::shared_ptr<TSubColumnsAccessorData> TSubColumnsAccessorData::WithPathNames(TPathNames pathNames) const {
    return std::make_shared<TSubColumnsAccessorData>(Proto, std::move(pathNames), DictionaryPending);
}

std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> TSubColumnsAccessorData::SerializeToProto() const {
    if (DictionaryPending) {
        YDB_ABORT_OR_THROW("SubColumns V2 dictionary must be bound before persisting metadata");
    }
    NKikimrArrowAccessorProto::TAdditionalAccessorData result;
    *result.MutableSubColumnsAccessorData() = Proto;
    return result;
}

NJson::TJsonValue TSubColumnsAccessorData::DebugJson() const {
    NJson::TJsonValue result = NJson::JSON_MAP;
    result.InsertValue("format_version", Proto.GetFormatVersion());
    result.InsertValue("dictionary_id", Proto.GetDictionaryId());
    result.InsertValue("key_sub_columns_count", Proto.GetKeySubColumns().size());
    result.InsertValue("other_sub_columns_count", Proto.GetOtherSubColumns().size());
    if (DictionaryPending) {
        result.InsertValue("pending_dictionary", true);
    }
    return result;
}

std::vector<TString> TSubColumnsAccessorData::GetPaths() const {
    YDB_LOG_ENSURE(PathNames);
    const auto& names = *PathNames;
    std::vector<TString> result;
    result.reserve(names.KeyPaths.size() + names.OtherPaths.size());
    for (const auto& path : names.KeyPaths) {
        result.emplace_back(*path);
    }
    for (const auto& path : names.OtherPaths) {
        result.emplace_back(*path);
    }
    return result;
}

TConclusion<std::shared_ptr<IAdditionalAccessorData>> TSubColumnsAccessorData::BindDictionary(
    const ui64 dictionaryId, const std::vector<ui64>& entityIds) const {
    if (!DictionaryPending) {
        return TConclusionStatus::Fail("SubColumns V2 metadata does not require dictionary binding");
    }
    const auto& names = *PathNames;
    const size_t count = names.KeyPaths.size() + names.OtherPaths.size();
    if (entityIds.size() != count || bool(dictionaryId) != bool(count)) {
        return TConclusionStatus::Fail("SubColumns V2 dictionary binding does not match path count");
    }
    THashSet<ui64> uniqueIds;
    for (const ui64 id : entityIds) {
        if (!id || !uniqueIds.emplace(id).second) {
            return TConclusionStatus::Fail("SubColumns V2 dictionary binding contains missing or duplicate IDs");
        }
    }
    auto proto = GetProto();
    if (dictionaryId) {
        proto.SetDictionaryId(dictionaryId);
    }
    ui32 index = 0;
    for (auto& key : *proto.MutableKeySubColumns()) {
        key.SetGlobalPathId(entityIds[index++]);
    }
    for (auto& other : *proto.MutableOtherSubColumns()) {
        other.SetGlobalPathId(entityIds[index++]);
    }
    return std::make_shared<TSubColumnsAccessorData>(std::move(proto));
}

std::optional<TDictionaryRequest> TSubColumnsAccessorData::GetDictionaryRequest() const {
    if (!DictionaryPending) {
        return std::nullopt;
    }
    return TDictionaryRequest{ GetPaths() };
}

std::shared_ptr<IAdditionalAccessorData> BuildAdditionalAccessorData(const NKikimrArrowAccessorProto::TAdditionalAccessorData& proto) {
    if (proto.HasDictionaryAccessorData()) {
        const auto& acc = proto.GetDictionaryAccessorData();
        return std::make_shared<TDictionaryAccessorData>(acc.GetDictionaryBlobSize(), acc.GetPositionsBlobSize());
    }
    if (proto.HasSubColumnsAccessorData()) {
        return std::make_shared<TSubColumnsAccessorData>(proto.GetSubColumnsAccessorData());
    }
    return std::make_shared<TEmptyAdditionalData>();
}

}   // namespace NKikimr::NArrow::NAccessor
