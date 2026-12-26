#include "additional_data.h"

#include <ydb/library/actors/core/log.h>

namespace NKikimr::NArrow::NAccessor {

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

TSubColumnsAccessorData::TSubColumnsAccessorData(NKikimrArrowAccessorProto::TSubColumnsAccessorData proto, std::optional<TPathNames> pathNames)
    : Proto(std::move(proto))
    , PathNames(std::move(pathNames))
{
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

std::shared_ptr<TSubColumnsAccessorData> TSubColumnsAccessorData::WithPathNames(TPathNames pathNames) const {
    return std::make_shared<TSubColumnsAccessorData>(Proto, std::move(pathNames));
}

std::optional<NKikimrArrowAccessorProto::TAdditionalAccessorData> TSubColumnsAccessorData::SerializeToProto() const {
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
    return result;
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
