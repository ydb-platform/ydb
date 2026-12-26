#include "additional_data.h"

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

TSubColumnsAccessorData::TSubColumnsAccessorData(NKikimrArrowAccessorProto::TSubColumnsAccessorData proto)
    : Proto(std::move(proto))
{
}

const NKikimrArrowAccessorProto::TSubColumnsAccessorData& TSubColumnsAccessorData::GetProto() const {
    return Proto;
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
