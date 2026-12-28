#pragma once

#include <yql/essentials/minikql/mkql_node_cast.h>
#include <yql/essentials/public/udf/udf_data_type.h>

namespace NKikimr::NMiniKQL {

inline bool IsDqHashSetResource(TStringBuf tag) {
    if (!tag.SkipPrefix("Set.SetResource.")) {
        return false;
    }
    if (tag == "Generic") {
        return true;
    }
    const auto slot = NUdf::FindDataSlot(tag);
    if (!slot) {
        return false;
    }
    const auto& info = NUdf::GetDataTypeInfo(*slot);
    return (info.Features & NUdf::CanHash) && (info.Features & NUdf::CanEquate);
}

inline TResourceType* GetDqHashSetResource(TType* type) {
    if (type->IsOptional()) {
        type = AS_TYPE(TOptionalType, type)->GetItemType();
    }
    if (type->IsResource()) {
        auto* resource = AS_TYPE(TResourceType, type);
        if (IsDqHashSetResource(resource->GetTag())) {
            return resource;
        }
    }
    return nullptr;
}

}
