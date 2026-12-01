#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace NKikimr {

// Family 0 always keeps its indexes with the leader data, including in schemas from older versions.
inline void SetDefaultFamilyIndexPlacement(NKikimrSchemeOp::TFamilyDescription& family) {
    if (family.GetId() != 0) {
        return;
    }
    family.SetKeyIndexInDescriptor(false);
    family.SetGroupIndexesInDescriptor(false);
}

inline void SetDefaultFamilyIndexPlacement(NKikimrSchemeOp::TPartitionConfig& config) {
    for (auto& family : *config.MutableColumnFamilies()) {
        SetDefaultFamilyIndexPlacement(family);
    }
}

} // namespace NKikimr
