#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>

namespace NKikimr {

inline void SetDefaultTierIndexPlacement(NKikimrSchemeOp::TFamilyDescription& family) {
    family.SetKeyIndexInDescriptor(false);
    family.SetGroupIndexesInDescriptor(false);
}

// In stored SchemeShard schemas, ColumnFamilies contains only families of the default tier.
inline void ClearLegacyFamilyIndexPlacement(NKikimrSchemeOp::TPartitionConfig& config) {
    for (auto& family : *config.MutableColumnFamilies()) {
        family.ClearKeyIndexInDescriptor();
        family.ClearGroupIndexesInDescriptor();
    }
}

} // namespace NKikimr
