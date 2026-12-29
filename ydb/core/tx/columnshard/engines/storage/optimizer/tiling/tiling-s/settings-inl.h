#pragma once

namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling {

inline ui8 TSnapshotTilingSettings::TopLevel() const {
    return static_cast<ui8>(1 + TreeLevelsCount);
}

}   // namespace NKikimr::NOlap::NStorageOptimizer::NSnapshotTiling
