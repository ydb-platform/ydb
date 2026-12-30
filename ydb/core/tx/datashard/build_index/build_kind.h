#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>

namespace NKikimr::NDataShard {

enum class EBuildKind {
    // Index and DEFAULT builds take a data snapshot.
    WithSnapshot,

    // A STORED column is filled from current rows.
    WithoutSnapshot,

    // Missing or conflicting build fields.
    Invalid,
};

inline EBuildKind GetBuildTargetKind(const auto& build) {
    if (!build.GetIsStoredColumnBuild()) {
        if (build.BuildColumnIdsSize() != 0) {
            return EBuildKind::Invalid;
        }
        return EBuildKind::WithSnapshot;
    }

    if (build.BuildColumnIdsSize() != 1) {
        return EBuildKind::Invalid;
    }
    if (build.GetBuildColumnIds(0) == 0 || build.GetBuildIndexId() == 0) {
        return EBuildKind::Invalid;
    }
    return EBuildKind::WithoutSnapshot;
}

inline EBuildKind GetBuildKind(const NKikimrTxDataShard::TInitiateBuildIndex& build) {
    const auto kind = GetBuildTargetKind(build);
    const bool hasIndexOrSnapshot = build.HasIndexDescription() || build.HasSnapshotName();
    if (kind == EBuildKind::WithoutSnapshot && hasIndexOrSnapshot) {
        return EBuildKind::Invalid;
    }
    if (kind == EBuildKind::WithSnapshot && build.HasBuildIndexId()) {
        return EBuildKind::Invalid;
    }
    return kind;
}

inline EBuildKind GetBuildKind(const NKikimrTxDataShard::TFinalizeBuildIndex& build) {
    const auto kind = GetBuildTargetKind(build);
    const auto& outcome = build.GetOutcome();
    if (kind == EBuildKind::WithoutSnapshot) {
        if (!outcome.HasApplyStoredColumn()) {
            return EBuildKind::Invalid;
        }
        const bool hasSnapshot = build.HasSnapshotStep() || build.HasSnapshotTxId();
        const bool hasExtraSnapshot = build.HasExtraSnapshotStep() || build.HasExtraSnapshotTxId();
        if (hasSnapshot || hasExtraSnapshot) {
            return EBuildKind::Invalid;
        }
        return kind;
    }

    if (outcome.HasApplyStoredColumn()) {
        return EBuildKind::Invalid;
    }
    if (outcome.HasApply() && !outcome.GetApply().HasIndexPathId()) {
        return EBuildKind::Invalid;
    }
    return kind;
}

} // namespace NKikimr::NDataShard
