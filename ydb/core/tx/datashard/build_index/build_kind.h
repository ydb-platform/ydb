#pragma once

#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/tx_datashard.pb.h>

namespace NKikimr::NDataShard {

enum class EBuildKind { Snapshot, StoredColumn, Invalid };

inline EBuildKind GetBuildTargetKind(const auto& build) {
    // Older SchemeShards and persisted requests identify STORED builds by their target.
    const bool stored = build.HasIsStoredColumnBuild() ? build.GetIsStoredColumnBuild() : build.BuildColumnIdsSize() != 0;
    if (!stored) {
        return build.BuildColumnIdsSize() ? EBuildKind::Invalid : EBuildKind::Snapshot;
    }
    return build.BuildColumnIdsSize() == 1 && build.GetBuildColumnIds(0) && build.GetBuildIndexId()
        ? EBuildKind::StoredColumn : EBuildKind::Invalid;
}

inline EBuildKind GetBuildKind(const NKikimrTxDataShard::TInitiateBuildIndex& build) {
    const auto kind = GetBuildTargetKind(build);
    if ((kind == EBuildKind::StoredColumn && (build.HasIndexDescription() || build.HasSnapshotName()))
        || (kind == EBuildKind::Snapshot && build.HasBuildIndexId()))
    {
        return EBuildKind::Invalid;
    }
    return kind;
}

inline EBuildKind GetBuildKind(const NKikimrTxDataShard::TFinalizeBuildIndex& build) {
    const auto kind = GetBuildTargetKind(build);
    const auto& outcome = build.GetOutcome();
    if (kind == EBuildKind::StoredColumn) {
        if (!outcome.HasApply() || outcome.GetApply().HasIndexPathId() || build.HasSnapshotStep()
            || build.HasSnapshotTxId() || build.HasExtraSnapshotStep() || build.HasExtraSnapshotTxId())
        {
            return EBuildKind::Invalid;
        }
    } else if (outcome.HasApply() && !outcome.GetApply().HasIndexPathId()) {
        return EBuildKind::Invalid;
    }
    return kind;
}

} // namespace NKikimr::NDataShard
