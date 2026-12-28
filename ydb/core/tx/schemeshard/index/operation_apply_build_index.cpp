#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path_element.h>

#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <yql/essentials/minikql/mkql_type_ops.h>

namespace NKikimr {
namespace NSchemeShard {
namespace {

ISubOperation::TPtr FinalizeIndexImplTable(TOperationContext& context, const TPath& index, const TOperationId& partId, const TString& name, const TPathId& pathId, const NKikimrSchemeOp::TLockGuard& lockGuard, bool internal) {
    TPath implTable = index.Child(name);
    {
        // To safely fill the TransactionTemplate below, we need to check if the table is valid.
        const auto checks = implTable.Check();
        checks
            .NotEmpty()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .IsInsideTableIndexPath()
            .NotUnderDeleting()
            .NotUnderOperation();

        if (!checks) {
            return CreateReject(partId, checks.GetStatus(), checks.GetError());
        }
    }

    Y_ABORT_UNLESS(implTable->PathId == pathId);
    Y_ABORT_UNLESS(implTable.LeafName() == name);

    TTableInfo::TPtr table = context.SS->Tables.at(pathId);
    auto transaction = TransactionTemplate(index.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpFinalizeBuildIndexImplTable);
    transaction.SetInternal(internal);

    auto operation = transaction.MutableAlterTable();
    operation->SetName(name);
    operation->MutablePartitionConfig()->MutableCompactionPolicy()->CopyFrom(table->PartitionConfig().GetCompactionPolicy());
    operation->MutablePartitionConfig()->MutableCompactionPolicy()->SetKeepEraseMarkers(false);
    operation->MutablePartitionConfig()->SetShadowData(false);

    if (implTable.IsLocked()) { // implTables for some type of indexes may be locked during build
        *transaction.MutableLockGuard() = lockGuard;
    }

    return CreateFinalizeBuildIndexImplTable(partId, transaction);
}

ISubOperation::TPtr DropIndexImplTable(const TPath& index, const TOperationId& nextId, const TOperationId& partId, const TString& name, const TPathId& pathId, const NKikimrSchemeOp::TLockGuard& lockGuard, bool& rejected, bool internal) {
    TPath implTable = index.Child(name);
    {
        const auto checks = implTable.Check();
        checks.NotEmpty()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .IsInsideTableIndexPath()
            .NotUnderDeleting()
            .NotUnderOperation();

        if (!checks) {
            rejected = true;
            return CreateReject(nextId, checks.GetStatus(), checks.GetError());
        }
    }

    Y_ABORT_UNLESS(implTable->PathId == pathId);
    Y_ABORT_UNLESS(implTable.LeafName() == name);

    rejected = false;
    auto transaction = TransactionTemplate(index.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTable);
    if (implTable.IsLocked()) {
        // because some impl tables may be not locked, do not pass lock guard for them
        // otherwise `CheckLocks` check would fail
        *transaction.MutableLockGuard() = lockGuard;
    }

    transaction.SetInternal(internal);
    auto operation = transaction.MutableDrop();
    operation->SetName(name);
    return CreateDropTable(partId, transaction);
}

}

TVector<ISubOperation::TPtr> ApplyBuildIndex(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpApplyIndexBuild);

    auto config = tx.GetApplyIndexBuild();
    TString tablePath = config.GetTablePath();
    TString indexName = config.GetIndexName();

    TPath table = TPath::Resolve(tablePath, context.SS);
    {
        // To safely fill the TransactionTemplate below, we need to check if the table is valid.
        const auto checks = table.Check();
        checks
            .IsAtLocalSchemeShard()
            .NotEmpty()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .NotUnderDeleting()
            .NotUnderOperation();

        if (!checks) {
            return {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
        }
    }

    if (config.GetForReplication() && (!tx.GetInternal() || !table.IsAsyncReplicaTable())) {
        return {CreateReject(nextId, NKikimrScheme::StatusInvalidParameter,
            "Replication index finalization requires an internal operation on a replica")};
    }

    const auto index = table.Child(indexName);
    const auto* build = context.SS->IndexBuilds.FindPtr(TIndexBuildId(config.GetBuildIndexId()));
    const auto* replacementBuild = index.IsResolved() ? TIndexBuildInfo::FindByRebuildReplacement(*context.SS, *index.Base()) : nullptr;
    const bool publishOnMove = build && (*build)->IsGlobalSyncRebuild();
    if (publishOnMove || replacementBuild) {
        if (!tx.GetInternal() || !publishOnMove || replacementBuild != build->get()
            || (*build)->State != TIndexBuildInfo::EState::Applying
            || (*build)->SubState == TIndexBuildInfo::ESubState::RebuildReplacing
            || (*build)->ApplyTxId != nextId.GetTxId()
            || (*build)->InitiateTxId != TTxId(config.GetSnapshotTxId())
            || (*build)->LockTxId != TTxId(tx.GetLockGuard().GetOwnerTxId())) {
            return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed,
                "Apply does not match the GLOBAL SYNC rebuild")};
        }
    }

    TVector<ISubOperation::TPtr> result;
    {
        auto finalize = TransactionTemplate(table.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpFinalizeBuildIndexMainTable);
        *finalize.MutableLockGuard() = tx.GetLockGuard();
        finalize.SetInternal(tx.GetInternal());
        auto op = finalize.MutableFinalizeBuildIndexMainTable();
        op->SetTableName(table.LeafName());
        op->SetSnapshotTxId(config.GetSnapshotTxId());
        op->SetBuildIndexId(config.GetBuildIndexId());
        if (config.HasVectorIndexKmeansTreeDescription()) {
            // The vector build takes an additional main table snapshot for the delta
            // scan and switches the index to WriteOnly. Drop that snapshot together
            // with the build snapshot.
            const auto tablePathId = table.Base()->PathId;
            if (auto it = context.SS->TablesWithSnapshots.find(tablePathId); it != context.SS->TablesWithSnapshots.end()) {
                for (const TTxId txId : it->second) {
                    if (ui64(txId) != config.GetSnapshotTxId()) {
                        op->SetExtraSnapshotTxId(ui64(txId));
                        break;
                    }
                }
            }
        }
        if (!indexName.empty()) {
            auto* apply = op->MutableOutcome()->MutableApply();
            // For a GLOBAL SYNC rebuild, Apply releases the snapshot and leaves the replacement WriteOnly.
            // MoveIndex publishes the replacement as Ready together with the path remap.
            if (!publishOnMove) {
                index.Base()->PathId.ToProto(apply->MutableIndexPathId());
            }
        }

        result.push_back(CreateFinalizeBuildIndexMainTable(NextPartId(nextId, result), finalize));
    }

    if (!indexName.empty()) {
        auto tableIndexAltering = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpAlterTableIndex);
        *tableIndexAltering.MutableLockGuard() = tx.GetLockGuard();
        tableIndexAltering.SetInternal(tx.GetInternal());
        auto alterIndex = tableIndexAltering.MutableAlterTableIndex();
        alterIndex->SetName(index.LeafName());
        // Keep the index schema version in step with its implementation table during finalization.
        alterIndex->SetState(publishOnMove ? NKikimrSchemeOp::EIndexStateWriteOnly : NKikimrSchemeOp::EIndexStateReady);

        if (config.HasVectorIndexKmeansTreeDescription()) {
            if (context.SS->Indexes.at(index.Base()->PathId)->Type == NKikimrSchemeOp::EIndexTypeGlobalHnsw) {
                *alterIndex->MutableHnswIndexDescription()->MutableSettings() = config.GetVectorIndexKmeansTreeDescription().GetSettings();
            } else {
                *alterIndex->MutableVectorIndexKmeansTreeDescription() = config.GetVectorIndexKmeansTreeDescription();
            }
        }

        result.push_back(CreateAlterTableIndex(NextPartId(nextId, result), tableIndexAltering));
    }

    if (config.GetForReplication()) {
        return result; // Replica impl tables have no shadow data or scan snapshot.
    }

    // IsBuildIndex()
    if (!indexName.empty()) {
        Y_ABORT_UNLESS(index.Base()->GetChildren().size() >= 1);
        for (auto& indexChildItems : index.Base()->GetChildren()) {
            const auto& indexImplTableName = indexChildItems.first;
            const auto partId = NextPartId(nextId, result);
            if (NTableIndex::IsBuildImplTable(indexImplTableName)) {
                bool rejected = false;
                auto op = DropIndexImplTable(index, nextId, partId, indexImplTableName, indexChildItems.second, tx.GetLockGuard(), rejected, tx.GetInternal());
                if (rejected) {
                    return {std::move(op)};
                }
                result.push_back(std::move(op));
            } else if (context.SS->HasTableSnapshot(indexChildItems.second)) {
                // This is the index impl table during unique-index validation,
                // which holds exactly one snapshot.
                auto finalize = TransactionTemplate(index.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpFinalizeBuildIndexMainTable);
                *finalize.MutableLockGuard() = tx.GetLockGuard();
                auto op = finalize.MutableFinalizeBuildIndexMainTable();
                op->SetTableName(indexImplTableName);
                op->SetSnapshotTxId(ui64(context.SS->GetSingleTableSnapshot(indexChildItems.second)));
                op->SetBuildIndexId(config.GetBuildIndexId());
                result.push_back(CreateFinalizeBuildIndexMainTable(partId, finalize));
            } else {
                result.push_back(FinalizeIndexImplTable(context, index, partId, indexImplTableName,
                    indexChildItems.second, tx.GetLockGuard(), tx.GetInternal()));
            }
        }
    }

    return result;
}

TVector<ISubOperation::TPtr> CancelBuildIndex(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpCancelIndexBuild);

    auto config = tx.GetCancelIndexBuild();
    TString tablePath = config.GetTablePath();
    TString indexName = config.GetIndexName();

    TPath table = TPath::Resolve(tablePath, context.SS);
    {
        // To safely fill the TransactionTemplate below, we need to check if the table is valid.
        const auto checks = table.Check();
        checks
            .IsAtLocalSchemeShard()
            .NotEmpty()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .NotUnderDeleting()
            .NotUnderOperation();

        if (!checks) {
            return {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
        }
    }

    if (config.GetForReplication() && (!tx.GetInternal() || !table.IsAsyncReplicaTable())) {
        return {CreateReject(nextId, NKikimrScheme::StatusInvalidParameter,
            "Replication index cancellation requires an internal operation on a replica")};
    }

    const auto index = table.Child(indexName);
    const auto* buildInfoPtr = context.SS->IndexBuilds.FindPtr(TIndexBuildId(config.GetBuildIndexId()));
    const auto* replacementBuild = index.IsResolved() ? TIndexBuildInfo::FindByRebuildReplacement(*context.SS, *index.Base()) : nullptr;
    const bool rebuild = buildInfoPtr && (*buildInfoPtr)->IsGlobalSyncRebuild();
    if (rebuild || replacementBuild) {
        if (!tx.GetInternal() || !rebuild
            || (*buildInfoPtr)->TablePathId != table.Base()->PathId
            || !(*buildInfoPtr)->IsCleaningRebuild()
            || (*buildInfoPtr)->ApplyTxId != nextId.GetTxId()
            || (*buildInfoPtr)->InitiateTxId != TTxId(config.GetSnapshotTxId())
            || (!indexName.empty() && replacementBuild != buildInfoPtr->get())) {
            return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed,
                "Cleanup does not match the GLOBAL SYNC rebuild")};
        }
        if (!context.SS->Tables.at(table.Base()->PathId)->GetSplitOpsInFlight().empty()) {
            return {CreateReject(nextId, NKikimrScheme::StatusMultipleModifications,
                "GLOBAL SYNC rebuild cannot clean up while a table split or merge is in flight")};
        }
    }

    TVector<ISubOperation::TPtr> result;

    {
        auto finalize = TransactionTemplate(table.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpFinalizeBuildIndexMainTable);
        *finalize.MutableLockGuard() = tx.GetLockGuard();
        finalize.SetInternal(tx.GetInternal());

        auto op = finalize.MutableFinalizeBuildIndexMainTable();
        op->SetTableName(table.LeafName());
        op->SetSnapshotTxId(config.GetSnapshotTxId());
        op->SetBuildIndexId(config.GetBuildIndexId());

        if (buildInfoPtr && *buildInfoPtr && (*buildInfoPtr)->IsBuildVectorIndex()) {
            // Drop the delta scan snapshot if the build already took it.
            const auto tablePathId = table.Base()->PathId;
            if (auto it = context.SS->TablesWithSnapshots.find(tablePathId); it != context.SS->TablesWithSnapshots.end()) {
                for (const TTxId txId : it->second) {
                    if (ui64(txId) != config.GetSnapshotTxId()) {
                        op->SetExtraSnapshotTxId(ui64(txId));
                        break;
                    }
                }
            }
        }

        // IsBuildIndex()
        if (!indexName.empty()) {
            index.Base()->PathId.ToProto(op->MutableOutcome()->MutableCancel()->MutableIndexPathId());
        }

        result.push_back(CreateFinalizeBuildIndexMainTable(NextPartId(nextId, result), finalize));
    }

    // IsBuildIndex()
    if (!indexName.empty()) {
        auto tableIndexDropping = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTableIndex);
        tableIndexDropping.SetInternal(tx.GetInternal());
        auto operation = tableIndexDropping.MutableDrop();
        operation->SetName(index.Base()->Name);

        result.push_back(CreateDropTableIndex(NextPartId(nextId, result), tableIndexDropping));

        Y_ABORT_UNLESS(index.Base()->GetChildren().size() >= 1);
        for (auto& indexChildItems : index.Base()->GetChildren()) {
            const auto partId = NextPartId(nextId, result);
            bool rejected = false;
            auto op = DropIndexImplTable(index, nextId, partId, indexChildItems.first, indexChildItems.second, tx.GetLockGuard(), rejected, tx.GetInternal());
            if (rejected) {
                return {std::move(op)};
            }
            result.push_back(std::move(op));
        }
    }

    return result;
}

ISubOperation::TPtr DropBuildColumn(TOperationId id, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpDropColumnBuild);

    auto config = tx.GetDropColumnBuild();

    const TPath tablePath = TPath::Resolve(config.GetSettings().GetTable(), context.SS);
    {
        // To safely fill the TransactionTemplate below, we need to check if the table is valid.
        const auto checks = tablePath.Check();
        checks
            .IsAtLocalSchemeShard()
            .NotEmpty()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .NotUnderDeleting()
            .NotUnderOperation()
            .IsCommonSensePath();

        if (!checks) {
            return CreateReject(id, checks.GetStatus(), checks.GetError());
        }
    }

    auto mainTableAlter = TransactionTemplate(tablePath.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpAlterTable);
    *mainTableAlter.MutableLockGuard() = tx.GetLockGuard();

    auto op = mainTableAlter.MutableAlterTable();
    op->SetName(tablePath.LeafName());

    for (const auto& col : config.GetSettings().Getcolumn()) {
        auto colInfo = op->AddDropColumns();
        colInfo->SetName(col.GetColumnName());
    }

    return CreateAlterTable(id, mainTableAlter);
}

}
}
