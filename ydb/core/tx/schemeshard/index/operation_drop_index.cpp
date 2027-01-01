#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/schemeshard_cdc_stream_common.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>

#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

class TConfigureParts: public TSubOperationState {
    virtual const char* Name() const override final { return "TConfigureParts"; }

private:
    TOperationId OperationId;

public:
    TConfigureParts(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({});
    }

    bool HandleReply(TEvDataShard::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

        if (!NTableState::CollectProposeTransactionResults(OperationId, ev, context)) {
            return false;
        }

        return true;
    }


    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTableIndexAtMainTable);

        //fill txShards
        if (NTableState::CheckPartitioningChangedForTableModification(*txState, context)) {
            YDB_LOG_DEBUG_CTX(context.Ctx, "UpdatePartitioningForTableModification");
            NTableState::UpdatePartitioningForTableModification(OperationId, *txState, context);
        }

        txState->ClearShardsInProgress();

        TString txBody;
        {
            TPathId pathId = txState->TargetPathId;
            Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
            TPathElement::TPtr path = context.SS->PathsById.at(pathId);
            Y_ABORT_UNLESS(path);

            Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
            TTableInfo::TPtr table = context.SS->Tables.at(pathId);
            Y_ABORT_UNLESS(table);

            auto seqNo = context.SS->StartRound(*txState);

            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            context.SS->FillSeqNo(tx, seqNo);

            auto notice = tx.MutableDropIndexNotice();
            pathId.ToProto(notice->MutablePathId());
            notice->SetTableSchemaVersion(table->AlterVersion + 1);

            bool found = false;
            for (const auto& [_, childPathId] : path->GetChildren()) {
                Y_ABORT_UNLESS(context.SS->PathsById.contains(childPathId));
                auto childPath = context.SS->PathsById.at(childPathId);

                if (!childPath->IsTableIndex() || !childPath->PlannedToDrop()) {
                    continue;
                }

                Y_VERIFY_S(!found, "Too many indexes are planned to drop"
                    << ": found# " << TPathId::FromProto(notice->GetIndexPathId())
                    << ", another# " << childPathId);
                found = true;

                childPathId.ToProto(notice->MutableIndexPathId());
            }

            Y_PROTOBUF_SUPPRESS_NODISCARD tx.SerializeToString(&txBody);
        }

        Y_ABORT_UNLESS(txState->Shards.size());
        for (ui32 i = 0; i < txState->Shards.size(); ++i) {
            auto idx = txState->Shards[i].Idx;
            auto datashardId = context.SS->ShardInfos[idx].TabletID;

            auto event = context.SS->MakeDataShardProposal(txState->TargetPathId, OperationId, txBody, context.Ctx);
            context.OnComplete.BindMsgToPipe(OperationId, datashardId, idx, event.Release());
        }

        txState->UpdateShardsInProgress(TTxState::ConfigureParts);
        return false;
    }
};

class TPropose: public TSubOperationState {
    virtual const char* Name() const override final { return "TPropose"; }

private:
    TOperationId OperationId;

public:
    TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvDataShard::TEvProposeTransactionResult::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "triggers early, save it");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        TStepId step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTableIndexAtMainTable);

        TPathId pathId = txState->TargetPathId;
        Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
        TPathElement::TPtr path = context.SS->PathsById.at(pathId);

        Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
        TTableInfo::TPtr table = context.SS->Tables.at(pathId);

        NIceDb::TNiceDb db(context.GetDB());

        table->AlterVersion += 1;
        context.SS->PersistTableAlterVersion(db, pathId, table);

        // Sync remaining child index versions with main table
        // (excluding the one being dropped - skipPlannedToDrop=true)
        NTableIndexVersion::SyncChildIndexVersions(path, table, table->AlterVersion, OperationId, context, db, true);

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, path->PathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::ProposedWaitParts);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTableIndexAtMainTable);

        TSet<TTabletId> shardSet;
        for (const auto& shard : txState->Shards) {
            TShardIdx idx = shard.Idx;
            Y_ABORT_UNLESS(context.SS->ShardInfos.contains(idx));
            TTabletId tablet = context.SS->ShardInfos.at(idx).TabletID;
            shardSet.insert(tablet);
        }

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, txState->MinStep, shardSet);
        return false;
    }
};

class TDropIndexAtMainTable: public TSubOperation {
    static TTxState::ETxState NextState() {
        return TTxState::ConfigureParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::ConfigureParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::ProposedWaitParts;
        case TTxState::ProposedWaitParts:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::ConfigureParts:
            return MakeHolder<TConfigureParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId);
        case TTxState::ProposedWaitParts:
            return MakeHolder<NTableState::TProposedWaitParts>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    using TSubOperation::TSubOperation;

    virtual const char* Name() const override final { return "TDropIndexAtMainTable"; }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        auto dropOperation = Transaction.GetDropIndex();

        const TString workingDir = Transaction.GetWorkingDir();
        const TString mainTableName = dropOperation.GetTableName();
        const TString indexName = dropOperation.GetIndexName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << workingDir << "/" << mainTableName},
            {"indexName", indexName},
        );
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"message", Transaction.ShortDebugString()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));


        if (!dropOperation.HasIndexName() && !indexName) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "No index name present");
            return result;
        }

        TPath tablePath = TPath::Resolve(workingDir, context.SS).Dive(mainTableName);
        {
            TPath::TChecker checks = tablePath.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsTable()
                .NotUnderOperation()
                .IsCommonSensePath();

            if (!Transaction.GetInternal()) {
                checks.NotAsyncReplicaTable();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        TString errStr;

        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        if (!context.SS->CheckLocks(tablePath.Base()->PathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        TPath indexPath = tablePath.Child(indexName);
        {
            TPath::TChecker checks = indexPath.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsTableIndex()
                .NotUnderOperation();

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        Y_ABORT_UNLESS(context.SS->Tables.contains(tablePath.Base()->PathId));
        TTableInfo::TPtr table = context.SS->Tables.at(tablePath.Base()->PathId);

        Y_ABORT_UNLESS(table->AlterVersion != 0);

        Y_ABORT_UNLESS(context.SS->Indexes.contains(indexPath.Base()->PathId));
        TTableIndexInfo::TPtr index = context.SS->Indexes.at(indexPath.Base()->PathId);

        Y_ABORT_UNLESS(index->AlterVersion != 0);
        Y_ABORT_UNLESS(!index->AlterData);

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));

        auto guard = context.DbGuard();
        context.MemChanges.GrabPath(context.SS, tablePath.Base()->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);

        context.DbChanges.PersistPath(tablePath.Base()->PathId);
        context.DbChanges.PersistTxState(OperationId);

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxDropTableIndexAtMainTable, tablePath.Base()->PathId);
        txState.State = TTxState::ConfigureParts;
        // do not fill txShards until all splits are done

        tablePath.Base()->PathState = NKikimrSchemeOp::EPathStateAlter;
        tablePath.Base()->LastTxId = OperationId.GetTxId();

        for (auto splitTx: table->GetSplitOpsInFlight()) {
            context.OnComplete.Dependence(splitTx.GetTxId(), OperationId.GetTxId());
        }

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TDropIndexAtMainTable AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateDropTableIndexAtMainTable(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TDropIndexAtMainTable>(id, state);
}

ISubOperation::TPtr CreateDropTableIndexAtMainTable(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TDropIndexAtMainTable>(id, tx);
}

static TVector<ui32> UnclaimedPrefixLengths(const TPath& table, TOperationContext& context) {
    TVector<ui32> result;
    const auto& tableInfo = context.SS->Tables.at(table.Base()->PathId);
    for (const auto& prefix : tableInfo->PartitionConfig().GetByKeyFilterPrefixes()) {
        const ui32 len = prefix.GetPrefixLength();
        const bool claimed = AnyOf(table.Base()->GetChildren(), [&](const auto& child) {
            const auto* index = context.SS->Indexes.FindPtr(child.second);
            return index && !context.SS->PathsById.at(child.second)->Dropped()
                && (*index)->Type == NKikimrSchemeOp::EIndexTypeLocalBloomFilter && (*index)->IndexKeys.size() == len;
        });
        if (!claimed) {
            result.push_back(len);
        }
    }
    return result;
}

TVector<ISubOperation::TPtr> CreateDropIndex(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpDropIndex);

    YDB_LOG_DEBUG_CTX(context.Ctx, "CreateDropIndex",
        {"message", tx.ShortDebugString()},
        {"schemeshard", context.SS->TabletID()},
    );

    auto dropOperation = tx.GetDropIndex();

    const TString workingDir = tx.GetWorkingDir();
    const TString mainTableName = dropOperation.GetTableName();
    const TString indexName = dropOperation.GetIndexName();

    TPath workingDirPath = TPath::Resolve(workingDir, context.SS);

    TPath mainTablePath = workingDirPath.Child(mainTableName);
    {
        TPath::TChecker checks = mainTablePath.Check();
        checks
            .NotEmpty()
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .NotUnderDeleting()
            .NotUnderOperation()
            .IsCommonSensePath();

        if (!tx.GetInternal()) {
            checks.NotAsyncReplicaTable();
        }

        if (!checks) {
            return {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
        }
    }

    TPath indexPath = mainTablePath.Child(indexName);
    {
        TPath::TChecker checks = indexPath.Check();
        checks
            .NotEmpty()
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .IsTableIndex()
            .NotUnderDeleting()
            .NotUnderOperation();

        if (!checks) {
            return {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
        }
    }

    if (tx.GetInternal()) {
        const auto* rebuild = TIndexBuildInfo::FindByRebuildApplyTx(*context.SS, nextId.GetTxId());
        if (rebuild && (!rebuild->IsCleaningRebuild()
            || TIndexBuildInfo::FindByRebuildReplacement(*context.SS, *indexPath.Base()) != rebuild
            || context.SS->HasTableSnapshot(rebuild->TablePathId, rebuild->InitiateTxId))) {
            return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed,
                "Cleanup does not match the GLOBAL SYNC rebuild")};
        }
    }

    TString errStr;
    if (!context.SS->CheckApplyIf(tx, errStr)) {
        return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed, errStr)};
    }

    if (!context.SS->CheckLocks(mainTablePath.Base()->PathId, tx, errStr)) {
        return {CreateReject(nextId, NKikimrScheme::StatusMultipleModifications, errStr)};
    }

    // A fulltext index built on a table with a custom (non single-integer) primary key uses a
    // synthetic __ydb_row_id column as its doc_id and resolves it back to the primary key through a
    // single-column GlobalUnique secondary index over __ydb_row_id (auto-named __ydb_unique_row_id).
    // Dropping that unique index while such a fulltext index still exists would orphan every fulltext
    // posting entry, so forbid it unless another Ready unique index over __ydb_row_id remains to take
    // over the resolution. Detection mirrors the runtime's own index selection (signature, not name),
    // see kqp_query_compiler.cpp and index_utils.cpp.
    if (const auto* droppedIndex = context.SS->Indexes.FindPtr(indexPath.Base()->PathId)) {
        const auto& info = *droppedIndex;
        const bool isRowIdUniqueIndex = info->Type == NKikimrSchemeOp::EIndexTypeGlobalUnique
            && info->IndexKeys.size() == 1
            && info->IndexKeys.front() == NTableIndex::NFulltext::RowIdColumn;

        if (isRowIdUniqueIndex) {
            bool fulltextDependsOnRowId = false;
            bool anotherReadyRowIdUniqueIndex = false;

            for (const auto& [_, childPathId] : mainTablePath.Base()->GetChildren()) {
                if (childPathId == indexPath.Base()->PathId) {
                    continue; // the index being dropped
                }
                auto childPath = context.SS->PathsById.at(childPathId);
                if (!childPath->IsTableIndex() || childPath->Dropped() || childPath->PlannedToDrop()) {
                    continue;
                }
                const auto* sibling = context.SS->Indexes.FindPtr(childPathId);
                if (!sibling) {
                    continue;
                }
                const auto& siblingInfo = *sibling;

                if (const auto* ft = std::get_if<NKikimrSchemeOp::TFulltextIndexDescription>(
                        &siblingInfo->SpecializedIndexDescription);
                    ft && ft->GetUseRowIdAsDocId())
                {
                    fulltextDependsOnRowId = true;
                }

                if (siblingInfo->Type == NKikimrSchemeOp::EIndexTypeGlobalUnique
                    && siblingInfo->State == NKikimrSchemeOp::EIndexStateReady
                    && siblingInfo->IndexKeys.size() == 1
                    && siblingInfo->IndexKeys.front() == NTableIndex::NFulltext::RowIdColumn)
                {
                    anotherReadyRowIdUniqueIndex = true;
                }
            }

            if (fulltextDependsOnRowId && !anotherReadyRowIdUniqueIndex) {
                return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Cannot drop unique index '" << indexPath.LeafName() << "' over '"
                    << NTableIndex::NFulltext::RowIdColumn << "' of table '" << mainTablePath.PathString()
                    << "': it is required by a fulltext index to resolve documents back to the primary key;"
                    << " drop the fulltext index(es) first")};
            }
        }
    }

    // The generic drop path only targets row tables. The only local index on a row table
    // is the prefix bloom filter, backed by ByKeyFilterPrefix in the partition config.
    bool isPrefixBloomIndex = false;
    ui32 droppedPrefixLen = 0;
    if (auto it = context.SS->Indexes.find(indexPath.Base()->PathId); it != context.SS->Indexes.end()) {
        if (it->second->Type == NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
            isPrefixBloomIndex = true;
            droppedPrefixLen = it->second->IndexKeys.size();
        } else if (context.SS->IsUnresolvedLocalIndex(indexPath.Base()->PathId)
            && !UnclaimedPrefixLengths(mainTablePath, context).empty())
        {
            // A generic drop could leave its filter behind
            return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Index " << indexPath.LeafName() << " lost its metadata; its Bloom filter cannot be identified,"
                << " the index cannot be dropped yet")};
        }
    }

    TVector<ISubOperation::TPtr> result;

    if (isPrefixBloomIndex) {
        // Row-table prefix bloom filter has no impl table. Removing the matching ByKeyFilterPrefix
        // from the main table's partition config is modeled as a normal table alter.
        auto mainTableAltering = TransactionTemplate(workingDirPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpAlterTable);
        mainTableAltering.SetInternal(tx.GetInternal());
        auto* alter = mainTableAltering.MutableAlterTable();
        alter->SetName(mainTablePath.LeafName());
        alter->MutablePartitionConfig()->AddDropByKeyFilterPrefixLengths(droppedPrefixLen);
        result.push_back(CreateAlterTable(NextPartId(nextId, result), mainTableAltering));
    } else {
        auto mainTableIndexDropping = TransactionTemplate(workingDirPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTableIndexAtMainTable);
        mainTableIndexDropping.SetInternal(tx.GetInternal());
        *mainTableIndexDropping.MutableLockGuard() = tx.GetLockGuard();
        auto operation = mainTableIndexDropping.MutableDropIndex();
        operation->SetTableName(mainTablePath.LeafName());
        operation->SetIndexName(indexPath.LeafName());

        result.push_back(CreateDropTableIndexAtMainTable(NextPartId(nextId, result), mainTableIndexDropping));
    }

    AddDropIndex(result, nextId, indexPath);

    return result;
}

ISubOperation::TPtr AddDropIndex(TVector<ISubOperation::TPtr>& result, const TOperationId &nextId, const TPath& indexPath) {
    auto indexDropping = TransactionTemplate(indexPath.Parent().PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTableIndex);
    auto operation = indexDropping.MutableDrop();
    operation->SetName(ToString(indexPath.Base()->Name));

    result.push_back(CreateDropTableIndex(NextPartId(nextId, result), indexDropping));

    for (const auto& [childName, childPathId] : indexPath.Base()->GetChildren()) {
        TPath child = indexPath.Child(childName);
        if (child.IsDeleted()) {
            continue;
        }

        Y_ABORT_UNLESS(child.Base()->IsTable());

        auto implTableDropping = TransactionTemplate(indexPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTable);
        auto operation = implTableDropping.MutableDrop();
        operation->SetName(child.LeafName());

        result.push_back(CreateDropTable(NextPartId(nextId, result), implTableDropping));
        if (auto reject = CascadeDropTableChildren(result, nextId, child)) {
            return reject;
        }
    }

    return nullptr;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
