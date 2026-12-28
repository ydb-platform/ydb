#include <ydb/core/tx/schemeshard/index/index_build_info.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/schemeshard_cdc_stream_common.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path_element.h>

#include <ydb/core/base/path.h>
#include <ydb/core/mind/hive/hive.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>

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
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxUpdateMainTableOnIndexMove);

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

            auto notice = tx.MutableMoveIndex();
            pathId.ToProto(notice->MutablePathId());
            notice->SetTableSchemaVersion(table->AlterVersion + 1);

            auto remap = notice->MutableReMapIndex();

            auto opId = OperationId;
            while (true) {
                opId.second += 1;
                TTxState* txState = context.SS->TxInFlight.FindPtr(opId);
                if (!txState) {
                    TStringStream msg;
                    msg << "txState for opId: " << opId
                        << " has not been found, cur opId: " << OperationId;
                    Y_ABORT("%s", msg.Str().data());
                }
                YDB_LOG_DEBUG_CTX(context.Ctx, "Trying to find txState with TxMoveTableIndex type",
                    {"curOpId", opId},
                    {"type", (int)txState->TxType},
                );

                if (txState->TxType == TTxState::TxMoveTableIndex) {
                    TPath srcPath = TPath::Init(txState->SourcePathId, context.SS);
                    auto parent = srcPath.Parent();
                    YDB_LOG_INFO_CTX(context.Ctx, "Checking pathId",
                        {"opId", opId},
                        {"type", (int)txState->TxType},
                        {"parentPathId", pathId},
                    );
                    if (pathId == parent.Base()->PathId) {
                        txState->SourcePathId.ToProto(remap->MutableSrcPathId());
                        txState->TargetPathId.ToProto(remap->MutableDstPathId());
                        // Recover the destination state from the persisted move, including after a restart.
                        const auto& targetIndex = *context.SS->Indexes.at(txState->TargetPathId);
                        Y_ABORT_UNLESS(targetIndex.AlterData);
                        const auto targetState = targetIndex.AlterData->State;
                        if (targetState != context.SS->Indexes.at(txState->SourcePathId)->State) {
                            notice->SetDstState(targetState);
                        }

                        auto targetIndexName = context.SS->PathsById.at(txState->TargetPathId);

                        for (const auto& [_, childPathId] : path->GetChildren()) {
                            Y_ABORT_UNLESS(context.SS->PathsById.contains(childPathId));
                            auto childPath = context.SS->PathsById.at(childPathId);

                            if (childPath->Name == targetIndexName->Name) {
                                childPathId.ToProto(remap->MutableReplacedPathId());
                                remap->SetDstName(childPath->Name);
                            }
                        }
                        break;
                    }
                }
            }
            Y_ABORT_UNLESS(remap->HasSrcPathId());
            Y_ABORT_UNLESS(remap->HasDstPathId());
            Y_ABORT_UNLESS(remap->HasDstName());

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
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvProposeTransactionResult::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        const auto& evRecord = ev->Get()->Record;

        YDB_LOG_INFO_CTX(context.Ctx, "");
        YDB_LOG_DEBUG_CTX(context.Ctx, "Schema changed triggered early",
            {"message", evRecord.ShortDebugString()},
        );

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        TStepId step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxUpdateMainTableOnIndexMove);

        TPath path = TPath::Init(txState->TargetPathId, context.SS);
        Y_ABORT_UNLESS(path.IsResolved());

        NIceDb::TNiceDb db(context.GetDB());

        txState->PlanStep = step;
        context.SS->PersistTxPlanStep(db, OperationId, step);

        context.SS->ChangeTxState(db, OperationId, TTxState::DeletePathBarrier);

        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxUpdateMainTableOnIndexMove);
        Y_ABORT_UNLESS(txState->MinStep);

        TSet<TTabletId> shardSet;
        for (const auto& shard : txState->Shards) {
            TShardIdx idx = shard.Idx;
            TTabletId tablet = context.SS->ShardInfos.at(idx).TabletID;
            shardSet.insert(tablet);
        }

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, txState->MinStep, std::move(shardSet));
        return false;
    }
};

class TDeleteTableBarrier: public TSubOperationState {
    virtual const char* Name() const override final { return "TDeleteTableBarrier"; }
private:
    TOperationId OperationId;
public:
    TDeleteTableBarrier(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvProposeTransactionResult::EventType, TEvPrivate::TEvOperationPlan::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "Schema changed — save it");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvCompleteBarrier::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"msg", ev->Get()->ToString()},
        );


        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);


        TPath path = TPath::Init(txState->TargetPathId, context.SS);
        TTableInfo::TPtr table = context.SS->Tables.at(txState->TargetPathId);

        Y_ABORT_UNLESS(txState->PlanStep);

        NIceDb::TNiceDb db(context.GetDB());
        table->AlterVersion += 1;

        context.SS->PersistTableAlterVersion(db, path->PathId, table);

        NTableIndexVersion::SyncChildIndexVersions(path.Base(), table, table->AlterVersion, OperationId, context, db);

        context.SS->ClearDescribePathCaches(path.Base());
        context.OnComplete.PublishToSchemeBoard(OperationId, path->PathId);
        context.SS->ChangeTxState(db, OperationId, TTxState::ProposedWaitParts);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        context.OnComplete.RouteByTabletsFromOperation(OperationId);

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"txType", TTxState::TypeName(txState->TxType)},
        );

        context.OnComplete.Barrier(OperationId, "RenamePathBarrier");
        return false;
    }
};

class TUpdateMainTableOnIndexMove: public TSubOperation {
    static TTxState::ETxState NextState() {
        return TTxState::ConfigureParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::ConfigureParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::DeletePathBarrier;
        case TTxState::DeletePathBarrier:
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
        case TTxState::DeletePathBarrier:
            return MakeHolder<TDeleteTableBarrier>(OperationId);
        case TTxState::ProposedWaitParts:
            return MakeHolder<NTableState::TProposedWaitParts>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    virtual const char* Name() const override final { return "TUpdateMainTableOnIndexMove"; }
    using TSubOperation::TSubOperation;

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        auto opDescr = Transaction.GetAlterTable();

        const TString workingDir = Transaction.GetWorkingDir();
        const TString mainTableName = opDescr.GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << workingDir << "/" << mainTableName},
        );
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"transaction", Transaction.ShortDebugString()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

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
                .NotAsyncReplicaTable()
                .NotUnderOperation()
                .IsCommonSensePath();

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

        Y_ABORT_UNLESS(context.SS->Tables.contains(tablePath.Base()->PathId));
        TTableInfo::TPtr table = context.SS->Tables.at(tablePath.Base()->PathId);

        Y_ABORT_UNLESS(table->AlterVersion != 0);

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));

        auto guard = context.DbGuard();
        context.MemChanges.GrabPath(context.SS, tablePath.Base()->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);

        context.DbChanges.PersistPath(tablePath.Base()->PathId);
        context.DbChanges.PersistTxState(OperationId);

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxUpdateMainTableOnIndexMove, tablePath.Base()->PathId);
        txState.State = TTxState::ConfigureParts;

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
        YDB_LOG_NOTICE_CTX(context.Ctx, "TUpdateMainTableOnIndexMove AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }

};

}

namespace NKikimr::NSchemeShard {

TVector<ISubOperation::TPtr> CreateConsistentMoveIndex(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpMoveIndex);

    TVector<ISubOperation::TPtr> result;

    if (!context.SS->EnableMoveIndex && !tx.GetInternal()) {
        TString errStr = "Move index is not supported yet";
        return {CreateReject(nextId, NKikimrScheme::EStatus::StatusPreconditionFailed, errStr)};
    }

    const auto& moving = tx.GetMoveIndex();
    const auto& mainTable = moving.GetTablePath();
    const auto& srcIndex = moving.GetSrcPath();
    const auto& dstIndex = moving.GetDstPath();

    {
        TString errStr;
        if (!context.SS->CheckApplyIf(tx, errStr)) {
            return {CreateReject(nextId, NKikimrScheme::EStatus::StatusPreconditionFailed, errStr)};
        }
    }

    bool allowOverwrite = moving.HasAllowOverwrite() && moving.GetAllowOverwrite();

    TPath mainTablePath = TPath::Resolve(mainTable, context.SS);
    {
        TPath::TChecker checks = mainTablePath.Check();
        checks
            .NotEmpty()
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .IsTable()
            .NotAsyncReplicaTable()
            .NotUnderDeleting()
            .NotUnderOperation()
            .IsCommonSensePath();

        if (!checks) {
            return {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
        }
    }

    TPath workingDirPath = mainTablePath.Parent();

    {
        TStringBuilder explain = TStringBuilder() << "fail checks";

        if (!context.SS->CheckLocks(mainTablePath.Base()->PathId, tx, explain)) {
            return {CreateReject(nextId, NKikimrScheme::StatusMultipleModifications, explain)};
        }
    }

    TPath srcIndexPath = mainTablePath.Child(srcIndex);
    {
        TPath::TChecker checks = srcIndexPath.Check();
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

    if (NCdcStreamAtTable::HasCdcStreamOnImplTables(srcIndexPath)) {
        return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed, "Cannot move index with cdc streams")};
    }

    TString errStr;
    if (!context.SS->CheckApplyIf(tx, errStr)) {
        return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed, errStr)};
    }

    if (!context.SS->CheckLocks(mainTablePath.Base()->PathId, tx, errStr)) {
        return {CreateReject(nextId, NKikimrScheme::StatusMultipleModifications, errStr)};
    }

    TPath dstIndexPath = mainTablePath.Child(dstIndex);
    const auto* rebuild = TIndexBuildInfo::FindByRebuildReplacement(*context.SS, *srcIndexPath.Base());
    const auto* routedBuild = tx.GetInternal() ? TIndexBuildInfo::FindByRebuildApplyTx(*context.SS, nextId.GetTxId()) : nullptr;
    const auto* expectedBuild = routedBuild ? routedBuild : rebuild;
    if (expectedBuild && (expectedBuild != rebuild || !tx.GetInternal()
        || !expectedBuild->IsPublishingRebuild(nextId.GetTxId(), dstIndex)
        || expectedBuild->LockTxId != TTxId(tx.GetLockGuard().GetOwnerTxId())
        || context.SS->Indexes.at(srcIndexPath.Base()->PathId)->State != NKikimrSchemeOp::EIndexStateWriteOnly)) {
        return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed,
            "Move does not match the GLOBAL SYNC rebuild")};
    }

    {
        auto mainTableAlter = TransactionTemplate(workingDirPath.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpAlterTable);
        *mainTableAlter.MutableLockGuard() = tx.GetLockGuard();
        auto operation = mainTableAlter.MutableAlterTable();
        operation->SetName(mainTablePath.LeafName());
        result.push_back(new TUpdateMainTableOnIndexMove(NextPartId(nextId, result), mainTableAlter));
    }

    {
        TPath::TChecker checks = dstIndexPath.Check();
        checks
            .NotEmpty()
            .NotUnderDomainUpgrade()
            .IsAtLocalSchemeShard()
            .IsResolved()
            .NotDeleted()
            .NotUnderOperation()
            .IsTableIndex();

        if (checks) {
            if (!allowOverwrite) {
                TString errStr = TStringBuilder()
                    << "Index " << dstIndex
                    << "exists, but overwrite flag has not been set";
                return {CreateReject(nextId, NKikimrScheme::StatusSchemeError, errStr)};
            }
            if (NCdcStreamAtTable::HasCdcStreamOnImplTables(dstIndexPath)) {
                return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed, "Cannot replace index with cdc streams")};
            }

            if (rebuild && context.SS->Indexes.at(dstIndexPath.Base()->PathId)->State != NKikimrSchemeOp::EIndexStateReady) {
                return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed,
                    "GLOBAL SYNC rebuild requires a Ready destination index")};
            }
            AddDropIndex(result, nextId, dstIndexPath);
        } else if (rebuild) {
            return {CreateReject(nextId, checks.GetStatus(), checks.GetError())};
        }
    }

    auto moveIndex = MoveTableIndexTask(srcIndexPath, dstIndexPath);
    moveIndex.SetInternal(rebuild != nullptr);
    result.push_back(CreateMoveTableIndex(NextPartId(nextId, result), moveIndex));

    for(const auto& implTable : srcIndexPath.Base()->GetChildren()) {
        TString srcImplTableName = implTable.first;
        TPath srcImplTable = srcIndexPath.Child(srcImplTableName);
        if (srcImplTable.IsDeleted()) {
            continue;
        }

        Y_ABORT_UNLESS(srcImplTable.Base()->PathId == implTable.second);

        TPath dstImplTable = dstIndexPath.Child(srcImplTableName);

        auto moveTable = MoveTableTask(srcImplTable, dstImplTable);
        moveTable.SetInternal(rebuild != nullptr);
        result.push_back(CreateMoveTable(NextPartId(nextId, result), moveTable));
        AddMoveSequences(nextId, result, srcImplTable, dstImplTable.PathString(), GetLocalSequences(context, srcImplTable));
    }

    return result;
}

ISubOperation::TPtr CreateUpdateMainTableOnIndexMove(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TUpdateMainTableOnIndexMove>(id, tx);
}

ISubOperation::TPtr CreateUpdateMainTableOnIndexMove(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TUpdateMainTableOnIndexMove>(id, state);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
