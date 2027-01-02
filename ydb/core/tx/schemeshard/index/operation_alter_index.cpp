#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;
using namespace NTableIndex;

class TPropose: public TSubOperationState {
    const char* Name() const override { return "TPropose"; }

private:
    TOperationId OperationId;

public:
    TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({});
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        TStepId step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterTableIndex);
        Y_ABORT_UNLESS(txState->State == TTxState::Propose);

        NIceDb::TNiceDb db(context.GetDB());

        TPathId pathId = txState->TargetPathId;
        TPathElement::TPtr path = context.SS->PathsById.at(pathId);

        Y_ABORT_UNLESS(context.SS->Indexes.contains(path->PathId));
        TTableIndexInfo::TPtr indexData = context.SS->Indexes.at(path->PathId);
        context.SS->PersistTableIndex(db, path->PathId);
        context.SS->Indexes.Set(path->PathId, indexData->AlterData);

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, path->PathId);

        auto parentDir = context.SS->PathsById.at(path->ParentPathId);
        ++parentDir->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, parentDir);
        context.SS->ClearDescribePathCaches(parentDir);
        context.OnComplete.PublishToSchemeBoard(OperationId, parentDir->PathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterTableIndex);

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, TStepId(0));
        return false;
    }
};

class TAlterTableIndex: public TSubOperation {
    static TTxState::ETxState NextState() {
        return TTxState::Propose;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Propose:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    using TSubOperation::TSubOperation;

    const char* Name() const override { return "TAlterTableIndex"; }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto& tableIndexAlter = Transaction.GetAlterTableIndex();

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& name = tableIndexAlter.GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
            {"transaction", Transaction.ShortDebugString()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        if (!Transaction.HasAlterTableIndex()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "AlterTableIndex is not present");
            return result;
        }

        if (!tableIndexAlter.HasName()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Name is not present in AlterTableIndex");
            return result;
        }

        NSchemeShard::TPath parentPath = NSchemeShard::TPath::Resolve(parentPathStr, context.SS);
        NSchemeShard::TPath dstPath = parentPath.Child(name);
        {
            NSchemeShard::TPath::TChecker checks = parentPath.Check();
            checks
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsCommonSensePath()
                .IsTable();

            if (!Transaction.GetInternal()) {
                checks.NotAsyncReplicaTable();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        {
            NSchemeShard::TPath::TChecker checks = dstPath.Check();
            checks
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsTableIndex()
                .NotUnderOperation();

            if (!context.IsAllowedPrivateTables) {
                checks.IsCommonSensePath();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (dstPath.IsResolved()) {
                    result->SetPathCreateTxId(ui64(dstPath.Base()->CreateTxId));
                    result->SetPathId(dstPath.Base()->PathId.LocalPathId);
                }
                return result;
            }
        }

        result->SetPathId(dstPath.Base()->PathId.LocalPathId);

        TString errStr;
        if (!context.SS->CheckLocks(parentPath.Base()->PathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        auto indexPath = dstPath.Base();
        TTableIndexInfo::TPtr indexData = context.SS->Indexes.at(indexPath->PathId);
        if (tableIndexAlter.HasBloomFilterDescription()) {
            // The K-means description is outside the SpecializedIndexDescription oneof.
            if (tableIndexAlter.HasVectorIndexKmeansTreeDescription()) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, "Cannot combine Bloom filter and K-means index descriptions");
                return result;
            }
            if (indexData->Type != NKikimrSchemeOp::EIndexTypeLocalBloomFilter) {
                result->SetError(NKikimrScheme::StatusInvalidParameter, TStringBuilder() << "Index " << name << " is not a Bloom filter");
                return result;
            }
            if (!std::holds_alternative<NKikimrSchemeOp::TBloomFilter>(indexData->SpecializedIndexDescription)) {
                result->SetError(NKikimrScheme::StatusSchemeError, TStringBuilder() << "Missing Bloom filter description for index " << name);
                return result;
            }
        }

        auto guard = context.DbGuard();
        context.MemChanges.GrabPath(context.SS, indexPath->PathId);
        context.MemChanges.GrabPath(context.SS, indexPath->ParentPathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);
        context.MemChanges.GrabIndex(context.SS, indexPath->PathId);

        context.DbChanges.PersistPath(indexPath->PathId);
        context.DbChanges.PersistAlterIndex(indexPath->PathId);
        context.DbChanges.PersistTxState(OperationId);

        TTableIndexInfo::TPtr newIndexData = indexData->CreateNextVersion();
        Y_ABORT_UNLESS(newIndexData);
        // An index that lost its metadata stays Invalid
        if (indexData->Type != NKikimrSchemeOp::EIndexTypeInvalid) {
            newIndexData->State = tableIndexAlter.GetState();
        }

        if (tableIndexAlter.HasVectorIndexKmeansTreeDescription()) {
            newIndexData->SpecializedIndexDescription = tableIndexAlter.GetVectorIndexKmeansTreeDescription();
        }
        if (tableIndexAlter.HasHnswIndexDescription()) {
            newIndexData->SpecializedIndexDescription = tableIndexAlter.GetHnswIndexDescription();
        }
        if (tableIndexAlter.HasBloomFilterDescription()) {
            std::get<NKikimrSchemeOp::TBloomFilter>(newIndexData->SpecializedIndexDescription)
                .SetFalsePositiveProbability(tableIndexAlter.GetBloomFilterDescription().GetFalsePositiveProbability());
        }

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxAlterTableIndex, indexPath->PathId);
        txState.State = TTxState::Propose;

        indexPath->PathState = NKikimrSchemeOp::EPathStateAlter;
        indexPath->LastTxId = OperationId.GetTxId();

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TAlterTableIndex AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateAlterTableIndex(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterTableIndex>(id, tx);
}

ISubOperation::TPtr CreateAlterTableIndex(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TAlterTableIndex>(id, state);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
