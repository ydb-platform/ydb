#include "index/index_build_info.h"

#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/base/subdomain.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

class TPropose: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TPropose"; }

    explicit TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({});
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxCreateLock);

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, TStepId(0));
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        const auto step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->ChangeTxState(db, OperationId, TTxState::Done);

        return true;
    }

private:
    const TOperationId OperationId;

}; // TPropose

class TCreateLock: public TSubOperation {
    TTxState::ETxState NextState() const {
        return TTxState::Propose;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
            return NextState();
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
    explicit TCreateLock(TOperationId id, const TTxTransaction& tx)
        : TSubOperation(id, tx)
    {
    }

    explicit TCreateLock(TOperationId id, TTxState::ETxState state)
        : TSubOperation(id, state)
    {
    }

    virtual const char* Name() const override final { return "TCreateLock"; }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const auto& workingDir = Transaction.GetWorkingDir();
        const auto& op = Transaction.GetLockConfig();
        const TTxId lockTxId = op.HasLockTxId()
            ? TTxId(op.GetLockTxId())
            : OperationId.GetTxId();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", workingDir + "/" + op.GetName()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), context.SS->TabletID());

        if (!Transaction.HasLockConfig()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "no locking config present");
            return result;
        }

        const auto parentPath = TPath::Resolve(workingDir, context.SS);
        // Generated-column locks retain their identity guard even after the build is forgotten.
        const auto* schemaGuard = Transaction.ApplyIfSize() == 1 && Transaction.GetApplyIf(0).GetCheckEntityVersion()
            ? &Transaction.GetApplyIf(0) : nullptr;
        if (schemaGuard && (!parentPath.IsResolved() || parentPath.IsDeleted())) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, "Lock target identity changed (ApplyIf)");
            return result;
        }
        {
            const auto checks = parentPath.Check();
            checks
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsLikeDirectory()
                .FailOnRestrictedCreateInTempZone();

            if (checks && !parentPath.IsTableIndex()) {
                checks.IsCommonSensePath();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        const auto tablePath = parentPath.Child(op.GetName());
        if (schemaGuard && (!tablePath.IsResolved() || tablePath.IsDeleted()
            || tablePath.Base()->PathId != TPathId(schemaGuard->HasPathOwnerId() ? schemaGuard->GetPathOwnerId() : context.SS->TabletID(), schemaGuard->GetPathId())))
        {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, "Lock target identity changed (ApplyIf)");
            return result;
        }
        {
            const auto checks = tablePath.Check();
            checks
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .NotUnderOperation()
                .IsTable();

            if (checks && (!Transaction.GetInternal() || !tablePath.IsImportingReplica())) {
                checks.NotAsyncReplicaTable();
            }

            if (checks && !parentPath.IsTableIndex()) {
                checks.IsCommonSensePath();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (tablePath.IsResolved()) {
                    result->SetPathCreateTxId(ui64(tablePath.Base()->CreateTxId));
                    result->SetPathId(tablePath.Base()->PathId.LocalPathId);
                }
                return result;
            }
        }

        const auto pathId = tablePath.Base()->PathId;
        result->SetPathId(pathId.LocalPathId);

        if (tablePath.LockedBy() == lockTxId) {
            result->SetError(NKikimrScheme::StatusAlreadyExists, TStringBuilder() << "path checks failed"
                << ", path already locked by this operation"
                << ", path: " << tablePath.PathString());
            return result;
        }
        TString errStr;
        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }
        if (!context.SS->CheckLocks(pathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        if (schemaGuard && Transaction.GetInternal() && op.HasLockTxId() && lockTxId == OperationId.GetTxId()) {
            const auto* buildId = context.SS->TxIdToIndexBuilds.FindPtr(lockTxId);
            const auto* build = buildId ? context.SS->IndexBuilds.FindPtr(*buildId) : nullptr;
            if (!build || !(*build)->IsBuildGeneratedColumn() || (*build)->IsBroken
                || (*build)->State != TIndexBuildInfo::EState::Locking
                || (*build)->LockTxId != lockTxId || (*build)->LockTxDone
                || (*build)->TablePathId != pathId
                || (*build)->ExpectedTableSchemaVersion != schemaGuard->GetPathVersion())
            {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "Generated-column lock no longer belongs to a live build");
                return result;
            }
        }

        auto guard = context.DbGuard();
        context.MemChanges.GrabPath(context.SS, pathId);
        context.MemChanges.GrabNewLongLock(context.SS, pathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);

        context.DbChanges.PersistPath(pathId);
        context.DbChanges.PersistLongLock(pathId, lockTxId);
        context.DbChanges.PersistTxState(OperationId);

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        auto& txState = context.SS->CreateTx(OperationId, TTxState::TxCreateLock, pathId);
        txState.State = TTxState::Propose;

        tablePath.Base()->LastTxId = OperationId.GetTxId();
        tablePath.Base()->PathState = NKikimrSchemeOp::EPathState::EPathStateAlter;

        Y_ABORT_UNLESS(context.SS->Tables.contains(pathId));
        auto table = context.SS->Tables.at(pathId);

        for (const auto& splitOpId : table->GetSplitOpsInFlight()) {
            context.OnComplete.Dependence(splitOpId.GetTxId(), OperationId.GetTxId());
        }

        context.SS->LockedPaths[pathId] = lockTxId;
        context.SS->TabletCounters->Simple()[COUNTER_LOCKS_COUNT].Add(1);

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
        context.SS->TabletCounters->Simple()[COUNTER_LOCKS_COUNT].Sub(1);
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TCreateLock AbortUnsafe",
            {"operationId", OperationId},
            {"txId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );
        context.OnComplete.DoneOperation(OperationId);
    }
};

} // anonymous namespace

ISubOperation::TPtr CreateLock(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TCreateLock>(id, tx);
}

ISubOperation::TPtr CreateLock(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TCreateLock>(id, state);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
