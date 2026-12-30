#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

class TPropose: public TSubOperationState {
    virtual const char* Name() const override final { return "TPropose"; }

private:
    TOperationId OperationId;

public:
    explicit TPropose(TOperationId id)
        : OperationId(id)
    {
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "Propose to coordinator");

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterSecret);

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, TStepId(0));
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        const auto step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "Operation plan received",
            {"step", step},
        );

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxAlterSecret);
        const auto& secretPathId = txState->TargetPathId;

        Y_ABORT_UNLESS(context.SS->PathsById.contains(secretPathId));
        auto secretPath = context.SS->PathsById.at(secretPathId);

        Y_ABORT_UNLESS(context.SS->Secrets.contains(secretPathId));
        const auto secretInfo = context.SS->Secrets.at(secretPathId);

        auto alterData = secretInfo->AlterData;
        Y_ABORT_UNLESS(alterData);
        Y_ABORT_UNLESS(secretInfo->Description.GetVersion() + 1 == alterData->Description.GetVersion());

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->Secrets.Set(secretPathId, alterData);
        context.SS->PersistSecretAlterRemove(db, secretPathId);
        context.SS->PersistSecret(db, secretPathId, *alterData);

        context.SS->ClearDescribePathCaches(secretPath);
        context.OnComplete.PublishToSchemeBoard(OperationId, secretPathId);

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
        return true;
    }
};

class TAlterSecret: public TSubOperation {
    virtual const char* Name() const override final { return "TAlterSecret"; }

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

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto& alterSecretProto = Transaction.GetAlterSecret();

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& secretName = alterSecretProto.GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "Alter secret",
            {"path", parentPathStr + "/" + secretName},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        if (!Transaction.HasAlterSecret()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "AlterSecret is not present");
            return result;
        }

        NSchemeShard::TPath parentPath = NSchemeShard::TPath::Resolve(parentPathStr, context.SS);
        NSchemeShard::TPath secretPath = parentPath.Child(secretName);
        {
            NSchemeShard::TPath::TChecker checks = secretPath.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .IsSecret()
                .NotUnderOperation()
                .IsCommonSensePath();

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (secretPath.IsResolved()) {
                    result->SetPathCreateTxId(ui64(secretPath.Base()->CreateTxId));
                    result->SetPathId(secretPath.Base()->PathId.LocalPathId);
                }
                return result;
            }
        }

        result->SetPathId(secretPath.Base()->PathId.LocalPathId);

        TString errStr;
        if (!context.SS->CheckApplyIf(Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, errStr);
            return result;
        }

        if (!context.SS->CheckLocks(parentPath.Base()->PathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        Y_ABORT_UNLESS(context.SS->Secrets.contains(secretPath.Base()->PathId));
        auto secretInfo = context.SS->Secrets.at(secretPath.Base()->PathId);

        if (secretInfo->AlterVersion == 0) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "Secret is not created yet");
            return result;
        }

        if (secretInfo->AlterData) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, "There's another Alter in flight");
            return result;
        }

        if (alterSecretProto.HasValueParamName()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter,
                "Secret value must be set via Value, however ValueParamName was passed");
            return result;
        }

        if (!IsValidSecretMode(alterSecretProto)) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Invalid secret mode");
            return result;
        }

        // The conversion from CREATE OR REPLACE keeps the original CreateSecret payload.
        const bool replaceExisting = Transaction.GetReplaceIfExists() && Transaction.HasCreateSecret();
        const auto currentMode = secretInfo->GetMode();
        if (currentMode == NKikimrSchemeOp::TSecretDescription::READ_ONLY
            && (replaceExisting || !alterSecretProto.HasMode() || alterSecretProto.GetMode() == currentMode))
        {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, "Cannot modify a read-only secret");
            return result;
        }

        context.MemChanges.GrabPath(context.SS, secretPath.Base()->PathId);
        context.MemChanges.GrabSecret(context.SS, secretPath.Base()->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);

        context.DbChanges.PersistPath(secretPath.Base()->PathId);
        context.DbChanges.PersistAlterSecret(secretPath.Base()->PathId);
        context.DbChanges.PersistTxState(OperationId);

        // As in TCreateSecret, an explicit ACL takes precedence over InheritPermissions.
        if (alterSecretProto.HasInheritPermissions()) {
            const TString acl = Transaction.GetModifyACL().GetDiffACL();
            if (!acl.empty()) {
                secretPath.Base()->ApplyACL(acl);
            } else {
                if (alterSecretProto.GetInheritPermissions()) {
                    // Inherit from the parent: no ACL of its own.
                    secretPath.Base()->ACL.clear();
                } else {
                    secretPath.Base()->ACL = InterruptInheritanceExceptDescribe(parentPath.GetEffectiveACL());
                }
                ++secretPath.Base()->ACLVersion;
            }
        }

        auto alterData = secretInfo->CreateNextVersion();
        if (alterSecretProto.HasMode()) {
            alterData->Description.SetMode(alterSecretProto.GetMode());
        }
        // Replication can switch modes without resending the value.
        // For ordinary ALTER requests, omitting Value still clears it.
        if (!alterSecretProto.HasMode() || alterSecretProto.HasValue()) {
            alterData->Description.SetValue(alterSecretProto.GetValue());
        }
        alterData->Description.SetVersion(secretInfo->AlterVersion);

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxAlterSecret, secretPath.Base()->PathId);
        txState.State = TTxState::Propose;

        secretPath.Base()->PathState = NKikimrSchemeOp::EPathStateAlter;
        secretPath.Base()->LastTxId = OperationId.GetTxId();

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->PersistSecretAlter(db, secretPath.Base()->PathId, *secretInfo->AlterData);
        context.SS->PersistTxState(db, OperationId);

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TAlterSecret AbortUnsafe",
            {"opId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->SelfTabletId()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateAlterSecret(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TAlterSecret>(id, tx);
}

ISubOperation::TPtr CreateAlterSecret(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TAlterSecret>(id, state);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
