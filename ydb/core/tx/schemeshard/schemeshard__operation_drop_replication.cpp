#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_impl.h"

#include <ydb/core/tx/replication/controller/public_events.h>
#include <ydb/library/actors/core/log.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

bool IsDropReplication(TTxState::ETxType type) {
    switch (type) {
    case TTxState::TxDropReplication:
    case TTxState::TxDropReplicationCascade:
        return true;
    default:
        return false;
    }
}

struct IStrategy {
    virtual void Check(const TPath::TChecker& checks) const = 0;
};

struct TReplicationStrategy : public IStrategy {
    void Check(const TPath::TChecker& checks) const override {
        checks.IsReplication();
    };
};

struct TTransferStrategy : public IStrategy {
    void Check(const TPath::TChecker& checks) const override {
        checks.IsTransfer();
    };
};

static constexpr TReplicationStrategy ReplicationStrategy;
static constexpr TTransferStrategy TransferStrategy;

class TDropParts: public TSubOperationState {
    virtual const char* Name() const override final { return "TDropParts"; }

public:
    explicit TDropParts(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({});
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(IsDropReplication(txState->TxType));
        const auto& pathId = txState->TargetPathId;

        txState->ClearShardsInProgress();

        for (const auto& shard : txState->Shards) {
            Y_ABORT_UNLESS(shard.TabletType == ETabletType::ReplicationController);

            Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shard.Idx));
            const auto tabletId = context.SS->ShardInfos.at(shard.Idx).TabletID;

            auto ev = MakeHolder<NReplication::TEvController::TEvDropReplication>();
            pathId.ToProto(ev->Record.MutablePathId());
            ev->Record.MutableOperationId()->SetTxId(ui64(OperationId.GetTxId()));
            ev->Record.MutableOperationId()->SetPartId(ui32(OperationId.GetSubTxId()));
            ev->Record.SetCascade(txState->TxType == TTxState::TxDropReplicationCascade);
            if (txState->ReplicationSourceCleanup != NKikimrReplication::SOURCE_CLEANUP_POLICY_DROP) {
                ev->Record.SetSourceCleanup(txState->ReplicationSourceCleanup);
            }

            YDB_LOG_DEBUG_CTX(context.Ctx, "Send TEvDropReplication to controller",
                {"tabletId", tabletId},
                {"ev", ev->ToString()},
            );
            context.OnComplete.BindMsgToPipe(OperationId, tabletId, pathId, ev.Release());

            txState->ShardsInProgress.insert(shard.Idx);
        }

        return false;
    }

    bool HandleReply(NReplication::TEvController::TEvDropReplicationResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"ev", ev->Get()->ToString()},
        );

        const auto tabletId = TTabletId(ev->Get()->Record.GetOrigin());
        const auto status = ev->Get()->Record.GetStatus();

        switch (status) {
        case NKikimrReplication::TEvDropReplicationResult::SUCCESS:
        case NKikimrReplication::TEvDropReplicationResult::NOT_FOUND:
            break;
        default:
            YDB_LOG_WARN_CTX(context.Ctx, "Ignoring unexpected TEvDropReplicationResult",
                {"tabletId", tabletId},
                {"status", static_cast<int>(status)},
            );
            return false;
        }

        auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(IsDropReplication(txState->TxType));
        Y_ABORT_UNLESS(txState->State == TTxState::DropParts);

        const auto shardIdx = context.SS->MustGetShardIdx(tabletId);
        if (!txState->ShardsInProgress.erase(shardIdx)) {
            YDB_LOG_WARN_CTX(context.Ctx, "Ignoring duplicate TEvDropReplicationResult");
            return false;
        }

        context.OnComplete.UnbindMsgFromPipe(OperationId, tabletId, txState->TargetPathId);

        if (!txState->ShardsInProgress.empty()) {
            return false;
        }

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->ChangeTxState(db, OperationId, TTxState::DeleteParts);
        context.OnComplete.ActivateTx(OperationId);

        return true;
    }

private:
    const TOperationId OperationId;

}; // TDropParts

class TDeleteParts: public ::NKikimr::NSchemeShard::TDeleteParts {
public:
    explicit TDeleteParts(const TOperationId& id)
        : ::NKikimr::NSchemeShard::TDeleteParts(id)
    {
        IgnoreMessages({
            NReplication::TEvController::TEvDropReplicationResult::EventType,
        });
    }
};

class TPropose: public TSubOperationState {
    virtual const char* Name() const override final { return "TPropose"; }

public:
    explicit TPropose(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({
            NReplication::TEvController::TEvDropReplicationResult::EventType,
        });
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(IsDropReplication(txState->TxType));

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, TStepId(0));
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        const auto step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        const auto* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(IsDropReplication(txState->TxType));
        const auto& pathId = txState->TargetPathId;

        Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
        auto path = context.SS->PathsById.at(pathId);

        Y_ABORT_UNLESS(context.SS->PathsById.contains(path->ParentPathId));
        auto parentPath = context.SS->PathsById.at(path->ParentPathId);

        NIceDb::TNiceDb db(context.GetDB());

        Y_ABORT_UNLESS(!path->Dropped());
        path->SetDropped(step, OperationId.GetTxId());
        context.SS->PersistDropStep(db, pathId, step, OperationId);
        if (const auto replication = context.SS->Replications.Value(pathId, nullptr)) {
            const auto& storage = replication->Description.GetConfig().GetBootstrapStorage().GetExternalDataSource();
            if (const auto storagePathId = storage.HasPathId() ? TPathId::FromProto(storage.GetPathId()) : TPathId();
                storagePathId && context.SS->ExternalDataSources.contains(storagePathId))
            {
                context.SS->PersistRemoveExternalDataSourceReference(db, storagePathId, pathId);
                context.SS->ClearDescribePathCaches(context.SS->PathsById.at(storagePathId));
                context.OnComplete.PublishToSchemeBoard(OperationId, storagePathId);
            }
        }
        context.SS->PersistReplicationRemove(db, pathId);

        context.SS->TabletCounters->Simple()[COUNTER_USER_ATTRIBUTES_COUNT].Add(-path->UserAttrs->Size());
        context.SS->PersistUserAttributes(db, path->PathId, path->UserAttrs, nullptr);

        context.SS->TabletCounters->Simple()[COUNTER_REPLICATION_COUNT].Add(-1);
        context.SS->ResolveDomainInfo(pathId)->DecPathsInside(context.SS);
        DecAliveChildrenDirect(OperationId, parentPath, context); // for correct discard of ChildrenExist prop

        ++parentPath->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, parentPath);
        context.SS->ClearDescribePathCaches(parentPath);
        context.SS->ClearDescribePathCaches(path);

        if (!context.SS->DisablePublicationsOfDropping) {
            context.OnComplete.PublishToSchemeBoard(OperationId, parentPath->PathId);
            context.OnComplete.PublishToSchemeBoard(OperationId, pathId);
        }

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
        return true;
    }

private:
   const TOperationId OperationId;

}; // TPropose

class TDropReplication: public TSubOperation {
    virtual const char* Name() const override final { return "TDropReplication"; }

    static TTxState::ETxState NextState() {
        return TTxState::DropParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::DropParts:
            return TTxState::DeleteParts;
        case TTxState::DeleteParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::DropParts:
            return MakeHolder<TDropParts>(OperationId);
        case TTxState::DeleteParts:
            return MakeHolder<TDeleteParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    explicit TDropReplication(TOperationId id, const TTxTransaction& tx, bool cascade, const IStrategy* strategy)
        : TSubOperation(id, tx)
        , Cascade(cascade)
        , Strategy(strategy)
    {
    }

    explicit TDropReplication(TOperationId id, TTxState::ETxState state, bool cascade, const IStrategy* strategy)
        : TSubOperation(id, state)
        , Cascade(cascade)
        , Strategy(strategy)
    {
    }


    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const auto& workingDir = Transaction.GetWorkingDir();
        const auto& op = Transaction.GetDrop();
        const auto& name = op.GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", JoinPath({workingDir, name})},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(context.SS->SelfTabletId()));

        const auto path = op.HasId()
            ? TPath::Init(context.SS->MakeLocalId(op.GetId()), context.SS)
            : TPath::Resolve(workingDir, context.SS).Dive(name);
        TOperationId pendingOperationId;
        TTxState* pendingDrop = nullptr;
        {
            const auto checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted();
            Strategy->Check(checks);

            if (checks && path->IsReplication() && path->PlannedToDrop() && op.GetReplicationSourceCleanup() == NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON)
            {
                const auto it = context.SS->Operations.find(path->DropTxId);
                if (it != context.SS->Operations.end()) {
                    for (const auto& part : it->second->Parts) {
                        auto* txState = context.SS->FindTx(part->GetId());
                        if (txState && IsDropReplication(txState->TxType) && txState->TargetPathId == path->PathId) {
                            pendingOperationId = part->GetId();
                            pendingDrop = txState;
                            break;
                        }
                    }
                }
            }

            if (!pendingDrop) {
                checks.NotUnderDeleting().NotUnderOperation();
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (path.IsResolved() && path->IsReplication() && (path->PlannedToDrop() || path->Dropped())) {
                    result->SetPathDropTxId(ui64(path->DropTxId));
                    result->SetPathId(path->PathId.LocalPathId);
                }

                return result;
            }
        }

        if (op.GetReplicationSourceCleanup() != NKikimrReplication::SOURCE_CLEANUP_POLICY_DROP && !path->IsReplication()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Source cleanup can only be skipped for an async replication");
            return result;
        }

        const auto parentPath = path.Parent();
        {
            const auto checks = parentPath.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .NotUnderDeleting()
                .IsCommonSensePath()
                .IsLikeDirectory();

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

        if (pendingDrop) {
            if (Cascade != (pendingDrop->TxType == TTxState::TxDropReplicationCascade)) {
                result->SetError(NKikimrScheme::StatusPreconditionFailed, "Cannot change CASCADE for a pending replication drop");
                return result;
            }

            if (pendingDrop->ReplicationSourceCleanup != NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON) {
                context.MemChanges.GrabReplicationSourceCleanup(context.SS, pendingOperationId);
                pendingDrop->ReplicationSourceCleanup = NKikimrReplication::SOURCE_CLEANUP_POLICY_ABANDON;
                context.DbChanges.PersistTxState(pendingOperationId);
            }
            if (pendingDrop->State == TTxState::DropParts) {
                context.OnComplete.ActivateTx(pendingOperationId);
            }

            // Retire this proposal, but subscribe its caller to the original drop.
            result->Record.SetTxId(ui64(pendingOperationId.GetTxId()));
            result->SetError(NKikimrScheme::StatusAccepted, "Escalated the pending replication drop");
            return result;
        }

        Y_ABORT_UNLESS(context.SS->Replications.contains(path->PathId));
        auto replication = context.SS->Replications.at(path->PathId);
        Y_ABORT_UNLESS(!replication->AlterData);

        const auto txType = Cascade
            ? TTxState::TxDropReplicationCascade
            : TTxState::TxDropReplication;

        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
        auto& txState = context.SS->CreateTx(OperationId, txType, path->PathId);
        txState.ReplicationSourceCleanup = op.GetReplicationSourceCleanup();
        txState.State = TTxState::DropParts;
        txState.MinStep = TStepId(1);

        const auto& shardIdx = replication->ControllerShardIdx;
        Y_VERIFY_S(context.SS->ShardInfos.contains(shardIdx), "Unknown shardIdx " << shardIdx);
        const auto tabletType = context.SS->ShardInfos.at(shardIdx).TabletType;
        txState.Shards.emplace_back(shardIdx, tabletType, TTxState::DropParts);

        path->PathState = TPathElement::EPathState::EPathStateDrop;
        path->DropTxId = OperationId.GetTxId();
        path->LastTxId = OperationId.GetTxId();

        NIceDb::TNiceDb db(context.GetDB());

        context.SS->PersistLastTxId(db, path.Base());
        context.SS->PersistTxState(db, OperationId);

        ++parentPath->DirAlterVersion;
        context.SS->PersistPathDirAlterVersion(db, parentPath.Base());
        context.SS->ClearDescribePathCaches(parentPath.Base());
        context.SS->ClearDescribePathCaches(path.Base());

        if (!context.SS->DisablePublicationsOfDropping) {
            context.OnComplete.PublishToSchemeBoard(OperationId, parentPath->PathId);
            context.OnComplete.PublishToSchemeBoard(OperationId, path->PathId);
        }

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        // Escalations use the existing transaction and are reverted by MemChanges.
        Y_ABORT_UNLESS(!context.SS->FindTx(OperationId));
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        AbortUnsafeDropOperation(OperationId, forceDropTxId, context);
    }

private:
    const bool Cascade;
    const IStrategy* Strategy;

}; // TDropReplication

} // anonymous

ISubOperation::TPtr CreateDropReplication(TOperationId id, const TTxTransaction& tx, bool cascade) {
    return MakeSubOperation<TDropReplication>(id, tx, cascade, &ReplicationStrategy);
}

ISubOperation::TPtr CreateDropReplication(TOperationId id, TTxState::ETxState state, bool cascade) {
    return MakeSubOperation<TDropReplication>(id, state, cascade, &ReplicationStrategy);
}

ISubOperation::TPtr CreateDropTransfer(TOperationId id, const TTxTransaction& tx, bool cascade) {
    return MakeSubOperation<TDropReplication>(id, tx, cascade, &TransferStrategy);
}

ISubOperation::TPtr CreateDropTransfer(TOperationId id, TTxState::ETxState state, bool cascade) {
    return MakeSubOperation<TDropReplication>(id, state, cascade, &TransferStrategy);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
