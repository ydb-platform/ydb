#include <ydb/core/tx/schemeshard/schemeshard__operation_common.h>
#include <ydb/core/tx/schemeshard/schemeshard__operation_part.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path_element.h>

#include <ydb/core/base/path.h>
#include <ydb/core/base/table_index.h>
#include <ydb/core/mind/hive/hive.h>
#include <ydb/core/protos/flat_scheme_op.pb.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

void DropPath(NIceDb::TNiceDb& db, TOperationContext& context,
              TOperationId operationId, const TTxState& txState, TPath& path)
{
    if (path->Dropped()) {
        // it might be dropped
        // when rolling update goes
        // old code drop the path early at TDropParts
        // and new code try do it once more time for sure
        return;
    }

    context.SS->TabletCounters->Simple()[COUNTER_TABLE_INDEXES_COUNT].Sub(1);

    Y_ABORT_UNLESS(txState.PlanStep);
    path->SetDropped(txState.PlanStep, operationId.GetTxId());
    context.SS->PersistDropStep(db, path->PathId, txState.PlanStep, operationId);
    context.SS->PersistRemoveTableIndex(db, path->PathId);

    context.SS->TabletCounters->Simple()[COUNTER_USER_ATTRIBUTES_COUNT].Sub(path->UserAttrs->Size());
    context.SS->PersistUserAttributes(db, path->PathId, path->UserAttrs, nullptr);

    auto domainInfo = context.SS->ResolveDomainInfo(path->PathId);
    domainInfo->DecPathsInside(context.SS);

    auto parentDir = path.Parent();
    DecAliveChildrenDirect(operationId, parentDir.Base(), context); // for correct discard of ChildrenExist prop
    ++parentDir->DirAlterVersion;
    context.SS->PersistPathDirAlterVersion(db, parentDir.Base());

    context.SS->ClearDescribePathCaches(parentDir.Base());
    context.SS->ClearDescribePathCaches(path.Base());

    if (!context.SS->DisablePublicationsOfDropping) {
        context.OnComplete.PublishToSchemeBoard(operationId, parentDir->PathId);
        context.OnComplete.PublishToSchemeBoard(operationId, path->PathId);
    }
}

class TPropose: public TSubOperationState {
    virtual const char* Name() const override final { return "TPropose"; }

private:
    TOperationId OperationId;
    TTxState::ETxState& NextState;

public:
    TPropose(TOperationId id, TTxState::ETxState& nextState)
        : OperationId(id)
        , NextState(nextState)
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
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTableIndex);
        Y_ABORT_UNLESS(txState->State == TTxState::Propose);

        NIceDb::TNiceDb db(context.GetDB());

        txState->PlanStep = step;
        context.SS->PersistTxPlanStep(db, OperationId, step);

        Y_VERIFY_S(context.SS->PathsById.contains(txState->TargetPathId), "Unknown pathId: " << txState->TargetPathId);
        TPath path = TPath::Init(txState->TargetPathId, context.SS);
        Y_ABORT_UNLESS(path.IsResolved());


        NextState = TTxState::WaitShadowPathPublication;
        context.SS->ChangeTxState(db, OperationId, TTxState::WaitShadowPathPublication);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTableIndex);

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, TStepId(0));
        return false;
    }
};

class TWaitRenamedPathPublication: public TSubOperationState {
    virtual const char* Name() const override final { return "TWaitRenamedPathPublication"; }

private:
    TOperationId OperationId;

    TPathId ActivePathId;

public:
    TWaitRenamedPathPublication(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvPrivate::TEvOperationPlan::EventType});
    }

    bool HandleReply(TEvPrivate::TEvCompletePublication::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"msg", ev->Get()->ToString()},
        );

        Y_ABORT_UNLESS(ActivePathId == ev->Get()->PathId);

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->ChangeTxState(db, OperationId, TTxState::DeletePathBarrier);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        context.OnComplete.RouteByTabletsFromOperation(OperationId);

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        Y_ABORT_UNLESS(txState->PlanStep);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"txType", TTxState::TypeName(txState->TxType)},
        );

        TPath path = TPath::Init(txState->TargetPathId, context.SS);
        if (path.IsActive()) {
            YDB_LOG_DEBUG_CTX(context.Ctx, "no renaming has been detected for this operation");

            NIceDb::TNiceDb db(context.GetDB());
            context.SS->ChangeTxState(db, OperationId, TTxState::DeletePathBarrier);
            return true;
        }

        auto activePath = TPath::Resolve(path.PathString(), context.SS);
        Y_ABORT_UNLESS(activePath.IsResolved());

        Y_ABORT_UNLESS(activePath != path);

        ActivePathId = activePath->PathId;
        context.OnComplete.PublishAndWaitPublication(OperationId, activePath->PathId);

        return false;
    }
};

class TDeletePathBarrier: public TSubOperationState {
    virtual const char* Name() const override final { return "TDeletePathBarrier"; }

private:
    TOperationId OperationId;

public:
    TDeletePathBarrier(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvProposeTransactionResult::EventType, TEvPrivate::TEvOperationPlan::EventType});
    }

    bool HandleReply(TEvPrivate::TEvCompleteBarrier::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"msg", ev->Get()->ToString()},
        );

        NIceDb::TNiceDb db(context.GetDB());

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        TPath path = TPath::Init(txState->TargetPathId, context.SS);

        DropPath(db, context, OperationId, *txState, path);

        context.SS->ChangeTxState(db, OperationId, TTxState::Done);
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

class TDropTableIndex: public TSubOperation {
    virtual const char* Name() const override final { return "TDropTableIndex"; }

    TTxState::ETxState AfterPropose = TTxState::Invalid;

    static TTxState::ETxState NextState() {
        return TTxState::Propose;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Propose:
            return AfterPropose;
        case TTxState::WaitShadowPathPublication:
            return TTxState::DeletePathBarrier;
        case TTxState::DeletePathBarrier:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId, AfterPropose);
        case TTxState::WaitShadowPathPublication:
            return MakeHolder<TWaitRenamedPathPublication>(OperationId);
        case TTxState::DeletePathBarrier:
            return MakeHolder<TDeletePathBarrier>(OperationId);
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

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& name = Transaction.GetDrop().GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
            {"pathId", Transaction.GetDrop().GetId()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        if (!Transaction.HasDrop()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter, "Drop is not present");
            return result;
        }

        TPath index = Transaction.GetInternal() && Transaction.GetDrop().HasPathId()
            ? TPath::Init(TPathId::FromProto(Transaction.GetDrop().GetPathId()), context.SS)
            : Transaction.GetDrop().HasId()
            ? TPath::Init(context.SS->MakeLocalId(Transaction.GetDrop().GetId()), context.SS)
            : TPath::Resolve(parentPathStr, context.SS).Dive(name);

        {
            TPath::TChecker checks = index.Check();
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
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        TPath parentTable = index.Parent();
        {
            TPath::TChecker checks = parentTable.Check();
            checks
                .NotEmpty()
                .IsResolved()
                .IsTable();
            // internal drop of an index left alive under an already dropped table
            if (!Transaction.GetInternal() || !parentTable.IsDeleted()) {
                checks
                    .NotDeleted()
                    .IsUnderOperation()
                    .IsUnderTheSameOperation(OperationId.GetTxId()); // allowed only as part of consistent operations
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        Y_ABORT_UNLESS(context.SS->Indexes.contains(index.Base()->PathId));

        auto guard = context.DbGuard();
        context.MemChanges.GrabPath(context.SS, index.Base()->PathId);
        context.MemChanges.GrabNewTxState(context.SS, OperationId);

        context.DbChanges.PersistPath(index.Base()->PathId);
        context.DbChanges.PersistTxState(OperationId);

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxDropTableIndex, index.Base()->PathId);
        txState.MinStep = TStepId(1);
        txState.State = TTxState::Propose;

        index.Base()->PathState = TPathElement::EPathState::EPathStateDrop;
        index.Base()->DropTxId = OperationId.GetTxId();
        index.Base()->LastTxId = OperationId.GetTxId();

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "TDropTableIndex AbortUnsafe",
            {"operationId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateDropTableIndex(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TDropTableIndex>(id, tx);
}

ISubOperation::TPtr CreateDropTableIndex(TOperationId id, TTxState::ETxState state) {
    return MakeSubOperation<TDropTableIndex>(id, state);
}

// Indexes of a dropped table that were left alive, e.g. by an old DROP BACKUP COLLECTION
static TVector<ISubOperation::TPtr> DropOrphanedIndexes(TOperationId nextId, const TPath& table, TOperationContext& context) {
    TVector<ISubOperation::TPtr> result;
    for (const auto& [_, indexId] : table.Base()->GetChildren()) {
        const TPath index = TPath::Init(indexId, context.SS);
        if (!index.Base()->IsTableIndex() || index.IsDeleted() || index.Base()->PlannedToDrop()) {
            continue;
        }

        auto indexDropping = TransactionTemplate(table.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTableIndex);
        indexDropping.SetInternal(true);
        indexDropping.MutableDrop()->SetName(index.LeafName());
        indexId.ToProto(indexDropping.MutableDrop()->MutablePathId());
        result.push_back(CreateDropTableIndex(NextPartId(nextId, result), indexDropping));

        for (const auto& [_, implId] : index.Base()->GetChildren()) {
            const TPath impl = TPath::Init(implId, context.SS);
            if (impl.IsDeleted()) {
                continue;
            }
            Y_ABORT_UNLESS(impl.Base()->IsTable());

            auto implTableDropping = TransactionTemplate(index.PathString(), NKikimrSchemeOp::EOperationType::ESchemeOpDropTable);
            implTableDropping.SetInternal(true);
            implTableDropping.MutableDrop()->SetName(impl.LeafName());
            implId.ToProto(implTableDropping.MutableDrop()->MutablePathId());
            result.push_back(CreateDropTable(NextPartId(nextId, result), implTableDropping));
            if (auto reject = CascadeDropTableChildren(result, nextId, impl, true)) {
                return {reject};
            }
        }
    }
    return result;
}

TVector<ISubOperation::TPtr> CreateDropIndexedTable(TOperationId nextId, const TTxTransaction& tx, TOperationContext& context) {
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpDropTable);

    auto dropOperation = tx.GetDrop();

    const TString parentPathStr = tx.GetWorkingDir();

    TPath table = dropOperation.HasId()
        ? TPath::Init(TPathId(context.SS->TabletID(), dropOperation.GetId()), context.SS)
        : TPath::Resolve(parentPathStr, context.SS).Dive(dropOperation.GetName());

    if (tx.GetInternal() && dropOperation.HasPathId()) {
        const TPath dropped = TPath::Init(TPathId::FromProto(dropOperation.GetPathId()), context.SS);
        if (!dropped.IsResolved() || !dropped.Base()->IsTable() || !dropped.IsDeleted()) {
            return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed,
                TStringBuilder() << "Path " << TPathId::FromProto(dropOperation.GetPathId()) << " is not a dropped table")};
        }
        auto result = DropOrphanedIndexes(nextId, dropped, context);
        if (result.empty()) {
            return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed,
                TStringBuilder() << "Dropped table " << dropped.Base()->PathId << " has no alive indexes")};
        }
        return result;
    }

    {
        TPath::TChecker checks = table.Check();
        checks
            .NotEmpty()
            .IsResolved()
            .NotDeleted();

        if (checks) {
            if (table.Base()->IsColumnTable()) {
                checks
                    .IsColumnTable()
                    .NotUnderDeleting()
                    .NotUnderOperation()
                    .IsCommonSensePath();

                if (checks) {
                    // DROP TABLE statement has no info is it a drop of row or column table
                    return DropColumnTableWithLocalIndexes(nextId, tx, context);
                }
            } else {
                checks
                    .IsTable()
                    .NotUnderDeleting()
                    .NotUnderOperation();
                if ((!table.Parent()->IsTableIndex() || !NTableIndex::IsBuildImplTable(table.LeafName())) && !tx.GetInternal()) {
                    checks.IsCommonSensePath();
                }
            }
        }

        if (!checks) {
            auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, 0, 0);
            result->SetError(checks.GetStatus(), checks.GetError());
            if (table.IsResolved() && table.Base()->IsTable() && (table.Base()->PlannedToDrop() || table.Base()->Dropped())) {
                result->SetPathDropTxId(ui64(table.Base()->DropTxId));
                result->SetPathId(table.Base()->PathId.LocalPathId);
            }

            return {CreateReject(nextId, std::move(result))};
        }
    }

    // Check before expanding DROP into operations on the table and its indexes.
    if (tx.HasExpectedReplicationOwnerPathId()) {
        const auto& config = context.SS->Tables.at(table->PathId)->ReplicationConfig();
        if (config.HasOwnerPathId()
            && TPathId::FromProto(config.GetOwnerPathId()) != TPathId::FromProto(tx.GetExpectedReplicationOwnerPathId())) {
            return {CreateReject(nextId, NKikimrScheme::StatusSuccess,
                "Table is owned by another replication; cleanup skipped")};
        }
    }

    if (!tx.HasExpectedReplicationOwnerPathId() && !table.Parent()->IsTableIndex()) {
        for (const auto& [_, childId] : table->GetChildren()) {
            const auto& child = context.SS->PathsById.at(childId);
            if (!child->IsCdcStream() || child->Dropped() || !child->AsyncReplication.IsDefined()) {
                continue;
            }
            if (context.SS->CdcStreams.at(childId)->ResolvedTimestamps) {
                return {CreateReject(nextId, NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                    << "Cannot drop table '" << table.PathString() << "': changefeed '" << child->Name
                    << "' feeds a GLOBAL replication; drop the replication first, or drop the changefeed"
                    << " only if its replication no longer exists")};
            }
        }
    }

    TVector<ISubOperation::TPtr> result;
    result.push_back(CreateDropTable(NextPartId(nextId, result), tx));
    if (auto reject = CascadeDropTableChildren(result, nextId, table)) {
        return {reject};
    }

    return result;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
