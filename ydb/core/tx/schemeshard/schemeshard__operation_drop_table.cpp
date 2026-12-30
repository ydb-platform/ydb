#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard__operation.h"
#include "schemeshard_impl.h"

#include <ydb/core/base/subdomain.h>
#include <ydb/core/mind/hive/hive.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/protos/schemeshard_config.pb.h>
#include <ydb/core/tx/tx.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace {

using namespace NKikimr;
using namespace NSchemeShard;

void DropPath(NIceDb::TNiceDb& db,
              TOperationContext& context,
              TOperationId operationId,
              const TTxState& txState,
              TPath& path)
{
    if (path->Dropped()) {
        // it might be dropped
        // when rolling update goes
        // old code drop the path early at TDropParts
        // and new code try do it once more time for sure
        return;
    }

    Y_ABORT_UNLESS(txState.PlanStep);
    path->SetDropped(txState.PlanStep, operationId.GetTxId());
    context.SS->PersistDropStep(db, path->PathId, txState.PlanStep, operationId);

    context.SS->TabletCounters->Simple()[COUNTER_TABLE_COUNT].Sub(1);
    const i64 partitionsCount = txState.Shards.size();
    context.SS->TabletCounters->Simple()[COUNTER_TABLE_SHARD_ACTIVE_COUNT].Sub(partitionsCount);
    context.SS->TabletCounters->Simple()[COUNTER_TABLE_SHARD_INACTIVE_COUNT].Add(partitionsCount);

    context.SS->TabletCounters->Simple()[COUNTER_USER_ATTRIBUTES_COUNT].Sub(path->UserAttrs->Size());
    context.SS->PersistUserAttributes(db, path->PathId, path->UserAttrs, nullptr);

    const auto isBackupTable = context.SS->IsBackupTable(path->PathId);
    const EPathCategory pathCategory = isBackupTable ? EPathCategory::Backup : EPathCategory::Regular;

    auto domainInfo = context.SS->ResolveDomainInfo(path->PathId);
    domainInfo->DecPathsInside(context.SS, 1, pathCategory);

    auto parentDir = path.Parent();
    DecAliveChildrenDirect(operationId, parentDir.Base(), context, isBackupTable);
    ++parentDir->DirAlterVersion;
    context.SS->PersistPathDirAlterVersion(db, parentDir.Base());

    context.SS->ClearDescribePathCaches(parentDir.Base());
    context.SS->ClearDescribePathCaches(path.Base());

    if (!context.SS->DisablePublicationsOfDropping) {
        context.OnComplete.PublishToSchemeBoard(operationId, parentDir->PathId);
        context.OnComplete.PublishToSchemeBoard(operationId, path->PathId);
    }
}

class TDropParts: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TDropParts"; }

private:
    TOperationId OperationId;
    TString TxBody;
    size_t NextShard = 0;

    void SendMore(TTxState& txState, TOperationContext& context) {
        const auto& plan = txState.ExportDropPlan;
        const size_t count = txState.Shards.size();
        const size_t prepared = count - txState.ShardsInProgress.size();
        const auto limit = plan ? Min(count, prepared + plan->GetShardsPerPlan()) : count;
        while (NextShard < limit) {
            const auto idx = txState.Shards[NextShard].Idx;
            const auto tablet = context.SS->ShardInfos.at(idx).TabletID;
            auto id = OperationId;
            if (plan) {
                id = TOperationId(TTxId(plan->GetTxIds(NextShard / plan->GetShardsPerPlan())), FirstSubTxId);
            }
            auto event = context.SS->MakeDataShardProposal(txState.TargetPathId, id, TxBody, context.Ctx);
            context.OnComplete.BindMsgToPipe(OperationId, tablet, idx, event.Release());
            ++NextShard;
        }
    }

public:
    TDropParts(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({});
    }

    bool HandleReply(TEvDataShard::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTable);
        if (txState->ExportDropPlan) {
            // An earlier SchemeShard incarnation may already have prepared
            // more shards. Only replies to the open window can advance it.
            const auto idx = context.SS->GetShardIdx(TTabletId(ev->Get()->Record.GetOrigin()));
            if (!NextShard || txState->Shards[NextShard - 1].Idx < idx) {
                return false;
            }
        }
        if (!NTableState::CollectProposeTransactionResults(OperationId, ev, context)) {
            if (txState->ExportDropPlan) {
                SendMore(*txState, context);
            }
            return false;
        }

        Y_ABORT_UNLESS(txState->MinStep);

        return true;
    }


    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTable);

        if (NTableState::CheckPartitioningChangedForTableModification(*txState, context)) {
            YDB_LOG_DEBUG_CTX(context.Ctx, "UpdatePartitioningForTableModification");
            NTableState::UpdatePartitioningForTableModification(OperationId, *txState, context);
        }

        txState->ClearShardsInProgress();

        NextShard = 0;
        {
            TPathId pathId = txState->TargetPathId;
            Y_ABORT_UNLESS(context.SS->PathsById.contains(pathId));
            TPathElement::TPtr path = context.SS->PathsById.at(pathId);
            Y_ABORT_UNLESS(path);

            auto seqNo = context.SS->StartRound(*txState);

            NKikimrTxDataShard::TFlatSchemeTransaction tx;
            context.SS->FillSeqNo(tx, seqNo);
            tx.MutableDropTable()->SetId_Deprecated(pathId.LocalPathId);
            pathId.ToProto(tx.MutableDropTable()->MutablePathId());
            tx.MutableDropTable()->SetName(path->Name);
            TxBody = tx.SerializeAsString();
        }

        Y_ABORT_UNLESS(txState->Shards.size());
        txState->UpdateShardsInProgress(TTxState::DropParts);
        SendMore(*txState, context);
        return false;
    }
};

class TPropose: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TPropose"; }

private:
    TOperationId OperationId;
    TTxState::ETxState& NextState;

public:
    TPropose(TOperationId id, TTxState::ETxState& nextState)
        : OperationId(id)
        , NextState(nextState)
    {
        IgnoreMessages({TEvDataShard::TEvProposeTransactionResult::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        TStepId step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTable);

        TPath path = TPath::Init(txState->TargetPathId, context.SS);
        Y_ABORT_UNLESS(path.IsResolved());

        NIceDb::TNiceDb db(context.GetDB());

        txState->PlanStep = step;
        context.SS->PersistTxPlanStep(db, OperationId, step);

        NextState = TTxState::WaitShadowPathPublication;
        context.SS->ChangeTxState(db, OperationId, TTxState::WaitShadowPathPublication);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTable);

        if (txState->ExportDropPlan) {
            // Every participant has durably prepared DROP and rejects new
            // data transactions. Order the logical removal on SchemeShard.
            context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, txState->MinStep);
            return false;
        }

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

class TWaitRenamedPathPublication: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TWaitRenamedPathPublication"; }

private:
    TOperationId OperationId;

    TPathId ActivePathId;

public:
    TWaitRenamedPathPublication(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvHive::TEvCreateTabletReply::EventType, TEvDataShard::TEvProposeTransactionResult::EventType, TEvPrivate::TEvOperationPlan::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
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

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"txType", TTxState::TypeName(txState->TxType)},
        );


        TPath path = TPath::Init(txState->TargetPathId, context.SS);
        if (path.IsActive()) {
            YDB_LOG_INFO_CTX(context.Ctx, "No renaming has been detected for this operation");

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

class TDeleteTableBarrier: public TSubOperationState {
public:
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
        YDB_LOG_INFO_CTX(context.Ctx, "");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvCompleteBarrier::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"msg", ev->Get()->ToString()},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);

        NIceDb::TNiceDb db(context.GetDB());

        TPath path = TPath::Init(txState->TargetPathId, context.SS);
        DropPath(db, context, OperationId, *txState, path);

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

// Keep the regular DROP lifecycle, including the publication barrier, the
// durable SchemaChanged handshake, and PreOffline / borrowed part returns.
// Only the coordinator plans after logical removal are issued in groups.
class TWaitDropParts final : public NTableState::TProposedWaitParts {
    using TBase = NTableState::TProposedWaitParts;
    const TOperationId OperationId;
    bool Submitted = false;
    size_t FirstPending = 0;

    void Advance(TTxState& tx, TOperationContext& context) {
        auto& plan = *tx.ExportDropPlan;
        const size_t width = plan.GetShardsPerPlan();
        const auto first = plan.GetNextGroup();
        auto group = first;

        while (group < plan.TxIdsSize()) {
            const auto child = TTxId(plan.GetTxIds(group));
            const auto coordinator = context.SS->SelectCoordinator(child, tx.TargetPathId);
            const TPipeMessageId cookie(0, child);
            const auto begin = width * group;
            const auto end = Min(begin + width, tx.Shards.size());
            FirstPending = Max(FirstPending, begin);
            while (FirstPending < end && !tx.ShardsInProgress.contains(tx.Shards[FirstPending].Idx)) {
                ++FirstPending;
            }

            if (FirstPending < end) {
                if (!Submitted) {
                    // Retry the identical affected set even if some answers
                    // were received before a SchemeShard restart.
                    auto message = MakeHolder<TEvTxProxy::TEvProposeTransaction>(
                        ui64(coordinator), ui64(child), 0, ui64(tx.PlanStep), Max<ui64>());
                    auto* proposal = message->Record.MutableTransaction();
                    proposal->SetIgnoreLowDiskSpace(true);
                    for (size_t i = begin; i < end; ++i) {
                        auto* affected = proposal->AddAffectedSet();
                        affected->SetTabletId(ui64(context.SS->ShardInfos.at(tx.Shards[i].Idx).TabletID));
                        affected->SetFlags(TEvTxProxy::TEvProposeTransaction::AffectedWrite);
                    }
                    context.OnComplete.BindMsgToPipe(OperationId, coordinator, cookie, message.Release());
                    Submitted = true;
                }
                break;
            }

            context.OnComplete.UnbindMsgFromPipe(OperationId, coordinator, cookie);
            Submitted = false;
            ++group;
        }

        if (group != first) {
            // Persist the cursor in the same commit that authorizes the next
            // send. Completed groups keep retrying notifications until the
            // parent commits the final ACKs, just like ordinary DROP.
            using TTable = Schema::TxInFlightV2;
            NIceDb::TNiceDb db(context.GetDB());
            plan.SetNextGroup(group);
            db.Table<TTable>().Key(OperationId.GetTxId(), OperationId.GetSubTxId()).Update(
                NIceDb::TUpdate<TTable::ExtraBytes>(plan.SerializeAsString()));
        }
    }

public:
    explicit TWaitDropParts(TOperationId opId)
        : TBase(opId)
        , OperationId(opId)
    {}

    using TBase::HandleReply;

    bool ProgressState(TOperationContext& context) override {
        if (TBase::ProgressState(context)) {
            return true;
        }
        auto& tx = *context.SS->FindTx(OperationId);
        if (tx.ExportDropPlan) {
            Advance(tx, context);
        }
        return false;
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        if (TBase::HandleReply(ev, context)) {
            return true;
        }
        auto& tx = *context.SS->FindTx(OperationId);
        if (tx.ExportDropPlan && tx.ReadyForNotifications) {
            Advance(tx, context);
        }
        return false;
    }
};

class TProposedDeletePart: public TSubOperationState {
public:
    virtual const char* Name() const override final { return "TProposedDeletePart"; }

private:
    TOperationId OperationId;

public:
    TProposedDeletePart(TOperationId id)
        : OperationId(id)
    {
        IgnoreMessages({TEvDataShard::TEvProposeTransactionResult::EventType, TEvPrivate::TEvOperationPlan::EventType});
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        const TActorId& ackTo = ev->Sender;

        YDB_LOG_INFO_CTX(context.Ctx, "");

        THolder<TEvDataShard::TEvSchemaChangedResult> event = MakeHolder<TEvDataShard::TEvSchemaChangedResult>();
        event->Record.SetTxId(ev->Get()->Record.GetTxId());

        context.OnComplete.Send(ackTo, std::move(event));
        return false;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TTxState::TxDropTable);

        NIceDb::TNiceDb db(context.GetDB());

        context.SS->PersistRemoveTable(db, txState->TargetPathId, context.Ctx);

        context.OnComplete.DoneOperation(OperationId);
        return true;
    }

};

void TryGroupExportDrop(TOperationId opId, const TPath& path, const TTableInfo& table,
                        TTxState& tx, TProposeContext& context)
{
    const ui32 width = AppData()->SchemeShardConfig.GetMaxExportDropShardsPerPlan();
    if (!width || tx.Shards.size() <= width || opId.GetSubTxId() != FirstSubTxId ||
        !table.IsBackup || !table.GetSplitOpsInFlight().empty() || path.Base()->GetAliveChildren()) {
        return;
    }

    // Only the export state machine may request grouped cleanup. An internal
    // DROP of a backup table (or a matching directory name) is insufficient.
    auto& ss = *context.SS;
    const auto* ref = ss.TxIdToExport.FindPtr(opId.GetTxId());
    if (!ref) {
        return;
    }
    const auto* info = ss.Exports.FindPtr(ref->first);
    if (!info) {
        return;
    }
    const auto& exportInfo = **info;
    const ui32 index = ref->second;
    using EState = TExportInfo::EState;
    if (exportInfo.Kind != TExportInfo::EKind::S3 ||
        (exportInfo.State != EState::AutoDropping && exportInfo.State != EState::Dropping) ||
        exportInfo.ExportPathId != path.Base()->ParentPathId || index >= exportInfo.Items.size() ||
        path.Base()->Name != ToString(index)) {
        return;
    }
    const auto& item = exportInfo.Items[index];
    if (item.State != EState::Dropping || item.ParentIdx != Max<ui32>() ||
        item.SourcePathType != NKikimrSchemeOp::EPathTypeTable) {
        return;
    }

    // Reserve all transaction ids before contacting the first DataShard.
    // Avoid a dependency on allocator availability once DROP has started.
    constexpr size_t MaxGroups = 64;
    const size_t count = 1 + (tx.Shards.size() - 1) / width;
    if (count > MaxGroups) {
        return;
    }
    // A group reservation can leave too few ids for the next export
    // without crossing the low watermark used for single allocations.
    if (ss.CachedTxIds.size() < 2 * count) {
        ss.RequestCachedTxIds(context.Ctx);
    }
    if (count > ss.CachedTxIds.size()) {
        return;
    }

    auto plan = std::make_shared<NKikimrScheme::TExportDropPlan>();
    plan->SetShardsPerPlan(width);
    for (size_t i = 0; i < count; ++i) {
        plan->AddTxIds(ui64(ss.GetCachedTxId(context.Ctx)));
    }
    tx.ExportDropPlan = std::move(plan);
}

class TDropTable: public TSubOperation {
    virtual const char* Name() const override final { return "TDropTable"; }

    TTxState::ETxState AfterPropose = TTxState::Invalid;

    static TTxState::ETxState NextState() {
        return TTxState::DropParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState state) const override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::DropParts:
            return TTxState::Propose;
        case TTxState::Propose:
            return AfterPropose;
        case TTxState::WaitShadowPathPublication:
            return TTxState::DeletePathBarrier;
        case TTxState::DeletePathBarrier:
            return TTxState::ProposedWaitParts;
        case TTxState::ProposedWaitParts:
            return TTxState::ProposedDeleteParts;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::DropParts:
            return MakeHolder<TDropParts>(OperationId);
        case TTxState::Propose:
            return MakeHolder<TPropose>(OperationId, AfterPropose);
        case TTxState::WaitShadowPathPublication:
            return MakeHolder<TWaitRenamedPathPublication>(OperationId);
        case TTxState::DeletePathBarrier:
            return MakeHolder<TDeleteTableBarrier>(OperationId);
        case TTxState::ProposedWaitParts:
            return MakeHolder<TWaitDropParts>(OperationId);
        case TTxState::Done:
        case TTxState::ProposedDeleteParts:
            return MakeHolder<TProposedDeletePart>(OperationId);
        default:
            return nullptr;
        }
    }

public:
    using TSubOperation::TSubOperation;

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const auto& drop = Transaction.GetDrop();

        const TString& parentPathStr = Transaction.GetWorkingDir();
        const TString& name = drop.GetName();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", TStringBuilder() << parentPathStr << "/" << name},
            {"pathId", drop.GetId()},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        TPath path = ResolveDropTarget(Transaction, context.SS);

        {
            TPath::TChecker checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .NotDeleted()
                .IsTable()
                .NotUnderDeleting()
                .NotUnderOperation();

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                if (path.IsResolved() && path.Base()->IsTable() && (path.Base()->PlannedToDrop() || path.Base()->Dropped())) {
                    result->SetPathDropTxId(ui64(path.Base()->DropTxId));
                    result->SetPathId(path.Base()->PathId.LocalPathId);
                }
                return result;
            }
        }

        TPath parent = path.Parent();
        {
            TPath::TChecker checks = parent.Check();
            checks
                .NotEmpty()
                .IsResolved()
                .NotDeleted();

            if (checks) {
                if (parent.Base()->IsTableIndex()) {
                    checks
                        .IsTableIndex()
                        .IsInsideTableIndexPath();
                    // Not build index impl tables can be dropped only as part of drop index
                    // build index impl tables dropped multiple times during index construction
                    // Internal operations (e.g. rebuild index) are allowed to drop impl tables
                    if (!NTableIndex::IsBuildImplTable(name) && !Transaction.GetInternal()) {
                        checks
                            .IsUnderDeleting()
                            .IsUnderTheSameOperation(OperationId.GetTxId());
                    }
                } else {
                    checks
                        .IsLikeDirectory()
                        .IsCommonSensePath()
                        .NotUnderDeleting();
                }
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

        if (!context.SS->CheckLocks(path.Base()->PathId, Transaction, errStr)) {
            result->SetError(NKikimrScheme::StatusMultipleModifications, errStr);
            return result;
        }

        auto guard = context.DbGuard();
        context.MemChanges.GrabNewTxState(context.SS, OperationId);
        context.MemChanges.GrabPath(context.SS, path.Base()->PathId);
        context.MemChanges.GrabPath(context.SS, parent.Base()->PathId);

        context.DbChanges.PersistTxState(OperationId);
        context.DbChanges.PersistPath(path.Base()->PathId);
        context.DbChanges.PersistPath(parent.Base()->PathId);

        TTxState& txState = context.SS->CreateTx(OperationId, TTxState::TxDropTable, path.Base()->PathId);
        txState.MinStep = TStepId(1);
        txState.State = TTxState::DropParts;

        // Dirty hack: drop step must not be zero because 0 is treated as "hasn't been dropped"

        Y_ABORT_UNLESS(context.SS->Tables.contains(path.Base()->PathId));
        TTableInfo::TPtr table = context.SS->Tables.at(path.Base()->PathId);
        Y_ABORT_UNLESS(table->GetPartitions().size());
        for (const auto* shard : table->GetPartitions()) {
            auto shardIdx = shard->ShardIdx;
            context.MemChanges.GrabShard(context.SS, shardIdx);
            context.DbChanges.PersistShard(shardIdx);

            Y_VERIFY_S(context.SS->ShardInfos.contains(shardIdx), "Unknown shardIdx " << shardIdx);
            txState.Shards.emplace_back(shardIdx, context.SS->ShardInfos[shardIdx].TabletType, TTxState::DropParts);

            context.SS->ShardInfos[shardIdx].CurrentTxId = OperationId.GetTxId();
        }

        if (Transaction.GetInternal()) {
            TryGroupExportDrop(OperationId, path, *table, txState, context);
        }

        path.Base()->PathState = TPathElement::EPathState::EPathStateDrop;
        path.Base()->DropTxId = OperationId.GetTxId();
        path.Base()->LastTxId = OperationId.GetTxId();

        IncParentDirAlterVersionWithRepublishSafeWithUndo(OperationId, path, context.SS, context.OnComplete);

        for (auto splitTx: table->GetSplitOpsInFlight()) {
            context.OnComplete.Dependence(splitTx.GetTxId(), OperationId.GetTxId());
        }

        context.OnComplete.ActivateTx(OperationId);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, "");
        // The commit size limit is checked after PersistTxState. The database
        // rollback restores the fence, but the routing map is in memory.
        if (const auto* tx = context.SS->FindTx(OperationId); tx && tx->ExportDropPlan) {
            context.SS->UnregisterExportDrop(*tx);
        }
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        AbortUnsafeDropOperation(OperationId, forceDropTxId, context);
    }
};

}

namespace NKikimr::NSchemeShard {

ISubOperation::TPtr CreateDropTable(TOperationId id, const TTxTransaction& tx) {
    return MakeSubOperation<TDropTable>(id, tx);
}

ISubOperation::TPtr CreateDropTable(TOperationId id, TTxState::ETxState state) {
    Y_ABORT_UNLESS(state != TTxState::Invalid);
    return MakeSubOperation<TDropTable>(id, state);
}

bool CreateDropTable(TOperationId id, const TTxTransaction& tx, TOperationContext& context, TVector<ISubOperation::TPtr>& result) {
    Y_UNUSED(context);
    Y_ABORT_UNLESS(tx.GetOperationType() == NKikimrSchemeOp::EOperationType::ESchemeOpDropTable);

    result.push_back(CreateDropTable(NextPartId(id, result), tx));
    return true;
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
