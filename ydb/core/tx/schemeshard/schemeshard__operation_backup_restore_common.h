#pragma once
#include "schemeshard__operation_common.h"
#include "schemeshard__operation_part.h"
#include "schemeshard_billing_helpers.h"
#include "schemeshard_impl.h"
#include "schemeshard_types.h"

#include <ydb/core/base/subdomain.h>
#include <ydb/core/metering/metering.h>
#include <ydb/core/mind/hive/hive.h>

#include <util/generic/utility.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

template <typename TKind>
class TConfigurePart: public TSubOperationState {
    const TTxState::ETxType TxType;
    const TOperationId OperationId;

    virtual const char* Name() const override final { return "TConfigurePart"; }

    static TVirtualTimestamp GetSnapshotTime(const TSchemeShard* ss, const TPathId& pathId) {
        Y_ABORT_UNLESS(ss->PathsById.contains(pathId));
        TPathElement::TPtr path = ss->PathsById.at(pathId);
        return TVirtualTimestamp(path->StepCreated, path->CreateTxId);
    }

public:
    TConfigurePart(TTxState::ETxType type, TOperationId id)
        : TxType(type)
        , OperationId(id)
    {
        IgnoreMessages({});
    }

    bool HandleReply(TEvDataShard::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

        return NTableState::CollectProposeTransactionResults(OperationId, ev, context);
    }

    bool HandleReply(TEvColumnShard::TEvProposeTransactionResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_DEBUG_CTX(context.Ctx, "",
            {"message", ev->Get()->Record.ShortDebugString()},
        );

        return NTableState::CollectProposeTransactionResults(OperationId, ev, context);
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_DEBUG_CTX(context.Ctx, "");

        TTxState* txState = context.SS->TxInFlight.FindPtr(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TxType);
        Y_ABORT_UNLESS(txState->State == TTxState::ConfigureParts);

        // For column tables, backup propose is async (export actor must finish
        // before columnshard replies). Handle cancel here to avoid waiting for
        // that reply which may never come while export is blocked.
        const TPath path = TPath::Init(txState->TargetPathId, context.SS);
        if (txState->Cancel && path->IsColumnTable()) {
            NIceDb::TNiceDb db(context.GetDB());
            context.SS->ChangeTxState(db, OperationId, TTxState::Aborting);
            return true;
        }

        txState->ClearShardsInProgress();
        if constexpr (TKind::NeedSnapshotTime()) {
            TKind::ProposeTx(OperationId, *txState, context, GetSnapshotTime(context.SS, txState->TargetPathId));
        } else {
            TKind::ProposeTx(OperationId, *txState, context);
        }
        txState->UpdateShardsInProgress(TTxState::ConfigureParts);

        return false;
    }
};

template <typename TKind>
class TProposedWaitParts: public TSubOperationState {
    virtual const char* Name() const override { return "TProposedWaitParts"; }

protected:
    const TTxState::ETxType TxType;
    const TOperationId OperationId;

public:
    TProposedWaitParts(TTxState::ETxType type, TOperationId id)
        : TxType(type)
        , OperationId(id)
    {
        IgnoreMessages({ TEvHive::TEvCreateTabletReply::EventType
            , TEvDataShard::TEvProposeTransactionResult::EventType
            , TEvColumnShard::TEvProposeTransactionResult::EventType
            , TEvPrivate::TEvOperationPlan::EventType }
        );
    }

    static void Bill(TOperationId operationId, const TPathId& pathId, const TShardIdx& shardIdx, ui64 ru, TOperationContext& context) {
        const auto path = TPath::Init(pathId, context.SS);
        const auto pathIdForDomainId = path.GetPathIdForDomain();
        const auto domainPath = TPath::Init(pathIdForDomainId, context.SS);

        auto unableToMakeABill = [&](const TStringBuf reason) {
            YDB_LOG_INFO_CTX(context.Ctx, "Unable to make a bill",
                {"kind", TKind::Name()},
                {"opId", operationId},
                {"reason", reason},
                {"subdomainPath", domainPath.PathString()},
                {"subdomainPathId", pathIdForDomainId},
                {"isRootSchemeshard", context.SS->IsDomainSchemeShard},
                {"rootSubdomainId", context.SS->ParentDomainId},
                {"resourceSubdomainPathId", domainPath.DomainInfo()->GetResourcesDomainId()},
            );
        };

        if (!context.SS->IsServerlessDomain(domainPath)) {
            return unableToMakeABill("domain is not a serverless db");
        }

        const auto& attrs = domainPath.Base()->UserAttrs->Attrs;
        if (!attrs.contains("cloud_id")) {
            return unableToMakeABill("cloud_id not found in user attributes");
        }

        if (!attrs.contains("folder_id")) {
            return unableToMakeABill("folder_id not found in user attributes");
        }

        if (!attrs.contains("database_id")) {
            return unableToMakeABill("database_id not found in user attributes");
        }

        if (!TKind::NeedToBill(pathId, context)) {
            return unableToMakeABill("does not need to bill");
        }

        const auto now = context.Ctx.Now();
        const TString id = TStringBuilder() << operationId.GetTxId()
            << "-" << pathId.OwnerId << "-" << pathId.LocalPathId
            << "-" << shardIdx.GetOwnerId() << "-" << shardIdx.GetLocalId();

        const TString billRecord = TBillRecord()
            .Id(id)
            .CloudId(attrs.at("cloud_id"))
            .FolderId(attrs.at("folder_id"))
            .ResourceId(attrs.at("database_id"))
            .SourceWt(now)
            .Usage(TBillRecord::RequestUnits(Max(ui64(1), ru), now))
            .ToString();

        YDB_LOG_NOTICE_CTX(context.Ctx, "Make a bill",
            {"kind", TKind::Name()},
            {"opId", operationId},
            {"subdomainPath", domainPath.PathString()},
            {"subdomainPathId", pathIdForDomainId},
            {"record", billRecord},
        );

        context.OnComplete.Send(NMetering::MakeMeteringServiceID(),
            new NMetering::TEvMetering::TEvWriteMeteringJson(std::move(billRecord)));
    }

private:
    static void ValidateShardDigest(
        TTxState::TShardStatus& status,
        TStringBuf algorithm,
        bool validateRowCount)
    {
        if (status.DataDigest.empty()) {
            status.Success = false;
            status.Error = "shard did not provide a table digest";
            return;
        }

        try {
            status.GetValidatedDataDigest(algorithm, validateRowCount);
        } catch (const std::exception& e) {
            status.Success = false;
            status.Error = e.what();
        }
    }

public:
    static void CollectStats(TOperationId operationId, const TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) {
        const auto& evRecord = ev->Get()->Record;

        if (!evRecord.HasOpResult() || !evRecord.GetOpResult().HasSuccess()) {
            return;
        }

        Y_ABORT_UNLESS(context.SS->FindTx(operationId));
        TTxState& txState = *context.SS->FindTx(operationId);

        auto tabletId = TTabletId(evRecord.GetOrigin());
        auto shardIdx = context.SS->MustGetShardIdx(tabletId);
        Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shardIdx));

        const auto* notification = txState.SchemeChangeNotificationReceived.FindPtr(shardIdx);
        if (!notification || notification->second != evRecord.GetGeneration()) {
            return;
        }

        NIceDb::TNiceDb db(context.GetDB());
        const auto& result = evRecord.GetOpResult();

        auto [status, inserted] = txState.ShardStatuses.try_emplace(shardIdx);
        if (inserted) {
            auto& shardStatus = status->second;
            shardStatus.Success = result.GetSuccess();
            shardStatus.Error = result.GetExplain();
            shardStatus.BytesProcessed = result.GetBytesProcessed();
            shardStatus.RowsProcessed = result.GetRowsProcessed();

            if (shardStatus.Success) {
                shardStatus.DataDigest = result.GetDataDigest();
                if (const auto algorithm =
                        TKind::GetExpectedDigestAlgorithm(operationId, txState, context.SS))
                {
                    ValidateShardDigest(
                        shardStatus, *algorithm, txState.TxType == TTxState::TxRestore);
                }
            }
            context.SS->PersistTxShardStatus(db, operationId, shardIdx, shardStatus);

            const ui64 ru = TKind::RequestUnits(shardStatus.BytesProcessed, shardStatus.RowsProcessed);
            Bill(operationId, txState.TargetPathId, shardIdx, ru, context);
        }

        // TODO(ilnaz): backward compatibility, remove it
        if (result.GetSuccess()) {
            if (result.HasBytesProcessed()) {
                txState.DataTotalSize += result.GetBytesProcessed();

                db.Table<Schema::TxInFlightV2>().Key(operationId.GetTxId(), operationId.GetSubTxId()).Update(
                            NIceDb::TUpdate<Schema::TxInFlightV2::DataTotalSize>(txState.DataTotalSize));
            }
        } else {
            if (result.HasExplain()) {
                TString explain = result.GetExplain();

                if (context.SS->IsLocalId(shardIdx)) {
                    db.Table<Schema::ShardBackupStatus>().Key(operationId.GetTxId(), shardIdx.GetLocalId()).Update(
                        NIceDb::TUpdate<Schema::ShardBackupStatus::Explain>(explain));
                } else {
                    db.Table<Schema::MigratedShardBackupStatus>().Key(operationId.GetTxId(), shardIdx.GetOwnerId(), shardIdx.GetLocalId()).Update(
                        NIceDb::TUpdate<Schema::MigratedShardBackupStatus::Explain>(explain));
                }
            }
        }
    }

    static void CollectStats(TOperationId operationId, const TEvColumnShard::TEvNotifyTxCompletionResult::TPtr& ev, TOperationContext& context) {
        const auto& evRecord = ev->Get()->Record;
        if (!evRecord.HasOpResult() || !evRecord.GetOpResult().HasSuccess()) {
            return;
        }
        Y_ABORT_UNLESS(context.SS->FindTx(operationId));
        TTxState& txState = *context.SS->FindTx(operationId);

        auto tabletId = TTabletId(evRecord.GetOrigin());
        auto shardIdx = context.SS->MustGetShardIdx(tabletId);
        Y_ABORT_UNLESS(context.SS->ShardInfos.contains(shardIdx));

        if (!txState.SchemeChangeNotificationReceived.contains(shardIdx)) {
            return;
        }

        NIceDb::TNiceDb db(context.GetDB());

        if (!txState.ShardStatuses.contains(shardIdx)) {
            auto& shardStatus = txState.ShardStatuses[shardIdx];
            const auto& opResult = evRecord.GetOpResult();
            shardStatus.Success = opResult.GetSuccess();
            shardStatus.Error = opResult.GetExplain();
            shardStatus.BytesProcessed = opResult.GetBytesProcessed();
            shardStatus.RowsProcessed = opResult.GetRowsProcessed();
            context.SS->PersistTxShardStatus(db, operationId, shardIdx, shardStatus);

            const ui64 ru = TKind::RequestUnits(shardStatus.BytesProcessed, shardStatus.RowsProcessed);
            Bill(operationId, txState.TargetPathId, shardIdx, ru, context);
        }
    }

    bool HandleReply(TEvColumnShard::TEvNotifyTxCompletionResult::TPtr& ev, TOperationContext& context) override {
        const auto& evRecord = ev->Get()->Record;

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"message", evRecord.ShortDebugString()},
        );

        bool allnotificationsReceived = NTableState::CollectSchemaChanged(OperationId, ev, context);
        CollectStats(OperationId, ev, context);

        if (!allnotificationsReceived) {
            return false;
        }

        Y_ABORT_UNLESS(context.SS->FindTx(OperationId));
        TTxState& txState = *context.SS->FindTx(OperationId);

        if (!txState.ReadyForNotifications) {
            return false;
        }

        TKind::Finish(OperationId, txState, context);
        return true;
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        const auto& evRecord = ev->Get()->Record;

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"message", evRecord.ShortDebugString()},
        );

        bool allnotificationsReceived = NTableState::CollectSchemaChanged(OperationId, ev, context);
        CollectStats(OperationId, ev, context);

        if (!allnotificationsReceived) {
            return false;
        }

        Y_ABORT_UNLESS(context.SS->FindTx(OperationId));
        TTxState& txState = *context.SS->FindTx(OperationId);

        if (!txState.ReadyForNotifications) {
            return false;
        }

        TKind::Finish(OperationId, txState, context);
        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);

        NIceDb::TNiceDb db(context.GetDB());

        txState->ClearShardsInProgress();
        for (TTxState::TShardOperation& shard : txState->Shards) {
            if (shard.Operation < TTxState::ProposedWaitParts) {
                shard.Operation = TTxState::ProposedWaitParts;
                context.SS->PersistUpdateTxShard(db, OperationId, shard.Idx, shard.Operation);
            }

            // Subscribe
            if (shard.TabletType == TTabletTypes::ColumnShard) {
                auto event = std::make_unique<TEvColumnShard::TEvNotifyTxCompletion>(ui64(OperationId.GetTxId()));
                TTabletId tablet = context.SS->ShardInfos.at(shard.Idx).TabletID;
                context.OnComplete.BindMsgToPipe(OperationId, tablet, shard.Idx, event.release());
            }
            context.OnComplete.RouteByTablet(OperationId, context.SS->ShardInfos.at(shard.Idx).TabletID);
        }
        txState->UpdateShardsInProgress(TTxState::ProposedWaitParts);

        if (txState->Cancel) {
            context.SS->ChangeTxState(db, OperationId, TTxState::Aborting);
            return true;
        }

        // Move all notifications that were already received
        // NOTE: SchemeChangeNotification is sent form DS or NotifyTxCompletionResult is sent from CS after it has got PlanStep from coordinator and the schema tx has completed
        // At that moment the SS might not have received PlanStep from coordinator yet (this message might be still on its way to SS)
        // So we are going to accumulate SchemeChangeNotification or NotifyTxCompletionResult that are received before this Tx switches to WaitParts state
        txState->AcceptPendingSchemeNotification();

        // Got notifications from all datashards?
        if (txState->ShardsInProgress.empty()) {
            NTableState::AckAllSchemaChanges(OperationId, *txState, context);
            context.SS->ChangeTxState(db, OperationId, TTxState::Done);
            TKind::Finish(OperationId, *txState, context);
            return true;
        }

        return false;
    }
};

template <typename TKind, typename TEvCancel>
class TAborting: public TProposedWaitParts<TKind> {
    using TProposedWaitParts<TKind>::OperationId;
    using TProposedWaitParts<TKind>::TxType;

    virtual const char* Name() const override final { return "TAborting"; }

public:
    TAborting(TTxState::ETxType type, TOperationId id)
        : TProposedWaitParts<TKind>(type, id)
    {
        this->IgnoreMessages({ TEvHive::TEvCreateTabletReply::EventType
            , TEvDataShard::TEvProposeTransactionResult::EventType
            , TEvColumnShard::TEvProposeTransactionResult::EventType
            , TEvPrivate::TEvOperationPlan::EventType }
        );
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_DEBUG_CTX(context.Ctx, "");

        TTxState* txState = context.SS->TxInFlight.FindPtr(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TxType);
        Y_ABORT_UNLESS(txState->State == TTxState::Aborting);

        txState->ClearShardsInProgress();

        NIceDb::TNiceDb db(context.GetDB());

        for (TTxState::TShardOperation& shard : txState->Shards) {
            if (shard.Operation < TTxState::ProposedWaitParts) {
                shard.Operation = TTxState::ProposedWaitParts;
                context.SS->PersistUpdateTxShard(
                    db, OperationId, shard.Idx, shard.Operation);
            }
        }

        for (ui32 i = 0; i < txState->Shards.size(); ++i) {
            auto idx = txState->Shards[i].Idx;
            auto datashardId = context.SS->ShardInfos[idx].TabletID;

            YDB_LOG_DEBUG_CTX(context.Ctx, "Abort",
                {"datashard", datashardId},
            );

            auto event = MakeHolder<TEvCancel>(ui64(OperationId.GetTxId()), txState->TargetPathId.LocalPathId);
            context.OnComplete.BindMsgToPipe(OperationId, datashardId, idx, event.Release());
        }

        txState->UpdateShardsInProgress(TTxState::ProposedWaitParts);

        txState->AcceptPendingSchemeNotification();

        // Got notifications from all datashards?
        if (txState->ShardsInProgress.empty()) {
            NTableState::AckAllSchemaChanges(OperationId, *txState, context);
            context.SS->ChangeTxState(db, OperationId, TTxState::Done);
            TKind::Finish(OperationId, *txState, context);
            return true;
        }

        return false;
    }
};

template <typename TKind>
class TPropose: public TSubOperationState {
    const TTxState::ETxType TxType;
    const TOperationId OperationId;

    virtual const char* Name() const override final { return "TPropose"; }

public:
    TPropose(TTxState::ETxType type, TOperationId id)
        : TxType(type)
        , OperationId(id)
    {
        IgnoreMessages({ TEvDataShard::TEvProposeTransactionResult::EventType
            , TEvColumnShard::TEvProposeTransactionResult::EventType }
        );
    }

    bool HandleReply(TEvDataShard::TEvSchemaChanged::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        TProposedWaitParts<TKind>::CollectStats(OperationId, ev, context);
        return false;
    }

    // ColumnShard can report completion before this schemeshard has applied the plan step.
    bool HandleReply(TEvColumnShard::TEvNotifyTxCompletionResult::TPtr& ev, TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        NTableState::CollectSchemaChanged(OperationId, ev, context);
        TProposedWaitParts<TKind>::CollectStats(OperationId, ev, context);
        return false;
    }

    bool HandleReply(TEvPrivate::TEvOperationPlan::TPtr& ev, TOperationContext& context) override {
        auto step = TStepId(ev->Get()->StepId);

        YDB_LOG_INFO_CTX(context.Ctx, "",
            {"step", step},
        );

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TxType);

        TPathId pathId = txState->TargetPathId;
        TPathElement::TPtr path = context.SS->PathsById.at(pathId);

        TKind::PersistDone(pathId, context);

        context.SS->ClearDescribePathCaches(path);
        context.OnComplete.PublishToSchemeBoard(OperationId, pathId);

        NIceDb::TNiceDb db(context.GetDB());
        context.SS->ChangeTxState(db, OperationId, TTxState::ProposedWaitParts);

        return true;
    }

    bool ProgressState(TOperationContext& context) override {
        YDB_LOG_INFO_CTX(context.Ctx, "");

        TTxState* txState = context.SS->FindTx(OperationId);
        Y_ABORT_UNLESS(txState);
        Y_ABORT_UNLESS(txState->TxType == TxType);

        TSet<TTabletId> shardSet;
        for (const auto& shard : txState->Shards) {
            auto idx = shard.Idx;
            auto tablet = context.SS->ShardInfos.at(idx).TabletID;
            shardSet.insert(tablet);
        }

        context.OnComplete.ProposeToCoordinator(OperationId, txState->TargetPathId, txState->MinStep, shardSet);
        return false;
    }
};

template <typename TKind, typename TEvCancel>
class TBackupRestoreOperationBase: public TSubOperation {
    const TTxState::ETxType TxType;
    const TPathElement::EPathState Lock;

    virtual const char* Name() const override final { return TKind::Name(); }

    static TTxState::ETxState NextState() {
        return TTxState::CreateParts;
    }

    TTxState::ETxState NextState(TTxState::ETxState) const override {
        Y_ABORT("unreachable");
    }

    TTxState::ETxState NextState(TTxState::ETxState state, TOperationContext& context) const {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return TTxState::ConfigureParts;
        case TTxState::ConfigureParts: {
            const TTxState* txState = context.SS->FindTx(OperationId);
            Y_ABORT_UNLESS(txState);
            Y_ABORT_UNLESS(txState->TxType == TxType);

            const TPath path = TPath::Init(txState->TargetPathId, context.SS);
            if (txState->Cancel && path->IsColumnTable()) {
                if (txState->State == TTxState::Propose) {
                    return TTxState::Propose;
                }

                Y_ABORT_UNLESS(txState->State == TTxState::Aborting);
                return TTxState::Aborting;
            }
            return TTxState::Propose;
        }
        case TTxState::Propose:
            return TTxState::ProposedWaitParts;
        case TTxState::ProposedWaitParts: {
            TTxState* txState = context.SS->FindTx(OperationId);
            Y_ABORT_UNLESS(txState);
            Y_ABORT_UNLESS(txState->TxType == TxType);

            if (txState->Cancel) {
                if (txState->State == TTxState::Done) {
                    return TTxState::Done;
                }

                Y_ABORT_UNLESS(txState->State == TTxState::Aborting);
                return TTxState::Aborting;
            }
            return TTxState::Done;
        }
        case TTxState::Aborting:
            return TTxState::Done;
        default:
            return TTxState::Invalid;
        }
    }

    TSubOperationState::TPtr SelectStateFunc(TTxState::ETxState state) override {
        switch (state) {
        case TTxState::Waiting:
        case TTxState::CreateParts:
            return MakeHolder<TCreateParts>(OperationId);
        case TTxState::ConfigureParts:
            return MakeHolder<TConfigurePart<TKind>>(TxType, OperationId);
        case TTxState::Propose:
            return MakeHolder<TPropose<TKind>>(TxType, OperationId);
        case TTxState::ProposedWaitParts:
            return MakeHolder<TProposedWaitParts<TKind>>(TxType, OperationId);
        case TTxState::Aborting:
            return MakeHolder<TAborting<TKind, TEvCancel>>(TxType, OperationId);
        case TTxState::Done:
            return MakeHolder<TDone>(OperationId);
        default:
            return nullptr;
        }
    }

    void StateDone(TOperationContext& context) override {
        auto state = NextState(GetState(), context);
        SetState(state);

        if (state != TTxState::Invalid) {
            context.OnComplete.ActivateTx(OperationId);
        }
    }

public:
    TBackupRestoreOperationBase(
            TTxState::ETxType type, TPathElement::EPathState lock,
            TOperationId id, const TTxTransaction& tx)
        : TSubOperation(id, tx)
        , TxType(type)
        , Lock(lock)
    {
    }

    TBackupRestoreOperationBase(
            TTxState::ETxType type, TPathElement::EPathState lock,
            TOperationId id, TTxState::ETxState state)
        : TSubOperation(id, state)
        , TxType(type)
        , Lock(lock)
    {
        SetState(state);
    }

    void PrepareChanges(TPathElement::TPtr path, TProposeContext& context) {
        // A backup task with a full schema can exceed the commit redo limit.
        // Save the proposal's memory changes so it can be rejected safely.
        if (TxType == TTxState::TxBackup) {
            context.MemChanges.GrabPath(context.SS, path->PathId);
            context.MemChanges.GrabNewTxState(context.SS, OperationId);
        }

        if (path->IsColumnTable()) {
            PrepareColumnTableChanges(path, context);
        } else {
            PrepareTableChanges(path, context);
        }
    }

    void PersistProposal(const TPathId& pathId, TProposeContext& context) {
        if (TxType == TTxState::TxBackup) {
            context.DbChanges.PersistTxState(OperationId);
        } else {
            NIceDb::TNiceDb db(context.GetDB());
            context.SS->PersistTxState(db, OperationId);
        }

        TKind::PersistTask(pathId, Transaction, context);
    }

    void PrepareColumnTableChanges(TPathElement::TPtr path, TProposeContext& context) {
        Y_ABORT_UNLESS(context.SS->ColumnTables.contains(path->PathId));
        auto table = context.SS->ColumnTables.at(path->PathId);

        path->LastTxId = OperationId.GetTxId();
        path->PathState = Lock;

        TTxState& txState = context.SS->CreateTx(OperationId, TxType, path->PathId);

        txState.Shards.reserve(table->GetOwnedColumnShardsVerified().size());
        for (const auto& shard : table->GetOwnedColumnShardsVerified()) {
            TShardIdx shardIdx = TShardIdx::BuildFromProto(shard).DetachResult();
            txState.Shards.emplace_back(shardIdx, ETabletType::ColumnShard, TTxState::ConfigureParts);
        }

        PersistProposal(path->PathId, context);

        txState.State = TTxState::CreateParts;
        context.OnComplete.ActivateTx(OperationId);
    }

    void PrepareTableChanges(TPathElement::TPtr path, TProposeContext& context) {
        Y_ABORT_UNLESS(context.SS->Tables.contains(path->PathId));
        const TTableInfo::TPtr& table = context.SS->Tables.at(path->PathId);

        path->LastTxId = OperationId.GetTxId();
        path->PathState = Lock;

        TTxState& txState = context.SS->CreateTx(OperationId, TxType, path->PathId);

        txState.Shards.reserve(table->GetPartitions().size());
        for (const auto* shard : table->GetPartitions()) {
            txState.Shards.emplace_back(shard->ShardIdx, ETabletType::DataShard, TTxState::ConfigureParts);
        }

        PersistProposal(path->PathId, context);

        for (auto splitTx: table->GetSplitOpsInFlight()) {
            context.OnComplete.Dependence(splitTx.GetTxId(), OperationId.GetTxId());
        }

        txState.State = TTxState::CreateParts;
        context.OnComplete.ActivateTx(OperationId);
    }

    bool CheckChecksumBackupProposal(
        const TPath& path,
        bool internal,
        TProposeResponse& result,
        TProposeContext& context)
    {
        const auto& backup = Transaction.GetBackup();
        if (!backup.GetComputeTableChecksum()) {
            return true;
        }
        if (!internal || !path->IsTable() || (!backup.HasS3Settings() && !backup.HasFSSettings())) {
            result.SetError(
                NKikimrScheme::StatusInvalidParameter,
                "Table checksum requires an internal row-table export to S3 or filesystem");
            return false;
        }
        const auto route = context.SS->TxIdToExport.find(OperationId.GetTxId());
        const auto exportInfo = route != context.SS->TxIdToExport.end()
            ? context.SS->Exports.Value(route->second.first, nullptr)
            : nullptr;
        if (exportInfo && exportInfo->IsWorking() && exportInfo->ShouldComputeTableChecksum(route->second.second)) {
            return true;
        }
        if (route != context.SS->TxIdToExport.end() && (!exportInfo || !exportInfo->IsCancelling())) {
            // Forget can start before the rejected proposal's reply arrives
            context.SS->TxIdToExport.erase(route);
        }
        result.SetError(NKikimrScheme::StatusPreconditionFailed, "Export is no longer transferring");
        return false;
    }

    THolder<TProposeResponse> Propose(const TString&, TProposeContext& context) override {
        const TTabletId ssId = context.SS->SelfTabletId();

        const TString& parentPath = Transaction.GetWorkingDir();
        const TString name = TKind::GetTableName(Transaction);
        const bool internal = Transaction.HasInternal() && Transaction.GetInternal();

        YDB_LOG_NOTICE_CTX(context.Ctx, "",
            {"path", JoinPath({parentPath, name})},
        );

        auto result = MakeHolder<TProposeResponse>(NKikimrScheme::StatusAccepted, ui64(OperationId.GetTxId()), ui64(ssId));

        if (!Transaction.HasWorkingDir()) {
            result->SetError(NKikimrScheme::StatusInvalidParameter,
                             "Malformed request: no working dir");
            return result;
        }

        if (!TKind::HasTask(Transaction)) {
            result->SetError(
                NKikimrScheme::StatusInvalidParameter,
                "Malformed request");
            return result;
        }

        if (name.empty()) {
            result->SetError(
                NKikimrScheme::StatusInvalidParameter,
                "No table name in task");
            return result;
        }

        TPath path = TPath::Resolve(parentPath, context.SS).Dive(name);
        const auto& backup = Transaction.GetBackup();
        if (internal && TxType == TTxState::TxBackup && backup.HasTableId() && path.IsResolved()
            && path->PathId.LocalPathId != TLocalPathId(backup.GetTableId())) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                << "Export table copy changed: " << path.PathString() << ", expected table id " << backup.GetTableId()
                << ", got " << path->PathId.LocalPathId);
            return result;
        }

        {
            TPath::TChecker checks = path.Check();
            checks
                .NotEmpty()
                .NotUnderDomainUpgrade()
                .IsAtLocalSchemeShard()
                .IsResolved()
                .Or(&TPath::TChecker::IsTable, &TPath::TChecker::IsColumnTable)
                .NotDeleted()
                .NotUnderOperation();

            if (checks && (!internal || !Transaction.HasRestore() || !path.IsImportingReplica())) {
                checks.NotAsyncReplicaTable();
            }

            if (!internal) {
                checks
                    .IsCommonSensePath() // forbid alter impl index tables
                    .CanBackupTable(); // forbid backup table with indexes
            }

            if (!checks) {
                result->SetError(checks.GetStatus(), checks.GetError());
                return result;
            }
        }

        if (TxType == TTxState::TxBackup && path->IsColumnTable() && !context.SS->ColumnTables.GetVerified(path.Base()->PathId)->IsStandalone()) {
            result->SetError(NKikimrScheme::StatusPreconditionFailed, "Backup requires a standalone column table");
            return result;
        }

        if (TxType == TTxState::TxBackup && !CheckChecksumBackupProposal(path, internal, *result, context)) {
            return result;
        }

        if (TxType == TTxState::TxBackup && context.SS->Tables.contains(path.Base()->PathId)) {
            TTableInfo::TPtr table = context.SS->Tables.at(path.Base()->PathId);
            for (const auto& [_, column] : table->Columns) {
                if (column.DefaultKind == ETableColumnDefaultKind::FromExpression && !column.IsDropped()) {
                    result->SetError(NKikimrScheme::StatusPreconditionFailed, TStringBuilder()
                        << "Cannot backup table with " << (column.IsGenerated() ? "generated" : "DEFAULT expression")
                        << " column '" << column.Name << "'");
                    return result;
                }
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

        PrepareChanges(path.Base(), context);

        SetState(NextState());
        return result;
    }

    void AbortPropose(TProposeContext&) override {
        Y_ABORT_UNLESS(TxType == TTxState::TxBackup, "no AbortPropose for restore");
    }

    void AbortUnsafe(TTxId forceDropTxId, TOperationContext& context) override {
        YDB_LOG_NOTICE_CTX(context.Ctx, TKind::Name() << " AbortUnsafe",
            {"opId", OperationId},
            {"forceDropId", forceDropTxId},
            {"schemeshard", context.SS->TabletID()},
        );

        context.OnComplete.DoneOperation(OperationId);
    }
};

}

#undef YDB_LOG_THIS_FILE_COMPONENT
