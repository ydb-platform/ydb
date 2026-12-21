#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#include <ydb/core/scheme/scheme_types_proto.h>
#include <ydb/core/tablet/tablet_exception.h>
#include <ydb/core/tablet_flat/flat_tier_predicate.h>

#include <google/protobuf/util/message_differencer.h>
#include <util/generic/algorithm.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TCheckSchemeTxUnit : public TExecutionUnit {
public:
    TCheckSchemeTxUnit(TDataShard &dataShard,
                       TPipeline &pipeline);
    ~TCheckSchemeTxUnit() override;

    bool IsReadyToExecute(TOperation::TPtr op) const override;
    EExecutionStatus Execute(TOperation::TPtr op,
                             TTransactionContext &txc,
                             const TActorContext &ctx) override;
    void Complete(TOperation::TPtr op,
                  const TActorContext &ctx) override;

private:
    enum class EBuildRetry {
        Proceed,
        Restart,
        Reject,
    };

    EBuildRetry CheckPreparedBuildRetry(ui64 txId, const NKikimrTxDataShard::TFlatSchemeTransaction& retry,
        TTransactionContext& txc);

    bool CheckSchemeTx(TActiveTransaction *activeTx);
    bool IsDatabaseFreezeUnfreeze(const NKikimrSchemeOp::TTableDescription& alter) const;
    bool CheckCreate(TActiveTransaction *activeTx);
    bool CheckDrop(TActiveTransaction *activeTx);
    bool CheckTablePolicies(TActiveTransaction* activeTx, const NTable::TScheme& scheme);
    bool CheckAlter(TActiveTransaction *activeTx);
    bool CheckBackup(TActiveTransaction *activeTx);
    bool CheckRestore(TActiveTransaction *activeTx);
    bool CheckCopy(TActiveTransaction *activeTx);
    bool CheckCreatePersistentSnapshot(TActiveTransaction *activeTx);
    bool CheckDropPersistentSnapshot(TActiveTransaction *activeTx);
    bool CheckInitiateBuildIndex(TActiveTransaction *activeTx);
    bool CheckPrepareIndexValidation(TActiveTransaction *activeTx);
    bool CheckFinalizeBuildIndex(TActiveTransaction *activeTx);
    bool CheckGeneratedBuildIdentity(TActiveTransaction *activeTx);
    bool CheckDropIndexNotice(TActiveTransaction *activeTx);
    bool CheckMoveTable(TActiveTransaction *activeTx);
    bool CheckMoveIndex(TActiveTransaction *activeTx);
    bool CheckCreateCdcStream(TActiveTransaction *activeTx);
    bool CheckAlterCdcStream(TActiveTransaction *activeTx);
    bool CheckDropCdcStream(TActiveTransaction *activeTx);
    bool CheckRotateCdcStream(TActiveTransaction *activeTx);
    bool CheckCreateIncrementalBackupSrc(TActiveTransaction *activeTx);
    bool CheckTruncate(TActiveTransaction *activeTx);

    bool CheckSchemaVersion(TActiveTransaction *activeTx, ui64 proposedSchemaVersion, ui64 currentSchemaVersion, ui64 expectedSchemaVersion);

    using TPipelineHasSmthFunc = std::function<bool(TPipeline* const)>;
    bool HasDuplicate(TActiveTransaction *activeTx, const TStringBuf kind, TPipelineHasSmthFunc checker);
    bool HasConflicts(TActiveTransaction *activeTx, const TStringBuf kind, const THashMap<TString, TPipelineHasSmthFunc>& checkers);

    template <typename T> bool HasPathId(TActiveTransaction *activeTx, const T &op, const TStringBuf kind);
    template <typename T> TPathId GetPathId(const T &op) const;
    template <typename T> bool CheckSchemaVersion(TActiveTransaction *activeTx, ui64 tableId, const T &op);
    template <typename T> bool CheckSchemaVersion(TActiveTransaction *activeTx, const T &op);
};

TCheckSchemeTxUnit::TCheckSchemeTxUnit(TDataShard &dataShard,
                                       TPipeline &pipeline)
    : TExecutionUnit(EExecutionUnitKind::CheckSchemeTx, true, dataShard, pipeline)
{
}

TCheckSchemeTxUnit::~TCheckSchemeTxUnit()
{
}

bool TCheckSchemeTxUnit::IsReadyToExecute(TOperation::TPtr) const
{
    return true;
}

bool TCheckSchemeTxUnit::IsDatabaseFreezeUnfreeze(const NKikimrSchemeOp::TTableDescription& alter) const {
    const auto pathId = alter.HasPathId() ? TPathId::FromProto(alter.GetPathId())
        : TPathId(DataShard.GetPathOwnerId(), alter.GetId_Deprecated());
    if (pathId.OwnerId != DataShard.GetPathOwnerId()) {
        return false;
    }
    const auto table = DataShard.FindUserTable(pathId);
    if (!table) {
        return false;
    }
    NKikimrSchemeOp::TTableDescription current;
    table->GetSchema(current);
    auto delta = alter;
    delta.ClearName();
    delta.ClearId_Deprecated();
    delta.ClearPathId();
    delta.ClearPath();
    delta.ClearTableSchemaVersion();
    delta.MutablePartitionConfig()->ClearFreezeState();
    current.MutablePartitionConfig()->ClearFreezeState();

    // SchemeShard repeats the full partition config, while DataShard expands
    // default family settings. Only FreezeState may change during this unfreeze.
    if (delta.GetPartitionConfig().ByteSizeLong()) {
        google::protobuf::util::MessageDifferencer configDiff;
        configDiff.set_message_field_comparison(google::protobuf::util::MessageDifferencer::EQUIVALENT);
        const auto* config = delta.GetPartitionConfig().GetDescriptor();
        configDiff.TreatAsSet(config->FindFieldByName("ColumnFamilies"));
        configDiff.TreatAsSet(config->FindFieldByName("StorageRooms"));
        if (!configDiff.Compare(delta.GetPartitionConfig(), current.GetPartitionConfig())) {
            return false;
        }
    }
    delta.ClearPartitionConfig();
    const auto* reflection = delta.GetReflection();
    if (!reflection->GetUnknownFields(delta).empty()) {
        return false;
    }
    std::vector<const google::protobuf::FieldDescriptor*> fields;
    reflection->ListFields(delta, &fields);
    for (const auto* field : fields) {
        if (!field->is_repeated() && !reflection->HasField(current, field)) {
            return false;
        }
    }
    google::protobuf::util::MessageDifferencer diff;
    return diff.CompareWithFields(delta, current, fields, fields);
}

TCheckSchemeTxUnit::EBuildRetry TCheckSchemeTxUnit::CheckPreparedBuildRetry(
    ui64 txId, const NKikimrTxDataShard::TFlatSchemeTransaction& retry, TTransactionContext& txc) {
    using TTxDetails = TDataShard::Schema::TxDetails;
    NIceDb::TNiceDb db(txc.DB);
    auto row = db.Table<TTxDetails>().Key(txId, DataShard.TabletID()).Select<TTxDetails::Body>();
    if (!row.IsReady()) {
        return EBuildRetry::Restart;
    }

    Y_ENSURE(!row.EndOfSet(), "Cannot find details for tx " << txId);
    NKikimrTxDataShard::TFlatSchemeTransaction prepared;
    Y_ENSURE(prepared.ParseFromString(row.GetValue<TTxDetails::Body>()), "Invalid build details for tx " << txId);

    using google::protobuf::util::MessageDifferencer;
    if (retry.HasInitiateBuildIndex()) {
        Y_ENSURE(prepared.HasInitiateBuildIndex());
        const auto& original = prepared.GetInitiateBuildIndex();
        const auto& updated = retry.GetInitiateBuildIndex();
        if (original.HasBuildColumnId() || updated.HasBuildColumnId()
                || original.HasBuildIndexId() || updated.HasBuildIndexId()) {
            return MessageDifferencer::Equals(original, updated) ? EBuildRetry::Proceed : EBuildRetry::Reject;
        }
    } else {
        Y_ENSURE(prepared.HasFinalizeBuildIndex() && retry.HasFinalizeBuildIndex());
        const auto& original = prepared.GetFinalizeBuildIndex();
        const auto& updated = retry.GetFinalizeBuildIndex();
        if (original.HasBuildColumnId() || updated.HasBuildColumnId() || updated.GetOutcome().HasApplyColumn()) {
            return MessageDifferencer::Equals(original, updated) ? EBuildRetry::Proceed : EBuildRetry::Reject;
        }
    }

    return EBuildRetry::Proceed;
}

EExecutionStatus TCheckSchemeTxUnit::Execute(TOperation::TPtr op,
                                             TTransactionContext &txc,
                                             const TActorContext &ctx)
{
    Y_ENSURE(op->IsSchemeTx());
    Y_ENSURE(!op->IsAborted());

    Pipeline.RemoveWaitingSchemeOp(op);

    TActiveTransaction *activeTx = dynamic_cast<TActiveTransaction*>(op.Get());
    Y_ENSURE(activeTx, "cannot cast operation of kind " << op->GetKind());
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();
    bool unfreezeTx = false;
    if (tx.HasAlterTable() && tx.GetAlterTable().HasPartitionConfig() &&
            tx.GetAlterTable().GetPartitionConfig().HasFreezeState())
    {
        auto cmd = tx.GetAlterTable().GetPartitionConfig().GetFreezeState();
        unfreezeTx = cmd == NKikimrSchemeOp::EFreezeState::Unfreeze;
    }

    // Check state is proper for scheme transactions.
    const bool finishCdcScan = tx.HasAlterCdcStreamNotice()
        && tx.GetAlterCdcStreamNotice().GetStreamDescription().GetState() == NKikimrSchemeOp::ECdcStreamStateReady;
    // Finalization changes CDC metadata only. Its retries must also work after
    // DRAIN_CDC, when the shard is ready but SchemeShard may still await its ACK.
    const bool databaseFreezeUnfreeze = DataShard.IsDatabaseFrozen() && unfreezeTx
        && IsDatabaseFreezeUnfreeze(tx.GetAlterTable());
    if (!DataShard.IsStateActive() || (DataShard.IsStateFrozen() && !unfreezeTx)
        || (DataShard.IsDatabaseFrozen() && !finishCdcScan && !databaseFreezeUnfreeze))
    {
        TString error = TStringBuilder()
            << "Wrong shard state for scheme transaction at tablet "
            << DataShard.TabletID() << " state: " << DataShard.GetState() << " txId: "
            << op->GetTxId() << " ssId: " << activeTx->GetSchemeShardId();

        BuildResult(op)->SetProcessError(NKikimrTxDataShard::TError::WRONG_SHARD_STATE,
                                         error);
        op->Abort(EExecutionUnitKind::FinishPropose);

        YDB_LOG_NOTICE_CTX(ctx, "TCheckSchemeTxUnit::Execute: wrong shard state for scheme transaction",
            {"errorMessage", error});

        return EExecutionStatus::Executed;
    }

    TSchemeOpSeqNo seqNo(tx.GetSeqNo());
    TSchemeOpSeqNo lastSeqNo = DataShard.GetLastSchemeOpSeqNo();

    // Check if scheme tx is outdated.
    if (lastSeqNo > seqNo) {
        TString error = TStringBuilder()
                << "Ignoring outdated schema Tx proposal at tablet "
                << DataShard.TabletID() << " txId " << op->GetTxId()
                << " ssId " << activeTx->GetSchemeShardId()
                << " seqNo " << seqNo.Generation << ":" << seqNo.Round
                << " lastSeqNo " << lastSeqNo.Generation << ":"
                << lastSeqNo.Round;

        YDB_LOG_INFO_CTX(ctx, "TCheckSchemeTxUnit::Execute: ignoring outdated schema tx proposal",
            {"errorMessage", error});

        BuildResult(op)->SetProcessError(NKikimrTxDataShard::TError::SCHEME_CHANGED, error);
        op->Abort(EExecutionUnitKind::FinishPropose);

        return EExecutionStatus::Executed;
    }

    YDB_LOG_DEBUG_CTX(ctx, "TCheckSchemeTxUnit::Execute: propose scheme transaction",
        {"tabletId", DataShard.TabletID()},
        {"txId", op->GetTxId()},
        {"schemeShardId", activeTx->GetSchemeShardId()},
        {"generation", seqNo.Generation},
        {"round", seqNo.Round});

    const auto existingOp = Pipeline.FindOp(op->GetTxId());
    const TSchemaOperation* schemaOp = nullptr;
    if (existingOp && existingOp->IsSchemeTx()) {
        // The prepared operation may have been restored without its body.
        schemaOp = Pipeline.FindSchemaTx(op->GetTxId());
        Y_ENSURE(schemaOp, "Unexpected failure to find schema tx " << op->GetTxId());
    }

    if (!schemaOp && !CheckGeneratedBuildIdentity(activeTx)) {
        op->Abort(EExecutionUnitKind::FinishPropose);
        return EExecutionStatus::Executed;
    }

    if (schemaOp && activeTx->GetSchemeTxType() != schemaOp->Type) {
        BuildResult(op)->SetProcessError(NKikimrTxDataShard::TError::BAD_ARGUMENT,
            TStringBuilder()
                << "Existing transaction "
                << activeTx->GetTxId()
                << " has a mismatching schema transaction type "
                << ui32(schemaOp->Type)
                << " expected "
                << ui32(activeTx->GetSchemeTxType()));
        op->Abort(EExecutionUnitKind::FinishPropose);
        return EExecutionStatus::ExecutedNoMoreRestarts;
    }

    if (schemaOp && !existingOp->GetStep() && (tx.HasInitiateBuildIndex() || tx.HasFinalizeBuildIndex())) {
        // Check the persisted body before advancing the sequence number or replacing it.
        switch (CheckPreparedBuildRetry(op->GetTxId(), tx, txc)) {
            case EBuildRetry::Proceed:
                break;
            case EBuildRetry::Restart:
                return EExecutionStatus::Restart;
            case EBuildRetry::Reject:
                BuildResult(op)->SetProcessError(NKikimrTxDataShard::TError::SCHEME_CHANGED,
                    "Retry changed the prepared generated column build");
                op->Abort(EExecutionUnitKind::FinishPropose);
                return EExecutionStatus::Executed;
        }
    }

    // Preserve new seqno to correctly filter out tx duplicates.
    DataShard.UpdateLastSchemeOpSeqNo(seqNo, txc);

    if (seqNo > lastSeqNo) {
        // Activate older scheme ops, they are expected to fail seqno check
        Pipeline.ActivateWaitingSchemeOps(ctx);
    }

    if (schemaOp) {
        // Store the most recent tx body
        if (Y_LIKELY(!existingOp->GetStep())) {
            if (!CheckTablePolicies(activeTx, txc.DB.GetScheme())) {
                op->Abort(EExecutionUnitKind::FinishPropose);
                return EExecutionStatus::ExecutedNoMoreRestarts;
            }

            // 1. If transaction has not yet been planned, then tx details are
            //    currently cleared and would be loaded as soon as transaction
            //    is planned and ready to execute. We need to store the updated
            //    SeqNo, since schemeshard may restart multiple times before
            //    planning the transaction. We want to protect against the most
            //    recent echo that is possible.
            // 2. If transaction has already been planned, then we expect all
            //    duplicates with matching SeqNo to be perfect duplicates, as
            //    retries from earlier schemeshard generations are already
            //    rejected by SeqNo above. We don't want to update tx body
            //    in that case, assuming that race is not harmful.
            Pipeline.UpdateSchemeTxBody(activeTx->GetTxId(), activeTx->GetTxBody(), txc);
        }

        // Correctly fill matching MinStep and MaxStep (KIKIMR-9616)
        op->SetMinStep(schemaOp->MinStep);
        op->SetMaxStep(schemaOp->MaxStep);
        BuildResult(op)->SetPrepared(op->GetMinStep(), op->GetMaxStep(), op->GetReceivedAt());

        op->Abort(EExecutionUnitKind::FinishPropose);
        return EExecutionStatus::ExecutedNoMoreRestarts;
    }

    // Check scheme tx content.
    if (!CheckSchemeTx(activeTx) || !CheckTablePolicies(activeTx, txc.DB.GetScheme())) {
        Y_ENSURE(op->Result());
        op->Abort(EExecutionUnitKind::FinishPropose);

        return EExecutionStatus::ExecutedNoMoreRestarts;
    }

    if (!op->IsReadOnly() && DataShard.TxPlanWaiting() > 0) {
        // Eagerly stop any waiting volatile transactions
        // Note: this may immediate reactivate this operation
        std::vector<std::unique_ptr<IEventHandle>> replies;
        Pipeline.CleanupWaitingVolatile(ctx, replies);
        // Technically we would like to wait until everything is committed, but
        // since volatile transactions are only stored in memory, sending
        // replies with confirmed read-only lease should be enough.
        if (!replies.empty()) {
            DataShard.SendConfirmedReplies(DataShard.ConfirmReadOnlyLease(), std::move(replies));
        }
        // Cleanup call above may have changed the number of waiting transactions
        if (DataShard.TxPlanWaiting() > 0) {
            // We must wait until there are no transactions waiting for plan
            Pipeline.AddWaitingSchemeOp(op);
            return EExecutionStatus::Continue;
        }
    }

    op->SetMinStep(Pipeline.AllowedSchemaStep());
    op->SetMaxStep(Max<ui64>());

    YDB_LOG_DEBUG_CTX(ctx, "TCheckSchemeTxUnit::Execute: prepared scheme transaction",
        {"txId", op->GetTxId()},
        {"tabletId", DataShard.TabletID()});

    BuildResult(op)->SetPrepared(op->GetMinStep(), op->GetMaxStep(), op->GetReceivedAt());

    return EExecutionStatus::ExecutedNoMoreRestarts;
}

bool TCheckSchemeTxUnit::CheckSchemaVersion(TActiveTransaction *activeTx,
    ui64 proposedSchemaVersion, ui64 currentSchemaVersion, ui64 expectedSchemaVersion)
{
    YDB_LOG_INFO_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::CheckSchemaVersion: check scheme tx schema versions",
        {"schemeVersion", proposedSchemaVersion},
        {"currentVersion", currentSchemaVersion},
        {"expectedVersion", expectedSchemaVersion},
        {"tabletId", DataShard.TabletID()},
        {"txId", activeTx->GetTxId()});

    // Allow scheme tx if proposed or current schema version is zero. This simplify migration a lot.
    if (proposedSchemaVersion && currentSchemaVersion && expectedSchemaVersion != proposedSchemaVersion) {
        TString err = TStringBuilder()
            << "Wrong schema version: proposed# " << proposedSchemaVersion <<
               " current version# " << currentSchemaVersion <<
               " expected version# " << expectedSchemaVersion <<
               " at tablet# " << DataShard.TabletID() << " txId# " << activeTx->GetTxId();

        YDB_LOG_CRIT_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::CheckSchemaVersion: wrong schema version",
            {"errorMessage", err});
        return false;
    }

    return true;
}

bool TCheckSchemeTxUnit::HasDuplicate(TActiveTransaction *activeTx, const TStringBuf kind, TPipelineHasSmthFunc checker) {
    if (!checker(&Pipeline)) {
        return false;
    }

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::HasDuplicate: ignoring duplicate scheme tx",
        {"kind", kind},
        {"tabletId", DataShard.TabletID()},
        {"activeTxId", activeTx->GetTxId()},
        {"currentSchemaTxId", Pipeline.CurrentSchemaTxId()});
    BuildResult(activeTx)->SetSchemeTxDuplicate(Pipeline.CurrentSchemaTxId() == activeTx->GetTxId());

    return true;
}

bool TCheckSchemeTxUnit::HasConflicts(TActiveTransaction *activeTx, const TStringBuf kind, const THashMap<TString, TPipelineHasSmthFunc>& checkers) {
    for (const auto& kv : checkers) {
        const auto& conflicting = kv.first;
        const auto& checker = kv.second;

        if (!checker(&Pipeline)) {
            continue;
        }

        YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::HasConflicts: ignoring during ongoing scheme tx",
            {"kind", kind},
            {"conflicting", conflicting},
            {"tabletId", DataShard.TabletID()},
            {"activeTxId", activeTx->GetTxId()},
            {"currentSchemaTxId", Pipeline.CurrentSchemaTxId()});
        BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::ERROR);

        return true;
    }

    return false;
}

template <typename T>
bool TCheckSchemeTxUnit::HasPathId(TActiveTransaction *activeTx, const T &op, const TStringBuf kind) {
    if (op.HasPathId()) {
        return true;
    }

    YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::HasPathId: description has no PathId",
        {"kind", kind},
        {"tabletId", DataShard.TabletID()},
        {"activeTxId", activeTx->GetTxId()},
        {"currentSchemaTxId", Pipeline.CurrentSchemaTxId()});
    BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::ERROR);

    return false;
}

template <typename T>
TPathId TCheckSchemeTxUnit::GetPathId(const T &op) const {
    auto pathId = TPathId::FromProto(op.GetPathId());
    Y_ENSURE(DataShard.GetPathOwnerId() == pathId.OwnerId);
    return pathId;
}

template <typename T>
bool TCheckSchemeTxUnit::CheckSchemaVersion(TActiveTransaction *activeTx, ui64 tableId, const T &op) {
    const auto tablePtr = DataShard.GetUserTables().FindPtr(tableId);

    Y_ENSURE(tablePtr);
    const auto &table = **tablePtr;

    const auto current = table.GetTableSchemaVersion();
    const auto proposed = op.HasTableSchemaVersion() ? op.GetTableSchemaVersion() : 0;

    const auto res = CheckSchemaVersion(activeTx, proposed, current, current + 1);
    Y_DEBUG_ABORT_UNLESS(res, "Unexpected schema version mutation");

    return true;
}

template <typename T>
bool TCheckSchemeTxUnit::CheckSchemaVersion(TActiveTransaction *activeTx, const T &op) {
    return CheckSchemaVersion(activeTx, GetPathId(op).LocalPathId, op);
}

bool TCheckSchemeTxUnit::CheckSchemeTx(TActiveTransaction *activeTx)
{
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();

    bool res = false;
    switch (activeTx->GetSchemeTxType()) {
    case TSchemaOperation::ETypeCreate:
        res = CheckCreate(activeTx);
        break;
    case TSchemaOperation::ETypeDrop:
        res = CheckDrop(activeTx);
        break;
    case TSchemaOperation::ETypeAlter:
        res = CheckAlter(activeTx);
        break;
    case TSchemaOperation::ETypeBackup:
        res = CheckBackup(activeTx);
        break;
    case TSchemaOperation::ETypeRestore:
        res = CheckRestore(activeTx);
        break;
    case TSchemaOperation::ETypeCopy:
        res = CheckCopy(activeTx);
        break;
    case TSchemaOperation::ETypeCreatePersistentSnapshot:
        res = CheckCreatePersistentSnapshot(activeTx);
        break;
    case TSchemaOperation::ETypePrepareIndexValidation:
        res = CheckPrepareIndexValidation(activeTx);
        break;
    case TSchemaOperation::ETypeDropPersistentSnapshot:
        res = CheckDropPersistentSnapshot(activeTx);
        break;
    case TSchemaOperation::ETypeInitiateBuildIndex:
        res = CheckInitiateBuildIndex(activeTx);
        break;
    case TSchemaOperation::ETypeFinalizeBuildIndex:
        res = CheckFinalizeBuildIndex(activeTx);
        break;
    case TSchemaOperation::ETypeDropIndexNotice:
        res = CheckDropIndexNotice(activeTx);
        break;
    case TSchemaOperation::ETypeMoveTable:
        res = CheckMoveTable(activeTx);
        break;
    case TSchemaOperation::ETypeMoveIndex:
        res = CheckMoveIndex(activeTx);
        break;
    case TSchemaOperation::ETypeCreateCdcStream:
        res = CheckCreateCdcStream(activeTx);
        break;
    case TSchemaOperation::ETypeAlterCdcStream:
        res = CheckAlterCdcStream(activeTx);
        break;
    case TSchemaOperation::ETypeDropCdcStream:
        res = CheckDropCdcStream(activeTx);
        break;
    case TSchemaOperation::ETypeRotateCdcStream:
        res = CheckRotateCdcStream(activeTx);
        break;
    case TSchemaOperation::ETypeCreateIncrementalBackupSrc:
        res = CheckCreateIncrementalBackupSrc(activeTx);
        break;
    case TSchemaOperation::ETypeTruncate:
        res = CheckTruncate(activeTx);
        break;
    default:
        YDB_LOG_ERROR_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::CheckSchemeTx: unknown scheme tx type detected",
            {"tabletId", DataShard.TabletID()},
            {"activeTxId", activeTx->GetTxId()},
            {"tx", tx.ShortDebugString()});
        BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::ERROR);
    }

    return res;
}

bool TCheckSchemeTxUnit::CheckCreate(TActiveTransaction *activeTx) {
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();

    if (HasDuplicate(activeTx, "Create", &TPipeline::HasCreate)) {
        return false;
    }

    const auto &create = tx.GetCreateTable();
    ui64 tableId = create.GetId_Deprecated();
    if (create.HasPathId()) {
        Y_ENSURE(DataShard.GetPathOwnerId() == create.GetPathId().GetOwnerId() || DataShard.GetPathOwnerId() == INVALID_TABLET_ID);
        tableId = create.GetPathId().GetLocalId();
    }

    Y_ENSURE(!DataShard.GetUserTables().contains(tableId));

    return true;
}

bool TCheckSchemeTxUnit::CheckDrop(TActiveTransaction *activeTx) {
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();

    if (HasDuplicate(activeTx, "Drop", &TPipeline::HasDrop)) {
        return false;
    }

    const auto &drop = tx.GetDropTable();
    ui64 tableId = drop.GetId_Deprecated();
    if (drop.HasPathId()) {
        Y_ENSURE(DataShard.GetPathOwnerId() == drop.GetPathId().GetOwnerId());
        tableId = drop.GetPathId().GetLocalId();
    }
    Y_ENSURE(DataShard.GetUserTables().FindPtr(tableId));

    return true;
}

bool TCheckSchemeTxUnit::CheckTablePolicies(TActiveTransaction* activeTx, const NTable::TScheme& scheme)
{
    const auto& tx = activeTx->GetSchemeTx();
    if (!tx.HasCreateTable() && !tx.HasAlterTable()) {
        return true;
    }
    const auto& description = tx.HasCreateTable() ? tx.GetCreateTable() : tx.GetAlterTable();
    const auto& config = description.GetPartitionConfig();
    const bool changingPolicies = config.HasCompactionPolicy() || config.HasTieringPolicy();
    if (!changingPolicies && description.DropColumnsSize() == 0) {
        return true;
    }

    auto reject = [&](const TString& error) {
        BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST)->AddError(
            NKikimrTxDataShard::TError::BAD_ARGUMENT, error);
        return false;
    };

    const NTable::TScheme::TTableInfo* current = nullptr;
    if (tx.HasAlterTable()) {
        const ui64 tableId = description.HasPathId() ? description.GetPathId().GetLocalId() : description.GetId_Deprecated();
        const auto* table = DataShard.GetUserTables().FindPtr(tableId);
        if (!table) {
            return reject(TStringBuilder() << "Unknown table " << tableId);
        }
        current = &scheme.Tables.at((*table)->LocalTid);
    }

    TIntrusiveConstPtr<NLocalDb::TCompactionPolicy> compaction;
    if (config.HasCompactionPolicy()) {
        TString error;
        compaction = NLocalDb::TryParseCompactionPolicy(config.GetCompactionPolicy(), error);
        if (!compaction) {
            return reject(error);
        }
        const bool valid = current
            ? NLocalDb::ValidateCompactionPolicyChange(*current->CompactionPolicy, *compaction, error)
            : NLocalDb::ValidateCompactionPolicy(*compaction, error);
        if (!valid) {
            return reject(error);
        }
    } else {
        compaction = current ? current->CompactionPolicy : NLocalDb::CreateDefaultUserTablePolicy();
    }

    const auto* tiering = current && current->TieringPolicy ? &*current->TieringPolicy : nullptr;
    std::optional<NTable::TTieringPolicy> replacement;
    if (config.HasTieringPolicy()) {
        try {
            replacement = NTable::TieringPolicyFromProto(config.GetTieringPolicy());
            tiering = &*replacement;
            NTable::TTierPredicate::Validate(*tiering);
            if (const auto* column = FindIfPtr(description.GetColumns(), [&](const auto& col) {
                    return col.GetId() == tiering->ColumnTag;
                })) {
                const auto type = NScheme::TypeInfoModFromProtoColumnType(column->GetTypeId(), &column->GetTypeInfo());
                NTable::TTierPredicate::ValidateColumn(*tiering, type.TypeInfo);
            } else if (current && current->Columns.contains(tiering->ColumnTag)) {
                NTable::TTierPredicate::ValidateColumn(*tiering, current->Columns.at(tiering->ColumnTag).PType);
            } else {
                return reject(TStringBuilder() << "Tiering column " << tiering->ColumnTag << " does not exist");
            }
        } catch (const yexception& ex) {
            return reject(ex.what());
        }
    }

    if (tiering && changingPolicies) {
        THashSet<ui32> boundTiers;
        for (const auto& generation : compaction->Generations) {
            boundTiers.insert(generation.TierId.value_or(0));
        }
        for (const auto& rule : tiering->Rules) {
            if (!boundTiers.contains(rule.TierId)) {
                return reject(TStringBuilder() << "Tiering policy refers to tier " << rule.TierId << " that has no compaction generation");
            }
            if (!(current && current->Families.contains(rule.TierId)) &&
                !AnyOf(config.GetColumnFamilies(), [&](const auto& family) { return family.GetId() == rule.TierId; })) {
                return reject(TStringBuilder() << "Tiering policy refers to tier " << rule.TierId << " that is not a family of the table");
            }
        }
    }
    if (tiering) {
        for (const auto& column : description.GetDropColumns()) {
            if (column.GetId() == tiering->ColumnTag) {
                return reject(TStringBuilder() << "Cannot drop column " << column.GetName() << " used by the tiering policy");
            }
        }
    }
    return true;
}

bool TCheckSchemeTxUnit::CheckAlter(TActiveTransaction *activeTx)
{
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();
    Y_ENSURE(!Pipeline.HasDrop());

    const TStringBuf kind = "Alter";
    if (HasDuplicate(activeTx, kind, &TPipeline::HasAlter)) {
        return false;
    }

    const THashMap<TString, TPipelineHasSmthFunc> conflicting = {
        {"Backup", &TPipeline::HasBackup},
        {"Restore", &TPipeline::HasRestore},
    };
    if (HasConflicts(activeTx, kind, conflicting)) {
        return false;
    }

    const auto &alter = tx.GetAlterTable();
    const ui64 proposedSchemaVersion = alter.HasTableSchemaVersion() ? alter.GetTableSchemaVersion() : 0;

    if (alter.HasPartitionConfig() && alter.GetPartitionConfig().HasFreezeState()) {
        if (alter.ColumnsSize() || alter.DropColumnsSize()) {
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(),
                "TCheckSchemeTxUnit::CheckAlter: ignoring alter, combine freeze with other actions is forbidden",
                {"tabletId", DataShard.TabletID()},
                {"activeTxId", activeTx->GetTxId()},
                {"currentSchemaTxId", Pipeline.CurrentSchemaTxId()});
            BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST);
            return false;
        }

        if (DataShard.IsFollower()) {
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::CheckAlter: ignoring alter, attempt to freeze follower",
                {"tabletId", DataShard.TabletID()},
                {"activeTxId", activeTx->GetTxId()},
                {"currentSchemaTxId", Pipeline.CurrentSchemaTxId()});
            BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST);
            return false;
        }

        bool freeze = alter.GetPartitionConfig().GetFreezeState() == NKikimrSchemeOp::EFreezeState::Freeze;
        const auto curState = DataShard.GetState();
        bool err = false;

        if (freeze) {
            if (curState != NDataShard::TShardState::Ready) {
                err = true;
            }
        } else {
            if (curState != NDataShard::TShardState::Frozen) {
                err = true;
            }
        }
        if (err) {
            const auto& cmdStr = freeze ? TString("freeze") : TString("unfreeze");
            TString errText = TStringBuilder() << "Ignoring alter, transaction wants to "
                    << cmdStr << " datashard but current state is "
                    << DatashardStateName(curState) << " tablet "<< DataShard.TabletID()
                    << " txId " << activeTx->GetTxId() <<  " currentTxId "
                    << Pipeline.CurrentSchemaTxId();
            YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(), "TCheckSchemeTxUnit::CheckAlter: ignoring alter due to wrong shard state",
                {"errorMessage", errText});
            BuildResult(activeTx)->AddError(NKikimrTxDataShard::TError::WRONG_SHARD_STATE, errText);
            return false;
        }
    }

    ui64 tableId = alter.GetId_Deprecated();
    if (alter.HasPathId()) {
        Y_ENSURE(DataShard.GetPathOwnerId() == alter.GetPathId().GetOwnerId());
        tableId = alter.GetPathId().GetLocalId();
    }

    const auto tablePtr = DataShard.GetUserTables().FindPtr(tableId);
    Y_ENSURE(tablePtr, "tableId: " << tableId);
    const TUserTable &table = **tablePtr;

    auto curSchemaVersion = table.GetTableSchemaVersion();

    for (const auto &col : alter.GetColumns()) {
        Y_ENSURE(col.HasId());
        Y_ENSURE(col.HasTypeId());
        Y_ENSURE(col.HasName());

        ui32 colId = col.GetId();
        if (table.Columns.contains(colId)) {
            const TUserTable::TUserColumn &column = table.Columns.at(colId);
            Y_ENSURE(column.Name == col.GetName());
            const auto& typeInfoMod = NScheme::TypeInfoModFromProtoColumnType(col.GetTypeId(), &col.GetTypeInfo());
            Y_ENSURE(column.Type == typeInfoMod.TypeInfo);
            Y_ENSURE(column.TypeMod == typeInfoMod.TypeMod);
            Y_ENSURE(col.HasFamily());
        }
    }

    for (const auto &col : alter.GetDropColumns()) {
        ui32 colId = col.GetId();
        const TUserTable::TUserColumn *userColumn = table.Columns.FindPtr(colId);
        Y_ENSURE(userColumn);
        Y_ENSURE(userColumn->Name == col.GetName());
    }

    auto res = CheckSchemaVersion(activeTx, proposedSchemaVersion, curSchemaVersion, curSchemaVersion + 1);
    Y_DEBUG_ABORT_UNLESS(res, "Unexpected schema version mutation");
    return true;
}

bool TCheckSchemeTxUnit::CheckBackup(TActiveTransaction *activeTx)
{
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();
    Y_ENSURE(!Pipeline.HasDrop());

    const TStringBuf kind = "Backup";
    if (HasDuplicate(activeTx, kind, &TPipeline::HasBackup)) {
        return false;
    }

    const THashMap<TString, TPipelineHasSmthFunc> conflicting = {
        {"Alter", &TPipeline::HasAlter},
        {"Restore", &TPipeline::HasRestore},
    };
    if (HasConflicts(activeTx, kind, conflicting)) {
        return false;
    }

    const auto &backup = tx.GetBackup();
    Y_ENSURE(DataShard.GetUserTables().contains(backup.GetTableId()));

    return true;
}

bool TCheckSchemeTxUnit::CheckRestore(TActiveTransaction *activeTx)
{
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();
    Y_ENSURE(!Pipeline.HasDrop());

    const TStringBuf kind = "Restore";
    if (HasDuplicate(activeTx, kind, &TPipeline::HasRestore)) {
        return false;
    }

    const THashMap<TString, TPipelineHasSmthFunc> conflicting = {
        {"Alter", &TPipeline::HasAlter},
        {"Backup", &TPipeline::HasBackup},
    };
    if (HasConflicts(activeTx, kind, conflicting)) {
        return false;
    }

    const auto &restore = tx.GetRestore();
    Y_ENSURE(DataShard.GetUserTables().contains(restore.GetTableId()));

    return true;
}

bool TCheckSchemeTxUnit::CheckCopy(TActiveTransaction *activeTx) {
    const NKikimrTxDataShard::TFlatSchemeTransaction &tx = activeTx->GetSchemeTx();

    if (HasDuplicate(activeTx, "Copy", &TPipeline::HasCopy)) {
        return false;
    }

    const auto &snap = tx.GetSendSnapshot();
    ui64 tableId = snap.GetTableId_Deprecated();
    if (snap.HasTableId()) {
        Y_ENSURE(DataShard.GetPathOwnerId() == snap.GetTableId().GetOwnerId());
        tableId = snap.GetTableId().GetTableId();
    }
    Y_ENSURE(DataShard.GetUserTables().contains(tableId));

    return true;
}

bool TCheckSchemeTxUnit::CheckCreatePersistentSnapshot(TActiveTransaction *activeTx) {
    const auto& tx = activeTx->GetSchemeTx();

    if (HasDuplicate(activeTx, "CreatePersistentSnapshot", &TPipeline::HasCreatePersistentSnapshot)) {
        return false;
    }

    Y_UNUSED(tx);

    return true;
}

bool TCheckSchemeTxUnit::CheckPrepareIndexValidation(TActiveTransaction *activeTx) {
    const auto& tx = activeTx->GetSchemeTx();

    if (HasDuplicate(activeTx, "PrepareIndexValidation", &TPipeline::HasPrepareIndexValidation)) {
        return false;
    }

    Y_UNUSED(tx);

    return true;
}

bool TCheckSchemeTxUnit::CheckDropPersistentSnapshot(TActiveTransaction *activeTx) {
    const auto& tx = activeTx->GetSchemeTx();

    if (HasDuplicate(activeTx, "DropPersistentSnapshot", &TPipeline::HasDropPersistentSnapshot)) {
        return false;
    }

    Y_UNUSED(tx);

    return true;
}

bool TCheckSchemeTxUnit::CheckInitiateBuildIndex(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "InitiateBuildIndex", &TPipeline::HasInitiateBuilIndex)) {
        return false;
    }

    const auto &initiate = activeTx->GetSchemeTx().GetInitiateBuildIndex();
    if (!HasPathId(activeTx, initiate, "InitiateBuildIndex")) {
        return false;
    }

    return CheckSchemaVersion(activeTx, initiate);
}

bool TCheckSchemeTxUnit::CheckGeneratedBuildIdentity(TActiveTransaction *activeTx) {
    const auto& tx = activeTx->GetSchemeTx();
    const auto& initiate = tx.GetInitiateBuildIndex();
    const auto& finalize = tx.GetFinalizeBuildIndex();
    const bool starting = tx.HasInitiateBuildIndex() && (initiate.HasBuildColumnId() || initiate.HasBuildIndexId());
    const bool finishing = tx.HasFinalizeBuildIndex()
        && (finalize.HasBuildColumnId() || finalize.GetOutcome().HasApplyColumn());
    if (!starting && !finishing) {
        return true;
    }

    const auto pathId = TPathId::FromProto(starting ? initiate.GetPathId() : finalize.GetPathId());
    const auto table = pathId.OwnerId == DataShard.GetPathOwnerId() ? DataShard.FindUserTable(pathId) : nullptr;
    const auto columnId = starting ? initiate.GetBuildColumnId() : finalize.GetBuildColumnId();
    const auto buildId = starting ? initiate.GetBuildIndexId() : finalize.GetBuildIndexId();
    const auto version = starting ? initiate.GetTableSchemaVersion() : finalize.GetTableSchemaVersion();
    const auto* column = table ? table->Columns.FindPtr(columnId) : nullptr;

    const bool validShape = starting
        ? !initiate.HasIndexDescription() && !initiate.HasSnapshotName()
        : !finalize.HasSnapshotStep() && !finalize.HasSnapshotTxId()
            && !finalize.HasExtraSnapshotStep() && !finalize.HasExtraSnapshotTxId()
            && !finalize.GetOutcome().HasApply() && !finalize.GetOutcome().HasCancel();

    bool validColumn;
    if (starting) {
        validColumn = column && column->IsStoredGenerated && column->IsBuildInProgress
            && (!column->BuildIndexId || column->BuildIndexId == buildId);
    } else if (column) {
        validColumn = column->MatchesActiveBuild(buildId);
    } else {
        // Cancellation can finalize after the hidden column is dropped.
        validColumn = !finalize.GetOutcome().HasApplyColumn() && table
            && !AnyOf(table->Columns, [&](const auto& entry) {
                return entry.second.MatchesActiveBuild(buildId);
            });
    }

    if (validShape && table && columnId && buildId && validColumn
            && version && version == table->GetTableSchemaVersion() + 1) {
        return true;
    }

    BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::ERROR)
        ->AddError(NKikimrTxDataShard::TError::SCHEME_CHANGED, TStringBuilder()
            << "Generated column build identity mismatch for column " << columnId << " and build " << buildId);
    return false;
}

bool TCheckSchemeTxUnit::CheckFinalizeBuildIndex(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "FinalizeBuildIndex", &TPipeline::HasFinalizeBuilIndex)) {
        return false;
    }

    const auto &finalize = activeTx->GetSchemeTx().GetFinalizeBuildIndex();
    if (!HasPathId(activeTx, finalize, "FinalizeBuildIndex")) {
        return false;
    }

    const auto pathId = GetPathId(finalize);
    const auto snapshotKey = TSnapshotKey(pathId, finalize.GetSnapshotStep(), finalize.GetSnapshotTxId());

    if (!finalize.GetBuildColumnId() && DataShard.GetSnapshotManager().FindAvailable(snapshotKey) == nullptr) {
        YDB_LOG_DEBUG_CTX(TActivationContext::AsActorContext(),
            "TCheckSchemeTxUnit::CheckFinalizeBuildIndex: description has nonexistent snapshot key",
            {"tabletId", DataShard.TabletID()},
            {"activeTxId", activeTx->GetTxId()},
            {"pathId", pathId},
            {"snapshotKey", snapshotKey});
        BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::ERROR);
        return false;
    }

    return CheckSchemaVersion(activeTx, pathId.LocalPathId, finalize);
}

bool TCheckSchemeTxUnit::CheckDropIndexNotice(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "DropIndexNotice", &TPipeline::HasDropIndexNotice)) {
        return false;
    }

    const auto &notice = activeTx->GetSchemeTx().GetDropIndexNotice();
    if (!HasPathId(activeTx, notice, "DropIndexNotice")) {
        return false;
    }

    return CheckSchemaVersion(activeTx, notice);
}


bool TCheckSchemeTxUnit::CheckMoveTable(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "Move", &TPipeline::HasMove)) {
        return false;
    }

    const auto &mv = activeTx->GetSchemeTx().GetMoveTable();
    if (!HasPathId(activeTx, mv, "Move")) {
        return false;
    }

    return CheckSchemaVersion(activeTx, mv);
}

bool TCheckSchemeTxUnit::CheckMoveIndex(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "MoveIndex", &TPipeline::HasMoveIndex)) {
        return false;
    }

    const auto &mv = activeTx->GetSchemeTx().GetMoveIndex();
    if (!HasPathId(activeTx, mv, "MoveIndex")) {
        return false;
    }

    auto ret = CheckSchemaVersion(activeTx, mv);
    return ret;
}

bool TCheckSchemeTxUnit::CheckCreateCdcStream(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "CreateCdcStream", &TPipeline::HasCreateCdcStream)) {
        return false;
    }

    const auto &notice = activeTx->GetSchemeTx().GetCreateCdcStreamNotice();
    if (!HasPathId(activeTx, notice, "CreateCdcStream")) {
        return false;
    }

    return CheckSchemaVersion(activeTx, notice);
}

bool TCheckSchemeTxUnit::CheckAlterCdcStream(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "AlterCdcStream", &TPipeline::HasAlterCdcStream)) {
        return false;
    }

    const auto &notice = activeTx->GetSchemeTx().GetAlterCdcStreamNotice();
    if (!HasPathId(activeTx, notice, "AlterCdcStream")) {
        return false;
    }

    return CheckSchemaVersion(activeTx, notice);
}

bool TCheckSchemeTxUnit::CheckDropCdcStream(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "DropCdcStream", &TPipeline::HasDropCdcStream)) {
        return false;
    }

    const auto &notice = activeTx->GetSchemeTx().GetDropCdcStreamNotice();
    if (!HasPathId(activeTx, notice, "DropCdcStream")) {
        return false;
    }

    return CheckSchemaVersion(activeTx, notice);
}

bool TCheckSchemeTxUnit::CheckRotateCdcStream(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "RotateCdcStream", &TPipeline::HasRotateCdcStream)) {
        return false;
    }

    const auto &notice = activeTx->GetSchemeTx().GetRotateCdcStreamNotice();
    if (!HasPathId(activeTx, notice, "RotateCdcStream")) {
        return false;
    }

    return CheckSchemaVersion(activeTx, notice);
}

bool TCheckSchemeTxUnit::CheckCreateIncrementalBackupSrc(TActiveTransaction *activeTx) {
    if (HasDuplicate(activeTx, "CreateIncrementalBackupSrc", &TPipeline::HasCreateIncrementalBackupSrc)) {
        return false;
    }

    const auto& op = activeTx->GetSchemeTx().GetCreateIncrementalBackupSrc();

    const auto& snap = op.GetSendSnapshot();
    ui64 tableId = snap.GetTableId_Deprecated();
    if (snap.HasTableId()) {
        Y_ENSURE(DataShard.GetPathOwnerId() == snap.GetTableId().GetOwnerId());
        tableId = snap.GetTableId().GetTableId();
    }
    Y_ENSURE(DataShard.GetUserTables().contains(tableId));

    if (op.HasDropCdcStreamNotice()) {
        const auto& notice = op.GetDropCdcStreamNotice();
        if (!HasPathId(activeTx, notice, "CreateIncrementalBackupSrc (Drop)")) {
            return false;
        }
    }

    if (op.HasCreateCdcStreamNotice()) {
        const auto& notice = op.GetCreateCdcStreamNotice();
        if (!HasPathId(activeTx, notice, "CreateIncrementalBackupSrc (Create)")) {
            return false;
        }
    }

    return true;
}

bool TCheckSchemeTxUnit::CheckTruncate(TActiveTransaction *activeTx) {
    const auto& tx = activeTx->GetSchemeTx();

    if (HasDuplicate(activeTx, "Truncate", &TPipeline::HasTruncate)) {
        return false;
    }

    const auto& truncate = tx.GetTruncateTable();
    if (!HasPathId(activeTx, truncate, "Truncate")) {
        return false;
    }

    const auto pathId = GetPathId(truncate);
    const auto tablePtr = DataShard.GetUserTables().FindPtr(pathId.LocalPathId);
    if (!tablePtr) {
        BuildResult(activeTx, NKikimrTxDataShard::TEvProposeTransactionResult::ERROR);
        return false;
    }

    return true;
}

void TCheckSchemeTxUnit::Complete(TOperation::TPtr,
                                  const TActorContext &)
{
}

THolder<TExecutionUnit> CreateCheckSchemeTxUnit(TDataShard &dataShard,
                                                TPipeline &pipeline)
{
    return THolder(new TCheckSchemeTxUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT
