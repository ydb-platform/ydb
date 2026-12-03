#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#include <ydb/library/table_digest/aggregate.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TCheckSnapshotTxUnit : public TExecutionUnit {
public:
    TCheckSnapshotTxUnit(TDataShard& dataShard, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::CheckSnapshotTx, false, dataShard, pipeline)
    { }

    bool IsReadyToExecute(TOperation::TPtr) const override {
        return true;
    }

    bool CheckTable(TOperation::TPtr op, ui64 ownerId, ui64 pathId) {
        // FIXME: tables must use proper owner id when addressed
        if (ownerId != DataShard.GetPathOwnerId() ||
            !DataShard.GetUserTables().contains(pathId))
        {
            BuildResult(op)->AddError(
                    NKikimrTxDataShard::TError::SCHEME_ERROR,
                    TStringBuilder()
                        << "Shard " << DataShard.TabletID()
                        << " has no table " << ownerId << ":" << pathId);

            op->Abort(EExecutionUnitKind::FinishPropose);

            return false;
        }

        return true;
    }

    bool CheckSnapshotRemove(TOperation::TPtr op, const TSnapshotKey& key) {
        const auto* snapshot = DataShard.GetSnapshotManager().FindAvailable(key);
        if (!snapshot) {
            BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST)->AddError(
                    NKikimrTxDataShard::TError::SNAPSHOT_NOT_EXIST,
                    TStringBuilder()
                        << "Shard " << DataShard.TabletID()
                        << " has no snapshot " << key);

            op->Abort(EExecutionUnitKind::FinishPropose);

            return false;
        }

        if (snapshot->HasFlags(TSnapshot::FlagScheme)) {
            BuildResult(op)->AddError(
                    NKikimrTxDataShard::TError::BAD_ARGUMENT,
                    TStringBuilder()
                        << "Shard " << DataShard.TabletID()
                        << " has snapshot " << key
                        << " marked as a scheme snapshot");

            op->Abort(EExecutionUnitKind::FinishPropose);

            return false;
        }

        return true;
    }

    bool CheckChecksumCheckpoint(const TOperation::TPtr& op, const NKikimrChangeExchange::TCdcChecksumMetadata& metadata, const TActorContext& ctx) {
        const auto tableId = TPathId::FromProto(metadata.GetTableId());
        if (!CheckTable(op, tableId.OwnerId, tableId.LocalPathId)) {
            return false;
        }

        using TError = NKikimrTxDataShard::TError;
        auto reject = [&](TStringBuf reason, TError::EKind kind = TError::BAD_ARGUMENT) {
            BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST)->AddError(kind, reason);
            op->Abort(EExecutionUnitKind::FinishPropose);
            return false;
        };

        if (op->IsImmediate()) {
            return reject("A checksum checkpoint requires a planned transaction");
        }
        if (!AppData(ctx)->FeatureFlags.GetEnableAsyncReplicationChecksumCheck()) {
            return reject("Checksum publication is disabled");
        }
        if (!NYql::NDigest::TryParseAlgorithm(metadata.GetAlgorithm())) {
            return reject(TStringBuilder() << "Unsupported checksum algorithm: " << metadata.GetAlgorithm());
        }
        if (metadata.GetAlgorithmVersion() != 1) {
            return reject(TStringBuilder() << "Unsupported checksum algorithm version: " << metadata.GetAlgorithmVersion());
        }

        const auto& table = *DataShard.GetUserTables().at(tableId.LocalPathId);
        if (table.IsBackup) {
            return reject("Cannot publish a checksum for a backup table");
        }
        if (table.IsReplicated()) {
            return reject("Cannot publish a checksum for a replicated table");
        }
        if (table.GetTableSchemaVersion() != metadata.GetTableSchemaVersion()) {
            return reject("Checksum table schema version changed");
        }

        for (const auto& stream : metadata.GetStreams()) {
            const auto feedId = TPathId::FromProto(stream.GetPathId());
            if (stream.GetPartitionIds().empty()) {
                return reject(TStringBuilder() << "Missing checksum partition membership for changefeed " << feedId);
            }
            const auto* feed = table.CdcStreams.FindPtr(feedId);
            if (!feed) {
                return reject(TStringBuilder() << "Changefeed " << feedId << " does not exist on the checksum table", TError::SCHEME_ERROR);
            }
            if (feed->State != NKikimrSchemeOp::ECdcStreamStateReady) {
                return reject(TStringBuilder() << "Changefeed " << feedId << " is not ready", TError::SCHEME_ERROR);
            }
            if (feed->Format != NKikimrSchemeOp::ECdcStreamFormatJson) {
                return reject(TStringBuilder() << "Changefeed " << feedId << " must use JSON format for checksum publication", TError::SCHEME_ERROR);
            }
        }
        return true;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext&, const TActorContext& ctx) override {
        Y_ENSURE(op->IsSnapshotTx());
        Y_ENSURE(!op->IsAborted());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        if (CheckRejectDataTx(op, ctx)) {
            op->Abort(EExecutionUnitKind::FinishPropose);

            return EExecutionStatus::Executed;
        }

        const auto& txBody = tx->GetSnapshotTx();

        size_t count = 0;
        count += txBody.HasChecksumCheckpoint();
        count += txBody.HasCreateVolatileSnapshot();
        count += txBody.HasDropVolatileSnapshot();

        if (count != 1) {
            BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST)->AddError(
                    NKikimrTxDataShard::TError::BAD_ARGUMENT,
                    "Snapshot tx cannot have multiple conflicting operations");

            op->Abort(EExecutionUnitKind::FinishPropose);

            return EExecutionStatus::Executed;
        }

        if (txBody.HasChecksumCheckpoint() && !CheckChecksumCheckpoint(op, txBody.GetChecksumCheckpoint().GetMeta(), ctx)) {
            return EExecutionStatus::Executed;
        }
        if (txBody.HasCreateVolatileSnapshot()) {
            const auto& params = txBody.GetCreateVolatileSnapshot();

            // TODO: may need to support multiple local tables
            const ui64 ownerId = params.GetOwnerId();
            const ui64 pathId = params.GetPathId();

            if (!CheckTable(op, ownerId, pathId)) {
                return EExecutionStatus::Executed;
            }

            if (op->IsImmediate()) {
                BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::BAD_REQUEST)->AddError(
                        NKikimrTxDataShard::TError::BAD_ARGUMENT,
                        "CreateVolatileSnapshot cannot be an immediate transaction");

                op->Abort(EExecutionUnitKind::FinishPropose);

                return EExecutionStatus::Executed;
            }
        }

        if (txBody.HasDropVolatileSnapshot()) {
            const auto& params = txBody.GetDropVolatileSnapshot();

            // TODO: may need to support multiple local tables
            const ui64 ownerId = params.GetOwnerId();
            const ui64 pathId = params.GetPathId();

            if (!CheckTable(op, ownerId, pathId)) {
                return EExecutionStatus::Executed;
            }

            const TSnapshotKey key(ownerId, pathId, params.GetStep(), params.GetTxId());

            if (!CheckSnapshotRemove(op, key)) {
                return EExecutionStatus::Executed;
            }
        }

        if (!op->IsImmediate()) {
            if (!Pipeline.AssignPlanInterval(op)) {
                TString err = TStringBuilder()
                    << "Can't propose tx " << op->GetTxId() << " at blocked shard "
                    << DataShard.TabletID();
                BuildResult(op)->AddError(NKikimrTxDataShard::TError::SHARD_IS_BLOCKED, err);
                op->Abort(EExecutionUnitKind::FinishPropose);

                YDB_LOG_NOTICE_CTX(ctx, "TCheckSnapshotTxUnit::Execute: cannot propose tx at blocked shard",
                    {"errorMessage", err});

                return EExecutionStatus::Executed;
            }

            BuildResult(op)->SetPrepared(op->GetMinStep(), op->GetMaxStep(), op->GetReceivedAt());

            YDB_LOG_DEBUG_CTX(ctx, "TCheckSnapshotTxUnit::Execute: prepared transaction",
                {"opKind", op->GetKind()},
                {"txId", op->GetTxId()},
                {"tabletId", DataShard.TabletID()});
        }

        return EExecutionStatus::Executed;
    }

    void Complete(TOperation::TPtr, const TActorContext&) override {
        // nothing
    }
};

THolder<TExecutionUnit> CreateCheckSnapshotTxUnit(
        TDataShard& dataShard,
        TPipeline& pipeline)
{
    return THolder(new TCheckSnapshotTxUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

