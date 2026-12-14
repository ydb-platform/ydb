#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#include <ydb/core/base/changefeed.h>

namespace NKikimr {
namespace NDataShard {

class TCreateVolatileSnapshotUnit : public TExecutionUnit {
public:
    TCreateVolatileSnapshotUnit(TDataShard& dataShard, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::CreateVolatileSnapshot, false, dataShard, pipeline)
    { }

    bool IsReadyToExecute(TOperation::TPtr) const override {
        return true;
    }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc, const TActorContext& ctx) override {
        Y_ENSURE(op->IsSnapshotTx());

        TActiveTransaction* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        const auto& record = tx->GetSnapshotTx();
        if (record.HasChecksumCheckpoint()) {
            return PublishCheckpoint(op, record.GetChecksumCheckpoint(), txc, ctx);
        }
        if (!record.HasCreateVolatileSnapshot()) {
            return EExecutionStatus::Executed;
        }

        const auto& params = record.GetCreateVolatileSnapshot();

        ui64 ownerId = params.GetOwnerId();
        ui64 pathId = params.GetPathId();
        ui64 step = tx->GetStep();
        ui64 txId = tx->GetTxId();
        Y_ENSURE(step != 0);

        const TSnapshotKey key(ownerId, pathId, step, txId);

        ui64 flags = 0;
        TDuration timeout;
        if (params.HasTimeoutMs()) {
            flags |= TSnapshot::FlagTimeout;
            timeout = TDuration::MilliSeconds(params.GetTimeoutMs());
        }

        bool added = DataShard.GetSnapshotManager().AddSnapshot(
                txc.DB, key, params.GetName(), flags, timeout);

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());

        if (added) {
            DataShard.GetSnapshotManager().InitSnapshotExpireTime(key, ctx.Now());
            DataShard.PlanCleanup(ctx);

            return EExecutionStatus::ExecutedNoMoreRestarts;
        } else {
            return EExecutionStatus::Executed;
        }
    }

    void Complete(TOperation::TPtr op, const TActorContext&) override {
        if (!op->ChangeRecords().empty()) {
            DataShard.EnqueueChangeRecords(std::move(op->ChangeRecords()));
            DataShard.EmitHeartbeats();
        }
    }

private:
    EExecutionStatus PublishCheckpoint(const TOperation::TPtr& op, const NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint,
            TTransactionContext& txc, const TActorContext& ctx) {
        const auto& metadata = checkpoint.GetMeta();
        const auto tableId = TPathId::FromProto(metadata.GetTableId());
        if (const auto error = ValidateCheckpointTargets(tableId, metadata); !error.empty()) {
            BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::ABORTED)->AddError(NKikimrTxDataShard::TError::SCHEME_ERROR, error);
            return EExecutionStatus::Executed;
        }

        const TRowVersion version(op->GetStep(), op->GetTxId());
        const TSnapshotKey key(tableId, version.Step, version.TxId);
        RetainCheckpointSnapshot(key, TInstant::MicroSeconds(checkpoint.GetDeadlineUs()), txc, ctx);
        PersistCheckpointRecords(op, checkpoint, tableId, version, txc);

        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());
        return EExecutionStatus::DelayCompleteNoMoreRestarts;
    }

    TString ValidateCheckpointTargets(const TPathId& tableId, const NKikimrChangeExchange::TCdcChecksumMetadata& metadata) const {
        const auto* table = DataShard.GetUserTables().FindPtr(tableId.LocalPathId);
        if (!table || (*table)->GetTableSchemaVersion() != metadata.GetTableSchemaVersion()) {
            return "Checksum table changed since prepare";
        }

        for (const auto& pathId : metadata.GetStreamPathIds()) {
            const auto feedId = TPathId::FromProto(pathId);
            const auto* feed = (*table)->CdcStreams.FindPtr(feedId);
            if (!feed) {
                return TStringBuilder() << "Changefeed " << feedId << " disappeared since prepare";
            }
            if (feed->State != NKikimrSchemeOp::ECdcStreamStateReady) {
                return TStringBuilder() << "Changefeed " << feedId << " is no longer ready";
            }
            if (!IsYdbJsonChangefeedFormat(feed->Format)) {
                return TStringBuilder() << "Changefeed " << feedId << " must use JSON or INTEROPERABLE_JSON for checksum publication";
            }
        }
        return {};
    }

    void RetainCheckpointSnapshot(const TSnapshotKey& key, TInstant deadline, TTransactionContext& txc, const TActorContext& ctx) {
        const auto now = ctx.Now();
        const auto timeout = Max(deadline - now, TDuration::MilliSeconds(1));
        auto& snapshots = DataShard.GetSnapshotManager();
        if (snapshots.AddSnapshot(txc.DB, key, "cdc-checksum", TSnapshot::FlagTimeout, timeout)) {
            snapshots.InitSnapshotExpireTime(key, now);
            DataShard.PlanCleanup(ctx);
        }
    }

    void PersistCheckpointRecords(const TOperation::TPtr& op, const NKikimrChangeExchange::TCdcChecksumCheckpoint& checkpoint,
            const TPathId& tableId, TRowVersion version, TTransactionContext& txc) {
        auto record = checkpoint;
        auto& metadata = *record.MutableMeta();
        metadata.SetSnapshotStep(version.Step);
        metadata.SetSnapshotTxId(version.TxId);
        metadata.ClearStreamPathIds();
        const auto body = record.SerializeAsString();

        NIceDb::TNiceDb db(txc.DB);
        for (const auto& pathId : checkpoint.GetMeta().GetStreamPathIds()) {
            op->ChangeRecords().push_back(DataShard.PersistChecksumRecord(db, TChangeRecord::EKind::CdcChecksumCheckpoint, version, tableId,
                metadata.GetTableSchemaVersion(), TPathId::FromProto(pathId), body));
        }
    }
};

THolder<TExecutionUnit> CreateCreateVolatileSnapshotUnit(
        TDataShard& dataShard,
        TPipeline& pipeline)
{
    return THolder(new TCreateVolatileSnapshotUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr
