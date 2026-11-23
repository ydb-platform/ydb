#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#include <ydb/core/protos/change_exchange.pb.h>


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

    EExecutionStatus PublishCheckpoint(
        TOperation::TPtr op, NKikimrChangeExchange::TCdcChecksumCheckpoint checkpoint, TTransactionContext& txc, const TActorContext& ctx) {
        auto& metadata = *checkpoint.MutableMeta();
        const auto pathId = TPathId::FromProto(metadata.GetTableId());
        const auto* current = DataShard.GetUserTables().FindPtr(pathId.LocalPathId);
        if (!current || (*current)->GetTableSchemaVersion() != metadata.GetTableSchemaVersion()) {
            BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::ABORTED)->AddError(NKikimrTxDataShard::TError::SCHEME_ERROR,
                "Checksum table changed since prepare");
            return EExecutionStatus::Executed;
        }
        const auto& table = **current;
        if (AnyOf(metadata.GetStreams(), [&](const auto& stream) {
                const auto* feed = table.CdcStreams.FindPtr(TPathId::FromProto(stream.GetPathId()));
                return !feed || feed->State != NKikimrSchemeOp::ECdcStreamStateReady || feed->Format != NKikimrSchemeOp::ECdcStreamFormatJson;
            })) {
            BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::ABORTED)->AddError(NKikimrTxDataShard::TError::SCHEME_ERROR,
                "Selected changefeed changed since prepare");
            return EExecutionStatus::Executed;
        }
        const TRowVersion version(op->GetStep(), op->GetTxId());
        metadata.SetSnapshotStep(version.Step);
        metadata.SetSnapshotTxId(version.TxId);
        const TSnapshotKey key(pathId, version.Step, version.TxId);
        const auto now = ctx.Now();
        const auto timeout = Max(TInstant::MicroSeconds(checkpoint.GetDeadlineUs()), now) - now;
        if (DataShard.GetSnapshotManager().AddSnapshot(
                txc.DB, key, "cdc-checksum", TSnapshot::FlagTimeout, Max(timeout, TDuration::MilliSeconds(1)))) {
            DataShard.GetSnapshotManager().InitSnapshotExpireTime(key, now);
            DataShard.PlanCleanup(ctx);
        }
        NIceDb::TNiceDb db(txc.DB);
        const auto streams = std::move(*metadata.MutableStreams());
        for (const auto& stream : streams) {
            metadata.ClearStreams();
            *metadata.AddStreams() = stream;
            checkpoint.SetPartitionCount(stream.PartitionIdsSize());
            op->ChangeRecords().push_back(DataShard.PersistChecksumRecord(db, TChangeRecord::EKind::CdcChecksumCheckpoint, version, pathId,
                table.GetTableSchemaVersion(), TPathId::FromProto(stream.GetPathId()), checkpoint.SerializeAsString()));
        }
        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());
        return EExecutionStatus::DelayCompleteNoMoreRestarts;
    }

    void Complete(TOperation::TPtr op, const TActorContext&) override {
        if (!op->ChangeRecords().empty()) {
            DataShard.EnqueueChangeRecords(std::move(op->ChangeRecords()));
            DataShard.EmitHeartbeats();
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
