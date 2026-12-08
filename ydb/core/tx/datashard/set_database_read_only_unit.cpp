#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

namespace NKikimr::NDataShard {

class TSetDatabaseReadOnlyUnit : public TExecutionUnit {
public:
    TSetDatabaseReadOnlyUnit(TDataShard& shard, TPipeline& pipeline)
        : TExecutionUnit(EExecutionUnitKind::SetDatabaseReadOnly, false, shard, pipeline)
    {}

    bool IsReadyToExecute(TOperation::TPtr) const override { return true; }

    EExecutionStatus Execute(TOperation::TPtr op, TTransactionContext& txc,
            const TActorContext&) override {
        auto* tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx && tx->GetSchemeTx().HasSetDatabaseReadOnly());
        const auto& request = tx->GetSchemeTx().GetSetDatabaseReadOnly();
        auto state = DataShard.DatabaseReadOnly;
        if (request.GetVersion() > state.GetVersion()) {
            const auto cancelledVersion = state.GetCancelledVersion();
            state.Clear();
            state.SetCancelledVersion(cancelledVersion);
            state.SetVersion(request.GetVersion());
            state.SetStage(request.GetStage());
            state.SetModeTxId(op->GetTxId());
            state.SetModeStep(op->GetStep());
            for (const auto& [txId, accepted] : DataShard.TransQueue.GetTxsInFly()) {
                if (txId != op->GetTxId() && !accepted->IsReadOnly() && !accepted->IsImmediate()) {
                    state.AddAcceptedTxIds(txId);
                }
            }
            txc.DB.NoMoreReadsForTx();
            NIceDb::TNiceDb db(txc.DB);
            DataShard.PersistSys(db, TDataShard::Schema::Sys_DatabaseReadOnly, state.SerializeAsString());
            if (state.GetStage() != NKikimrTxDataShard::TDatabaseReadOnlyState::OPEN) {
                // Close admission now, so a new prepare cannot slip between
                // capturing accepted TxIds and the mode's durable commit.
                DataShard.DatabaseReadOnly = state;
                DataShard.DatabaseReadOnlyAcceptedTxIds.clear();
                for (auto txId : state.GetAcceptedTxIds()) {
                    DataShard.DatabaseReadOnlyAcceptedTxIds.insert(txId);
                }
            }
            const ui64 appliedVersion = state.GetVersion();
            const TRowVersion appliedTx(op->GetStep(), op->GetTxId());
            txc.DB.OnPersistent([self = &DataShard, appliedVersion, appliedTx] {
                // OnCommit precedes log persistence. Keep the externally visible
                // proof separate from the mode used for conservative admission.
                if (appliedVersion > self->DatabaseReadOnlyAppliedVersion) {
                    self->DatabaseReadOnlyAppliedVersion = appliedVersion;
                    self->DatabaseReadOnlyAppliedTx = appliedTx;
                }
            });
            // Opening and all externally visible acknowledgements follow commit.
            txc.DB.OnCommit([self = &DataShard, state = std::move(state)]() mutable {
                self->DatabaseReadOnly = std::move(state);
                self->DatabaseReadOnlyAcceptedTxIds.clear();
                for (auto txId : self->DatabaseReadOnly.GetAcceptedTxIds()) {
                    self->DatabaseReadOnlyAcceptedTxIds.insert(txId);
                }
            });
        }
        BuildResult(op, NKikimrTxDataShard::TEvProposeTransactionResult::COMPLETE);
        op->Result()->SetStepOrderId(op->GetStepOrder().ToPair());
        return EExecutionStatus::DelayCompleteNoMoreRestarts;
    }

    void Complete(TOperation::TPtr, const TActorContext&) override {
        if (!DataShard.IsDatabaseReadOnly()) {
            DataShard.EmitHeartbeats();
        }
    }
};

THolder<TExecutionUnit> CreateSetDatabaseReadOnlyUnit(TDataShard& shard, TPipeline& pipeline) {
    return MakeHolder<TSetDatabaseReadOnlyUnit>(shard, pipeline);
}

} // namespace NKikimr::NDataShard
