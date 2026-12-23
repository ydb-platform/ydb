#include "datashard_impl.h"
#include "datashard_pipeline.h"
#include "execution_unit_ctors.h"

#include <ydb/core/tx/locks/time_counters.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TBuildAndWaitDependenciesUnit : public TExecutionUnit {
public:
    TBuildAndWaitDependenciesUnit(TDataShard &dataShard,
                                  TPipeline &pipeline);
    ~TBuildAndWaitDependenciesUnit() override;

    bool HasDirectBlockers(const TOperation::TPtr& op) const;

    bool IsReadyToExecute(TOperation::TPtr op) const override;
    EExecutionStatus Execute(TOperation::TPtr op,
                             TTransactionContext &txc,
                             const TActorContext &ctx) override;
    void Complete(TOperation::TPtr op,
                  const TActorContext &ctx) override;

private:
    void BuildDependencies(const TOperation::TPtr &op);
    bool BuildVolatileDependencies(const TOperation::TPtr &op);
};

TBuildAndWaitDependenciesUnit::TBuildAndWaitDependenciesUnit(TDataShard &dataShard,
                                                             TPipeline &pipeline)
    : TExecutionUnit(EExecutionUnitKind::BuildAndWaitDependencies, false, dataShard, pipeline)
{
}

TBuildAndWaitDependenciesUnit::~TBuildAndWaitDependenciesUnit()
{
}

/**
 * Returns true if operation has blockers that prevent it from starting
 */
bool TBuildAndWaitDependenciesUnit::HasDirectBlockers(const TOperation::TPtr& op) const
{
    Y_DEBUG_ABORT_UNLESS(op->IsWaitingDependencies());

    return !op->GetDependencies().empty()
        || !op->GetSpecialDependencies().empty()
        || op->HasVolatileDependencies();
}

bool TBuildAndWaitDependenciesUnit::IsReadyToExecute(TOperation::TPtr op) const
{
    // Dependencies were not built yet. Allow to execute to build dependencies.
    if (!op->IsWaitingDependencies())
        return true;

    // Perform fast checks for existing blockers
    if (HasDirectBlockers(op))
        return false;

    // Looks like nothing else is preventing us from starting
    return true;
}

EExecutionStatus TBuildAndWaitDependenciesUnit::Execute(TOperation::TPtr op,
                                                        TTransactionContext &txc,
                                                        const TActorContext &ctx)
{
    const auto* activeTx = op->IsSchemeTx() ? dynamic_cast<const TActiveTransaction*>(op.Get()) : nullptr;
    const bool setDatabaseReadOnly = activeTx
        && activeTx->GetSchemeTxType() == TSchemaOperation::ETypeSetDatabaseReadOnly;

    // Build dependencies if not yet.
    if (!op->IsWaitingDependencies()) {
        if (setDatabaseReadOnly) {
            // This changes admission, not table schema or rows. Register the
            // operation normally, but let accepted writes drain after fencing.
            op->ResetCurrentTimer();
        } else {
            BuildDependencies(op);
            BuildVolatileDependencies(op);
        }

        // After dependencies are built we can add operation to active ops.
        // For planned operations it means we can load and process the next
        // one.
        Pipeline.AddActiveOp(op);
        Pipeline.AddExecuteBlocker(op);
        op->SetWaitingDependenciesFlag();

        if (!op->IsImmediate()) {
            if (Pipeline.RemoveProposeDelayer(op->GetTxId())) {
                DataShard.CheckDelayedProposeQueue(ctx);
            }

            // We have added a new operation to dependency tracker
            // This means our unreadable edge may have changed and we need
            // to activate some waiting snapshot reads
            Pipeline.ActivateWaitingTxOps(ctx);
        }

        if (!IsReadyToExecute(op)) {
            // Cache write keys while operation waits in the queue
            Pipeline.RegisterDistributedWrites(op, txc.DB);

            TActiveTransaction *tx = dynamic_cast<TActiveTransaction*>(op.Get());
            if (tx) {
                // We should put conflicting tx into cache
                // or release its data.
                ui64 mem = tx->GetMemoryConsumption();
                if (DataShard.TryCaptureTxCache(mem)) {
                    tx->SetTxCacheUsage(mem);
                } else {
                    YDB_LOG_INFO_CTX(ctx, "TBuildAndWaitDependenciesUnit::Execute: released data for tx",
                        {"tabletId", DataShard.TabletID()},
                        {"txId", tx->GetTxId()});

                    DataShard.IncCounter(COUNTER_INACTIVE_TX_DATA_RELEASES);
                    tx->ReleaseTxData(txc, ctx);
                }
            }

            DataShard.IncCounter(COUNTER_TX_WAIT_ORDER);

            return EExecutionStatus::Continue;
        }
    } else if (!setDatabaseReadOnly && BuildVolatileDependencies(op)) {
        // We acquired new volatile dependencies, wait for them too
        Y_ENSURE(!IsReadyToExecute(op));
        return EExecutionStatus::Continue;
    }

    DataShard.IncCounter(COUNTER_WAIT_DEPENDENCIES_LATENCY_MS, op->GetCurrentElapsedAndReset().MilliSeconds());

    op->ResetWaitingDependenciesFlag();
    op->MarkAsExecuting();

    return EExecutionStatus::Executed;
}

void TBuildAndWaitDependenciesUnit::BuildDependencies(const TOperation::TPtr &op) {
    TMicrosecTimerCounter measureBuildDependencies(DataShard, COUNTER_BUILD_DEPENDENCIES_USEC);

    Pipeline.GetDepTracker().AddOperation(op);

    // Scheme operations must have a hard dependency on non-completed earlier
    // operations, even when those operations are using a snapshot. Snapshots
    // don't preserve schema, so dropping columns or tables is unsafe until
    // they are completed.
    if (op->IsSchemeTx() && !op->IsReadOnly()) {
        auto *tx = dynamic_cast<TActiveTransaction*>(op.Get());
        Y_ENSURE(tx, "cannot cast operation of kind " << op->GetKind());

        for (const auto &pr : Pipeline.GetActivePlannedOps()) {
            Y_ENSURE(pr.first < op->GetStepOrder(),
                "unexpected tx " << pr.first.ToString()
                << " when adding " << op->GetStepOrder().ToString());
            if (!op->IsCompleted()) {
                op->AddSpecialDependency(pr.second);
            }
        }

        // For DropTable we must also wait for all immediate operations to complete
        auto &schemeTx = tx->GetSchemeTx();
        if (schemeTx.HasDropTable()) {
            for (const auto &pr : Pipeline.GetImmediateOps()) {
                op->AddSpecialDependency(pr.second);
            }
        }
    }

    op->ResetCurrentTimer();
}

bool TBuildAndWaitDependenciesUnit::BuildVolatileDependencies(const TOperation::TPtr &op) {
    // Scheme operations wait for earlier volatile transactions. A snapshot marked as a global writer
    // publishes a checksum checkpoint. Volatile writes get their CDC order at commit, so the checkpoint
    // must also wait to avoid reaching the destination before a write included in the source snapshot.
    if (op->IsSchemeTx() || (op->IsSnapshotTx() && op->HasGlobalWriterFlag())) {
        TRowVersion current(op->GetStep(), op->GetTxId());
        for (auto* info : DataShard.GetVolatileTxManager().GetVolatileTxByVersion()) {
            if (current < info->Version) {
                break;
            }
            op->AddVolatileDependency(info->TxId);
            bool added = DataShard.GetVolatileTxManager()
                .AttachWaitingRemovalOperation(info->TxId, op->GetTxId());
            Y_ENSURE(added);
        }
    }

    return op->HasVolatileDependencies();
}

void TBuildAndWaitDependenciesUnit::Complete(TOperation::TPtr,
                                             const TActorContext &)
{
}

THolder<TExecutionUnit> CreateBuildAndWaitDependenciesUnit(TDataShard &dataShard,
                                                           TPipeline &pipeline)
{
    return THolder(new TBuildAndWaitDependenciesUnit(dataShard, pipeline));
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

