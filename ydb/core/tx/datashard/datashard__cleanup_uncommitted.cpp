#include "datashard_impl.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr::NDataShard {

using namespace NTabletFlatExecutor;

class TDataShard::TTxCleanupUncommitted : public TTransactionBase<TDataShard> {
public:
    TTxCleanupUncommitted(TDataShard* self)
        : TTransactionBase(self)
    {}

    bool IsKeyedOperation() const override { return false; }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        if (Self->State != TShardState::Ready) {
            // We need to be very careful about cleaning up uncommitted changes
            // Avoid mistakes by waiting until shard restarts in a Ready state
            return true;
        }

        size_t removed = 0;
        for (const auto& pr : Self->TableInfos) {
            if (pr.second->IsReplicated() || pr.second->IsIncrementalRestore()) {
                // Replicated tables use uncommitted changes for replication
                // Since we don't track them we cannot know whether they leaked or not
                continue;
            }
            if (pr.second->HasAsyncIndexes() && Self->Pipeline.HasAlter()) {
                Self->DeferredCleanupUncommitted = true;
                continue;
            }

            auto localTid = pr.second->LocalTid;
            if (!txc.DB.GetScheme().GetTableInfo(localTid)) {
                // Note: this check is likely not needed, since all user tables
                // must be present in the Ready state, but make sure we don't
                // trip since this code always runs at startup.
                continue;
            }

            auto openTxs = txc.DB.GetOpenTxs(localTid);
            for (ui64 txId : openTxs) {
                if (Self->SysLocksTable().GetLocks().contains(txId)) {
                    // Changes are associated with a known lock
                    continue;
                }
                if (Self->GetVolatileTxManager().FindByCommitTxId(txId)) {
                    // Changes are associated with a known volatile tx
                    continue;
                }

                // TrackingOnly objects also count as known locks above. An
                // unknown open id has lost its metadata and must be aborted.
                if (removed >= 1000) {
                    // Avoid removing more than 1k transactions per transaction
                    Reschedule = true;
                    break;
                }

                // Remove otherwise untracked changes
                txc.DB.RemoveTx(localTid, txId);
                Self->AbortHnswIndexChanges(localTid, txId, txc.DB);
                ++removed;
            }

            if (Reschedule) {
                break;
            }
        }

        if (removed > 0) {
            YDB_LOG_WARN_CTX(ctx, "DataShard removed untracked uncommitted changes",
                {"tabletId", Self->TabletID()},
                {"removedCount", removed});
        }

        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Reschedule) {
            Self->CleanupUncommitted(ctx);
        }
    }

private:
    bool Reschedule = false;
};

void TDataShard::CleanupUncommitted(const TActorContext& ctx) {
    if (State == TShardState::Ready) {
        DeferredCleanupUncommitted = false;
        Execute(new TTxCleanupUncommitted(this), ctx);
    }
}

void TDataShard::ResumeDeferredCleanupUncommitted(const TActorContext& ctx) {
    if (DeferredCleanupUncommitted && !Pipeline.HasAlter()) {
        CleanupUncommitted(ctx);
    }
}

} // namespace NKikimr::NDataShard


#undef YDB_LOG_THIS_FILE_COMPONENT

