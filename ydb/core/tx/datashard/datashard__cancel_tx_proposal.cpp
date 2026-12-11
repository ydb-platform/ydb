#include "datashard_txs.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_DATASHARD

namespace NKikimr {
namespace NDataShard {

class TDataShard::TTxCancelTransactionProposal : public NTabletFlatExecutor::TTransactionBase<TDataShard> {
public:
    TTxCancelTransactionProposal(TDataShard *self, const NKikimrTxDataShard::TEvCancelTransactionProposal& request);
    bool Execute(TTransactionContext &txc, const TActorContext &ctx) override;
    void Complete(const TActorContext &ctx) override;
    TTxType GetTxType() const override { return TXTYPE_CANCEL_TX_PROPOSAL; }
    bool IsKeyedOperation() const override { return false; }
private:
    const ui64 TxId;
    NKikimrTxDataShard::TEvCancelTransactionProposal Request;
    std::vector<std::unique_ptr<IEventHandle>> Replies;
    TMonotonic ReplyTs;
};

TDataShard::TTxCancelTransactionProposal::TTxCancelTransactionProposal(TDataShard *self,
                                                                              const NKikimrTxDataShard::TEvCancelTransactionProposal& request)
    : TBase(self)
    , TxId(request.GetTxId())
    , Request(request)
{
}

bool TDataShard::TTxCancelTransactionProposal::Execute(TTransactionContext &txc,
                                                              const TActorContext &ctx)
{
    if (Self->IsFollower()) {
        YDB_LOG_ERROR_CTX(ctx, "Unexpected TTxCancelTransactionProposal at tablet follower",
            {"tabletId", Self->TabletID()},
            {"txId", TxId});
        return true;
    }

    if (Self->State == TShardState::Offline || Self->State == TShardState::PreOffline) {
        YDB_LOG_DEBUG_CTX(ctx, "Ignoring TTxCancelTransactionProposal because the tablet is going offline",
            {"tabletId", Self->TabletID()},
            {"txId", TxId});
        return true;
    }

    YDB_LOG_DEBUG_CTX(ctx, "Start TTxCancelTransactionProposal",
        {"tabletId", Self->TabletID()},
        {"txId", TxId});

    if (Request.GetDatabaseReadOnlyVersion()
        && (Request.GetSchemeShardId() != Self->GetCurrentSchemeShardId()
            || !Self->GetDatabaseDomainPathId()
            || *Self->GetDatabaseDomainPathId() != TPathId(Request.GetDomainOwnerId(), Request.GetDomainLocalPathId())))
    {
        return true;
    }
    if (Request.GetDatabaseReadOnlyVersion()
        && Request.GetDatabaseReadOnlyVersion() <= Self->DatabaseReadOnly.GetVersion()) {
        return true;
    }
    const auto existing = Self->TransQueue.FindTxInFly(TxId);
    if (Request.GetDatabaseReadOnlyVersion() && existing && existing->GetStep()) {
        return true; // An already planned decision cannot be cancelled.
    }
    NIceDb::TNiceDb db(txc.DB);
    if (!Self->Pipeline.CancelPropose(db, ctx, TxId, Replies)) {
        // Page fault, try again
        return false;
    }

    if (Request.GetDatabaseReadOnlyVersion() > Self->DatabaseReadOnly.GetCancelledVersion()) {
        auto mode = Self->DatabaseReadOnly;
        mode.SetCancelledVersion(Request.GetDatabaseReadOnlyVersion());
        txc.DB.NoMoreReadsForTx();
        Self->PersistSys(db, Schema::Sys_DatabaseReadOnly, mode.SerializeAsString());
        // Publish this conservative rejection before the next proposal can run.
        Self->DatabaseReadOnlyCancellationPending = Max(Self->DatabaseReadOnlyCancellationPending, mode.GetCancelledVersion());
        txc.DB.OnPersistent([self = Self, version = mode.GetCancelledVersion()]() {
            // Attach exposes only the durable proof. OnCommit runs before the
            // executor persists its log, so it cannot publish this watermark.
            // Admission is already closed by the separate pending watermark.
            self->DatabaseReadOnly.SetCancelledVersion(Max(self->DatabaseReadOnly.GetCancelledVersion(), version));
        });
    }
    if (!Replies.empty() && !txc.DB.HasChanges()) {
        // We want to send confirmed replies when cleaning up volatile transactions
        ReplyTs = Self->ConfirmReadOnlyLease();
    }

    return true;
}

void TDataShard::TTxCancelTransactionProposal::Complete(const TActorContext &ctx)
{
    if (ReplyTs) {
        Self->SendConfirmedReplies(ReplyTs, std::move(Replies));
    } else {
        Self->SendCommittedReplies(std::move(Replies));
    }
    Self->CheckSplitCanStart(ctx);
}

void TDataShard::Handle(TEvDataShard::TEvCancelTransactionProposal::TPtr &ev, const TActorContext &ctx) {
    ui64 txId = ev->Get()->Record.GetTxId();
    YDB_LOG_DEBUG_CTX(ctx, "Got TEvDataShard::TEvCancelTransactionProposal",
        {"tabletId", TabletID()},
        {"txId", txId});

    const auto& request = ev->Get()->Record;
    if (request.GetDatabaseReadOnlyVersion()
        && (request.GetSchemeShardId() != GetCurrentSchemeShardId()
            || !GetDatabaseDomainPathId()
            || *GetDatabaseDomainPathId() != TPathId(request.GetDomainOwnerId(), request.GetDomainLocalPathId())))
    {
        return;
    }

    // Immediately remove any queued proposals with this txId from the ProposeQueue,
    // sending CANCELLED replies right away instead of waiting for their turn in the queue.
    ProposeQueue.Cancel(txId, [this, &ctx](const TProposeQueue::TItem& item) {
        SendCancelledProposeReply(item, ctx);
    });
    UpdateProposeQueueSize();

    // Cancel transactions that have already been proposed
    Execute(new TTxCancelTransactionProposal(this, ev->Get()->Record), ctx);
}

} // namespace NDataShard
} // namespace NKikimr


#undef YDB_LOG_THIS_FILE_COMPONENT

