#include "datashard_txs.h"
#include "datashard_active_transaction.h"

namespace NKikimr {
namespace NDataShard {

using namespace NTabletFlatExecutor;

/// Get
TDataShard::TTxGetS3Upload::TTxGetS3Upload(
    TDataShard* ds,
    TEvDataShard::TEvGetS3Upload::TPtr ev)
    : TBase(ds)
    , Ev(std::move(ev))
{ }

bool TDataShard::TTxGetS3Upload::Execute(TTransactionContext& txc, const TActorContext&) {
    txc.DB.NoMoreReadsForTx();

    if (const auto* upload = Self->S3Uploads.Find(Ev->Get()->TxId)) {
        Reply.Reset(new TEvDataShard::TEvS3Upload(*upload));
        if (upload->Status == TS3Upload::EStatus::Complete) {
            if (const auto* op = Self->FindSchemaTx(Ev->Get()->TxId); op && !op->Done) {
                const auto& pending = op->TableShardDigest.GetPending();
                if (pending.GetUploadId() == upload->Id) {
                    Reply->TableShardDigest = pending.GetDigest();
                }
            }
        }
    } else {
        Reply.Reset(new TEvDataShard::TEvS3Upload);
    }

    return true;
}

void TDataShard::TTxGetS3Upload::Complete(const TActorContext& ctx) {
    Y_ENSURE(Reply);
    ctx.Send(Ev->Get()->ReplyTo, Reply.Release(), 0, Ev->Cookie);
}

/// Store id
TDataShard::TTxStoreS3UploadId::TTxStoreS3UploadId(
    TDataShard* ds,
    TEvDataShard::TEvStoreS3UploadId::TPtr ev)
    : TBase(ds)
    , Ev(std::move(ev))
{ }

bool TDataShard::TTxStoreS3UploadId::Execute(TTransactionContext& txc, const TActorContext&) {
    txc.DB.NoMoreReadsForTx();

    const auto& msg = *Ev->Get();
    const auto& upload = Self->S3Uploads.Store(txc.DB, msg.TxId, msg.UploadId);
    Reply.Reset(new TEvDataShard::TEvS3Upload(upload));

    return true;
}

void TDataShard::TTxStoreS3UploadId::Complete(const TActorContext& ctx) {
    Y_ENSURE(Reply);
    ctx.Send(Ev->Get()->ReplyTo, Reply.Release(), 0, Ev->Cookie);
}

/// Change status
TDataShard::TTxChangeS3UploadStatus::TTxChangeS3UploadStatus(
    TDataShard* ds,
    TEvDataShard::TEvChangeS3UploadStatus::TPtr ev)
    : TBase(ds)
    , Ev(std::move(ev))
{ }

bool TDataShard::TTxChangeS3UploadStatus::Execute(TTransactionContext& txc, const TActorContext&) {
    txc.DB.NoMoreReadsForTx();

    auto& msg = *Ev->Get();
    const auto& upload = Self->S3Uploads.ChangeStatus(txc.DB, msg.TxId, msg.Status, std::move(msg.Error), std::move(msg.Parts));
    Reply.Reset(new TEvDataShard::TEvS3Upload(upload));
    if (auto* op = Self->FindSchemaTx(msg.TxId); op && !op->Done) {
        NIceDb::TNiceDb db(txc.DB);
        auto row = db.Table<Schema::SchemaOperations>().Key(msg.TxId);
        auto& pending = msg.PendingTableShardDigest;
        if (msg.Status == TS3Upload::EStatus::Complete
            && pending.GetUploadId() == upload.Id
            && !pending.GetDigest().empty()) {
            Reply->TableShardDigest = pending.GetDigest();
            *op->TableShardDigest.MutablePending() = std::move(pending);
            row.Update<Schema::SchemaOperations::TableShardDigest>(
                op->TableShardDigest.SerializeAsString());
        } else if (op->TableShardDigest.HasPending()) {
            // An abandoned upload must not leave a digest for its replacement
            op->TableShardDigest.Clear();
            row.UpdateToNull<Schema::SchemaOperations::TableShardDigest>();
        }
    }

    return true;
}

void TDataShard::TTxChangeS3UploadStatus::Complete(const TActorContext& ctx) {
    Y_ENSURE(Reply);
    ctx.Send(Ev->Get()->ReplyTo, Reply.Release(), 0, Ev->Cookie);
}

}   // namespace NDataShard
}   // namespace NKikimr
