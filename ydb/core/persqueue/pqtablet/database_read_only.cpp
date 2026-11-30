#include "pq_impl.h"
#include "pq_impl_types.h"

#include <ydb/public/lib/base/msgbus_status.h>

#include <ydb/core/base/appdata.h>
#include <util/generic/algorithm.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

namespace NKikimr::NPQ {

void TPersQueue::NotifyPartitionsDatabaseReadOnly(const TActorContext& ctx) {
    for (const auto& [_, partition] : Partitions) {
        auto status = MakeHolder<TEvPQ::TEvSubDomainStatus>(SubDomainOutOfSpace);
        status->Record.SetDatabaseReadOnly(DatabaseReadOnly.GetReadOnly());
        ctx.Send(partition.Actor, status.Release());
    }
}

bool TPersQueue::ReadDatabaseReadOnly(const NKikimrClient::TKeyValueResponse::TReadResult& read,
    const TActorContext& ctx)
{
    if (read.GetStatus() == NKikimrProto::NODATA) {
        return true;
    }
    if (read.GetStatus() != NKikimrProto::OK || !DatabaseReadOnly.ParseFromString(read.GetValue())) {
        // Do not serve writes if a durable fence cannot be recovered.
        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill);
        return false;
    }
    return true;
}

void TPersQueue::EndWriteDatabaseReadOnly(const NKikimrClient::TResponse& response,
    const TActorContext& ctx)
{
    if (response.GetStatus() != NMsgBusProxy::MSTATUS_OK || response.WriteResultSize() != 1
        || response.GetWriteResult(0).GetStatus() != NKikimrProto::OK)
    {
        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill);
        return;
    }
    DatabaseReadOnlyPersisting = false;
}

void TPersQueue::Handle(TEvPersQueue::TEvDatabaseReadOnly::TPtr& ev, const TActorContext& ctx) {
    auto response = MakeHolder<TEvPersQueue::TEvDatabaseReadOnlyResult>();
    const auto& request = ev->Get()->Record;
    auto& result = response->Record;
    result.SetTabletId(TabletID());
    result.SetEpoch(request.GetEpoch());
    result.SetReadOnly(request.GetReadOnly());
    result.SetStatus(Ydb::StatusIds::SUCCESS);
    auto reply = [&] {
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
    };
    if (!InitCompleted) {
        result.SetIssue("PQ tablet is initializing");
        return reply();
    }
    if (!request.GetEpoch() || request.GetDatabasePath() != Config.GetYdbDatabasePath()
        || (Config.HasId() && Config.GetId().GetOwnerId() != request.GetSchemeShardId())
        || (DatabaseReadOnly.HasSchemeShardId()
            && (DatabaseReadOnly.GetSchemeShardId() != request.GetSchemeShardId()
                || DatabaseReadOnly.GetDomainPathId() != request.GetDomainPathId())))
    {
        result.SetReady(true);
        result.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
        result.SetIssue("PQ tablet does not belong to the requested database");
        return reply();
    }
    if (request.GetEpoch() < DatabaseReadOnly.GetEpoch()
        || (request.GetEpoch() == DatabaseReadOnly.GetEpoch()
            && request.GetReadOnly() != DatabaseReadOnly.GetReadOnly()))
    {
        result.SetReady(true);
        result.SetStatus(Ydb::StatusIds::ABORTED);
        result.SetIssue("Stale or conflicting database transition");
        return reply();
    }
    if (DatabaseReadOnlyPersisting) {
        result.SetIssue("Persisting PQ database read-only state");
        return reply();
    }
    if (request.GetEpoch() > DatabaseReadOnly.GetEpoch()) {
        DatabaseReadOnly.CopyFrom(request);
        DatabaseReadOnly.ClearAcceptedTxIds();
        for (const auto& [txId, _] : Txs) {
            DatabaseReadOnly.AddAcceptedTxIds(txId);
        }
        for (const auto& pending : EvProposeTransactionQueue) {
            DatabaseReadOnly.AddAcceptedTxIds(pending->GetRecord().GetTxId());
        }
        // Only pre-fence client mutations matter. CDC/mirrorer can continue
        // indefinitely and must not extend the drain boundary.
        DatabaseReadOnlyPendingCookies = ClientMutationCookies;
        DatabaseReadOnlyPersisting = true;
        auto persist = MakeHolder<TEvKeyValue::TEvRequest>();
        persist->Record.SetCookie(WRITE_DATABASE_READ_ONLY_COOKIE);
        auto& write = *persist->Record.AddCmdWrite();
        write.SetKey("_database_read_only");
        write.SetValue(DatabaseReadOnly.SerializeAsString());
        write.SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
        ctx.Send(ctx.SelfID, persist.Release());
        NotifyPartitionsDatabaseReadOnly(ctx);
        result.SetIssue("Persisting PQ database read-only state");
        return reply();
    }
    bool pendingTx = false;
    for (const auto txId : DatabaseReadOnly.GetAcceptedTxIds()) {
        pendingTx |= Txs.contains(txId) || AnyOf(EvProposeTransactionQueue, [&](const auto& pending) {
            return pending->GetRecord().GetTxId() == txId;
        });
    }
    result.SetReady(!DatabaseReadOnly.GetReadOnly()
        || (DatabaseReadOnlyPendingCookies.empty() && !pendingTx));
    if (!result.GetReady()) {
        result.SetIssue("Waiting for pre-fence PQ writes and transactions");
    }
    reply();
}

} // namespace NKikimr::NPQ
