#include "pq_impl.h"
#include "pq_impl_types.h"

#include <ydb/public/lib/base/msgbus_status.h>

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/path.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <util/generic/algorithm.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>

namespace NKikimr::NPQ {

bool TPersQueue::CheckDatabaseReadOnlyIdentity(ui64 owner, const TString& database, const TActorContext& ctx) {
    if (database != Config.GetYdbDatabasePath()) {
        return false;
    }
    if (Config.HasId()) {
        return Config.GetId().GetOwnerId() == owner;
    }
    if (DatabaseReadOnly.HasSchemeShardId()) {
        return DatabaseReadOnly.GetSchemeShardId() == owner;
    }
    if (DatabaseReadOnlyResolvedOwner) {
        return DatabaseReadOnlyResolvedOwner == owner;
    }
    // Legacy topic configs can lack Id. The request cannot appoint its own
    // owner: resolve our configured topic and verify actual tablet membership.
    if (ctx.Now() >= DatabaseReadOnlyIdentityRetry && !Config.GetTopicPath().empty()) {
        DatabaseReadOnlyIdentityRetry = ctx.Now() + TDuration::Seconds(1);
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        navigate->DatabaseName = Config.GetYdbDatabasePath();
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(Config.GetTopicPath());
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTopic;
        entry.SyncVersion = true;
        entry.ShowPrivatePath = true;
        ctx.Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()));
    }
    DatabaseReadOnlyIssue = "Waiting for trusted topic owner metadata from SchemeCache";
    return false;
}

void TPersQueue::Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext&) {
    const auto& entries = ev->Get()->Request->ResultSet;
    if (entries.size() != 1 || entries.front().Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok) {
        return;
    }
    const auto& entry = entries.front();
    if (CombinePath(entry.Path.begin(), entry.Path.end()) != CanonizePath(Config.GetTopicPath())
        || !entry.PQGroupInfo || !entry.DomainInfo)
    {
        return;
    }
    if (!AnyOf(entry.PQGroupInfo->Description.GetPartitions(), [&](const auto& partition) {
        return partition.GetTabletId() == TabletID();
    })) {
        return;
    }
    DatabaseReadOnlyResolvedOwner = entry.DomainInfo->ExtractSchemeShard();
    DatabaseReadOnlyIssue.clear();
}

bool TPersQueue::IsDatabaseReadOnlyCommitAllowed(const TString& name, bool kafkaApi) const {
    const auto* consumer = GetConsumer(Config, name);
    return !kafkaApi && (DatabaseReadOnly.GetAsyncReplication()
        || (DatabaseReadOnlyPending && DatabaseReadOnlyPending->GetAsyncReplication())
        || (consumer && consumer->GetType() == NKikimrPQ::TPQTabletConfig::CONSUMER_TYPE_REPLICATION));
}

bool TPersQueue::IsDatabaseReadOnlyAppliedToPartitions() const {
    return DatabaseReadOnlyPendingPartitions.empty() && DatabaseReadOnlyPendingPartitionCreations.empty();
}

void TPersQueue::NotifyPartitionDatabaseReadOnly(const TPartitionId& partitionId, const TActorContext& ctx) {
    const auto& partition = Partitions.at(partitionId);
    if (!partition.Actor) {
        // A supportive partition is registered before its metadata is durable
        // and before an actor can be created. It is still part of the barrier.
        DatabaseReadOnlyPendingPartitionCreations.insert(partitionId);
        return;
    }
    DatabaseReadOnlyPendingPartitionCreations.erase(partitionId);
    DatabaseReadOnlyPendingPartitions.insert(partition.Actor);
    DatabaseReadOnlyPendingPartitionDrains.insert(partition.Actor);
    auto status = MakeHolder<TEvPQ::TEvSubDomainStatus>(SubDomainStatus);
    if (!SubDomainStatus.HasSubDomainDiskQuotaExceeded()) {
        status->Record.SetSubDomainDiskQuotaExceeded(false);
        status->Record.SetSpaceStatusKnown(false);
    }
    status->Record.SetDatabaseReadOnly(DatabaseReadOnly.GetReadOnly());
    status->Record.SetDatabaseReadOnlyVersion(DatabaseReadOnly.GetVersion());
    ctx.Send(partition.Actor, status.Release());
}

void TPersQueue::NotifyPartitionsDatabaseReadOnly(const TActorContext& ctx) {
    DatabaseReadOnlyPendingPartitions.clear();
    DatabaseReadOnlyPendingPartitionDrains.clear();
    DatabaseReadOnlyPendingPartitionCreations.clear();
    for (const auto& [partitionId, _] : Partitions) {
        NotifyPartitionDatabaseReadOnly(partitionId, ctx);
    }
}

void TPersQueue::TryResumeDatabaseReadOnly(const TActorContext& ctx) {
    if (!IsDatabaseReadOnlyAppliedToPartitions()) {
        return;
    }
    if (auto* tx = GetTransaction(ctx, DatabaseReadOnly.GetModeTxId());
        tx && tx->Kind == NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY && tx->Step != Max<ui64>())
    {
        TryExecuteTxs(ctx, *tx);
        TryWriteTxs(ctx);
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
    if (!DatabaseReadOnly.HasReadOnly() || !DatabaseReadOnly.HasVersion()) {
        DatabaseReadOnlyIssue = "Incomplete durable READ_ONLY state; client admission remains closed during initialization";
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
    if (DatabaseReadOnlyPending) {
        DatabaseReadOnly = std::move(*DatabaseReadOnlyPending);
        DatabaseReadOnlyPending.Clear();
    }
    NotifyPartitionsDatabaseReadOnly(ctx);
    TryResumeDatabaseReadOnly(ctx);
}

void TPersQueue::Handle(TEvPersQueue::TEvDatabaseReadOnly::TPtr& ev, const TActorContext& ctx) {
    auto response = MakeHolder<TEvPersQueue::TEvDatabaseReadOnlyResult>();
    const auto& request = ev->Get()->Record;
    auto& result = response->Record;
    result.SetTabletId(TabletID());
    result.SetVersion(request.GetVersion());
    result.SetReadOnly(request.GetReadOnly());
    result.SetStatus(Ydb::StatusIds::SUCCESS);
    result.SetTxId(request.GetModeTxId());
    const auto modeTx = Txs.find(DatabaseReadOnly.GetModeTxId());
    result.SetModeApplied(InitCompleted && !DatabaseReadOnlyPersisting && IsDatabaseReadOnlyAppliedToPartitions()
        && request.GetVersion() == DatabaseReadOnly.GetVersion()
        && (modeTx == Txs.end() || (modeTx->second.State >= NKikimrPQ::TTransaction::EXECUTED
            && !modeTx->second.WriteInProgress)));
    auto reply = [&] {
        ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie);
    };
    if (!InitCompleted) {
        result.SetIssue("PQ tablet is initializing");
        return reply();
    }
    if (!request.GetVersion() || request.GetDatabasePath() != Config.GetYdbDatabasePath()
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
    if (request.GetVersion() < DatabaseReadOnly.GetVersion()
        || (request.GetVersion() == DatabaseReadOnly.GetVersion()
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
    if (request.GetVersion() > DatabaseReadOnly.GetVersion()) {
        result.SetReady(true);
        result.SetStatus(Ydb::StatusIds::PRECONDITION_FAILED);
        result.SetIssue("Install READ_ONLY through a planned transaction before requesting drain");
        return reply();
    }
    bool pendingTx = false;
    for (const auto txId : DatabaseReadOnly.GetAcceptedTxIds()) {
        pendingTx |= Txs.contains(txId) || AnyOf(EvProposeTransactionQueue, [&](const auto& pending) {
            return pending->GetRecord().GetTxId() == txId;
        });
    }
    result.SetReady(IsDatabaseReadOnlyAppliedToPartitions()
        && (!DatabaseReadOnly.GetReadOnly() || (DatabaseReadOnlyPendingCookies.empty()
            && DatabaseReadOnlyPendingPartitionDrains.empty() && !pendingTx)));
    if (!result.GetReady()) {
        result.SetIssue(IsDatabaseReadOnlyAppliedToPartitions()
            ? "Waiting for pre-fence PQ writes, offset resets, transactions and partition drains"
            : "Waiting for PQ partition creation and READ_ONLY application acknowledgements");
    }
    reply();
}

bool TPersQueue::ApplyDatabaseReadOnly(TDistributedTransaction& tx, const TActorContext& ctx) {
    if (DatabaseReadOnlyPersisting) {
        return false;
    }
    if (DatabaseReadOnly.GetVersion() == tx.DatabaseReadOnly.GetVersion()) {
        return DatabaseReadOnly.GetModeTxId() == tx.TxId && DatabaseReadOnly.GetModeStep() == tx.Step
            && IsDatabaseReadOnlyAppliedToPartitions();
    }
    if (DatabaseReadOnly.GetVersion() > tx.DatabaseReadOnly.GetVersion()) {
        // Never reopen the tablet or acknowledge a stale planned transition.
        DatabaseReadOnlyIssue = "A newer database mode exists while an earlier planned transition is incomplete";
        return false;
    }
    DatabaseReadOnlyPending = tx.DatabaseReadOnly;
    auto& mode = *DatabaseReadOnlyPending;
    mode.ClearAcceptedTxIds();
    mode.SetCancelledVersion(DatabaseReadOnly.GetCancelledVersion());
    mode.SetModeTxId(tx.TxId);
    mode.SetModeStep(tx.Step);
    for (const auto& [txId, accepted] : Txs) {
        if (txId != tx.TxId && accepted.Kind == NKikimrPQ::TTransaction::KIND_DATA) {
            mode.AddAcceptedTxIds(txId);
        }
    }
    for (const auto& accepted : EvProposeTransactionQueue) {
        if (accepted->GetRecord().HasData()) {
            mode.AddAcceptedTxIds(accepted->GetRecord().GetTxId());
        }
    }
    DatabaseReadOnlyPendingCookies = ClientMutationCookies;
    DatabaseReadOnlyPersisting = true;
    auto persist = MakeHolder<TEvKeyValue::TEvRequest>();
    persist->Record.SetCookie(WRITE_DATABASE_READ_ONLY_COOKIE);
    auto& write = *persist->Record.AddCmdWrite();
    write.SetKey("_database_read_only");
    write.SetValue(mode.SerializeAsString());
    write.SetStorageChannel(NKikimrClient::TKeyValueRequest::INLINE);
    ctx.Send(ctx.SelfID, persist.Release());
    return false;
}

void TPersQueue::Handle(TEvPQ::TEvDatabaseReadOnlyApplied::TPtr& ev, const TActorContext& ctx) {
    if (ev->Get()->Version != DatabaseReadOnly.GetVersion()
        || ev->Get()->ReadOnly != DatabaseReadOnly.GetReadOnly()
        || !DatabaseReadOnlyPendingPartitions.contains(ev->Sender))
    {
        return;
    }
    DatabaseReadOnlyPendingPartitions.erase(ev->Sender);
    TryResumeDatabaseReadOnly(ctx);
}

bool TPersQueue::HandleDatabaseReadOnlyProposeRetry(const NKikimrPQ::TEvProposeTransaction& event,
    const TActorContext& ctx)
{
    const auto found = Txs.find(event.GetTxId());
    if (found == Txs.end()) {
        return false;
    }
    auto& tx = found->second;
    const auto& mode = event.GetDatabaseReadOnly();
    const auto& accepted = tx.DatabaseReadOnly;
    const auto source = ActorIdFromProto(event.GetSourceActor());
    auto abort = [&](const TString& reason) {
        SendProposeTransactionAbort(source, event.GetTxId(), NKikimrPQ::TError::ERROR, reason, ctx);
        return true;
    };
    if (tx.Kind != NKikimrPQ::TTransaction::KIND_DATABASE_READ_ONLY
        || mode.GetVersion() != accepted.GetVersion()
        || mode.GetReadOnly() != accepted.GetReadOnly()
        || mode.GetSchemeShardId() != accepted.GetSchemeShardId()
        || mode.GetDomainPathId() != accepted.GetDomainPathId()
        || mode.GetDatabasePath() != accepted.GetDatabasePath()
        || mode.GetCdcTopic() != accepted.GetCdcTopic()
        || mode.GetAsyncReplication() != accepted.GetAsyncReplication())
    {
        return abort("READ_ONLY proposal does not match the accepted transaction");
    }
    switch (tx.State) {
    case NKikimrPQ::TTransaction::PREPARING:
    case NKikimrPQ::TTransaction::PREPARED:
        // The ordinary queue sends PREPARED only after its write cycle commits.
        return false;
    case NKikimrPQ::TTransaction::PLANNING:
    case NKikimrPQ::TTransaction::PLANNED:
    case NKikimrPQ::TTransaction::CALCULATING:
    case NKikimrPQ::TTransaction::CALCULATED:
    case NKikimrPQ::TTransaction::WAIT_RS:
    case NKikimrPQ::TTransaction::EXECUTING:
        // A plan already exists. Rebind the reply to the current actor, but do
        // not prepare again or report COMPLETE before partition application.
        tx.SourceActor = source;
        return true;
    case NKikimrPQ::TTransaction::EXECUTED:
    case NKikimrPQ::TTransaction::WAIT_RS_ACKS:
    case NKikimrPQ::TTransaction::DELETING:
        if (tx.Step == Max<ui64>()) {
            return abort("READ_ONLY proposal has already been cancelled");
        }
        tx.SourceActor = source;
        SendEvProposeTransactionResult(ctx, tx);
        return true;
    case NKikimrPQ::TTransaction::CANCELED:
    case NKikimrPQ::TTransaction::EXPIRED:
    case NKikimrPQ::TTransaction::UNKNOWN:
    default:
        return abort("READ_ONLY proposal is no longer active");
    }
}

void TPersQueue::Handle(TEvPQ::TEvDatabaseReadOnlyDrained::TPtr& ev, const TActorContext&) {
    if (ev->Get()->Version == DatabaseReadOnly.GetVersion()
        && ev->Get()->ReadOnly == DatabaseReadOnly.GetReadOnly())
    {
        DatabaseReadOnlyPendingPartitionDrains.erase(ev->Sender);
    }
}

} // namespace NKikimr::NPQ
