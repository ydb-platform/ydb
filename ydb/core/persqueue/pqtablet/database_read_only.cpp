#include "pq_impl.h"
#include "pq_impl_types.h"

#include <ydb/core/persqueue/public/pqdata_transaction_compat.h>
#include <ydb/core/persqueue/public/utils.h>
#include <ydb/core/base/path.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/public/api/protos/ydb_status_codes.pb.h>
#include <ydb/public/lib/base/msgbus_status.h>

#include <util/generic/algorithm.h>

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
    if (read.GetStatus() != NKikimrProto::OK || !DatabaseReadOnly.ParseFromString(read.GetValue())
        || !DatabaseReadOnly.HasReadOnly() || !DatabaseReadOnly.GetEpoch() || !DatabaseReadOnly.GetSchemeShardId()
        || !DatabaseReadOnly.GetDomainPathId() || !DatabaseReadOnly.GetTopicPathId())
    {
        // Never start serving writes after losing a durable fence.
        ctx.Send(ctx.SelfID, new TEvents::TEvPoisonPill);
        return false;
    }
    // Uncommitted requests disappear on restart; durable transactions are
    // recovered by the existing transaction store, without a second tx-id list.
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
    DatabaseReadOnlyOpening = false;
}

bool TPersQueue::IsDatabaseReadOnlyOperation(const NKikimrPQ::TPartitionOperation& operation) const {
    return IsDataReadOnlyClientOperation(operation, Config, DatabaseReadOnly.GetAsyncReplication());
}

bool TPersQueue::HasDatabaseReadOnlyTransactions() const {
    for (const auto& [_, tx] : Txs) {
        if (tx.Kind == NKikimrPQ::TTransaction::KIND_DATA
            && AnyOf(tx.Operations, [&](const auto& operation) { return IsDatabaseReadOnlyOperation(operation); }))
        {
            return true;
        }
    }
    return AnyOf(EvProposeTransactionQueue, [&](const auto& pending) {
        const auto& record = pending->GetRecord();
        return record.HasData() && AnyOf(record.GetData().GetOperations(),
            [&](const auto& operation) { return IsDatabaseReadOnlyOperation(operation); });
    });
}

bool TPersQueue::DrainDatabaseReadOnlyPartitions(const TActorContext& ctx) {
    bool ready = true;
    for (const auto& [_, partition] : Partitions) {
        if (!partition.InitDone || !partition.PendingRequests.empty()) {
            ready = false;
            continue;
        }
        if (!DatabaseReadOnlyDrainedPartitions.contains(partition.Actor)) {
            ctx.Send(partition.Actor, new TEvPQ::TEvDatabaseReadOnlyDrain(
                DatabaseReadOnly.GetEpoch(), DatabaseReadOnlyCookieBoundary, DatabaseReadOnly.GetAsyncReplication()));
            ready = false;
        }
    }
    return ready;
}

void TPersQueue::Handle(TEvPQ::TEvDatabaseReadOnlyDrainResult::TPtr& ev, const TActorContext&) {
    if (DatabaseReadOnly.GetReadOnly() && ev->Get()->Epoch == DatabaseReadOnly.GetEpoch()
        && ev->Get()->Ready && AnyOf(Partitions, [&](const auto& item) { return item.second.Actor == ev->Sender; }))
    {
        DatabaseReadOnlyDrainedPartitions.insert(ev->Sender);
    }
}

void TPersQueue::Handle(TEvTxProxySchemeCache::TEvNavigateKeySetResult::TPtr& ev, const TActorContext&) {
    const auto& entries = ev->Get()->Request->ResultSet;
    if (ev->Cookie != Config.GetVersion() || entries.size() != 1) {
        return;
    }
    const auto& entry = entries.front();
    if (entry.Status != NSchemeCache::TSchemeCacheNavigate::EStatus::Ok || !entry.DomainInfo
        || !entry.Self || !entry.PQGroupInfo || CanonizePath(JoinPath(entry.Path)) != CanonizePath(Config.GetTopicPath())
        || !AnyOf(entry.PQGroupInfo->Description.GetPartitions(), [&](const auto& partition) {
            return partition.GetTabletId() == TabletID();
        }))
    {
        return;
    }
    const auto& domain = *entry.DomainInfo;
    const auto owner = domain.ExtractSchemeShard();
    if (!owner || entry.Self->Info.GetSchemeshardId() != owner || !entry.Self->Info.GetPathId()) {
        return;
    }
    // Bootstrap old configurations through trusted schema metadata, not the
    // identity asserted by a freeze caller. Verify that this tablet is a
    // participant of the resolved topic before binding it to that domain.
    auto& identity = ResolvedDatabaseIdentity.emplace();
    identity.SetSchemeShardId(owner);
    identity.SetDomainPathId(owner == domain.DomainKey.OwnerId ? domain.DomainKey.LocalPathId : 1);
    identity.SetTopicPathId(entry.Self->Info.GetPathId());
    ResolvedDatabaseIdentityPath = Config.GetTopicPath();
}

void TPersQueue::Handle(TEvPersQueue::TEvDatabaseReadOnly::TPtr& ev, const TActorContext& ctx) {
    auto response = MakeHolder<TEvPersQueue::TEvDatabaseReadOnlyResult>();
    const auto& request = ev->Get()->Record;
    auto& result = response->Record;
    result.SetTabletId(TabletID());
    result.SetEpoch(request.GetEpoch());
    result.SetReadOnly(request.GetReadOnly());
    result.SetStatus(Ydb::StatusIds::SUCCESS);
    auto reply = [&] { ctx.Send(ev->Sender, response.Release(), 0, ev->Cookie); };
    auto fail = [&](ui32 status, const TString& issue) {
        result.SetReady(true);
        result.SetStatus(status);
        result.SetIssue(issue);
        reply();
    };
    if (!InitCompleted) {
        result.SetIssue("PQ tablet is initializing");
        return reply();
    }
    // Bind to identity already installed by topic configuration. Never trust
    // the owner asserted by the first freeze command.
    if (!request.HasReadOnly() || !request.GetEpoch() || !request.GetSchemeShardId()
        || !request.GetDomainPathId() || !request.GetTopicPathId())
    {
        return fail(Ydb::StatusIds::BAD_REQUEST, "Incomplete database transition identity");
    }
    if (!Config.HasDatabaseIdentity() && !DatabaseReadOnly.GetEpoch()
        && (!ResolvedDatabaseIdentity || ResolvedDatabaseIdentityPath != Config.GetTopicPath()))
    {
        auto navigate = MakeHolder<NSchemeCache::TSchemeCacheNavigate>();
        // The configured topic path is absolute. An old config can carry its
        // SchemeShard root as DatabasePath, rather than the logical database.
        // Resolve the actual domain without that potentially incorrect hint.
        auto& entry = navigate->ResultSet.emplace_back();
        entry.Path = SplitPath(Config.GetTopicPath());
        entry.Operation = NSchemeCache::TSchemeCacheNavigate::OpTopic;
        entry.ShowPrivatePath = true;
        entry.SyncVersion = true;
        ctx.Send(MakeSchemeCacheID(), new TEvTxProxySchemeCache::TEvNavigateKeySet(navigate.Release()), 0, Config.GetVersion());
        result.SetIssue("Resolving legacy PQ topic identity");
        return reply();
    }
    const auto& identity = Config.GetDatabaseIdentity();
    bool matchingIdentity = false;
    if (Config.HasDatabaseIdentity()) {
        matchingIdentity = identity.GetSchemeShardId() == request.GetSchemeShardId()
            && identity.GetDomainPathId() == request.GetDomainPathId()
            && identity.GetTopicPathId() == request.GetTopicPathId()
            && identity.GetDatabasePath() == request.GetDatabasePath()
            && identity.GetCdcTopic() == request.GetCdcTopic()
            && identity.GetAsyncReplication() == request.GetAsyncReplication();
    } else if (DatabaseReadOnly.GetEpoch()) {
        // A recovered state was bound using verified configuration/schema
        // metadata. Its identity remains authoritative across tablet reboots.
        matchingIdentity = DatabaseReadOnly.GetSchemeShardId() == request.GetSchemeShardId()
            && DatabaseReadOnly.GetDomainPathId() == request.GetDomainPathId()
            && DatabaseReadOnly.GetTopicPathId() == request.GetTopicPathId();
    } else {
        matchingIdentity = ResolvedDatabaseIdentity->GetSchemeShardId() == request.GetSchemeShardId()
            && ResolvedDatabaseIdentity->GetDomainPathId() == request.GetDomainPathId()
            && ResolvedDatabaseIdentity->GetTopicPathId() == request.GetTopicPathId();
    }
    if (!matchingIdentity
        || (DatabaseReadOnly.HasSchemeShardId()
            && (DatabaseReadOnly.GetSchemeShardId() != request.GetSchemeShardId()
                || DatabaseReadOnly.GetDomainPathId() != request.GetDomainPathId())))
    {
        return fail(Ydb::StatusIds::PRECONDITION_FAILED,
            "PQ topic identity does not match the database transition");
    }
    if (request.GetEpoch() < DatabaseReadOnly.GetEpoch()) {
        return fail(Ydb::StatusIds::ABORTED, "Stale database transition");
    }
    if (request.GetEpoch() == DatabaseReadOnly.GetEpoch()
        && (request.GetReadOnly() != DatabaseReadOnly.GetReadOnly()
            || request.GetCdcTopic() != DatabaseReadOnly.GetCdcTopic()
            || request.GetAsyncReplication() != DatabaseReadOnly.GetAsyncReplication()))
    {
        return fail(Ydb::StatusIds::ABORTED, "Conflicting database transition");
    }
    if (DatabaseReadOnlyPersisting) {
        result.SetIssue("Persisting PQ database read-only state");
        return reply();
    }
    if (request.GetEpoch() > DatabaseReadOnly.GetEpoch()) {
        DatabaseReadOnlyOpening = DatabaseReadOnly.GetReadOnly() && !request.GetReadOnly();
        DatabaseReadOnly.CopyFrom(request);
        DatabaseReadOnlyCookieBoundary = NextResponseCookie;
        DatabaseReadOnlyDrainedPartitions.clear();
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
    // Check partition queues after tablet-level continuations have stopped
    // enqueueing old client work. Service traffic beyond the boundary is free
    // to continue and cannot keep the finite drain pending indefinitely.
    const bool ready = !DatabaseReadOnly.GetReadOnly()
        || (ClientMutationCookies.empty() && !HasDatabaseReadOnlyTransactions()
            && DrainDatabaseReadOnlyPartitions(ctx));
    result.SetReady(ready);
    if (!ready) {
        result.SetIssue("Waiting for pre-fence PQ writes, transactions and partition queues");
    }
    reply();
}

} // namespace NKikimr::NPQ
