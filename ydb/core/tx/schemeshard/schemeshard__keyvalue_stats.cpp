#include "schemeshard_impl.h"

#include <ydb/core/keyvalue/keyvalue_events.h>

namespace NKikimr::NSchemeShard {

struct TSchemeShard::TTxStoreKeyValueUsage : NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    using TTransactionBase::TTransactionBase;
    using TReport = NKikimrKeyValue::TEvPeriodicKeyValueStats;

    TTxType GetTxType() const override { return TXTYPE_STORE_PARTITION_STATS; }

    struct TTarget {
        TShardIdx ShardIdx;
        TPathId PathId;
        TPathId DomainId;
        TSolomonPartitionInfo* Partition;
    };

    static std::optional<TTarget> FindTarget(TSchemeShard* self, const TReport& report) {
        const auto* idx = self->TabletIdToShardIdx.FindPtr(TTabletId(report.tablet_id()));
        const auto* shard = idx ? self->ShardInfos.FindPtr(*idx) : nullptr;
        if (!shard || shard->TabletType != ETabletType::KeyValue || !self->EnablePeriodicKeyValueStats) {
            return {};
        }

        const auto* volume = self->SolomonVolumes.FindPtr(shard->PathId);
        if (!volume || self->PathsById.at(shard->PathId)->Dropped()) {
            return {};
        }

        const auto* partition = (*volume)->Partitions.FindPtr(*idx);
        if (!partition) {
            return {};
        }

        return TTarget{*idx, shard->PathId, self->ResolvePathIdForDomain(shard->PathId), partition->Get()};
    }

    static TMessageSeqNo SeqNo(const TReport& report) {
        return {report.generation(), report.round()};
    }

    static bool IsFresh(const TReport& report, const TTarget& target) {
        const auto& previous = target.Partition->StorageUsage;
        const auto incoming = SeqNo(report);
        const TMessageSeqNo stored(previous.generation(), previous.round());
        return incoming > stored || (incoming == stored && !previous.has_total_bytes());
    }

    void Persist(NIceDb::TNiceDb& db, const TReport& report, const TTarget& target) {
        NKikimrSubDomains::TKeyValuePartitionUsage next;
        next.set_generation(report.generation());
        next.set_round(report.round());
        ui64 totalBytes = 0;
        for (const auto& usage : report.storage_pools().GetPoolsUsage()) {
            const ui64 bytes = usage.GetDataSize() + usage.GetIndexSize();
            (*next.mutable_bytes_by_pool_kind())[usage.GetPoolKind()] += bytes;
            totalBytes += bytes;
        }

        next.set_total_bytes(totalBytes);
        auto& previous = target.Partition->StorageUsage;
        auto& domain = *Self->SubDomains.at(target.DomainId);
        domain.UpdateKeyValueUsage(next, previous);
        previous.Swap(&next);
        db.Table<Schema::SolomonPartitions>().Key(target.PathId.LocalPathId, target.ShardIdx.GetLocalId()).Update(
            NIceDb::TUpdate<Schema::SolomonPartitions::StorageUsage>(previous.SerializeAsString()));
    }

    bool Execute(TTransactionContext& txc, const TActorContext& ctx) override {
        NIceDb::TNiceDb db(txc.DB);
        THashSet<TPathId> domains;
        auto& pending = Self->PendingKeyValueStats;
        const auto start = TMonotonic::Now();
        const auto limit = Max<ui32>(1, Self->StatsMaxBatchSize);
        auto it = pending.begin();
        for (ui32 count = 0; count < limit && it != pending.end(); ++count) {
            const auto& report = it->second->Get()->Record;
            // A volume may have been dropped or adopted while the report was queued.
            const auto target = FindTarget(Self, report);
            if (target && (!report.sub_domain_path_id() || report.sub_domain_path_id() == target->DomainId.LocalPathId)) {
                if (IsFresh(report, *target)) {
                    Persist(db, report, *target);
                }

                domains.insert(target->DomainId);
            }

            pending.erase(it++);
            if (TMonotonic::Now() - start >= Self->StatsMaxExecuteTime) {
                break;
            }
        }

        for (const auto& id : domains) {
            Self->CheckDiskQuotasAndPublish(db, id, *Self->SubDomains.at(id), ctx);
        }

        if (!pending.empty()) {
            Self->EnqueueExecute(new TTxStoreKeyValueUsage(Self));
        }

        return true;
    }

    void Complete(const TActorContext&) override {}
};

void TSchemeShard::Handle(TEvKeyValue::TEvPeriodicKeyValueStatsPtr& ev, const TActorContext& ctx) {
    const auto& report = ev->Get()->Record;
    const auto target = TTxStoreKeyValueUsage::FindTarget(this, report);
    if (!target) {
        return;
    }

    if (report.sub_domain_path_id() && report.sub_domain_path_id() != target->DomainId.LocalPathId) {
        // Repair a missed adoption notification even when the partition data is unchanged.
        ctx.Send(ev->Sender, new TEvSchemeShard::TEvFindTabletSubDomainPathIdResult(
            report.tablet_id(), target->DomainId.OwnerId, target->DomainId.LocalPathId));
        return;
    }

    if (!TTxStoreKeyValueUsage::IsFresh(report, *target) && !SubDomains.at(target->DomainId)->NeedsDiskQuotaRecheck()) {
        return;
    }

    // Keep only the newest report per tablet until the executor starts the batch.
    const bool schedule = PendingKeyValueStats.empty();
    auto& queued = PendingKeyValueStats[TTabletId(report.tablet_id())];
    if (!queued || TTxStoreKeyValueUsage::SeqNo(report) > TTxStoreKeyValueUsage::SeqNo(queued->Get()->Record)) {
        queued = ev;
    }

    if (schedule) {
        EnqueueExecute(new TTxStoreKeyValueUsage(this));
    }
}

TDeque<TPathId> TSchemeShard::ResetKeyValueUsage(NIceDb::TNiceDb& db) {
    THashSet<TPathId> affectedDomains;
    for (const auto& [pathId, volume] : SolomonVolumes) {
        for (const auto& [idx, partition] : volume->Partitions) {
            auto& usage = partition->StorageUsage;
            if (!usage.total_bytes()) {
                continue;
            }

            const auto domainId = ResolvePathIdForDomain(pathId);
            auto& domain = *SubDomains.at(domainId);
            domain.UpdateKeyValueUsage({}, usage);
            affectedDomains.insert(domainId);

            // Keep the ordering watermark. A fresh snapshot may repeat the last round
            // if the tablet's data did not change while reporting was disabled.
            usage.clear_total_bytes();
            usage.clear_bytes_by_pool_kind();
            db.Table<Schema::SolomonPartitions>().Key(pathId.LocalPathId, idx.GetLocalId()).Update(
                NIceDb::TUpdate<Schema::SolomonPartitions::StorageUsage>(usage.SerializeAsString()));
        }
    }

    TDeque<TPathId> toPublish;
    for (const auto& domainId : affectedDomains) {
        auto& domain = *SubDomains.at(domainId);
        if (domain.CheckDiskSpaceQuotas(this)) {
            PersistSubDomainState(db, domainId, domain);
            toPublish.push_back(domainId);
        }
    }

    return toPublish;
}

struct TSchemeShard::TTxResetKeyValueUsage : NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    using TTransactionBase::TTransactionBase;
    TDeque<TPathId> ToPublish;

    TTxType GetTxType() const override { return TXTYPE_STORE_PARTITION_STATS; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        ToPublish = Self->ResetKeyValueUsage(db);
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (!ToPublish.empty()) {
            Self->PublishToSchemeBoard(TTxId(), std::move(ToPublish), ctx);
        }
    }
};

void TSchemeShard::ConfigurePeriodicKeyValueStats(bool enabled, const TActorContext& ctx) {
    if (EnablePeriodicKeyValueStats == enabled) {
        return;
    }

    EnablePeriodicKeyValueStats = enabled;
    if (!enabled) {
        PendingKeyValueStats.clear();
        if (IsSchemeShardConfigured() && !SolomonVolumes.empty()) {
            Execute(new TTxResetKeyValueUsage(this), ctx);
        }
    }
}

} // namespace NKikimr::NSchemeShard
