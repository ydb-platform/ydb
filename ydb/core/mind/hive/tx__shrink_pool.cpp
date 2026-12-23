#include "hive_impl.h"
#include "hive_log.h"

#include <ranges>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr::NHive {

namespace {

enum class EShrinkDecision { Forward, Accept, Reject };

void UpdateRecoveryMarker(NIceDb::TNiceDb& db, const TSubDomainKey& key, TDomainInfo& domain,
                          const TString& pool, EShrinkDecision decision) {
    auto& active = domain.ShrinkingStoragePools;
    auto& paused = domain.PausedShrinkingStoragePools;
    if (decision == EShrinkDecision::Forward) {
        auto it = std::ranges::find(active, pool);
        if (it == active.end()) {
            return;
        }
        active.erase(it);
        if (!IsIn(paused, pool)) {
            paused.push_back(pool);
        }
    } else {
        auto it = std::ranges::find(paused, pool);
        if (it == paused.end()) {
            if (decision == EShrinkDecision::Reject || !domain.AddShrinkingPool(pool)) {
                return;
            }
        } else {
            paused.erase(it);
            domain.AddShrinkingPool(pool);
        }
    }
    db.Table<Schema::SubDomain>().Key(key).Update(
        NIceDb::TUpdate<Schema::SubDomain::ShrinkingStoragePools>(domain.ShrinkingPoolsString()),
        NIceDb::TUpdate<Schema::SubDomain::PausedShrinkingStoragePools>(JoinStrings(paused, ";")));
}

} // anonymous namespace

class TTxShrinkPool : public TTransactionBase<THive> {
    TEvHive::TEvShrinkStoragePool::TPtr ForwardRequest;
    const TActorId Source;
    const TString StoragePool;
    const ui64 NewSize;
    const ui64 Cookie;
    const ui64 Version;
    const TSubDomainKey SubDomain;
    TSideEffects SideEffects;
    ui64 ShrinkRevision = 0;
    bool Rejected = false;

public:
    TTxShrinkPool(TEvHive::TEvShrinkStoragePool::TPtr ev, THive* hive, bool forward)
        : TBase(hive)
        , Source(ev->Sender)
        , StoragePool(ev->Get()->Record.GetStoragePool())
        , NewSize(ev->Get()->Record.GetNewSize())
        , Cookie(ev->Cookie)
        , Version(ev->Get()->Record.GetVersion())
        , SubDomain(ev->Get()->Record.GetSubDomain())
    {
        if (forward) {
            ForwardRequest = ev;
        }
    }

    TTxType GetTxType() const override { return NHive::TXTYPE_SHRINK_POOL; }

    void ReplyWithError(NIceDb::TNiceDb& db, TDomainInfo* domain, const TString& error) {
        Rejected = true;
        if (domain) {
            UpdateRecoveryMarker(db, SubDomain, *domain, StoragePool, EShrinkDecision::Reject);
        }
        auto reply = std::make_unique<TEvHive::TEvShrinkStoragePoolReply>();
        reply->Record.SetStatus(NKikimrProto::ERROR);
        reply->Record.SetError(error);
        reply->Record.SetStoragePool(StoragePool);
        reply->Record.SetVersion(Version);
        reply->Record.MutableSubDomain()->CopyFrom(SubDomain);
        SideEffects.Send(Source, reply.release(), 0, Cookie);
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        YDB_LOG_DEBUG("THive::TTxShrinkPool::Execute shrinking storage pool",
            {"logPrefix", GetLogPrefix()});
        SideEffects.Reset(Self->SelfId());
        NIceDb::TNiceDb db(txc.DB);
        auto* storagePool = Self->FindStoragePool(StoragePool);
        auto* domainInfo = Self->FindDomain(SubDomain);
        if (storagePool && storagePool->ConsoleVersion != Version) {
            return true;
        }
        if (ForwardRequest) {
            if (domainInfo) {
                UpdateRecoveryMarker(db, SubDomain, *domainInfo, StoragePool, EShrinkDecision::Forward);
            }
            return true;
        }
        if (storagePool == nullptr) {
            ReplyWithError(db, domainInfo, "unknown storage pool");
            return true;
        }
        if (domainInfo == nullptr) {
            ReplyWithError(db, domainInfo, "unknown domain");
            return true;
        }
        TVector<TStorageGroupInfo*> groups;
        for (auto& [_, group] : storagePool->Groups) {
            if (group.IsReported()) {
                groups.push_back(&group);
            }
        }
        if (NewSize > groups.size()) {
            ReplyWithError(db, domainInfo, "cannot increase number of groups with ShrinkPool operation");
            return true;
        }
        if (NewSize == 0) {
            ReplyWithError(db, domainInfo, "cannot remove all groups");
            return true;
        }

        // A snapshot already sent to a child cannot be changed by this Hive. A
        // locally decided shrink must keep those groups active until handoff.
        THashSet<TStorageGroupId> exported;
        if (Self->AreWeRootHive()) {
            for (const auto& [_, tablet] : Self->Tablets) {
                if (tablet.SeizedByChild) {
                    for (const auto& channel : tablet.TabletStorageInfo->Channels) {
                        for (const auto& entry : channel.History) {
                            if (storagePool->Groups.contains(entry.GroupID)) {
                                exported.insert(entry.GroupID);
                            }
                        }
                    }
                }
            }
        }
        // Preserve the previous inactive set where possible, then prefer the
        // least used groups. Exported groups must stay active.
        const size_t removeCount = groups.size() - NewSize;
        std::ranges::sort(groups, {}, [&](const TStorageGroupInfo* group) {
            return std::tuple{exported.contains(group->Id), group->IsActive(), group->AcquiredResources.Size, group->Id};
        });
        if (removeCount && exported.contains(groups[removeCount - 1]->Id)) {
            ReplyWithError(db, domainInfo, "storage groups are being transferred to another Hive");
            return true;
        }

        TVector<TStorageGroupId> groupsToRemove;
        for (size_t i = 0; i < groups.size(); ++i) {
            const auto groupId = groups[i]->Id;
            if (i < removeCount) {
                groupsToRemove.push_back(groupId);
                if (Self->SetStorageGroupState(*storagePool, groupId, EGroupState::Inactive)) {
                    db.Table<Schema::Group>().Key(groupId).Update(
                        NIceDb::TUpdate<Schema::Group::StoragePool>(StoragePool),
                        NIceDb::TUpdate<Schema::Group::Status>(EGroupState::Inactive));
                }
            } else if (Self->SetStorageGroupState(*storagePool, groupId, EGroupState::Active)) {
                db.Table<Schema::Group>().Key(groupId).Delete();
            }
        }
        std::ranges::sort(groupsToRemove);

        UpdateRecoveryMarker(db, SubDomain, *domainInfo, StoragePool, EShrinkDecision::Accept);

        auto reply = std::make_unique<TEvHive::TEvShrinkStoragePoolReply>();
        reply->Record.SetStatus(NKikimrProto::OK);
        reply->Record.MutableGroupsToRemove()->Assign(groupsToRemove.begin(), groupsToRemove.end());
        storagePool->GroupsToRemove = std::move(groupsToRemove);
        reply->Record.SetStoragePool(StoragePool);
        reply->Record.SetVersion(Version);
        reply->Record.MutableSubDomain()->CopyFrom(SubDomain);
        SideEffects.Send(Source, reply.release(), 0, Cookie);
        storagePool->ShrinkRequestPending = false;
        storagePool->NeedShrinkFromTenant = false;
        storagePool->ShrinkDomain = TSubDomainKey();
        storagePool->TenantGroupsToRemove.reset();
        storagePool->PendingTenantDone.reset();
        storagePool->ResumeShrinkOnRefresh = false;
        ShrinkRevision = storagePool->BeginShrink();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (ForwardRequest) {
            if (Self->GetStoragePool(StoragePool).ConsoleVersion == Version) {
                Self->ForwardShrinkToTenant(std::move(ForwardRequest));
            }
            return;
        }
        SideEffects.Complete(ctx, Self->Requests);
        if (Rejected) {
            if (auto* pool = Self->FindStoragePool(StoragePool); pool && pool->ConsoleVersion == Version) {
                Self->ResumeShrinkAfterRejection(*pool);
            }
        }
        if (ShrinkRevision) {
            Self->StartShrinkPool(StoragePool, ShrinkRevision);
        }
    }
};

ITransaction* THive::CreateShrinkPool(TEvHive::TEvShrinkStoragePool::TPtr ev, bool forward) {
    return new TTxShrinkPool(std::move(ev), this, forward);
}

class TTxShrinkPoolReply : public TTransactionBase<THive> {
    TEvHive::TEvShrinkStoragePoolReply::TPtr Event;
    const TActorId Source;
    const ui64 Cookie;
    ui64 ShrinkRevision = 0;

    TTxType GetTxType() const override { return NHive::TXTYPE_SHRINK_POOL_REPLY; }

public:
    TTxShrinkPoolReply(TEvHive::TEvShrinkStoragePoolReply::TPtr ev, TActorId source, ui64 cookie, THive* hive)
        : TBase(hive)
        , Event(ev)
        , Source(source)
        , Cookie(cookie)
    {
    }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        const auto& record = Event->Get()->Record;
        const auto& poolName = record.GetStoragePool();
        auto* pool = Self->FindStoragePool(poolName);
        if (!pool || pool->ConsoleVersion != record.GetVersion()) {
            return true;
        }
        auto& storagePool = *pool;
        auto domainKey = TSubDomainKey(record.GetSubDomain());
        auto* domainInfo = Self->FindDomain(domainKey);
        if (record.GetStatus() != NKikimrProto::OK) {
            if (record.HasVersion() && domainInfo && storagePool.ShrinkRequestPending) {
                UpdateRecoveryMarker(db, domainKey, *domainInfo, poolName, EShrinkDecision::Reject);
            }
            return true;
        }
        const auto& groupsToRemove = record.GetGroupsToRemove();
        std::unordered_set<TStorageGroupId> inactiveGroups(groupsToRemove.begin(), groupsToRemove.end());
        for (auto groupId : inactiveGroups) {
            Self->SetStorageGroupState(storagePool, groupId, EGroupState::Inactive);
            db.Table<Schema::Group>().Key(groupId).Update(
                NIceDb::TUpdate<Schema::Group::StoragePool>(poolName),
                NIceDb::TUpdate<Schema::Group::Status>(EGroupState::Inactive)
            );
        }
        for (auto it = storagePool.InactiveGroups.begin(); it != storagePool.InactiveGroups.end();) {
            const auto groupId = *it++;
            if (!inactiveGroups.contains(groupId)) {
                Self->SetStorageGroupState(storagePool, groupId, EGroupState::Active);
                db.Table<Schema::Group>().Key(groupId).Delete();
            }
        }
        storagePool.GroupsToRemove.assign(inactiveGroups.begin(), inactiveGroups.end());
        Y_ENSURE(domainInfo);
        UpdateRecoveryMarker(db, domainKey, *domainInfo, poolName, EShrinkDecision::Accept);
        storagePool.ShrinkRequestPending = false;
        storagePool.TenantGroupsToRemove = std::move(storagePool.PendingTenantDone);
        storagePool.PendingTenantDone.reset();
        storagePool.ResumeShrinkOnRefresh = false;
        Self->ShrinkConfirmations.erase(storagePool.ConfirmationCookie);
        storagePool.ConfirmationCookie = 0;
        storagePool.NeedShrinkFromTenant = true;
        storagePool.ShrinkDomain = domainKey;
        ShrinkRevision = storagePool.BeginShrink();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        const auto& record = Event->Get()->Record;
        if (ShrinkRevision) {
            Self->StartShrinkPool(record.GetStoragePool(), ShrinkRevision);
        }
        if (record.HasVersion()) {
            auto* pool = Self->FindStoragePool(record.GetStoragePool());
            if (!pool || pool->ConsoleVersion != record.GetVersion()) {
                return;
            }
            if (record.GetStatus() != NKikimrProto::OK) {
                Self->ResumeShrinkAfterRejection(*pool);
            }
        }
        ctx.Send(Source, Event->Release(), 0, Cookie);
    }
};

ITransaction* THive::CreateShrinkPoolReply(TEvHive::TEvShrinkStoragePoolReply::TPtr ev, TActorId source, ui64 cookie) {
    return new TTxShrinkPoolReply(std::move(ev), source, cookie, this);
}

} // NKikimr::NHive
