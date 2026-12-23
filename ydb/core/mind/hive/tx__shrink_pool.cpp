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

    struct TGroupCmp {
        static auto GetKey(const TStorageGroupInfo* group) {
            return group->AcquiredResources.Size;
        }

        bool operator()(const TStorageGroupInfo* lhs, const TStorageGroupInfo* rhs) {
            return GetKey(lhs) < GetKey(rhs);
        }
    };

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
        std::vector<TStorageGroupInfo*> activeGroups;
        TVector<TStorageGroupId> groupsToRemove;
        for (auto& [_, group] : storagePool->Groups) {
            if (group.IsReported()) {
                if (group.IsActive()) {
                    activeGroups.push_back(&group);
                } else {
                    groupsToRemove.push_back(group.Id);
                }
            }
        }
        if (NewSize > activeGroups.size() + groupsToRemove.size()) {
            ReplyWithError(db, domainInfo, "cannot increase number of groups with ShrinkPool operation");
            return true;
        }
        if (NewSize == 0) {
            ReplyWithError(db, domainInfo, "cannot remove all groups");
            return true;
        }

        if (activeGroups.size() < NewSize) {
            std::ranges::sort(groupsToRemove, TGroupCmp(), [storagePool](auto groupId) { return &storagePool->GetStorageGroup(groupId); });
        }
        for (size_t size = activeGroups.size(); size < NewSize; ++size) {
            auto groupId = groupsToRemove.back();
            YDB_LOG_DEBUG("THive::TTxShrinkPool::Execute marking storage group as active",
                {"logPrefix", GetLogPrefix()},
                {"groupId", groupId});
            storagePool->InactiveGroups.erase(groupId);
            db.Table<Schema::Group>().Key(groupId).Delete();
            groupsToRemove.pop_back();
        }
        if (activeGroups.size() > NewSize) {
            std::ranges::sort(activeGroups, TGroupCmp());
            for (auto* group : activeGroups | std::views::take(activeGroups.size() - NewSize)) {
                YDB_LOG_DEBUG("THive::TTxShrinkPool::Execute marking storage group as inactive",
                    {"logPrefix", GetLogPrefix()},
                    {"groupId", group->Id});
                storagePool->InactiveGroups.insert(group->Id);
                db.Table<Schema::Group>().Key(group->Id).Update(
                    NIceDb::TUpdate<Schema::Group::StoragePool>(StoragePool),
                    NIceDb::TUpdate<Schema::Group::Status>(EGroupState::Inactive)
                );
                groupsToRemove.push_back(group->Id);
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
        storagePool->TenantGroupsToRemove.reset();
        storagePool->PendingTenantDone.reset();
        storagePool->ResumeShrinkOnRefresh = false;
        ShrinkRevision = storagePool->BeginShrink();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (ForwardRequest) {
            if (Self->GetStoragePool(StoragePool).ConsoleVersion == Version) {
                if (auto pipe = Self->GetPipeToTenantHive(Self->FindDomain(SubDomain))) {
                    const ui32 cookie = Self->Requests.AddRequest(ForwardRequest->Get(), *pipe);
                    NTabletPipe::SendData(Self->SelfId(), *pipe, ForwardRequest->Release().Release(), cookie);
                } else {
                    Self->Handle(ForwardRequest);
                }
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
    ui64 ShrinkRevision = 0;

    TTxType GetTxType() const override { return NHive::TXTYPE_SHRINK_POOL_REPLY; }

public:
    TTxShrinkPoolReply(TEvHive::TEvShrinkStoragePoolReply::TPtr ev, THive* hive)
        : TBase(hive)
        , Event(ev)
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
            db.Table<Schema::Group>().Key(groupId).Update(
                NIceDb::TUpdate<Schema::Group::StoragePool>(poolName),
                NIceDb::TUpdate<Schema::Group::Status>(EGroupState::Inactive)
            );
        }
        for (auto groupId : storagePool.InactiveGroups) {
            if (!inactiveGroups.contains(groupId)) {
                db.Table<Schema::Group>().Key(groupId).Delete();
            }
        }
        storagePool.GroupsToRemove.assign(inactiveGroups.begin(), inactiveGroups.end());
        storagePool.InactiveGroups = std::move(inactiveGroups);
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
        ctx.Send(Self->ShrinkPoolInitiator, Event->Release(), 0, Event->Cookie);
    }
};

ITransaction* THive::CreateShrinkPoolReply(TEvHive::TEvShrinkStoragePoolReply::TPtr ev) {
    return new TTxShrinkPoolReply(std::move(ev), this);
}

} // NKikimr::NHive
