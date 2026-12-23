#include "hive_impl.h"
#include "hive_log.h"

#include <ranges>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr::NHive {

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

    void ReplyWithError(const TString& error) {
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
            // The previous plan must not resume after a reboot while a new reply is
            // outstanding. The reply transaction marks the replacement resumable.
            if (domainInfo) {
                auto& pools = domainInfo->ShrinkingStoragePools;
                auto it = std::ranges::find(pools, StoragePool);
                if (it != pools.end()) {
                    pools.erase(it);
                    db.Table<Schema::SubDomain>().Key(SubDomain).Update<Schema::SubDomain::ShrinkingStoragePools>(domainInfo->ShrinkingPoolsString());
                }
            }
            return true;
        }
        if (storagePool == nullptr) {
            ReplyWithError("unknown storage pool");
            return true;
        }
        if (domainInfo == nullptr) {
            ReplyWithError("unknown domain");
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
            ReplyWithError("cannot increase number of groups with ShrinkPool operation");
            return true;
        }
        if (NewSize == 0) {
            ReplyWithError("cannot remove all groups");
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

        if (domainInfo->AddShrinkingPool(StoragePool)) {
            db.Table<Schema::SubDomain>().Key(SubDomain).Update<Schema::SubDomain::ShrinkingStoragePools>(domainInfo->ShrinkingPoolsString());
        }

        auto reply = std::make_unique<TEvHive::TEvShrinkStoragePoolReply>();
        reply->Record.SetStatus(NKikimrProto::OK);
        reply->Record.MutableGroupsToRemove()->Assign(groupsToRemove.begin(), groupsToRemove.end());
        storagePool->GroupsToRemove = std::move(groupsToRemove);
        reply->Record.SetStoragePool(StoragePool);
        reply->Record.SetVersion(Version);
        reply->Record.MutableSubDomain()->CopyFrom(SubDomain);
        SideEffects.Send(Source, reply.release(), 0, Cookie);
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
        if (Event->Get()->Record.GetStatus() != NKikimrProto::OK) {
            return true;
        }
        NIceDb::TNiceDb db(txc.DB);
        const auto& poolName = Event->Get()->Record.GetStoragePool();
        auto& storagePool = Self->GetStoragePool(poolName);
        if (storagePool.ConsoleVersion != Event->Get()->Record.GetVersion()) {
            return true;
        }
        const auto& groupsToRemove = Event->Get()->Record.GetGroupsToRemove();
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
        auto domainKey = TSubDomainKey(Event->Get()->Record.GetSubDomain());
        auto* domainInfo = Self->FindDomain(domainKey);
        Y_ENSURE(domainInfo); // we are handling a response from domain's hive - we must know this domain
        if (domainInfo->AddShrinkingPool(poolName)) {
            db.Table<Schema::SubDomain>().Key(domainKey).Update<Schema::SubDomain::ShrinkingStoragePools>(domainInfo->ShrinkingPoolsString());
        }
        Self->ShrinkConfirmations.erase(storagePool.ConfirmationCookie);
        storagePool.ConfirmationCookie = 0;
        storagePool.NeedShrinkFromTenant = true;
        storagePool.ShrinkDomain = domainKey;
        ShrinkRevision = storagePool.BeginShrink();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        const auto& record = Event->Get()->Record;
        if (record.HasVersion() && Self->GetStoragePool(record.GetStoragePool()).ConsoleVersion != record.GetVersion()) {
            return;
        }
        if (ShrinkRevision) {
            Self->StartShrinkPool(Event->Get()->Record.GetStoragePool(), ShrinkRevision);
        }
        ctx.Send(Self->ShrinkPoolInitiator, Event->Release(), 0, Event->Cookie);
    }
};

ITransaction* THive::CreateShrinkPoolReply(TEvHive::TEvShrinkStoragePoolReply::TPtr ev) {
    return new TTxShrinkPoolReply(std::move(ev), this);
}

} // NKikimr::NHive
