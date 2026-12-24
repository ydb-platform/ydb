#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TReleaseTabletsWaitActor : public TActorBootstrapped<TReleaseTabletsWaitActor>, public ISubActor {
public:
    ui32 TabletsTotal = 0;
    ui32 TabletsDone = 0;
    THive* Hive;

    TReleaseTabletsWaitActor(THive* hive)
        : Hive(hive)
    {}

    void PassAway() override {
        Hive->RemoveSubActor(this);
        return IActor::PassAway();
    }

    void Cleanup() override {
        PassAway();
    }

    TSubActorId GetId() const override {
        return SelfId().LocalId();
    }

    void Handle(TEvPrivate::TEvRestartComplete::TPtr&) {
        ++TabletsDone;
        if (TabletsDone >= TabletsTotal) {
            YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete continuing migration",
                {"logPrefix", GetLogPrefix()});
            Hive->SendToRootHivePipe(new TEvHive::TEvSeizeTablets(Hive->MigrationFilter), true);
            PassAway();
        }
    }

    void Bootstrap(const TActorContext&) {
        Become(&TThis::StateWork);
        if (TabletsTotal == 0) {
            YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete continuing migration",
                {"logPrefix", GetLogPrefix()});
            Hive->SendToRootHivePipe(new TEvHive::TEvSeizeTablets(Hive->MigrationFilter), true);
            PassAway();
        }
    }

    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            cFunc(TEvents::TSystem::PoisonPill, PassAway);
            hFunc(TEvPrivate::TEvRestartComplete, Handle);
        }
    }
};


class TTxReleaseTabletsReply : public TTransactionBase<THive> {
    THolder<TEvHive::TEvReleaseTabletsReply::THandle> Request;
    TVector<TTabletId> ReleasedTablets;
    size_t ReleasedDeletedTablets = 0;

public:
    TTxReleaseTabletsReply(THolder<TEvHive::TEvReleaseTabletsReply::THandle> event, THive *hive)
        : TBase(hive)
        , Request(std::move(event))
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_RELEASE_TABLETS_REPLY; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        const NKikimrHive::TEvReleaseTabletsReply& request(Request->Get()->Record);
        YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Execute processing release tablets reply",
            {"logPrefix", GetLogPrefix()},
            {"request", request});
        NIceDb::TNiceDb db(txc.DB);
        for (const TTabletId tabletId : request.GetTabletIDs()) {
            auto* tablet = Self->FindTabletEvenInDeleting(tabletId);
            if (tablet && tablet->ParentReleaseState == EParentReleaseState::AwaitingReply) {
                // Reject replayed snapshots now. Boot and channel operations wait for Complete.
                tablet->ParentReleaseState = EParentReleaseState::Committing;
                ReleasedTablets.push_back(tabletId);
                db.Table<Schema::Tablet>().Key(tabletId).Update<Schema::Tablet::NeedToReleaseFromParent>(false);
            } else if (Self->DeletedTabletsAwaitingParentRelease.erase(tabletId)) {
                db.Table<Schema::DeletedTabletsAwaitingParentRelease>().Key(tabletId).Delete();
                ++ReleasedDeletedTablets;
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete",
            {"logPrefix", GetLogPrefix()});

        const auto releasedCount = ReleasedTablets.size() + ReleasedDeletedTablets;
        if (releasedCount == 0) {
            return;
        }

        TActorId waitActorId;
        TReleaseTabletsWaitActor* waitActor = nullptr;
        if (!ReleasedTablets.empty() && Self->MigrationFilter.GetWaitForTabletsToRise()) {
            waitActor = new TReleaseTabletsWaitActor(Self);
            waitActorId = ctx.RegisterWithSameMailbox(waitActor);
            Self->SubActors.emplace_back(waitActor);
        }

        TCompleteNotifications pendingCreates;
        THashMap<TString, TVector<TTabletId>> releasedByPool;
        for (TTabletId tabletId : ReleasedTablets) {
            auto* tablet = Self->FindTabletEvenInDeleting(tabletId);
            if (!tablet) {
                continue;
            }
            tablet->ParentReleaseState = EParentReleaseState::Released;
            Self->RetryPendingCreates(tablet->Owner, pendingCreates);
            if (!tablet->IsDeleting()) {
                if (!Self->InactiveGroupPools.empty()) {
                    for (const auto& channel : tablet->TabletStorageInfo->Channels) {
                        for (const auto& entry : channel.History) {
                            auto* pool = Self->FindInactiveGroupPool(entry.GroupID);
                            if (!pool || !pool->ShrinkHistoryInitialized) {
                                continue;
                            }
                            auto& ids = releasedByPool[pool->Name];
                            if (ids.empty() || ids.back() != tabletId) {
                                ids.push_back(tabletId);
                            }
                        }
                    }
                }
                if (tablet->IsReadyToAssignGroups()) {
                    tablet->InitiateAssignTabletGroups();
                } else if (tablet->IsBootingSuppressed()) {
                    // Tablet will never boot, so notify about creation right now
//                    for (const TActorId& actor : tablet->ActorsToNotify) {
//                        ctx.Send(actor, new TEvHive::TEvTabletCreationResult(NKikimrProto::OK, TabletId));
//                    }
                    tablet->ActorsToNotify.clear();
                } else {
                    tablet->TryToBoot();
                    if (waitActor) {
                        waitActor->TabletsTotal++;
                        tablet->ActorsToNotifyOnRestart.emplace_back(waitActorId);
                    }
                }
            }
        }
        pendingCreates.Send(ctx);
        for (const auto& [name, ids] : releasedByPool) {
            auto& pool = Self->GetStoragePool(name);
            if (!Self->ReassignInactiveGroups(pool, ids)) {
                Self->MoveDataInactiveGroups(pool, ids);
            }
        }
        Self->MigrationProgress += releasedCount;
        // continue migration
        if (waitActor) {
            YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete waiting for tablets to start",
                {"logPrefix", GetLogPrefix()});
            return; // waiting for tablets
        } else {
            Self->SendToRootHivePipe(new TEvHive::TEvSeizeTablets(Self->MigrationFilter), true);
        }
    }
};

ITransaction* THive::CreateReleaseTabletsReply(TEvHive::TEvReleaseTabletsReply::TPtr event) {
    return new TTxReleaseTabletsReply(THolder(event.Release()), this);
}

} // NHive
} // NKikimr
