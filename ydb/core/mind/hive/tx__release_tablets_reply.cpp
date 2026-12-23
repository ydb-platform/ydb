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
            Hive->RequestMigrationBatch();
            PassAway();
        }
    }

    void Bootstrap(const TActorContext&) {
        Become(&TThis::StateWork);
        if (TabletsTotal == 0) {
            YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete continuing migration",
                {"logPrefix", GetLogPrefix()});
            Hive->RequestMigrationBatch();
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
    TVector<TTabletId> Released;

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
        if (!request.TabletIDsSize()) {
            if (!Self->PendingRejection.HasRejectedTransferId() || Self->SeizeRequested || Self->ImportsInProgress ||
                    !Self->PendingTabletReleases.empty()) {
                return true;
            }
            if (request.HasRejectedTransferId()) {
                if (Self->PendingRejection.GetRejectedTransferId() != request.GetRejectedTransferId()) {
                    return true;
                }
                db.Table<Schema::State>().Key(TSchemeIds::PendingMigrationRejection).Delete();
                Self->PendingRejection.Clear();
            }
            // Legacy parents acknowledge an empty release without cancelling.
            // Keep the rejection for reconnect, but allow an explicit migration retry.
            Self->MigrationState = NKikimrHive::MIGRATION_READY;
            return true;
        }
        // A parent may have exchanged keys between tablets in the same transfer.
        // Validate the final mapping before removing any of the old keys.
        std::unordered_map<TTabletId, TOwnerIdxType::TValueType> changes;
        std::unordered_set<TOwnerIdxType::TValueType> destinations;
        for (ui32 i = 0; i < request.TabletIDsSize() && i < request.TabletOwnersSize(); ++i) {
            const TTabletId id = request.GetTabletIDs(i);
            const auto& confirmed = request.GetTabletOwners(i);
            if (!Self->PendingTabletReleases.contains(id) || !confirmed.HasOwner()) {
                continue;
            }
            const auto* tablet = Self->FindTabletEvenInDeleting(id);
            const TOwnerIdxType::TValueType owner(confirmed.GetOwner(), confirmed.GetOwnerIdx());
            if (tablet && owner != tablet->Owner) {
                changes.emplace(id, owner);
            }
        }
        for (const auto& [id, owner] : changes) {
            const auto existing = Self->OwnerToTablet.find(owner);
            if (!destinations.insert(owner).second ||
                    (existing != Self->OwnerToTablet.end() && !changes.contains(existing->second))) {
                YDB_LOG_ERROR("Hive migration cannot install adopted tablet owner",
                    {"logPrefix", GetLogPrefix()}, {"tabletId", id}, {"owner", owner});
                return true;
            }
        }
        for (const auto& [id, owner] : changes) {
            Self->OwnerToTablet.erase(Self->FindTabletEvenInDeleting(id)->Owner);
        }
        for (const auto& [id, owner] : changes) {
            Self->OwnerToTablet.emplace(owner, id);
            Self->ForgetReleasedTablet(owner, db);
            Self->FindTabletEvenInDeleting(id)->Owner = owner;
            db.Table<Schema::Tablet>().Key(id).Update<Schema::Tablet::Owner>(owner);
        }
        for (const TTabletId id : request.GetTabletIDs()) {
            if (!Self->PendingTabletReleases.erase(id)) {
                continue;
            }
            if (Self->FindTabletEvenInDeleting(id)) {
                db.Table<Schema::Tablet>().Key(id).Update<Schema::Tablet::NeedToReleaseFromParent>(false);
            }
            Released.push_back(id);
        }
        if (!Released.empty() && Self->PendingTabletReleases.empty()) {
            db.Table<Schema::State>().Key(TSchemeIds::PendingMigrationFilter).Delete();
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        if (Released.empty()) {
            return;
        }
        YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete",
            {"logPrefix", GetLogPrefix()});

        TActorId waitActorId;
        TReleaseTabletsWaitActor* waitActor = nullptr;
        if (Self->MigrationFilter.HasFilterDomain() && Self->MigrationFilter.GetWaitForTabletsToRise()) {
            waitActor = new TReleaseTabletsWaitActor(Self);
            waitActorId = ctx.RegisterWithSameMailbox(waitActor);
            Self->SubActors.emplace_back(waitActor);
        }

        for (TTabletId tabletId : Released) {
            TLeaderTabletInfo* tablet = Self->FindTabletEvenInDeleting(tabletId);
            if (tablet != nullptr) {
                tablet->NeedToReleaseFromParent = false;
                if (tablet->IsDeleting()) {
                    ctx.Send(Self->SelfId(), new TEvHive::TEvInitiateBlockStorage(tabletId));
                } else if (tablet->IsReadyToAssignGroups()) {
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
        for (const auto id : Released) {
            auto updates = Self->PendingImportUpdates.extract(id);
            if (updates.empty()) {
                continue;
            }
            const auto* tablet = Self->FindTablet(id);
            for (auto& pending : updates.mapped()) {
                auto& record = pending.CreateTablet;
                const TOwnerIdxType::TValueType owner(record.GetOwner(), record.GetOwnerIdx());
                if (tablet && tablet->Owner == owner) {
                    Self->Execute(Self->CreateCreateTablet(std::move(record), pending.Sender, pending.Cookie));
                } else {
                    // A previous owner must never allocate another tablet under its old key.
                    ctx.Send(pending.Sender, new TEvHive::TEvCreateTabletReply(
                        NKikimrProto::ALREADY, owner.first, owner.second, id, Self->TabletID()), 0, pending.Cookie);
                }
            }
        }
        Self->MigrationProgress += Released.size();
        if (!Self->MigrationFilter.HasFilterDomain() && Self->PendingTabletReleases.empty()) {
            if (Self->PendingRejection.HasRejectedTransferId()) {
                Self->RetryTabletReleases();
            } else {
                Self->MigrationState = NKikimrHive::MIGRATION_READY;
            }
            return;
        }
        // continue migration
        if (waitActor) {
            YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete waiting for tablets to start",
                {"logPrefix", GetLogPrefix()});
            return; // waiting for tablets
        } else {
            Self->RequestMigrationBatch();
        }
    }
};

ITransaction* THive::CreateReleaseTabletsReply(TEvHive::TEvReleaseTabletsReply::TPtr event) {
    return new TTxReleaseTabletsReply(THolder(event.Release()), this);
}

} // NHive
} // NKikimr
