#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxReleaseTabletsReply : public TTransactionBase<THive> {
    THolder<TEvHive::TEvReleaseTabletsReply::THandle> Request;
    TVector<TTabletId> ReleasedTablets;
    TVector<TTabletId> ReleasedDeletedTablets;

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
                auto row = db.Table<Schema::Tablet>().Key(tabletId);
                row.Update<Schema::Tablet::NeedToReleaseFromParent>(false);
                if (Self->MigrationState == NKikimrHive::MIGRATION_ACTIVE && Self->MigrationFilter.GetWaitForTabletsToRise()
                        && tablet->CanBootAfterMigration()) {
                    row.Update<Schema::Tablet::MigrationWaitForRise>(true);
                    Self->MigrationTabletsWaitingToRise.insert(tabletId);
                }
            } else if (Self->DeletedTabletsAwaitingParentRelease.erase(tabletId)) {
                db.Table<Schema::DeletedTabletsAwaitingParentRelease>().Key(tabletId).Delete();
                ReleasedDeletedTablets.push_back(tabletId);
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxReleaseTabletsReply::Complete",
            {"logPrefix", GetLogPrefix()});

        const auto releasedCount = ReleasedTablets.size() + ReleasedDeletedTablets.size();
        if (releasedCount == 0) {
            return;
        }

        for (TTabletId tabletId : ReleasedDeletedTablets) {
            Self->PendingParentReleaseRequests.erase(tabletId);
        }

        TCompleteNotifications pendingCreates;
        for (TTabletId tabletId : ReleasedTablets) {
            Self->PendingParentReleaseRequests.erase(tabletId);
            auto* tablet = Self->FindTabletEvenInDeleting(tabletId);
            if (!tablet) {
                continue;
            }
            tablet->ParentReleaseState = EParentReleaseState::Released;
            Self->RetryPendingCreates(tablet->Owner, pendingCreates);
            if (!tablet->IsDeleting()) {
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
                }
            }
        }
        pendingCreates.Send(ctx);
        Self->MigrationProgress += releasedCount;
        Self->RequestNextMigrationBatch();
    }
};

ITransaction* THive::CreateReleaseTabletsReply(TEvHive::TEvReleaseTabletsReply::TPtr event) {
    return new TTxReleaseTabletsReply(THolder(event.Release()), this);
}

} // NHive
} // NKikimr
