#include "hive_impl.h"
#include "hive_log.h"

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::HIVE

namespace NKikimr {
namespace NHive {

class TTxStopTablet : public TTransactionBase<THive> {
    TTabletId TabletId;
    TActorId ActorToNotify;
    TSideEffects SideEffects;
    bool ByTenant;

public:
    TTxStopTablet(ui64 tabletId, const TActorId &actorToNotify, bool byTenant, THive *hive)
        : TBase(hive)
        , TabletId(tabletId)
        , ActorToNotify(actorToNotify)
        , ByTenant(byTenant)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_STOP_TABLET; }

    bool Execute(TTransactionContext &txc, const TActorContext&) override {
        YDB_LOG_DEBUG("THive::TTxStopTablet::Execute stopping tablet",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId});
        SideEffects.Reset(Self->SelfId());
        NKikimrProto::EReplyStatus status = NKikimrProto::UNKNOWN;
        TLeaderTabletInfo* tablet = Self->FindTablet(TabletId);
        if (tablet != nullptr) {
            if (ByTenant) {
                TDomainInfo* domain = Self->FindDomain(tablet->NodeFilter.ObjectDomain);
                if (domain == nullptr || !domain->Stopped) {
                    return true;
                }
            }
            YDB_LOG_DEBUG("THive::TTxStopTablet::Execute processing tablet stop",
                {"logPrefix", GetLogPrefix()},
                {"tabletId", TabletId},
                {"state", ETabletStateName(tablet->State)},
                {"volatileState", TTabletInfo::EVolatileStateName(tablet->GetVolatileState())});
            ETabletState state = tablet->State;
            ETabletState newState = state;
            NIceDb::TNiceDb db(txc.DB);
            switch (state) {
            case ETabletState::GroupAssignment:
                // switch to StoppingInGroupAssignment
                newState = ETabletState::StoppingInGroupAssignment;
                status = NKikimrProto::OK;
                // TODO: Notify of previous request failure
                // TODO: Set new notification receiver
                break;
            case ETabletState::Stopped:
                // notify with OK
                status = NKikimrProto::ALREADY;
                break;
            case ETabletState::ReadyToWork:
                // Switch to Stopping
                newState = ETabletState::Stopped;
                for (TTabletInfo& follower : tablet->Followers) {
                    if (follower.IsAlive()) {
                        follower.InitiateStop(SideEffects, EHiveEventReason::StopRequest);
                        db.Table<Schema::TabletFollowerTablet>().Key(follower.GetFullTabletId()).Update<Schema::TabletFollowerTablet::FollowerNode>(0);
                    }
                }
                if (tablet->IsAlive()) {
                    tablet->InitiateStop(SideEffects, EHiveEventReason::StopRequest);
                    db.Table<Schema::Tablet>().Key(tablet->Id).Update<Schema::Tablet::LeaderNode>(0);
                } else {
                    tablet->BecomeStopped(EHiveEventReason::StopRequest);
                }
                status = NKikimrProto::OK;
                break;
            case ETabletState::Deleting:
                status = NKikimrProto::ERROR;
                break;
            case ETabletState::BlockStorage:
                status = NKikimrProto::ERROR;
                break;
            case ETabletState::Stopping:
            case ETabletState::StoppingInGroupAssignment:
            case ETabletState::Unknown:
                status = NKikimrProto::ERROR;
                break;
            }
            if (status == NKikimrProto::OK && newState != state) {
                db.Table<Schema::Tablet>().Key(TabletId).Update<Schema::Tablet::State>(newState);
                db.Table<Schema::Tablet>().Key(TabletId).Update<Schema::Tablet::StoppedByTenant>(ByTenant);
                Self->RecordTabletEvent(*tablet, EHiveEventType::StopRequested, EHiveEventReason::OwnerRequest,
                    TStringBuilder() << "from=" << ETabletStateName(state) << " to=" << ETabletStateName(newState) << " byTenant=" << ByTenant);
                Self->FinishMigrationWaitForRise(TabletId, db, SideEffects);
                tablet->State = newState;
                tablet->StoppedByTenant = ByTenant;
            }
            if (status != NKikimrProto::UNKNOWN) {
                if (ActorToNotify) {
                    SideEffects.Send(ActorToNotify, new TEvHive::TEvStopTabletResult(status, TabletId), 0, 0);
                }
                Self->ReportStoppedToWhiteboard(*tablet);
                YDB_LOG_DEBUG("THive::TTxStopTablet::Execute reported tablet as stopped to whiteboard",
                    {"logPrefix", GetLogPrefix()},
                    {"tabletInfo", tablet->ToString()});
            }
            Self->ProcessBootQueue();
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        YDB_LOG_DEBUG("THive::TTxStopTablet::Complete",
            {"logPrefix", GetLogPrefix()},
            {"tabletId", TabletId});
        SideEffects.Complete(ctx, Self->Requests);
        Self->ProcessPendingStopTablet();
    }
};

ITransaction* THive::CreateStopTablet(TTabletId tabletId, const TActorId &actorToNotify) {
    return new TTxStopTablet(tabletId, actorToNotify, false, this);
}

ITransaction* THive::CreateStopTabletByTenant(TTabletId tabletId) {
    return new TTxStopTablet(tabletId, {}, true, this);
}

} // NHive
} // NKikimr


