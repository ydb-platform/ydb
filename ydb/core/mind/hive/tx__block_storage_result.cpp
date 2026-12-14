#include "hive_impl.h"
#include "hive_log.h"

namespace NKikimr {
namespace NHive {

class TTxBlockStorageResult : public TTransactionBase<THive> {
    TEvTabletBase::TEvBlockBlobStorageResult::TPtr Result;
    TTabletId TabletId;
    TSideEffects SideEffects;
public:
    TTxBlockStorageResult(TEvTabletBase::TEvBlockBlobStorageResult::TPtr& ev, THive* hive)
        : TBase(hive)
        , Result(ev)
        , TabletId(Result->Get()->TabletId)
    {}

    TTxType GetTxType() const override { return NHive::TXTYPE_BLOCK_STORAGE_RESULT; }

    bool Execute(TTransactionContext& txc, const TActorContext&) override {
        SideEffects.Reset(Self->SelfId());
        TEvTabletBase::TEvBlockBlobStorageResult* msg = Result->Get();
        BLOG_D("THive::TTxBlockStorageResult::Execute(" << TabletId << " " << NKikimrProto::EReplyStatus_Name(msg->Status) << ")");
        TLeaderTabletInfo* tablet = Self->FindTabletEvenInDeleting(TabletId);
        if (tablet != nullptr) {
            NIceDb::TNiceDb db(txc.DB);
            if (msg->Status == NKikimrProto::OK
                    || msg->Status == NKikimrProto::ALREADY
                    || msg->Status == NKikimrProto::RACE
                    || msg->Status == NKikimrProto::BLOCKED
                    || msg->Status == NKikimrProto::NO_GROUP) {
                if (tablet->IsDeleting()) {
                    if (msg->Status != NKikimrProto::EReplyStatus::OK) {
                        BLOG_W("THive::TTxBlockStorageResult Complete status was " << NKikimrProto::EReplyStatus_Name(msg->Status) << " for TabletId " << tablet->Id);
                    }
                    for (TFollowerTabletInfo& follower : tablet->Followers) {
                        follower.InitiateStop(SideEffects, EHiveEventReason::Deleting);
                    }
                    SideEffects.Send(Self->SelfId(), new TEvHive::TEvInitiateDeleteStorage(tablet->Id));
                } else {
                    tablet->State = ETabletState::ReadyToWork;
                    db.Table<Schema::Tablet>().Key(tablet->Id).Update(NIceDb::TUpdate<Schema::Tablet::State>(ETabletState::ReadyToWork));
                    if (tablet->IsBootingSuppressed()) {
                        // Use best effort to kill currently running tablet
                        SideEffects.Register(CreateTabletKiller(TabletId, /* nodeId */ 0, tablet->KnownGeneration));
                        // Externally booted tablets might not be sending restart notifications, so the best way to do it is here
                        // just like we do in TTxReassignGroups for Async requests.
                        // BlockStorage result at least tells us that the older tablet can't write anymore and should be restarted shortly (unless it's stopped).
                        tablet->NotifyOnRestart("external restart", SideEffects);
                    } else {
                        Self->Execute(Self->CreateForceRestartTablet(tablet->GetFullTabletId()));
                    }
                }
            } else {
                BLOG_W("THive::TTxBlockStorageResult retrying for " << TabletId << " because of " << NKikimrProto::EReplyStatus_Name(msg->Status) << ": " << msg->ErrorReason);
                if (tablet->IsDeleting()) {
                    --Self->DeleteTabletInProgress;
                    Self->UpdateCounterTabletsDeleting();
                }
                SideEffects.Schedule(TDuration::MilliSeconds(1000), new TEvHive::TEvInitiateBlockStorage(tablet->Id));
            }
        }
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        TEvTabletBase::TEvBlockBlobStorageResult* msg = Result->Get();
        BLOG_D("THive::TTxBlockStorageResult::Complete(" << TabletId << " " << NKikimrProto::EReplyStatus_Name(msg->Status) << ")");
        SideEffects.Complete(ctx);
    }
};

ITransaction* THive::CreateBlockStorageResult(TEvTabletBase::TEvBlockBlobStorageResult::TPtr& ev) {
    return new TTxBlockStorageResult(ev, this);
}

} // NHive
} // NKikimr
