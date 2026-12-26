#include "tablet.h"
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/base/blobstorage_data_kind.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <util/generic/hash_set.h>

namespace NKikimr {

class TTabletStatusCheckRequest : public TActorBootstrapped<TTabletStatusCheckRequest> {
private:
    // A group which does not collect the answers of its disks in time replies with an error
    static constexpr TDuration StatusTimeout = TDuration::Seconds(10);
    // The groups which have not replied at all are reported as unknown
    static constexpr TDuration ReplyTimeout = TDuration::Seconds(15);

    const TActorId ReplyTo;
    TIntrusiveConstPtr<TTabletStorageInfo> Info;
    THashSet<ui32> PendingGroups;
    TVector<ui32> LightYellowMoveGroups;
    TVector<ui32> YellowStopGroups;
    TVector<ui32> LightOrangeGroups;
    TVector<ui32> UnknownGroups;

    void Handle(TEvBlobStorage::TEvStatusResult::TPtr &ev, const TActorContext &ctx) {
        const TEvBlobStorage::TEvStatusResult *msg = ev->Get();
        PendingGroups.erase(ev->Cookie);

        if (msg->Status != NKikimrProto::OK || !msg->StatusFlags.Check(NKikimrBlobStorage::StatusIsValid)) {
            UnknownGroups.push_back(ev->Cookie);
        }
        if (msg->StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpaceLightYellowMove)) {
            LightYellowMoveGroups.push_back(ev->Cookie);
        }
        if (msg->StatusFlags.Check(StopWritingStatusFlag(DataKindByTabletType(Info->TabletType)))) {
            YellowStopGroups.push_back(ev->Cookie);
        }
        if (msg->StatusFlags.Check(NKikimrBlobStorage::StatusDiskSpaceLightOrange)) {
            LightOrangeGroups.push_back(ev->Cookie);
        }

        if (PendingGroups.empty()) {
            ReplyAndDie(ctx);
        }
    }

    void HandleTimeout(const TActorContext &ctx) {
        UnknownGroups.insert(UnknownGroups.end(), PendingGroups.begin(), PendingGroups.end());
        ReplyAndDie(ctx);
    }

    void ReplyAndDie(const TActorContext &ctx) {
        ctx.Send(ReplyTo, new TEvTablet::TEvCheckBlobstorageStatusResult(std::move(LightYellowMoveGroups),
                    std::move(YellowStopGroups),
                    std::move(LightOrangeGroups),
                    std::move(UnknownGroups)));
        Die(ctx);
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TABLET_ACTOR;
    }

    TTabletStatusCheckRequest(const TActorId &replyTo, TTabletStorageInfo *info)
        : ReplyTo(replyTo)
        , Info(info)
    {}

    void Bootstrap(const TActorContext &ctx) {
        const TInstant deadline = ctx.Now() + StatusTimeout;
        for (const auto &channel : Info->Channels) {
            const ui32 groupToCheck = channel.History.back().GroupID;
            if (PendingGroups.insert(groupToCheck).second) {
                SendToBSProxy(ctx, groupToCheck, new TEvBlobStorage::TEvStatus(deadline), groupToCheck);
            }
        }
        ctx.Schedule(ReplyTimeout, new TEvents::TEvWakeup());
        Become(&TTabletStatusCheckRequest::StateFunc);
    }

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvBlobStorage::TEvStatusResult, Handle);
            CFunc(TEvents::TSystem::Wakeup, HandleTimeout);
            CFunc(TEvents::TSystem::PoisonPill, Die);
        }
    }
};

IActor* CreateTabletDSChecker(const TActorId &replyTo, TTabletStorageInfo *info) {
    return new TTabletStatusCheckRequest(replyTo, info);
}

}
