#include "blobstorage_status.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeletonerr.h>

using namespace NKikimrServices;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TStatusRequestHandler
    ////////////////////////////////////////////////////////////////////////////
    class TStatusRequestHandler : public TActorBootstrapped<TStatusRequestHandler> {
        TIntrusivePtr<TVDiskContext> VCtx;
        const TActorId SkeletonId;
        const TActorId SyncerId;
        const TActorId SyncLogId;
        std::shared_ptr<NMonGroup::TVDiskIFaceGroup> IFaceMonGroup;
        const TVDiskID SelfVDiskId;
        const ui64 IncarnationGuid;
        const TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
        TEvBlobStorage::TEvVStatus::TPtr Ev;
        const TActorId NotifyId;
        const TInstant Now;
        const bool ReplDone;
        const bool DurabilityReplDone;
        const bool IsReadOnly;
        const ui32 DurabilityReplicatedGeneration;
        unsigned Counter;
        std::unique_ptr<TEvBlobStorage::TEvVStatusResult> Result;

        friend class TActorBootstrapped<TStatusRequestHandler>;

        void Bootstrap(const TActorContext &ctx) {
            // check request
            const NKikimrBlobStorage::TEvVStatus &record = Ev->Get()->Record;
            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                Result = std::make_unique<TEvBlobStorage::TEvVStatusResult>(NKikimrProto::RACE, SelfVDiskId, false,
                    false, false, IncarnationGuid);
                SetRacingGroupInfo(record, Result->Record, GroupInfo);
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_OTHER, VDISKP(VCtx->VDiskLogPrefix, "TEvVStatusResult Request# {%s} Response# {%s}", SingleLineProto(record).data(), SingleLineProto(Result->Record).data()));
                SendVDiskResponse(ctx, Ev->Sender, Result.release(), Ev->Cookie, Ev->GetChannel(), VCtx, {});
                Die(ctx);
                return;
            }

            Result = std::make_unique<TEvBlobStorage::TEvVStatusResult>(
                NKikimrProto::OK, SelfVDiskId, true, ReplDone, IsReadOnly, IncarnationGuid);
            Result->Record.SetDurabilityReplicated(DurabilityReplDone);
            if (DurabilityReplicatedGeneration) {
                Result->Record.SetDurabilityReplicatedGeneration(DurabilityReplicatedGeneration);
            }

            const auto& oos = VCtx->GetOutOfSpaceState();
            // The controller checks the returning disk's own space before promoting its realm.
            const bool recovering = !GroupInfo->IsInNormalState() && GroupInfo->IsFailRealmRecovering(SelfVDiskId.FailRealm);
            Result->Record.SetStatusFlags(recovering ? oos.GetLocalStatusFlags() : oos.GetGlobalStatusFlags().Flags);
            Result->Record.SetApproximateFreeSpaceShare(oos.GetFreeSpaceShare());

            // send requests to all actors
            SendLocalStatusRequest(ctx, SkeletonId);
            SendLocalStatusRequest(ctx, SyncerId);
            SendLocalStatusRequest(ctx, SyncLogId);
            Become(&TThis::StateFunc);
        }

        void SendLocalStatusRequest(const TActorContext &ctx, const TActorId &actor) {
            if (actor != TActorId()) {
                ctx.Send(actor, NActors::NewEvent<TEvLocalStatus>());
                Counter++;
            }
        }

        void Handle(TEvLocalStatusResult::TPtr &ev, const TActorContext &ctx) {
            Y_DEBUG_ABORT_UNLESS(Counter > 0);
            --Counter;

            Result->Record.MergeFrom(ev->Get()->Record);

            if (Counter == 0) {
                ctx.Send(NotifyId, NActors::NewEvent<TEvents::TEvGone>());
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_GET, VDISKP(VCtx->VDiskLogPrefix, "TEvVStatusResult"));
                SendVDiskResponse(ctx, Ev->Sender, Result.release(), Ev->Cookie, Ev->GetChannel(), VCtx, {});
                Die(ctx);
            }
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            Die(ctx);
        }

        STRICT_STFUNC(StateFunc,
            HFunc(TEvLocalStatusResult, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
        )

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::BS_STATUS_REQUEST_HANDLER;
        }

        TStatusRequestHandler(
                const TIntrusivePtr<TVDiskContext> &vctx,
                const TActorId &skeletonId,
                const TActorId &syncerId,
                const TActorId &syncLogId,
                const std::shared_ptr<NMonGroup::TVDiskIFaceGroup> &ifaceMonGroup,
                const TVDiskID selfVDiskId,
                const ui64 incarnationGuid,
                const TIntrusivePtr<TBlobStorageGroupInfo>& groupInfo,
                TEvBlobStorage::TEvVStatus::TPtr &ev,
                const TActorId &notifyId,
                const TInstant &now,
                bool replDone,
                bool durabilityReplDone,
                bool isReadOnly,
                ui32 durabilityReplicatedGeneration)
            : TActorBootstrapped<TStatusRequestHandler>()
            , VCtx(vctx)
            , SkeletonId(skeletonId)
            , SyncerId(syncerId)
            , SyncLogId(syncLogId)
            , IFaceMonGroup(ifaceMonGroup)
            , SelfVDiskId(selfVDiskId)
            , IncarnationGuid(incarnationGuid)
            , GroupInfo(groupInfo)
            , Ev(ev)
            , NotifyId(notifyId)
            , Now(now)
            , ReplDone(replDone)
            , DurabilityReplDone(durabilityReplDone)
            , IsReadOnly(isReadOnly)
            , DurabilityReplicatedGeneration(durabilityReplicatedGeneration)
            , Counter(0)
        {}
    };

    IActor *CreateStatusRequestHandler(
            const TIntrusivePtr<TVDiskContext> &vctx,
            const TActorId &skeletonId,
            const TActorId &syncerId,
            const TActorId &syncLogId,
            const std::shared_ptr<NMonGroup::TVDiskIFaceGroup> &ifaceMonGroup,
            const TVDiskID selfVDiskId,
            const ui64 incarnationGuid,
            const TIntrusivePtr<TBlobStorageGroupInfo>& groupInfo,
            TEvBlobStorage::TEvVStatus::TPtr &ev,
            const TActorId &notifyId,
            const TInstant &now,
            bool replDone,
            bool durabilityReplDone,
            bool isReadOnly,
            ui32 durabilityReplicatedGeneration) {
        return new TStatusRequestHandler(vctx, skeletonId, syncerId, syncLogId, ifaceMonGroup, selfVDiskId,
            incarnationGuid, groupInfo, ev, notifyId, now, replDone, durabilityReplDone, isReadOnly, durabilityReplicatedGeneration);
    }

} // NKikimr
