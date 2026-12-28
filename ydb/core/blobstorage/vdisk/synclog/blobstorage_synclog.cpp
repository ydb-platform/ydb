#include "blobstorage_synclog.h"
#include "blobstorage_synclogdata.h"
#include "blobstorage_synclogmsgwriter.h"
#include "blobstorage_synclogkeeper.h"
#include "blobstorage_synclogkeeper_committer.h"
#include "blobstorage_synclogrecovery.h"
#include "blobstorage_syncloghttp.h"
#include "blobstorage_synclogreader.h"
#include "blobstorage_synclog_private_events.h"
#include <ydb/core/blobstorage/base/vdisk_priorities.h>
#include <ydb/core/blobstorage/vdisk/common/blobstorage_status.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_public_events.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_localwriter.h>

#define YDB_LOG_THIS_FILE_COMPONENT BS_SYNCLOG

using namespace NKikimrServices;
using namespace NKikimr::NSyncLog;

namespace NKikimr {

    namespace NSyncLog {


        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogGetLocalStatusActor
        ////////////////////////////////////////////////////////////////////////////
        class TSyncLogGetLocalStatusActor
            : public TActorBootstrapped<TSyncLogGetLocalStatusActor>
        {
            TIntrusivePtr<TSyncLogCtx> SlCtx;
            TEvLocalStatus::TPtr Ev;
            const TActorId NotifyId;
            const TActorId KeeperId;

            friend class TActorBootstrapped<TSyncLogGetLocalStatusActor>;

            void Bootstrap(const TActorContext &ctx) {
                Become(&TThis::StateFunc);
                ctx.Send(KeeperId, NActors::NewEvent<TEvSyncLogLocalStatus>());
            }

            void Handle(TEvSyncLogLocalStatusResult::TPtr &ev, const TActorContext &ctx) {
                std::unique_ptr<TEvLocalStatusResult> result(new TEvLocalStatusResult());
                NKikimrBlobStorage::TSyncLogStatus *rec = result->Record.MutableSyncLogStatus();
                const TLogEssence &e = ev->Get()->Essence;
                rec->SetLogStartLsn(e.LogStartLsn);
                rec->SetMemLogEmpty(e.MemLogEmpty);
                rec->SetDiskLogEmpty(e.DiskLogEmpty);
                rec->SetFirstMemLsn(e.FirstMemLsn);
                rec->SetLastMemLsn(e.LastMemLsn);
                rec->SetFirstDiskLsn(e.FirstDiskLsn);
                rec->SetLastDiskLsn(e.LastDiskLsn);

                ctx.Send(Ev->Sender, result.release());
                ctx.Send(NotifyId, NActors::NewEvent<TEvents::TEvCompleted>());
                Die(ctx);
            }

            void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
                Y_UNUSED(ev);
                Die(ctx);
            }

            STRICT_STFUNC(StateFunc,
                HFunc(TEvSyncLogLocalStatusResult, Handle)
                HFunc(TEvents::TEvPoisonPill, HandlePoison)
            )

        public:
            static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
                return NKikimrServices::TActivity::BS_SYNCLOG_LOCAL_STATUS;
            }

            TSyncLogGetLocalStatusActor(TIntrusivePtr<TSyncLogCtx> &slCtx,
                                        TEvLocalStatus::TPtr &ev,
                                        const TActorId &notifyId,
                                        const TActorId &keeperId)
                : TActorBootstrapped<TSyncLogGetLocalStatusActor>()
                , SlCtx(slCtx)
                , Ev(ev)
                , NotifyId(notifyId)
                , KeeperId(keeperId)
            {}
        };


        ////////////////////////////////////////////////////////////////////////////
        // TSyncLogActor
        ////////////////////////////////////////////////////////////////////////////
        // Recovery Notes:
        // 1. We have some data on disk, we have index ref in log, read it
        // 2. Apply records from recovery log
        // 3. There is no need to recover sync position (we don't store other VDisks
        //    position, its their responsibility)
        class TSyncLogActor : public TActorBootstrapped<TSyncLogActor> {
        private:
            TIntrusivePtr<TSyncLogCtx> SlCtx;
            TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
            // actual self VDiskID, it is changed during BlobStorage Group reconfiguration
            TVDiskID SelfVDiskId;
            ui64 GenerationStartLsn;
            std::unique_ptr<TSyncLogRepaired> Repaired;
            TSyncLogNeighborsPtr NeighborsPtr;
            const TVDiskIncarnationGuid VDiskIncarnationGuid;
            TActorId KeeperId;
            TMaybe<ui64> DbBirthLsn;
            TActiveActors ActiveActors;

            friend class TActorBootstrapped<TSyncLogActor>;

            ui64 GetDbBirthLsn() {
                Y_VERIFY_S(DbBirthLsn.Defined(), SlCtx->VCtx->VDiskLogPrefix);
                return *DbBirthLsn;
            }

            void Bootstrap(const TActorContext &ctx) {
                NeighborsPtr = MakeIntrusive<TSyncLogNeighbors>(SlCtx->VCtx->ShortSelfVDisk,
                                                                SlCtx->VCtx->Top,
                                                                SlCtx->VCtx->VDiskLogPrefix,
                                                                ctx.ActorSystem());
                KeeperId = ctx.Register(CreateSyncLogKeeperActor(SlCtx, std::move(Repaired), ctx.SelfID));
                ActiveActors.Insert(KeeperId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
                TThis::Become(&TThis::StateFunc);
            }

            void Handle(TEvBlobStorage::TEvVSync::TPtr &ev, const TActorContext &ctx) {
                ++SlCtx->IFaceMonGroup.SyncReadMsgs();

                TInstant now = TAppData::TimeProvider->Now();
                const NKikimrBlobStorage::TEvVSync &record = ev->Get()->Record;
                const bool speculative = record.HasReadAfter();
                const TSyncState readFrom = ev->Get()->GetReadCursor();
                const TVDiskID sourceVDisk = VDiskIDFromVDiskID(record.GetSourceVDiskID());
                const TVDiskID targetVDisk = VDiskIDFromVDiskID(record.GetTargetVDiskID());

                // check that the disk is from this group
                if (!SelfVDiskId.SameGroupAndGeneration(sourceVDisk) ||
                    !SelfVDiskId.SameDisk(targetVDisk)) {
                    YDB_LOG_WARN_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "Handle(TEvSyncLogRead): check vdisk id failed; " "SelfVDiskId# %s sourceVDisk# %s targetVDisk# %s", SelfVDiskId.ToString().data(), sourceVDisk.ToString().data(), targetVDisk.ToString().data()));

                    auto result = std::make_unique<TEvBlobStorage::TEvVSyncResult>(NKikimrProto::RACE, SelfVDiskId,
                        TSyncState(), true, SlCtx->VCtx->GetOutOfSpaceState().GetLocalStatusFlags(), now,
                        SlCtx->CountersMonGroup.VDiskCheckFailedPtr(), nullptr, ev->GetChannel());
                    SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, SlCtx->VCtx, {});
                    return;
                }

                Y_DEBUG_ABORT_UNLESS(sourceVDisk != SelfVDiskId);

                // handle locks
                if (NeighborsPtr->IsLocked(sourceVDisk)) {
                    // we already have a lock set by this vdisk, i.e. read request up and running;
                    // reply with error, it's an error from their side
                    YDB_LOG_ERROR_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "Handle(TEvSyncLogRead): locked; " "sourceVDisk# %s targetVDisk# %s", sourceVDisk.ToString().data(), targetVDisk.ToString().data()));

                    auto result = std::make_unique<TEvBlobStorage::TEvVSyncResult>(NKikimrProto::BLOCKED, SelfVDiskId,
                        TSyncState(), true, SlCtx->VCtx->GetOutOfSpaceState().GetLocalStatusFlags(), now,
                        SlCtx->CountersMonGroup.DiskLockedPtr(), nullptr, ev->GetChannel());
                    SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, SlCtx->VCtx, {});
                    return;
                }

                // check IncarnationGuid and reply with correct (IncarnationGuid, DbBirthLsn)
                // if it has been changed
                if (VDiskIncarnationGuid != readFrom.Guid) {
                    YDB_LOG_WARN_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "Handle(TEvSyncLogRead): FULL_RECOVER(unequal guid); " "sourceVDisk# %s targetVDisk# %s readFrom# %s" " DbBirthLsn# %" PRIu64, sourceVDisk.ToString().data(), targetVDisk.ToString().data(), readFrom.ToString().data(), GetDbBirthLsn()));

                    auto status = NKikimrProto::RESTART;
                    TSyncState syncState(VDiskIncarnationGuid, GetDbBirthLsn());
                    auto result = std::make_unique<TEvBlobStorage::TEvVSyncResult>(status, SelfVDiskId, syncState,
                        true, SlCtx->VCtx->GetOutOfSpaceState().GetLocalStatusFlags(), now,
                        SlCtx->CountersMonGroup.UnequalGuidPtr(), nullptr, ev->GetChannel());
                    result->Record.SetGenerationStartLsn(GenerationStartLsn);
                    SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, SlCtx->VCtx, {});
                    return;
                }

                const TSyncState confirmed = SyncStateFromSyncState(record.GetSyncState());
                if (!speculative || (record.GetConfirmSyncState() && confirmed.Guid == readFrom.Guid &&
                        confirmed.SyncedLsn <= readFrom.SyncedLsn)) {
                    AcknowledgePeerRead(ctx, sourceVDisk, confirmed.SyncedLsn);
                }

                // process the request further asyncronously
                NeighborsPtr->Lock(sourceVDisk, readFrom.SyncedLsn);
                auto aid = ctx.Register(CreateSyncLogReaderActor(SlCtx, VDiskIncarnationGuid, ev, ctx.SelfID, KeeperId,
                    SelfVDiskId, sourceVDisk, GetDbBirthLsn(), GenerationStartLsn, now));
                ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }

            void Handle(TEvSyncLogReserveFullSync::TPtr& ev) {
                Send(ev->Forward(KeeperId));
            }

            void Handle(TEvSyncLogWatch::TPtr& ev) {
                Send(ev->Forward(KeeperId));
            }

            void Handle(TEvSyncLogPut::TPtr &ev, const TActorContext &ctx) {
                ++SlCtx->IFaceMonGroup.SyncPutMsgs();
                YDB_LOG_DEBUG_CTX(ctx, VDISKP(SlCtx->VCtx->VDiskLogPrefix, "Handle(TEvSyncLogPut): recs# %s", ev->Get()->GetRecs().ToString().data()));
                ev->Rewrite(ev->Type, KeeperId);
                ctx.Send(ev.Release());
            }

            void Handle(TEvSyncLogPutSst::TPtr& ev, const TActorContext& ctx) {
                ++SlCtx->IFaceMonGroup.SyncPutSstMsgs();
                ctx.Send(ev->Forward(KeeperId));
            }

            void Handle(TEvSyncLogReadFinished::TPtr &ev, const TActorContext &ctx) {
                Y_UNUSED(ctx);
                NeighborsPtr->Unlock(ev->Get()->VDiskID);
                ActiveActors.Erase(ev->Sender);
            }

            void Handle(TEvSyncLogDbBirthLsn::TPtr &ev, const TActorContext &ctx) {
                DbBirthLsn = ev->Get()->DbBirthLsn;
                ctx.Send(ev->Forward(KeeperId));
            }

            void AcknowledgePeerRead(const TActorContext &ctx, const TVDiskID &vdisk, ui64 syncedLsn) {
                ui64 currentSyncedLsn = NeighborsPtr->GetSyncedLsn(vdisk);
                if (!SlCtx->IsReadOnlyVDisk && currentSyncedLsn < syncedLsn) {
                    // store prev min value
                    ui64 prevMinLsn = NeighborsPtr->GlobalSyncedLsn();
                    // update synced lsn and reorder queue
                    NeighborsPtr->UpdateSyncedLsn(vdisk, syncedLsn);
                    // get current min value
                    ui64 curMinLsn = NeighborsPtr->GlobalSyncedLsn();
                    Y_VERIFY_S(prevMinLsn <= curMinLsn, SlCtx->VCtx->VDiskLogPrefix
                            << "TSyncLogActor::AcknowledgePeerRead: currentSyncedLsn# " << currentSyncedLsn
                            << " syncedLsn# " << syncedLsn << " vdisk# " << vdisk.ToString()
                            << " prevMinLsn# " << prevMinLsn << " curMinLsn# " << curMinLsn);
                    if (prevMinLsn < curMinLsn) {
                        ctx.Send(KeeperId, NActors::NewEvent<TEvSyncLogTrim>(curMinLsn));
                    }
                }
                const ui32 orderNumber = SlCtx->VCtx->Top->GetOrderNumber(TVDiskIdShort(vdisk));
                ctx.Send(KeeperId, NActors::NewEvent<TEvSyncLogUpdateNeighbourSyncedLsn>(orderNumber, syncedLsn));
            }

            void Handle(NPDisk::TEvCutLog::TPtr &ev, const TActorContext &ctx) {
                ctx.Send(ev->Forward(KeeperId));
            }

            // Committer reports pass this mailbox after the TEvSyncLogPut sent before them (see SyncLogId in
            // the keeper).
            void Handle(TEvSyncLogCommitDone::TPtr &ev, const TActorContext &ctx) {
                ctx.Send(ev->Forward(KeeperId));
            }

            void Handle(TEvSyncLogDiskOutOfSpace::TPtr &ev, const TActorContext &ctx) {
                ctx.Send(ev->Forward(KeeperId));
            }

            void Handle(NMon::TEvHttpInfo::TPtr &ev, const TActorContext &ctx) {
                Y_DEBUG_ABORT_UNLESS(ev->Get()->SubRequestId == TDbMon::SyncLogId);
                auto aid = ctx.RegisterWithSameMailbox(CreateGetHttpInfoActor(SlCtx->VCtx, GInfo, ev, SelfId(), KeeperId,
                    NeighborsPtr));
                ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }

            void Handle(TEvBlobStorage::TEvVBaldSyncLog::TPtr& ev, const TActorContext& ctx) {
                ctx.Send(ev->Forward(KeeperId));
            }

            void Handle(TEvLocalStatus::TPtr &ev, const TActorContext &ctx) {
                auto selfId = ctx.SelfID;
                auto actor = std::make_unique<TSyncLogGetLocalStatusActor>(SlCtx, ev, selfId, KeeperId);
                auto aid = ctx.Register(actor.release());
                ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }

            // reconfigure BlobStorage Group
            void Handle(TEvVGenerationChange::TPtr &ev, const TActorContext &ctx) {
                Y_UNUSED(ctx);
                auto *msg = ev->Get();
                GenerationStartLsn = msg->GenerationStartLsn;
                GInfo = msg->NewInfo;
                Y_VERIFY_S(msg->NewVDiskId == msg->NewInfo->GetVDiskId(SlCtx->VCtx->ShortSelfVDisk),
                    SlCtx->VCtx->VDiskLogPrefix);
                SelfVDiskId = msg->NewVDiskId;
            }

            // This handler is called when TSyncLogGetHttpInfoActor or
            // TSyncLogGetLocalStatusActor is finished
            void HandleActorCompletion(TEvents::TEvCompleted::TPtr &ev,
                                       const TActorContext &ctx) {
                Y_UNUSED(ctx);
                ActiveActors.Erase(ev->Sender);
            }

            void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
                Y_UNUSED(ev);
                ActiveActors.KillAndClear(ctx);
                Die(ctx);
            }

            void Handle(TEvListChunks::TPtr ev, const TActorContext& ctx) {
                ctx.Send(ev->Forward(KeeperId));
            }

            void Handle(TEvPhantomFlagStorageGetSnapshot::TPtr ev) {
                Send(ev->Forward(KeeperId));
            }

            void Handle(const TEvLocalSyncData::TPtr& ev) {
                Send(ev->Forward(KeeperId));
            }

            void Handle(TEvSyncLogSpaceStat::TPtr& ev, const TActorContext& ctx) {
                ctx.Send(ev->Forward(KeeperId));
            }

            STRICT_STFUNC(StateFunc,
                hFunc(TEvSyncLogReserveFullSync, Handle)
                hFunc(TEvSyncLogWatch, Handle)
                HFunc(TEvSyncLogPut, Handle)
                HFunc(TEvSyncLogPutSst, Handle)
                HFunc(TEvSyncLogCommitDone, Handle)
                HFunc(TEvSyncLogDiskOutOfSpace, Handle)
                HFunc(TEvBlobStorage::TEvVSync, Handle)
                HFunc(TEvSyncLogReadFinished, Handle)
                HFunc(TEvSyncLogDbBirthLsn, Handle)
                HFunc(NPDisk::TEvCutLog, Handle)
                HFunc(NMon::TEvHttpInfo, Handle)
                HFunc(TEvBlobStorage::TEvVBaldSyncLog, Handle)
                HFunc(TEvLocalStatus, Handle)
                HFunc(TEvVGenerationChange, Handle)
                HFunc(TEvents::TEvCompleted, HandleActorCompletion)
                HFunc(TEvents::TEvPoisonPill, HandlePoison)
                HFunc(TEvListChunks, Handle)
                HFunc(TEvSyncLogSpaceStat, Handle)
                hFunc(TEvPhantomFlagStorageGetSnapshot, Handle)
                hFunc(TEvLocalSyncData, Handle);
            )

        public:
            static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
                return NKikimrServices::TActivity::BS_SYNCLOG_ACTOR;
            }

            TSyncLogActor(
                    const TIntrusivePtr<TSyncLogCtx> &slCtx,
                    const TIntrusivePtr<TBlobStorageGroupInfo> &ginfo,
                    const TVDiskID &selfVDiskId,
                    ui64 generationStartLsn,
                    std::unique_ptr<TSyncLogRepaired> repaired)
                : TActorBootstrapped<TSyncLogActor>()
                , SlCtx(slCtx)
                , GInfo(ginfo)
                , SelfVDiskId(selfVDiskId)
                , GenerationStartLsn(generationStartLsn)
                , Repaired(std::move(repaired))
                , NeighborsPtr()
                , VDiskIncarnationGuid(Repaired->SyncLogPtr->Header.VDiskIncarnationGuid)
                , KeeperId()
            {}
        };

    } // NSyncLog

    IActor* CreateSyncLogActor(
            const TIntrusivePtr<TSyncLogCtx> &slCtx,
            const TIntrusivePtr<TBlobStorageGroupInfo> &ginfo,
            const TVDiskID &selfVDiskId,
            ui64 generationStartLsn,
            std::unique_ptr<NSyncLog::TSyncLogRepaired> repaired) {
        return new TSyncLogActor(slCtx, ginfo, selfVDiskId, generationStartLsn, std::move(repaired));
    }

} // NKikimr
