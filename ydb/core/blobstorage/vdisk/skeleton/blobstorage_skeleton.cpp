#include "blobstorage_skeleton.h"
#include "blobstorage_skeletonfront.h"
#include "blobstorage_skeletonerr.h"
#include "blobstorage_db.h"
#include "blobstorage_syncfullhandler.h"
#include "blobstorage_monactors.h"
#include "blobstorage_takedbsnap.h"
#include "skeleton_loggedrec.h"
#include "skeleton_vmultiput_actor.h"
#include "skeleton_vmovedpatch_actor.h"
#include "skeleton_vpatch_actor.h"
#include "skeleton_oos_logic.h"
#include "skeleton_fresh_admission.h"
#include "skeleton_oos_tracker.h"
#include "skeleton_overload_handler.h"
#include "skeleton_events.h"
#include "skeleton_capturevdisklayout.h"
#include "skeleton_compactionstate.h"
#include "skeleton_block_and_get.h"
#include "skeleton_disk_resource_publisher.h"
#include "skeleton_shred.h"
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/blobstorage/base/blobstorage_checksum.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_iter.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_quorum.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_sets.h>
#include <ydb/core/blobstorage/vdisk/localrecovery/localrecovery_public.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_participant.h>
#include <ydb/core/blobstorage/vdisk/leader/vdisk_leader_state.h>
#include <ydb/core/blobstorage/vdisk/balance/balancing_actor.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hull.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_hulllog.h>
#include <ydb/core/blobstorage/vdisk/metadata/metadata_actor.h>
#include <ydb/core/blobstorage/vdisk/huge/blobstorage_hullhuge.h>
#include <ydb/core/blobstorage/vdisk/anubis_osiris/blobstorage_osiris.h>
#include <ydb/core/blobstorage/vdisk/query/query_public.h>
#include <ydb/core/blobstorage/vdisk/query/query_statdb.h>
#include <ydb/core/blobstorage/vdisk/query/query_statalgo.h>
#include <ydb/core/blobstorage/vdisk/query/assimilation.h>
#include <ydb/core/blobstorage/vdisk/chunk_keeper/chunk_keeper_actor.h>
#include <ydb/core/blobstorage/vdisk/chunk_keeper/chunk_keeper_ctx.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_private_events.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/core/blobstorage/vdisk/common/blobstorage_dblogcutter.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_mongroups.h>
#include <ydb/core/blobstorage/vdisk/common/blobstorage_status.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_recoverylogwriter.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_response.h>
#include <ydb/core/blobstorage/vdisk/common/vdisk_queues.h>
#include <ydb/core/blobstorage/vdisk/repl/blobstorage_repl.h>
#include <ydb/core/blobstorage/vdisk/repl/blobstorage_hullrepljob.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer_localwriter.h>
#include <ydb/core/blobstorage/vdisk/syncer/blobstorage_syncer.h>
#include <ydb/core/blobstorage/vdisk/anubis_osiris/blobstorage_anubisrunner.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclogrecovery.h>
#include <ydb/core/blobstorage/vdisk/synclog/blobstorage_synclog_public_events.h>
#include <ydb/core/blobstorage/vdisk/scrub/scrub_actor.h>
#include <ydb/core/blobstorage/vdisk/scrub/restore_corrupted_blob_actor.h>
#include <ydb/core/blobstorage/vdisk/defrag/defrag_actor.h>
#include <ydb/core/blobstorage/pdisk/blobstorage_pdisk_internal_interface.h>
#include <ydb/core/cms/console/configs_dispatcher.h>
#include <ydb/core/cms/console/console.h>
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/node_whiteboard.pb.h>
#include <ydb/core/node_whiteboard/node_whiteboard.h>
#include <ydb/core/util/light.h>
#include <library/cpp/monlib/service/pages/templates.h>

#include <util/generic/intrlist.h>
#include <util/generic/scope.h>

#include <optional>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::BS_SKELETON

using namespace NKikimrServices;

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TSkeleton -- rational VDisk implementation
    ////////////////////////////////////////////////////////////////////////////
    class TSkeleton : public TActorBootstrapped<TSkeleton> {

        struct TEvPrivate {
            enum {
                EvCheckSnapshotExpiration = EventSpaceBegin(TEvents::ES_PRIVATE),
                EvProcessLocalSyncDataQueue,
                EvProcessLocalSyncDataQueueWakeup,
            };

            struct TEvProcessLocalSyncDataQueue :
                TEventLocal<TEvProcessLocalSyncDataQueue, EvProcessLocalSyncDataQueue> {};

            struct TEvProcessLocalSyncDataQueueWakeup :
                TEventLocal<TEvProcessLocalSyncDataQueueWakeup, EvProcessLocalSyncDataQueueWakeup> {};
        };

        ////////////////////////////////////////////////////////////////////////
        // WHITEBOARD SECTOR
        // Update Whiteboard with the current status
        // Update NodeWarden with current VDisk rank
        ////////////////////////////////////////////////////////////////////////
        void UpdateWhiteboard(const TActorContext &ctx) {
            // satisfaction rank
            NKikimrWhiteboard::TVDiskSatisfactionRank satisfactionRank;
            TOverloadHandler::ToWhiteboard(OverloadHandler.get(), satisfactionRank);
            // send a message to Whiteboard
            // skeleton state
            const auto state = VDiskMonGroup.VDiskState();
            // replicated?
            bool replicated = !ReplMonGroup.ReplUnreplicatedVDisks() && !HasUnreadableBlobs;
            // out of space
            const auto outOfSpaceFlags = VCtx->GetOutOfSpaceState().LocalWhiteboardFlag();
            auto ev = std::make_unique<NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate>(&satisfactionRank);
            ev->Record.SetGroupSizeInUnits(Config->GroupSizeInUnits);
            const TInstant now = ctx.Now();
            const TInstant prev = std::exchange(WhiteboardUpdateTimestamp, now);
            const ui64 bytesRead = QueryCtx ? QueryCtx->PDiskReadBytes.exchange(0) : 0;
            const ui64 bytesWritten = PDiskWriteBytes->exchange(0);
            const TDuration delta = now - prev;
            if (delta != TDuration::Zero() && prev != TInstant::Zero()) {
                auto& record = ev->Record;
                record.SetReadThroughput(bytesRead * 1000000 / delta.MicroSeconds());
                record.SetWriteThroughput(bytesWritten * 1000000 / delta.MicroSeconds());
            }
            ctx.Send(*SkeletonFrontIDPtr, ev.release());
            // send VDisk's metric to NodeWarden
            const bool enableThrottlingReport = AppData()->FeatureFlags.GetEnableThrottlingReport();
            auto report = std::make_unique<TEvBlobStorage::TEvControllerUpdateDiskStatus>(
                SelfVDiskId,
                SelfId().NodeId(),
                Config->BaseInfo.PDiskId,
                Config->BaseInfo.VDiskSlotId,
                OverloadHandler ? OverloadHandler->GetIntegralRankPercent() : 0,
                state,
                replicated,
                outOfSpaceFlags,
                enableThrottlingReport ? std::make_optional(OverloadHandler ? OverloadHandler->IsThrottling() : false) : std::nullopt,
                enableThrottlingReport ? std::make_optional(OverloadHandler ? OverloadHandler->GetThrottlingRate() : 0) : std::nullopt);
            // Local recovery creates the cost tracker on another actor.
            if (LocalDbInitialized && VCtx->CostTracker) {
                if (const std::optional<TVDiskResourceValues> values = VCtx->CostTracker->GetPublishedDiskResourceValues()) {
                    // This constructor adds the single entry for this VDisk's status and metrics.
                    Y_ABORT_UNLESS(report->Record.VDisksMetricsSize() == 1);
                    auto* metrics = report->Record.MutableVDisksMetrics(0);
                    metrics->SetDiskResourceAvailable(values->DiskResourceAvailable);
                    metrics->SetDiskResourceConsumed(values->DiskResourceConsumed);
                    metrics->SetBurstDurationRatio(values->BurstDurationRatio);
                    metrics->SetDiskResourceTimestampUs(values->ObservedAtUs);
                }
            }
            ctx.Send(NodeWardenServiceId, report.release());
            // repeat later
            ctx.Schedule(Config->StatsUpdateInterval, NActors::NewEvent<TEvTimeToUpdateStats>());
        }

        ////////////////////////////////////////////////////////////////////////
        // PUT EMERGENCY SECTOR
        // Some stuff to handle a case when we can't accept TEvVPut requests
        // because of (fresh) compaction overload
        ////////////////////////////////////////////////////////////////////////
        template<typename TEvent>
        bool CheckIfWriteAllowed(TAutoPtr<TEventHandle<TEvent>>& ev, const TActorContext& ctx) {
            const auto& record = ev->Get()->Record;
            constexpr ui32 restoreSource = WriteSourceToProto(TWriteSource::BlobDepotRestore);
            bool hasRestore = false;
            bool hasOrdinary = false;
            if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvVMultiPut>) {
                for (const auto& item : record.GetItems()) {
                    hasRestore |= item.GetWriteSourceOp() == restoreSource;
                    hasOrdinary |= item.GetWriteSourceOp() != restoreSource;
                }
            } else if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvVPut> ||
                    std::is_same_v<TEvent, TEvBlobStorage::TEvVBlock> ||
                    std::is_same_v<TEvent, TEvBlobStorage::TEvVCollectGarbage>) {
                hasRestore = record.GetWriteSourceOp() == restoreSource;
            }
            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, TAppData::TimeProvider->Now());
            } else if (Config->BaseInfo.DonorMode) {
                ReplyError(NKikimrProto::ERROR, "disk is in donor mode", ev, ctx, TAppData::TimeProvider->Now());
            } else if (Config->BaseInfo.ReadOnly) {
                ReplyError(NKikimrProto::ERROR, "disk is in readonly mode", ev, ctx, TAppData::TimeProvider->Now());
            } else if (hasRestore) {
                if (!hasOrdinary && GInfo->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::RECOMMISSIONING) {
                    return true;
                }
                ReplyError(NKikimrProto::ERROR, "invalid restore write", ev, ctx, TAppData::TimeProvider->Now());
            } else if (GInfo->DecommitBlocksWrites()) {
                if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvVCollectGarbage>) {
                    if (GInfo->DecommitStatus == NKikimrBlobStorage::TGroupDecommitStatus::IN_PROGRESS &&
                            TBlobStorageGroupInfo::IsAssimilationBarrier(record.GetHard(), record.GetRecordGeneration())) {
                        return true; // part of an assimilation process
                    }
                }
                if constexpr (std::is_same_v<TEvent, TEvBlobStorage::TEvVPut>) {
                    if (ev->Get()->RewriteBlob) {
                        return true; // part of an defragmentation process
                    }
                }
                ReplyError(NKikimrProto::ERROR, "group is being decommitted", ev, ctx, TAppData::TimeProvider->Now());
            } else {
                return true;
            }
            return false;
        }

        void ProcessPostponedEvents(const TActorContext &ctx, bool actualizeLevels) {
            if (!OverloadHandler) {
                return;
            }
            // we perform postponed events processing in batch to prioritize emergency
            // queue over new incoming messages; we still make pauses to allow handling
            // of other messages, 'Gets' for instance
            bool proceedFurther = OverloadHandler->ProcessPostponedEvents(ctx, 16, actualizeLevels);
            if (proceedFurther) {
                ctx.Send(ctx.SelfID, NActors::NewEvent<TEvKickEmergencyPutQueue>());
            }
        }

        void LevelIndexCompactionFinished(const TActorContext &ctx) {
            // after commit to LevelIndex recalculate Level Satisfaction Ranks
            ProcessPostponedEvents(ctx, true);
        }

        void KickEmergencyPutQueue(const TActorContext &ctx) {
            OverloadHandler->OnKickEmergencyPutQueue();
            ProcessPostponedEvents(ctx, false);
        }

        void WakeupEmergencyPutQueue(const TActorContext &ctx) {
            ScheduleWakeupEmergencyPutQueue(ctx);
            ProcessPostponedEvents(ctx, false);
            if (FreshGate) {
                // Everything that frees a waiting write kicks the gate itself; this only guards liveness.
                FreshGate->Kick(ctx);
            }
        }

        void ScheduleWakeupEmergencyPutQueue(const TActorContext &ctx) {
            ctx.Schedule(TDuration::MilliSeconds(50), NActors::NewEvent<TEvWakeupEmergencyPutQueue>());
        }

        void Handle(NPDisk::TEvConfigureSchedulerResult::TPtr &ev, const TActorContext &ctx) {
            if (OverloadHandler) {
                OverloadHandler->Feedback(*ev->Get(), ctx);
            }
        }

        void Handle(const NConsole::TEvConsole::TEvConfigNotificationRequest::TPtr &ev, const TActorContext &ctx) {
            auto& record = ev->Get()->Record;
            ctx.Send(ev->Sender, new NConsole::TEvConsole::TEvConfigNotificationResponse(record), 0, ev->Cookie);
            if (!record.HasConfig() ) {
                return;
            }
            if (const auto& config = record.GetConfig(); config.HasBlobStorageConfig() && config.GetBlobStorageConfig().HasVDiskPerformanceSettings()) {
                for (auto &type : config.GetBlobStorageConfig().GetVDiskPerformanceSettings().GetVDiskTypes()) {
                    if (!type.HasPDiskType() || Config->BaseInfo.DeviceType != PDiskTypeToPDiskType(type.GetPDiskType())) {
                        continue;
                    }
                    if (!type.HasMinHugeBlobSizeInBytes()) {
                        continue;
                    }
                    DeviceMinHugeBlobInBytes = type.GetMinHugeBlobSizeInBytes();
                    ApplyHugeBlobSize(ctx);
                }
            }
        }

        void ApplyHugeBlobSize(const TActorContext& ctx) {
            const ui32 poolSize = GInfo->GetPoolMinHugeBlobInBytes();
            const ui32 size = poolSize ? poolSize : DeviceMinHugeBlobInBytes;
            const ui32 alignedSize = HugeBlobCtx->HugeSlotsMap->AlignByBlockSize(size) + 1;
            if (MinHugeBlobInBytes == alignedSize) {
                return;
            }
            MinHugeBlobInBytes = alignedSize;
            IFaceMonGroup->MinHugeBlobInBytes(MinHugeBlobInBytes);
            if (Hull) { // local recovery initializes these actors with the current size
                Hull->ApplyHugeBlobSize(MinHugeBlobInBytes, ctx);
                if (Db->ReplID) {
                    ctx.Send(Db->ReplID, NActors::NewEvent<TEvMinHugeBlobSizeUpdate>(MinHugeBlobInBytes));
                }
                if (VDiskSpaceReportManagerId) {
                    ctx.Send(VDiskSpaceReportManagerId, NActors::NewEvent<TEvMinHugeBlobSizeUpdate>(MinHugeBlobInBytes));
                }
                ctx.Send(*SkeletonFrontIDPtr, NActors::NewEvent<TEvMinHugeBlobSizeUpdate>(MinHugeBlobInBytes));
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // SEND REPLY
        ////////////////////////////////////////////////////////////////////////
        template <class TOrigEv>
        void SendReply(const TActorContext &ctx, std::unique_ptr<IEventBase> result, TOrigEv &orig, EServiceKikimr logService) {
            Y_UNUSED(logService);
            SendVDiskResponse(ctx, orig->Sender, result.release(), orig->Cookie, VCtx, TCommonHandleClass(*orig->Get()));
        }

        ////////////////////////////////////////////////////////////////////////
        // PATCH SECTOR
        ////////////////////////////////////////////////////////////////////////

        void Handle(TEvBlobStorage::TEvVMovedPatch::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVMovedPatch: receive request;",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"event", ev->Get()->ToString()});

            TLogoBlobID patchedBlobId = LogoBlobIDFromLogoBlobID(ev->Get()->Record.GetPatchedBlobId());
            if (patchedBlobId.BlobSize() == 0) {
                ReplyError(NKikimrProto::ERROR, "Blob size must be non-zero", ev, ctx, TAppData::TimeProvider->Now());
                return;
            }

            if (!CheckIfWriteAllowed(ev, ctx)) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVMovedPatch: is not allowed;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
                return;
            }
            const bool postpone = OverloadHandler->PostponeEvent(ev);
            if (!postpone) {
                PrivateHandle(ev, ctx);
            } else {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVMovedPatch: is postponned;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
            }
        }

         void PrivateHandle(TEvBlobStorage::TEvVMovedPatch::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVMovedPatch: register actor;",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"event", ev->Get()->ToString()});
            IFaceMonGroup->MovedPatchMsgs()++;
            TOutOfSpaceStatus oosStatus = VCtx->GetOutOfSpaceState().GetGlobalStatusFlags();
            Register(CreateSkeletonVMovedPatchActor(SelfId(), oosStatus, ev, SkeletonFrontIDPtr,
                    IFaceMonGroup->MovedPatchResMsgsPtr(), Db->GetVDiskIncarnationGuid(), VCtx));
        }

        void UpdateVPatchCtx() {
            if (!VPatchCtx) {
                VPatchCtx = MakeIntrusive<TOwnedVPatchCtx>(SelfId(), GInfo, VCtx, Config->UseActorSystemTimeInBSQueue);
            }
        }

        void Handle(TEvProxyQueueState::TPtr &/*ev*/, const TActorContext &/*ctx*/) {
            // TODO(kruall): Make it better
        }

        template <typename TEvPtr>
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvPtr &ev, const TActorContext& ctx,
                TInstant now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res = ErroneousResult(VCtx, status, errorReason, ev, now,
                    SkeletonFrontIDPtr, SelfVDiskId, Db->GetVDiskIncarnationGuid(), GInfo);
            SendReply(ctx, std::move(res), ev, BS_VDISK_PATCH);
        }

        void Handle(TEvBlobStorage::TEvVPatchStart::TPtr &ev, const TActorContext &ctx) {
            if (!CheckIfWriteAllowed(ev, ctx)) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatchStart: receive request;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
                return;
            }
            const bool postpone = OverloadHandler->PostponeEvent(ev);
            if (!postpone) {
                PrivateHandle(ev, ctx);
            } else {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatchStart: postponned;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
            }
        }

        void PrivateHandle(TEvBlobStorage::TEvVPatchStart::TPtr &ev, const TActorContext &ctx) {
            TInstant now = ctx.Now();
            if (!EnableVPatch.Update(now)) {
                ReplyError(NKikimrProto::ERROR, "VPatch is disabled", ev, ctx, TAppData::TimeProvider->Now());
                return;
            }

            TLogoBlobID patchedBlobId = LogoBlobIDFromLogoBlobID(ev->Get()->Record.GetPatchedBlobId());

            if (VPatchActors.count(patchedBlobId)) {
                ReplyError(NKikimrProto::ERROR, "The patching request already is running", ev, ctx, TAppData::TimeProvider->Now());
                return;
            }

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatch: register actor;",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"event", ev->Get()->ToString()});
            IFaceMonGroup->PatchStartMsgs()++;
            UpdateVPatchCtx();
            std::unique_ptr<IActor> actor{CreateSkeletonVPatchActor(SelfId(), GInfo->Type, ev, now, SkeletonFrontIDPtr,
                    IFaceMonGroup->PatchFoundPartsMsgsPtr(), IFaceMonGroup->PatchResMsgsPtr(),
                    IFaceMonGroup->PatchXorDiffResMsgsPtr(),
                    VCtx->Histograms.GetHistogram(NKikimrBlobStorage::FastRead), VCtx->Histograms.GetHistogram(NKikimrBlobStorage::AsyncBlob),
                    VPatchCtx, VCtx->VDiskLogPrefix, Db->GetVDiskIncarnationGuid(), VCtx)};
            TActorId vPatchActor = Register(actor.release());
            VPatchActors.emplace(patchedBlobId, vPatchActor);
        }

        template <typename TEvDiffPtr>
        void HandleVPatchDiffResending(TEvDiffPtr &ev, const TActorContext &ctx) {
            if (!CheckIfWriteAllowed(ev, ctx)) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatch: is not allowed;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
                return;
            }
            if constexpr (std::is_same_v<TEvDiffPtr, TEvBlobStorage::TEvVPatchDiff::TPtr>) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatch: recieve diff;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
                IFaceMonGroup->PatchDiffMsgs()++;
            } else if constexpr (std::is_same_v<TEvDiffPtr, TEvBlobStorage::TEvVPatchXorDiff::TPtr>) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatch: recieve xor diff;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
                IFaceMonGroup->PatchXorDiffMsgs()++;
            } else {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatch: UNKNOWN diff;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
            }
            TLogoBlobID patchedBlobId = LogoBlobIDFromLogoBlobID(ev->Get()->Record.GetPatchedPartBlobId()).FullID();
            auto it = VPatchActors.find(patchedBlobId);
            if (it != VPatchActors.end()) {
                TActivationContext::Send(ev->Forward(it->second));
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatch: diff sent to actor;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
            } else {
                ReplyError(NKikimrProto::ERROR, "VPatchActor doesn't exist", ev, ctx, TAppData::TimeProvider->Now());
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PATCH, "TEvVPatch: diff didn't send to actor; actor didn't exist",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()});
            }
        }

        void Handle(TEvVPatchDyingRequest::TPtr &ev) {
            auto it = VPatchActors.find(ev->Get()->PatchedBlobId);
            if (it != VPatchActors.end()) {
                VPatchActors.erase(it);
            }
            Send(ev->Sender, NActors::NewEvent<TEvVPatchDyingConfirm>());
        }

        ////////////////////////////////////////////////////////////////////////
        // MULTIPUT SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVMultiPut::TPtr &ev,
                        const TActorContext &ctx, TInstant now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendReply(ctx, std::move(res), ev, BS_VDISK_PUT);
        }

        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVMultiPut::TPtr &ev,
                        const TActorContext &ctx, TInstant now, const TBatchedVec<NKikimrProto::EReplyStatus> &statuses) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId, statuses,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendReply(ctx, std::move(res), ev, BS_VDISK_PUT);
        }

        void Handle(TEvBlobStorage::TEvVMultiPut::TPtr &ev, const TActorContext &ctx) {
            if (!CheckIfWriteAllowed(ev, ctx)) {
                return;
            }
            const bool postpone = OverloadHandler->PostponeEvent(ev);
            if (!postpone) {
                PrivateHandle(ev, ctx);
            }
        }

        struct TVPutInfo {
            TRope Buffer;
            std::optional<ui64> Checksum;
            std::optional<NKikimrBlobStorage::TChecksumType> ChecksumType;
            TLogoBlobID BlobId;
            TIngress Ingress;
            TLsnSeg Lsn;
            THullCheckStatus HullStatus;
            bool IsHugeBlob = false;
            NProtoBuf::RepeatedPtrField<NKikimrBlobStorage::TEvVPut::TExtraBlockCheck> ExtraBlockChecks;
            NWilson::TTraceId TraceId;
            bool WrittenBeyondBarrier = false;
            bool IssueKeepFlag = false;
            bool IgnoreBlock = false;
            TWriteSource WriteSource;

            TVPutInfo(TLogoBlobID blobId, TRope &&buffer, std::optional<ui64> checksum,
                    std::optional<NKikimrBlobStorage::TChecksumType> checksumType,
                    NProtoBuf::RepeatedPtrField<NKikimrBlobStorage::TEvVPut::TExtraBlockCheck> *extraBlockChecks,
                    TWriteSource writeSource, NWilson::TTraceId traceId, bool issueKeepFlag, bool ignoreBlock)
                : Buffer(std::move(buffer))
                , Checksum(checksum)
                , ChecksumType(checksumType)
                , BlobId(blobId)
                , HullStatus({NKikimrProto::UNKNOWN, "", false})
                , TraceId(std::move(traceId))
                , IssueKeepFlag(issueKeepFlag)
                , IgnoreBlock(ignoreBlock)
                , WriteSource(writeSource)
            {
                ExtraBlockChecks.Swap(extraBlockChecks);
            }
        };

        void UpdatePDiskWriteBytes(size_t size) {
            *PDiskWriteBytes += size; // actual size for small blobs may be up to one block, but it may be
            // batched along with other VDisk log entries on the PDisk
        }

        ////////////////////////////////////////////////////////////////////////
        // FRESH ADMISSION
        // A write is admitted to Fresh only against chunks already reserved for
        // compacting it, see TFreshAdmissionGate.
        ////////////////////////////////////////////////////////////////////////
        // What a put's record adds to Fresh, which keeps the blob as a DiskBlob: header and part data.
        TFreshAdmission FreshAdmissionForPut(ui64 partBytes) const {
            TFreshAdmission admission;
            admission.LogoBlobs.AddInline(TDiskBlob::GetBlobHeaderSize(Config->BlobHeaderMode) + partBytes);
            return admission;
        }

        // What a block record adds to Fresh: its index entry.
        static TFreshAdmission FreshAdmissionForBlock() {
            TFreshAdmission admission;
            admission.Blocks.AddIndexOnly();
            return admission;
        }

        // Whether a put keeps its data out of Fresh. One that cannot even be classified is answered ERROR and
        // writes nothing.
        bool IsHugePut(const TLogoBlobID& id) const {
            try {
                return HugeBlobCtx->IsHugeBlob(VCtx->Top->GType, id.FullID(), MinHugeBlobInBytes);
            } catch (const std::exception&) {
                return true;
            }
        }

        // All of the admission, for an operation that writes a single log record.
        TFreshAdmission TakePendingFreshAdmission() {
            return std::exchange(PendingFreshAdmission, {});
        }

        // The part of the admission one of the operation's log records carries: what replaying it adds to Fresh.
        // Each record lands on its own, so the operation stays in flight until the last of them is in Fresh.
        TFreshAdmission TakeFreshAdmission(const TFreshAdmission& record) {
            if (!FreshGate) {
                return {};
            }
            PendingFreshAdmission.Subtract(record);
            return record;
        }

        // Whatever of the admission no log record took: the records it was charged for were never written.
        void LandPendingFreshAdmission(const TActorContext& ctx) {
            if (FreshGate && !PendingFreshAdmission.Empty()) {
                FreshGate->Land(TakePendingFreshAdmission(), ctx);
                FreshGate->Kick(ctx);
            }
        }

        // Admits an operation to Fresh before anything else is done with it. Returns false when the event has
        // been parked, or answered by `refuse`, and must not be handled any further now.
        template <typename TEvPtr, typename TRefuse>
        bool AdmitToFresh(TEvPtr& ev, TFreshAdmission admission, ESpaceColor refuseAtColor, bool housekeeping,
                const TActorContext& ctx, TRefuse&& refuse, NPDisk::EAllocationPurpose purpose) {
            Y_VERIFY_DEBUG_S(PendingFreshAdmission.Empty(), VCtx->VDiskLogPrefix);
            if (FreshGate->MustQueue()) {
                FreshGate->Park(ev);
                return false;
            }
            switch (FreshGate->Decide(admission, refuseAtColor, housekeeping, ctx, purpose)) {
                case TFreshAdmissionGate::EDecision::Admitted:
                    PendingFreshAdmission = std::move(admission);
                    return true;
                case TFreshAdmissionGate::EDecision::Wait:
                    FreshGate->Park(ev);
                    return false;
                case TFreshAdmissionGate::EDecision::Refused:
                    refuse();
                    return false;
            }
            Y_ABORT("unexpected Fresh admission decision");
        }

        // Handles an event that waited for Fresh admission, from the point it was parked at.
        void RedispatchFreshParked(std::unique_ptr<IEventHandle> ev, const TActorContext& ctx) {
            TAutoPtr<IEventHandle> handle(ev.release());
            switch (handle->GetTypeRewrite()) {
                case TEvBlobStorage::EvVPut:
                    PrivateHandle(*reinterpret_cast<TEvBlobStorage::TEvVPut::TPtr*>(&handle), ctx);
                    break;
                case TEvBlobStorage::EvVMultiPut:
                    PrivateHandle(*reinterpret_cast<TEvBlobStorage::TEvVMultiPut::TPtr*>(&handle), ctx);
                    break;
                case TEvBlobStorage::EvVBlock:
                    Handle(*reinterpret_cast<TEvBlobStorage::TEvVBlock::TPtr*>(&handle), ctx);
                    break;
                case TEvBlobStorage::EvVCollectGarbage:
                    Handle(*reinterpret_cast<TEvBlobStorage::TEvVCollectGarbage::TPtr*>(&handle), ctx);
                    break;
                default:
                    Y_ABORT("unexpected event type %" PRIu32 " waiting for Fresh admission", handle->GetTypeRewrite());
            }
        }

        void Handle(NPDisk::TEvChunkReserveResult::TPtr &ev, const TActorContext &ctx) {
            const auto *msg = ev->Get();
            if (msg->Status == NKikimrProto::OUT_OF_SPACE) {
                // A refusal the reservation asked for, not a failure. What PDisk reports along with it counts all
                // the same, exactly as CHECK_PDISK_RESPONSE takes it from a result that is OK.
                auto& oos = VCtx->GetOutOfSpaceState();
                oos.ObserveLocalChunk(msg->StatusFlags);
                oos.ObserveSpaceHeadroom(msg->Headroom);
            } else {
                CHECK_PDISK_RESPONSE(VCtx, ev, ctx);
            }
            Y_VERIFY_S(FreshGate, VCtx->VDiskLogPrefix << "unexpected " << msg->ToString());
            FreshGate->Handle(ev, ctx);
        }

        template <typename TLoggedRec, typename TResult>
        NPDisk::TEvMultiLog::TItem CreatePutLogEvent(const TActorContext &ctx, TStringBuf evPrefix,
                NActors::TActorId sender, ui64 cookie, NLWTrace::TOrbit &&orbit, NKikimrBlobStorage::EPutHandleClass handleClass,
                TVPutInfo &info, TResult result, EHullLogMode mode)
        {
            Y_VERIFY_DEBUG_S(info.HullStatus.Status == NKikimrProto::OK, VCtx->VDiskLogPrefix);
            const TLogoBlobID &id = info.BlobId;
            TRope &buffer = info.Buffer;
            const TLsnSeg &seg = info.Lsn;
            const TIngress &ingress = info.Ingress;

#ifdef OPTIMIZE_SYNC
            // nothing to do, don't create synclog record
            std::unique_ptr<NSyncLog::TEvSyncLogPut> syncLogMsg;
#else
            auto syncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(Db->GType, seg.Point(), TLogoBlobID(id, 0), info.Ingress);
#endif
            // FIXME(innokentii) unclear semantics: we make only copy of wrapper here
            // so, in right scenario we only take underlying container and call .GrowFront() on him
            // which (if there is headroom) doesn't invalidate anything and change behavior only for wrapper
            // and even if there is no headroom - copy will occur, making wrappers point to two unrelated memory
            // regions

            // prepare message to recovery log
            TRcBuf dataToWrite = TPutRecoveryLogRecOpt::SerializeZeroCopy(Db->GType, id, TRope(buffer), info.IssueKeepFlag);
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PUT, "Dump VDiskLogPrefix, evPrefix, userDataSize, writtenSize, channel, marker",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"evPrefix", evPrefix},
                {"userDataSize", buffer.GetSize()},
                {"writtenSize", dataToWrite.size()},
                {"channel", id.Channel()},
                {"marker", "BSVS04"});
            UpdatePDiskWriteBytes(dataToWrite.size());

            bool confirmSyncLogAlso = static_cast<bool>(syncLogMsg);
            const ui64 partBytes = buffer.GetSize();
            TLoggedRec* loggedRec = new TLoggedRec(seg, confirmSyncLogAlso, id, ingress,
                std::move(buffer), info.Checksum, std::move(result), sender, cookie, std::move(info.TraceId), handleClass,
                SelfVDiskId, Config, VCtx);
            loggedRec->FreshAdmission = TakeFreshAdmission(FreshAdmissionForPut(partBytes));
            intptr_t loggedRecId = LoggedRecsVault.Put(loggedRec);
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);
            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureLogoBlobOpt, dataToWrite,
                    seg, loggedRecCookie, std::move(syncLogMsg), nullptr, info.WriteSource, mode);
            // send prepared message to recovery log
            logMsg->Orbit = std::move(orbit);
            return {std::move(logMsg), loggedRec->GetTraceId()};
        }

        std::unique_ptr<TEvHullWriteHugeBlob> CreateHullWriteHugeBlob(NActors::TActorId sender,
                ui64 cookie, bool ignoreBlock, NKikimrBlobStorage::EPutHandleClass handleClass, TVPutInfo &info,
                std::unique_ptr<TEvBlobStorage::TEvVPutResult> res, bool rewriteBlob,
                std::optional<ESpaceColor> freshRefuseAtColor)
        {
            Y_VERIFY_DEBUG_S(info.HullStatus.Status == NKikimrProto::OK, VCtx->VDiskLogPrefix);
            info.Buffer = TDiskBlob::Create(info.BlobId.BlobSize(), info.BlobId.PartId(), Db->GType.TotalPartCount(),
                std::move(info.Buffer), *Arena, HullCtx->VCfg->BlobHeaderMode, info.Checksum);
            UpdatePDiskWriteBytes(info.Buffer.GetSize());
            auto ev = NActors::MakeEventUnique<TEvHullWriteHugeBlob>(sender, cookie, info.BlobId, info.Ingress,
                std::move(info.Buffer), ignoreBlock, info.IssueKeepFlag, handleClass, std::move(res),
                &info.ExtraBlockChecks, info.WriteSource, rewriteBlob);
            ev->FreshRefuseAtColor = freshRefuseAtColor;
            return ev;
        }

        THullCheckStatus ValidateVPut(const TActorContext &ctx, TStringBuf evPrefix,
                TLogoBlobID id, const TRope& buffer, const std::optional<ui64>& checksum,
                const std::optional<NKikimrBlobStorage::TChecksumType>& checksumType,
                bool ignoreBlock, bool issueKeepFlag,
                const NProtoBuf::RepeatedPtrField<NKikimrBlobStorage::TEvVPut::TExtraBlockCheck>& extraBlockChecks,
                bool *writtenBeyondBarrier)
        {
            const ui64 bufSize = buffer.GetSize();
            ui64 blobPartSize = 0;
            try {
                blobPartSize = GInfo->Type.PartSize(id);
            } catch (yexception ex) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"what", ex.what()},
                    {"marker", "BSVS40"});
                return {NKikimrProto::ERROR, ex.what()};
            }

            if (bufSize != blobPartSize) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "Buffer size does not match with part size; buffer",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"evPrefix", evPrefix},
                    {"size", bufSize},
                    {"partSize", blobPartSize},
                    {"id", id},
                    {"marker", "BSVS01"});
                return {NKikimrProto::ERROR, "buffer size mismatch"};
            }

            if (id.BlobSize() == 0) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "Blob size cannot be 0;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"evPrefix", evPrefix},
                    {"id", id},
                    {"marker", "BSVS44"});
                return {NKikimrProto::ERROR, "part size is 0"};
            }

            if (bufSize > Config->MaxLogoBlobDataSize) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "Data is too large;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"evPrefix", evPrefix},
                    {"id", id},
                    {"size", bufSize},
                    {"chunkSize", PDiskCtx->Dsk->ChunkSize},
                    {"marker", "BSVS02"});
                return {NKikimrProto::ERROR, "buffer is too large"};
            }

            if (id.TabletID() == 0) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "TabletID cannot be empty;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"evPrefix", evPrefix},
                    {"id", id},
                    {"marker", "BSVS43"});
                return {NKikimrProto::ERROR, "empty TabletID"};
            }

            if (static_cast<bool>(Config->EnableChecksumWriteValidationOnVDisk)) {
                const bool checksumValid = [&] {
                    if (!checksum) {
                        return !checksumType || *checksumType == NKikimrBlobStorage::TChecksumType::NoChecksum;
                    }
                    if (checksumType.value_or(NKikimrBlobStorage::TChecksumType::XXH3_64BitBlob)
                            != NKikimrBlobStorage::TChecksumType::XXH3_64BitBlob) {
                        return false;
                    }
                    return *checksum == CalculateXxh3Hash(buffer.Begin(), buffer.GetSize()).second;
                }();
                if (!checksumValid) {
                    YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "Buffer checksum mismatch;",
                        {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                        {"evPrefix", evPrefix},
                        {"id", id},
                        {"marker", "BSVS45"});
                    return {NKikimrProto::ERROR, "buffer checksum mismatch"};
                }
            }

            auto status = Hull->CheckLogoBlob(ctx, id, ignoreBlock, issueKeepFlag, extraBlockChecks, writtenBeyondBarrier);
            if (status.Status != NKikimrProto::OK) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "Failed to pass the Hull check;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"evPrefix", evPrefix},
                    {"id", id},
                    {"status", status},
                    {"marker", "BSVS03"});
            }
            return status;
        }

        // Admits the items of a batch to Fresh. Items may differ in the color they are refused at (see
        // FreshRefuseAtColorForPut()), and none may take the disk further than it would on its own: the items are
        // tried together at the strictest bound among them, and should that be refused, the items it binds are
        // refused and the rest tried at the next bound. Returns false when the event has been parked; otherwise
        // `refused` marks the items to answer OUT_OF_SPACE, and the others are charged in PendingFreshAdmission.
        bool AdmitMultiPutToFresh(TEvBlobStorage::TEvVMultiPut::TPtr &ev, const auto& fitsInline, TBatchedVec<ui8>& refused,
                const TActorContext &ctx) {
            Y_VERIFY_DEBUG_S(PendingFreshAdmission.Empty(), VCtx->VDiskLogPrefix);
            if (FreshGate->MustQueue()) {
                FreshGate->Park(ev);
                return false;
            }

            // The bound of each item that reaches Fresh. Oversized batch items are rejected before logging.
            // An item the disk's color refuses right now is not charged, and so stays refused even should the
            // color change before it is judged again.
            const auto& record = ev->Get()->Record;
            TBatchedVec<std::optional<ESpaceColor>> bounds(record.ItemsSize());
            for (ui64 itemIdx = 0; itemIdx < record.ItemsSize(); ++itemIdx) {
                const auto& item = record.GetItems(itemIdx);
                const bool ignoreBlock = record.GetIgnoreBlock() || item.GetIgnoreBlock();
                if (!fitsInline(LogoBlobIDFromLogoBlobID(item.GetBlobID()), ev->Get()->GetBufferBytes(itemIdx))) {
                    continue;
                } else if (OutOfSpaceLogic->WouldAllowVPutLikeWrite(ignoreBlock, item.GetIsZeroEntry(),
                        item.GetDataKind())) {
                    bounds[itemIdx] = TOutOfSpaceLogic::FreshRefuseAtColorForPut(item.GetDataKind(),
                        ignoreBlock || item.GetIsZeroEntry());
                } else {
                    refused[itemIdx] = true;
                }
            }

            for (;;) {
                TFreshAdmission admission;
                std::optional<ESpaceColor> bound;
                bool hasUser = false;
                for (ui64 itemIdx = 0; itemIdx < record.ItemsSize(); ++itemIdx) {
                    if (bounds[itemIdx] && !refused[itemIdx]) {
                        admission.Merge(FreshAdmissionForPut(ev->Get()->GetBufferBytes(itemIdx)));
                        bound = bound ? Min(*bound, *bounds[itemIdx]) : *bounds[itemIdx];
                        hasUser |= record.GetItems(itemIdx).GetDataKind() != NKikimrBlobStorage::TDataKind::SYSTEM;
                    }
                }
                if (!bound) {
                    return true; // nothing left to charge
                }
                const auto purpose = hasUser ? NPDisk::EAllocationPurpose::User : NPDisk::EAllocationPurpose::System;
                switch (FreshGate->Decide(admission, *bound, false, ctx, purpose)) {
                    case TFreshAdmissionGate::EDecision::Admitted:
                        PendingFreshAdmission = std::move(admission);
                        return true;
                    case TFreshAdmissionGate::EDecision::Wait:
                        FreshGate->Park(ev);
                        return false;
                    case TFreshAdmissionGate::EDecision::Refused:
                        for (ui64 itemIdx = 0; itemIdx < record.ItemsSize(); ++itemIdx) {
                            // A mixed batch tries the USER budget first. Its
                            // refusal cannot settle SYSTEM items at the same bound.
                            if (bounds[itemIdx] == bound && (hasUser
                                    ? record.GetItems(itemIdx).GetDataKind() != NKikimrBlobStorage::TDataKind::SYSTEM
                                    : true)) {
                                refused[itemIdx] = true;
                            }
                        }
                        break;
                }
            }
        }

        void PrivateHandle(TEvBlobStorage::TEvVMultiPut::TPtr &ev, const TActorContext &ctx) {
            auto& record = ev->Get()->Record;
            const bool usesPoolCutoff = record.GetUsesPerPoolHugeBlobSize();
            const bool limitBatchSize = usesPoolCutoff || GInfo->GetPoolMinHugeBlobInBytes() ||
                AppData()->FeatureFlags.GetEnablePerPoolHugeBlobSize();
            const ui32 maxPayloadSize = MaxVMultiPutItemSize - TDiskBlob::GetBlobHeaderSize(Config->BlobHeaderMode);
            const auto fitsInline = [&](const TLogoBlobID& id, ui64 bytes) {
                return (!limitBatchSize || bytes <= maxPayloadSize) && (usesPoolCutoff || !IsHugePut(id));
            };
            TBatchedVec<ui8> freshRefused(record.ItemsSize());
            if (FreshGate && !AdmitMultiPutToFresh(ev, fitsInline, freshRefused, ctx)) {
                return;
            }
            Y_SCOPE_EXIT(&) { LandPendingFreshAdmission(ctx); };

            IFaceMonGroup->MultiPutMsgs()++;
            IFaceMonGroup->PutTotalBytes() += ev->GetSize();

            TInstant now = TAppData::TimeProvider->Now();

            if (!record.ItemsSize()) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVMultiPut: empty multiput; sender",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"event", ev->Get()->ToString()},
                    {"actorId", ev->Sender},
                    {"marker", "BSVS05"});
                ReplyError(NKikimrProto::ERROR, "empty multiput", ev, ctx, now);
                return;
            }

            TLogoBlobID firstBlobId = LogoBlobIDFromLogoBlobID(record.GetItems(0).GetBlobID());
            LWTRACK(VDiskSkeletonVMultiPutRecieved, ev->Get()->Orbit, VCtx->NodeId, VCtx->GroupId.GetRawId(),
                    VCtx->Top->GetFailDomainOrderNumber(VCtx->ShortSelfVDisk),
                    firstBlobId.TabletID(), ev->Get()->GetSumBlobSize());

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVMultiPut: race;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"marker", "BSVS06"});
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
                return;
            }

            bool hasPostponed = false;

            TBatchedVec<TVPutInfo> putsInfo;
            ui64 lsnCount = 0;
            for (ui64 itemIdx = 0; itemIdx < record.ItemsSize(); ++itemIdx) {
                auto &item = *record.MutableItems(itemIdx);
                TLogoBlobID blobId = LogoBlobIDFromLogoBlobID(item.GetBlobID());
                putsInfo.emplace_back(blobId, ev->Get()->GetItemBuffer(itemIdx), item.HasChecksum() ?
                    std::make_optional(item.GetChecksum()) : std::nullopt, item.HasChecksumType() ?
                    std::make_optional(item.GetChecksumType()) : std::nullopt, item.MutableExtraBlockChecks(),
                    WriteSourceFromProto(item.GetWriteSourceOp()),
                    item.HasTraceId() ? item.GetTraceId() : NWilson::TTraceId(), item.GetIssueKeepFlag(),
                    item.GetIgnoreBlock());
                TVPutInfo &info = putsInfo.back();
                const bool ignoreBlock = record.GetIgnoreBlock() || info.IgnoreBlock;
                const bool isZeroEntry = item.GetIsZeroEntry();

                if (!OutOfSpaceLogic->AllowVPutLikeWrite(ctx, ignoreBlock, isZeroEntry, info.Buffer.size(),
                        item.GetDataKind()) || freshRefused[itemIdx]) {
                    info.HullStatus = {NKikimrProto::OUT_OF_SPACE, "out of space", false};
                    continue;
                }

                if (!fitsInline(blobId, info.Buffer.size())) {
                    info.HullStatus = {NKikimrProto::ERROR, "VMultiPut item exceeds inline size limit", false};
                    continue;
                }
                info.HullStatus = ValidateVPut(ctx, "TEvVMultiPut", blobId, info.Buffer, info.Checksum, info.ChecksumType,
                    ignoreBlock, info.IssueKeepFlag, info.ExtraBlockChecks, &info.WrittenBeyondBarrier);

                if (info.HullStatus.Status == NKikimrProto::OK) {
                    auto ingressOpt = TIngress::CreateIngressWithLocal(VCtx->Top.get(), VCtx->ShortSelfVDisk, blobId,
                        info.IssueKeepFlag);
                    if (!ingressOpt) {
                        YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVMultiPut: ingress mismatch;",
                            {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                            {"id", blobId},
                            {"marker", "BSVS07"});
                        info.HullStatus = {NKikimrProto::ERROR, "", false};
                    } else {
                        info.Ingress = *ingressOpt;
                    }
                }
                hasPostponed |= info.HullStatus.Postponed;

                lsnCount += info.HullStatus.Status == NKikimrProto::OK;
            }

            if (!lsnCount && !hasPostponed) {
                TBatchedVec<NKikimrProto::EReplyStatus> statuses;
                for (const TVPutInfo& info : putsInfo) {
                    statuses.push_back(info.HullStatus.Status);
                }
                YDB_LOG_INFO_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVMultiPut: all items have errors",
                    {"VDiskLogPrefix", Db->VCtx->VDiskLogPrefix},
                    {"marker", "BSVS09"});
                ReplyError(NKikimrProto::OK, TString(), ev, ctx, now, statuses);
                return;
            }

            TOutOfSpaceStatus oosStatus = VCtx->GetOutOfSpaceState().GetGlobalStatusFlags();
            NLWTrace::TOrbit orbit = std::move(ev->Get()->Orbit);

            std::unique_ptr<NPDisk::TEvMultiLog> evLogs = NActors::MakeEventUnique<NPDisk::TEvMultiLog>();
            ui64 cookie = ev->Cookie;

            std::unique_ptr<TMultiPutReply> reply = std::make_unique<TMultiPutReply>(ev, oosStatus, SkeletonFrontIDPtr,
                IFaceMonGroup->MultiPutResMsgsPtr(), Db->GetVDiskIncarnationGuid());
            bool directReply = !hasPostponed && lsnCount == putsInfo.size();
            TActorId vMultiPutActorId;
            if (!directReply) {
                for (size_t i = 0; i < putsInfo.size(); ++i) {
                    const THullCheckStatus& status = putsInfo[i].HullStatus;
                    reply->Items[i].Status = status.Postponed ? NKikimrProto::OK : status.Status;
                }
                vMultiPutActorId = ctx.Register(CreateSkeletonVMultiPutActor(SelfId(), std::move(reply), VCtx));
                ActiveActors.Insert(vMultiPutActorId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }

            TLsnSeg lsnBatch;
            if (lsnCount) {
#ifdef OPTIMIZE_SYNC
                lsnBatch = Db->LsnMngr->AllocDiscreteLsnBatchForHull(lsnCount);
#else
                lsnBatch = Db->LsnMngr->AllocDiscreteLsnBatchForHullAndSyncLog(lsnCount);
#endif
            }

            for (ui64 itemIdx = 0; itemIdx < record.ItemsSize(); ++itemIdx) {
                TVPutInfo &info = putsInfo[itemIdx];
                NKikimrProto::EReplyStatus status = info.HullStatus.Status;

                TLoggedRecVMultiPutItem::TReply result;
                if (directReply) {
                    reply->Items[itemIdx].WrittenBeyondBarrier = info.WrittenBeyondBarrier;
                    // LoggedRecsVault extracts in insertion order, even across PDisk replies.
                    // Replaying the last item therefore finishes all writes in this request.
                    if (itemIdx + 1 == putsInfo.size()) {
                        result.Batch = std::move(reply);
                    }
                } else {
                    if (!info.HullStatus.Postponed && status != NKikimrProto::OK) {
                        continue;
                    }
                    result.Item = NActors::MakeEventUnique<TEvVMultiPutItemResult>(info.BlobId, itemIdx, status,
                        info.HullStatus.ErrorReason, info.WrittenBeyondBarrier);
                    if (info.HullStatus.Postponed) {
                        Hull->PostponeReplyUntilCommitted(result.Item.release(), vMultiPutActorId, itemIdx,
                            std::move(info.TraceId), info.HullStatus.Lsn);
                        continue;
                    }
                }

                Y_VERIFY_S(lsnBatch.First <= lsnBatch.Last, VCtx->VDiskLogPrefix);

                info.Lsn = TLsnSeg(lsnBatch.First, lsnBatch.First);
                lsnBatch.First++;
                NPDisk::TEvMultiLog::TItem log = CreatePutLogEvent<TLoggedRecVMultiPutItem>(ctx, "TEvVMultiPut", vMultiPutActorId,
                    cookie, (itemIdx ? NLWTrace::TOrbit{} : std::move(orbit)), record.GetHandleClass(), info, std::move(result),
                    EHullLogMode::MultiLogItem);
                evLogs->AddLog(std::move(log.Event), std::move(log.TraceId));
            }

            // Manage PDisk scheduler weights
            OverloadHandler->ActualizeWeights(ctx, Mask(EHullDbType::LogoBlobs));

            if (lsnCount) {
                ctx.Send(Db->LoggerID, evLogs.release());
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // PUT SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(THullCheckStatus status, TEvBlobStorage::TEvVPut::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status.Status, status.ErrorReason, ev, now, SkeletonFrontIDPtr,
                SelfVDiskId, Db->GetVDiskIncarnationGuid(), GInfo));
            if (status.Postponed) {
                Hull->PostponeReplyUntilCommitted(res.release(), ev->Sender, ev->Cookie, std::move(ev->TraceId), status.Lsn);
            } else {
                SendReply(ctx, std::move(res), ev, BS_VDISK_PUT);
            }
        }

        void HandlePutSyncGuidRecovery(TEvBlobStorage::TEvVPut::TPtr& ev, const TActorContext& ctx) {
            Y_VERIFY_S(ev->Get()->RewriteBlob, VCtx->VDiskLogPrefix);
            Handle(ev, ctx);
        }

        void Handle(TEvBlobStorage::TEvVPut::TPtr &ev, const TActorContext &ctx) {
            if (!CheckIfWriteAllowed(ev, ctx)) {
                return;
            }
            const bool postpone = OverloadHandler->PostponeEvent(ev);
            if (!postpone) {
                PrivateHandle(ev, ctx);
            }
        }

        void PrivateHandle(TEvBlobStorage::TEvVPut::TPtr &ev, const TActorContext &ctx) {
            // Internal rewrites reclaim space regardless of the original blob's data kind.
            const auto allocationPurpose = ev->Get()->RewriteBlob
                ? NPDisk::EAllocationPurpose::Maintenance
                : ev->Get()->Record.GetDataKind() == NKikimrBlobStorage::TDataKind::SYSTEM
                    ? NPDisk::EAllocationPurpose::System : NPDisk::EAllocationPurpose::User;
            // Reserve the Fresh index before sending a huge put to HugeKeeper.
            // It stays charged while the data waits for a slot and is written.
            const ESpaceColor freshRefuseAtColor = TOutOfSpaceLogic::FreshRefuseAtColorForPut(
                ev->Get()->Record.GetDataKind(), ev->Get()->Record.GetIgnoreBlock() || ev->Get()->Record.GetIsZeroEntry());
            // A put the disk's color refuses right now is charged nothing, and so stays refused below even should the
            // color change in between.
            bool freshRefused = false;
            if (FreshGate) {
                const auto& record = ev->Get()->Record;
                TFreshAdmission admission;
                if (OutOfSpaceLogic->WouldAllowVPutLikeWrite(record.GetIgnoreBlock(), record.GetIsZeroEntry(),
                        record.GetDataKind())) {
                    if (IsHugePut(LogoBlobIDFromLogoBlobID(record.GetBlobID()))) {
                        // no LSN until its data is written, so Fresh can rotate meanwhile
                        admission.LogoBlobs.AddHuge();
                        admission.Unsequenced = true;
                    } else {
                        admission = FreshAdmissionForPut(ev->Get()->GetBufferBytes());
                    }
                } else {
                    freshRefused = true;
                }
                auto refuse = [&] {
                    ReplyError({NKikimrProto::OUT_OF_SPACE, "out of space", 0, false}, ev, ctx,
                        TAppData::TimeProvider->Now());
                };
                if (!AdmitToFresh(ev, std::move(admission), freshRefuseAtColor, false, ctx, refuse, allocationPurpose)) {
                    return;
                }
            }
            Y_SCOPE_EXIT(&) { LandPendingFreshAdmission(ctx); };

            IFaceMonGroup->PutMsgs()++;
            IFaceMonGroup->PutTotalBytes() += ev->GetSize();
            TInstant now = TAppData::TimeProvider->Now();
            NKikimrBlobStorage::TEvVPut &record = ev->Get()->Record;
            const TLogoBlobID id = LogoBlobIDFromLogoBlobID(record.GetBlobID());
            LWTRACK(VDiskSkeletonVPutRecieved, ev->Get()->Orbit, VCtx->NodeId, VCtx->GroupId.GetRawId(),
                   VCtx->Top->GetFailDomainOrderNumber(VCtx->ShortSelfVDisk), id.TabletID(), id.BlobSize());
            TVPutInfo info(id, ev->Get()->GetBuffer(), record.HasChecksum() ? std::make_optional(record.GetChecksum()) :
                std::nullopt, record.HasChecksumType() ? std::make_optional(record.GetChecksumType()) : std::nullopt,
                record.MutableExtraBlockChecks(),
                WriteSourceFromProto(record.GetWriteSourceOp()),
                std::move(ev->TraceId), record.GetIssueKeepFlag(), record.GetIgnoreBlock());

            try {
                info.IsHugeBlob = HugeBlobCtx->IsHugeBlob(VCtx->Top->GType, id.FullID(), MinHugeBlobInBytes);
            } catch (yexception ex) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"what", ex.what()},
                    {"marker", "BSVS41"});
                info.HullStatus = {NKikimrProto::ERROR, "", false};
                ReplyError({NKikimrProto::ERROR, ex.what(), 0, false}, ev, ctx, now);
                return;
            }

            const bool ignoreBlock = record.GetIgnoreBlock();

            if (!OutOfSpaceLogic->Allow(ctx, ev) || freshRefused) {
                ReplyError({NKikimrProto::OUT_OF_SPACE, "out of space", 0, false}, ev, ctx, now);
                return;
            }

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVPut: race;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"id", id},
                    {"marker", "BSVS10"});
                ReplyError({NKikimrProto::RACE, "group generation mismatch", 0, false}, ev, ctx, now);
                return;
            }

            info.HullStatus = ValidateVPut(ctx, "TEvVPut", id, info.Buffer, info.Checksum, info.ChecksumType,
                ignoreBlock, info.IssueKeepFlag,
                info.ExtraBlockChecks, ev->Get()->RewriteBlob ? nullptr : &info.WrittenBeyondBarrier);
            if (info.HullStatus.Status != NKikimrProto::OK) {
                ReplyError(info.HullStatus, ev, ctx, now);
                return;
            }

            auto ingressOpt = TIngress::CreateIngressWithLocal(VCtx->Top.get(), VCtx->ShortSelfVDisk, id,
                info.IssueKeepFlag);
            if (!ingressOpt) {
                YDB_LOG_ERROR_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVPut: ingress mismatch;",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"id", id},
                    {"marker", "BSVS11"});
                ReplyError({NKikimrProto::ERROR, "ingress mismatch", 0, false}, ev, ctx, now);
                return;
            }
            info.Ingress = *ingressOpt;

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVPut",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"result", ev->Get()->ToString()},
                {"marker", "BSVS12"});

            if (!info.IsHugeBlob) {

#ifdef OPTIMIZE_SYNC
                info.Lsn = Db->LsnMngr->AllocLsnForHull();
#else
                info.Lsn = Db->LsnMngr->AllocLsnForHullAndSyncLog();
#endif
            }

            // no more errors (at least for for log writes)
            // BlobID, VDiskID, MsgQoS and Timestamps of the request are not available after this
            const NKikimrBlobStorage::EPutHandleClass handleClass = record.GetHandleClass();
            std::unique_ptr<TEvBlobStorage::TEvVPutResult> result = CreateOkResultConsumingRequest(VCtx, ev, now,
                SkeletonFrontIDPtr, SelfVDiskId, Db->GetVDiskIncarnationGuid());
            if (info.WrittenBeyondBarrier) {
                result->Record.SetWrittenBeyondBarrier(true);
            }

            // Manage PDisk scheduler weights
            OverloadHandler->ActualizeWeights(ctx, Mask(EHullDbType::LogoBlobs));

            if (!info.IsHugeBlob) {
                NPDisk::TEvMultiLog::TItem log = CreatePutLogEvent<TLoggedRecVPut>(ctx, "TEvVPut", ev->Sender, ev->Cookie,
                    std::move(ev->Get()->Orbit), handleClass, info, std::move(result), EHullLogMode::Single);
                ctx.Send(Db->LoggerID, std::move(log.Event), 0, 0, std::move(log.TraceId));
            } else if (info.Buffer) {
                auto traceId = std::move(info.TraceId);
                // pass the work to huge blob writer
                auto hugeWrite = CreateHullWriteHugeBlob(ev->Sender, ev->Cookie, ignoreBlock, handleClass, info,
                    std::move(result), ev->Get()->RewriteBlob, freshRefuseAtColor);
                hugeWrite->Orbit = std::move(ev->Get()->Orbit);
                hugeWrite->FreshAdmission = TakePendingFreshAdmission();
                hugeWrite->AdmittedGroupGeneration = SelfVDiskId.GroupGeneration;
                hugeWrite->AllocationPurpose = allocationPurpose;
                ctx.Send(Db->HugeKeeperID, hugeWrite.release(), 0, 0, std::move(traceId));
            } else {
                auto logHuge = NActors::MakeEventUnique<TEvHullLogHugeBlob>(0, info.BlobId, info.Ingress, TDiskPart(), ignoreBlock,
                    info.IssueKeepFlag, ev->Sender, ev->Cookie, handleClass, std::move(result), &info.ExtraBlockChecks,
                    info.WriteSource, false, false, freshRefuseAtColor);
                logHuge->FreshAdmission = TakePendingFreshAdmission();
                logHuge->AdmittedGroupGeneration = SelfVDiskId.GroupGeneration;
                ctx.Send(SelfId(), logHuge.release(), 0, 0, std::move(info.TraceId));
            }
        }

        void Handle(TEvHullLogHugeBlob::TPtr &ev, const TActorContext &ctx) {
            TEvHullLogHugeBlob *msg = ev->Get();
            Y_VERIFY_DEBUG_S(PendingFreshAdmission.Empty(), VCtx->VDiskLogPrefix);
            // A put Fresh admission gates had its index record admitted before its data was written
            // (PrivateHandle(TEvVPut)) and carries that admission here.
            Y_VERIFY_DEBUG_S(!FreshGate || !msg->FreshRefuseAtColor || !msg->FreshAdmission.Empty(),
                VCtx->VDiskLogPrefix << "huge blob index not admitted to Fresh");
            PendingFreshAdmission = std::exchange(msg->FreshAdmission, {});
            Y_SCOPE_EXIT(&) { LandPendingFreshAdmission(ctx); };

            // HugeKeeper could not obtain data capacity. No data or index was
            // written; release the index admission through the same landing path.
            if (msg->Result->Record.GetStatus() != NKikimrProto::OK) {
                Y_VERIFY_S(msg->HugeBlob.Empty(), VCtx->VDiskLogPrefix);
                SendVDiskResponse(ctx, msg->OrigClient, msg->Result.release(), msg->OrigCookie, VCtx,
                    msg->HandleClass);
                return;
            }

            // update hull write duration
            msg->Result->MarkHugeWriteTime();
            bool writtenBeyondBarrier = false;
            // Huge writes allocate their log LSN only after the data write. A write from an old generation
            // must not be acknowledged after a new-generation assimilation snapshot has already been taken.
            const bool sameGeneration = !msg->AdmittedGroupGeneration ||
                *msg->AdmittedGroupGeneration == SelfVDiskId.GroupGeneration;
            auto status = sameGeneration
                ? Hull->CheckLogoBlob(ctx, msg->LogoBlobID, msg->IgnoreBlock, msg->IssueKeepFlag,
                    msg->ExtraBlockChecks, msg->RewriteBlob ? nullptr : &writtenBeyondBarrier)
                : THullCheckStatus(NKikimrProto::RACE, "group generation mismatch");
            if (!sameGeneration) {
                VDiskIDFromVDiskID(SelfVDiskId, msg->Result->Record.MutableVDiskID());
                msg->Result->Record.SetErrorReason(status.ErrorReason);
            }
            if (status.Status != NKikimrProto::OK) {
                msg->Result->UpdateStatus(status.Status); // modify status in result
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PUT, "TEvVPut: false",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"result", msg->Result->ToString()},
                    {"marker", "BSVS13"});
                if (msg->HugeBlob != TDiskPart()) {
                    ctx.Send(Db->HugeKeeperID, NActors::NewEvent<TEvHullHugeBlobLogged>(msg->WriteId, msg->HugeBlob, 0, false));
                }
                if (status.Postponed) {
                    Hull->PostponeReplyUntilCommitted(msg->Result.release(), msg->OrigClient, msg->OrigCookie,
                        std::move(ev->TraceId), status.Lsn);
                } else {
                    SendVDiskResponse(ctx, msg->OrigClient, msg->Result.release(), msg->OrigCookie, VCtx, ev->Get()->HandleClass);
                }

                return;
            } else if (writtenBeyondBarrier) {
                msg->Result->Record.SetWrittenBeyondBarrier(true);
            }

            msg->Result->WrittenLocation = msg->HugeBlob;

            // The index record gets its LSN right here; from now on it has to land in the current Fresh segment.
            if (PendingFreshAdmission.Unsequenced) {
                Hull->SequenceFresh(PendingFreshAdmission);
            }
#ifdef OPTIMIZE_SYNC
            TLsnSeg seg = Db->LsnMngr->AllocLsnForHull();
#else
            TLsnSeg seg = Db->LsnMngr->AllocLsnForHullAndSyncLog();
#endif

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_PUT, "TEvHullHugeBlobLogged",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"id", msg->LogoBlobID},
                {"hugeBlob", msg->HugeBlob},
                {"lsn", seg});

            // prepare synclog msg in advance
#ifdef OPTIMIZE_SYNC
            // nothing to do, don't create synclog record
            std::unique_ptr<NSyncLog::TEvSyncLogPut> syncLogMsg;
#else
            auto syncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(Db->GType, seg.Point(), msg->LogoBlobID.FullID(),
                msg->Ingress);
#endif
            // prepare message to recovery
            NHuge::TPutRecoveryLogRec logRec(msg->LogoBlobID, msg->Ingress, msg->HugeBlob, msg->IsStripe);
            auto dataToWrite = logRec.Serialize();
            UpdatePDiskWriteBytes(dataToWrite.size());
            // prepare TLoggedRecVPutHuge
            auto traceId = ev->TraceId.Clone();
            bool confirmSyncLogAlso = static_cast<bool>(syncLogMsg);
            auto *loggedRec = new TLoggedRecVPutHuge(seg, confirmSyncLogAlso, Db->HugeKeeperID, ev, SelfVDiskId, Config,
                VCtx);
            loggedRec->FreshAdmission = TakePendingFreshAdmission();
            intptr_t loggedRecId = LoggedRecsVault.Put(loggedRec);
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);
            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureHugeLogoBlob, dataToWrite, seg,
                    loggedRecCookie, std::move(syncLogMsg), nullptr, msg->WriteSource);
            // send prepared message to recovery log
            ctx.Send(Db->LoggerID, logMsg.release(), 0, 0, std::move(traceId));
        }

        ////////////////////////////////////////////////////////////////////////
        // SYNCLOG UPDATE SECTOR
        // Currently is used for Handoff deletes (needs to be rewritten)
        // TODO: remove it
        ////////////////////////////////////////////////////////////////////////
        void Handle(TEvDelLogoBlobDataSyncLog::TPtr &ev, const TActorContext &ctx) {
            TInstant now = TAppData::TimeProvider->Now();
            auto msg = ev->Get();
            auto result = NActors::MakeEventUnique<TEvDelLogoBlobDataSyncLogResult>(msg->Id, msg->OrderId, now, nullptr, nullptr);
            // A generation change can reach the skeleton before a pending handoff deletion.
            if (!GInfo->IsInNormalState()) {
                SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, VCtx, {});
                return;
            }

            TLsnSeg seg = Db->LsnMngr->AllocLsnForHullAndSyncLog();
            TString serializedLogRecord;
            NKikimrBlobStorage::THandoffDelLogoBlob dump;
            dump.SetIngress(msg->Ingress.Raw());
            LogoBlobIDFromLogoBlobID(msg->Id, dump.MutableBlobID());
            Y_PROTOBUF_SUPPRESS_NODISCARD dump.SerializeToString(&serializedLogRecord);

            auto syncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(Db->GType, seg.Point(), msg->Id, msg->Ingress);

            bool confirmSyncLogAlso = static_cast<bool>(syncLogMsg);
            THullDbInsert insert{.Id=msg->Id, .Ingress=msg->Ingress};
            intptr_t loggedRecId = LoggedRecsVault.Put(
                    new TLoggedRecDelLogoBlobDataSyncLog(seg, confirmSyncLogAlso, insert, std::move(result), ev->Sender, ev->Cookie));
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);
            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureHandoffDelLogoBlob,
                    serializedLogRecord, seg, loggedRecCookie, std::move(syncLogMsg), nullptr,
                    TWriteSource::SkeletonHandoffDelLogoBlob);
            // send prepared message to recovery log
            ctx.Send(Db->LoggerID, logMsg.release());
        }


        ////////////////////////////////////////////////////////////////////////
        // ADD BULK SSTABLE SECTOR
        // Add already constructed ssts
        ////////////////////////////////////////////////////////////////////////
        void Handle(TEvAddBulkSst::TPtr &ev, const TActorContext &ctx) {
            Y_ABORT("not implemented yet");

            const TLsnSeg seg = Db->LsnMngr->AllocLsnForHull(ev->Get()->Essence.GetLsnRange());
            NPDisk::TCommitRecord commitRecord;
            TString data = ev->Get()->Serialize(commitRecord);
            auto traceId = ev->TraceId.Clone();
            intptr_t loggedRecId = LoggedRecsVault.Put(new TLoggedRecAddBulkSst(seg, false, ev));
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureAddBulkSst, commitRecord, data, seg,
                reinterpret_cast<void*>(loggedRecId), nullptr, TWriteSource::SkeletonAddBulkSst);
            ctx.Send(Db->LoggerID, logMsg.release(), 0, 0, std::move(traceId));
        }


        ////////////////////////////////////////////////////////////////////////
        // GET SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVGet::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendVDiskResponse(ctx, ev->Sender, res.release(), ev->Cookie, VCtx, ev->Get()->Record.GetHandleClass());
        }

        void Handle(TEvBlobStorage::TEvVGet::TPtr &ev, const TActorContext &ctx) {
            IFaceMonGroup->GetMsgs()++;
            TInstant now = TAppData::TimeProvider->Now();
            NKikimrBlobStorage::TEvVGet &record = ev->Get()->Record;

            // FIXME: check PartId() is not null and is not too large

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_GET, "Dump VDiskLogPrefix, TEvVGet, marker",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"TEvVGet", TEvBlobStorage::TEvVGet::ToString(record)},
                {"marker", "BSVS14"});

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
            } else if (!CheckVGetQuery(record)) {
                ReplyError(NKikimrProto::ERROR, "get query is invalid", ev, ctx, now);
            } else if (record.HasReaderTabletData()
                    && Hull->IsBlocked(record.GetReaderTabletData().GetId(), {record.GetReaderTabletData().GetGeneration(), 0}).Status != TBlocksCache::EStatus::OK) {
                ReplyError(NKikimrProto::BLOCKED, "tablet's generation is blocked", ev, ctx, now);
            } else {
                if (ev->Get()->Record.HasForceBlockTabletData() && ev->Get()->Record.GetForceBlockTabletData().GetGeneration() > 0) {
                    IFaceMonGroup->BlockAndGetMsgs()++;

                    auto tabletId = ev->Get()->Record.GetForceBlockTabletData().GetId();
                    auto requiredTabletGeneration = ev->Get()->Record.GetForceBlockTabletData().GetGeneration();
                    ui32 blockedTabletGeneration = 0;
                    if (!Hull->GetBlocked(tabletId, &blockedTabletGeneration) || blockedTabletGeneration < requiredTabletGeneration) {
                        if (Config->BaseInfo.ReadOnly || !GInfo->IsWriteTargetRealm(SelfVDiskId.FailRealm)) {
                            return ReplyError(NKikimrProto::ERROR, "VDisk cannot advance the tablet block", ev, ctx, now);
                        }
                        // block vdisk and do a get from it
                        auto actor = CreateBlockAndGetActor(
                            std::move(ev),
                            SelfId(),
                            VCtx,
                            SkeletonFrontIDPtr,
                            SelfVDiskId,
                            Db->GetVDiskIncarnationGuid(),
                            GInfo
                        );
                        ctx.Register(actor.release());
                        return;
                    }
                }

                const THullQuerySnap* namedSnapshot = nullptr;
                if (record.HasSnapshotId()) {
                    const auto it = Snapshots.find(record.GetSnapshotId());
                    if (it == Snapshots.end()) {
                        return ReplyError(NKikimrProto::ERROR, "snapshot not found", ev, ctx, now);
                    }
                    namedSnapshot = &*it->second.Snap;
                }
                auto querySnap = namedSnapshot ? *namedSnapshot : Hull->GetQuerySnapshot();

                TMaybe<ui64> cookie;
                if (record.HasCookie())
                    cookie = record.GetCookie();
                auto handleClass = ev->Get()->Record.GetHandleClass();

                std::unique_ptr<TEvBlobStorage::TEvVGetResult> result;
                if (ev->Get()->IsInternal) {
                    result.reset(new TEvBlobStorage::TEvVGetResult(NKikimrProto::OK, SelfVDiskId, now,
                            ev->Get()->GetCachedByteSize(), &record, nullptr, nullptr, nullptr, cookie, ev->GetChannel(),
                            Db->GetVDiskIncarnationGuid()));
                } else {
                    result.reset(new TEvBlobStorage::TEvVGetResult(NKikimrProto::OK, SelfVDiskId, now,
                            ev->Get()->GetCachedByteSize(), &record, ev->Get()->GetIsLocalMon() ? nullptr : SkeletonFrontIDPtr,
                            IFaceMonGroup->GetResMsgsPtr(), VCtx->Histograms.GetHistogram(handleClass), cookie, ev->GetChannel(),
                            Db->GetVDiskIncarnationGuid()));
                }

                if (record.GetAcquireBlockedGeneration()) {
                    ui64 tabletId = record.GetTabletId();
                    if (tabletId) {
                        ui32 blockedGen = 0;
                        Hull->GetBlocked(tabletId, &blockedGen);
                        result->Record.SetBlockedGeneration(blockedGen);
                    }
                }

                // fast keep checker, implemented by Hull
                auto keepChecker = [&hull=Hull] (const TLogoBlobID& id, bool keepByIngress, TString *explanation) {
                    return hull->FastKeep(id, keepByIngress, explanation);
                };
                // create a query actor and pass read-only snapshot to it
                IActor *actor = CreateLevelIndexQueryActor(QueryCtx, std::move(keepChecker), ctx,
                    std::move(querySnap), ctx.SelfID, ev, std::move(result), Db->ReplID);

                if (actor) {
                    auto aid = ctx.Register(actor);
                    ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
                } else {
                    auto res = std::make_unique<TEvBlobStorage::TEvVGetResult>();
                    res->MakeError(NKikimrProto::ERROR, "incorrect query", record);
                    ctx.Send(ev->Sender, res.release(), 0, ev->Cookie);
                }
                // ReadQuery is responsible for sending result to the recipient
            }
        }


        ////////////////////////////////////////////////////////////////////////
        // BLOCK SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVBlock::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendReply(ctx, std::move(res), ev, BS_VDISK_BLOCK);
        }

        void Handle(TEvBlobStorage::TEvVBlock::TPtr &ev, const TActorContext &ctx) {
            if (!CheckIfWriteAllowed(ev, ctx)) {
                return;
            }
            if (FreshGate) {
                // Two records at most: should the tablet storage info version change, it is logged as well.
                TFreshAdmission admission;
                admission.Blocks.AddIndexOnly(2);
                ui32 currentGen = 0;
                const bool hasExistingEntry = Hull->GetBlocked(ev->Get()->Record.GetTabletId(), &currentGen);
                auto refuse = [&] {
                    ReplyError(NKikimrProto::OUT_OF_SPACE, "out of space", ev, ctx, TAppData::TimeProvider->Now());
                };
                if (!AdmitToFresh(ev, std::move(admission), TOutOfSpaceLogic::FreshRefuseAtColorForBlock(hasExistingEntry),
                        true, ctx, refuse, NPDisk::EAllocationPurpose::Maintenance)) {
                    return;
                }
            }
            Y_SCOPE_EXIT(&) { LandPendingFreshAdmission(ctx); };

            ++IFaceMonGroup->BlockMsgs();
            TInstant now = TAppData::TimeProvider->Now();
            NKikimrBlobStorage::TEvVBlock &record = ev->Get()->Record;
            const ui64 tabletId = record.GetTabletId();
            const ui32 gen = record.GetGeneration();
            const ui64 issuerGuid = record.GetIssuerGuid();

            ui32 currentGen = 0;
            bool hasExistingEntry = Hull->GetBlocked(tabletId, &currentGen);

            if (!OutOfSpaceLogic->Allow(ctx, ev, hasExistingEntry)) {
                ReplyError(NKikimrProto::OUT_OF_SPACE, "out of space", ev, ctx, now);
                return;
            }

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
                return;
            }

            const std::optional<ui32> version = record.HasVersion()
                ? std::optional<ui32>(record.GetVersion()) : std::nullopt;

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_BLOCK, "TEvVBlock",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"tabletId", tabletId},
                {"gen", gen},
                {"version", version},
                {"marker", "BSVS00"});

            TLsnSeg seg;
            ui32 actGen = 0;
            bool versionChanged = false;
            const auto writeSource = WriteSourceFromProto(record.GetWriteSourceOp());
            auto checkStatus = Hull->CheckBlockCmdAndAllocLsn(tabletId, gen, issuerGuid, version,
                writeSource, &actGen, &seg, &versionChanged);
            TEvBlobStorage::TEvVBlockResult::TTabletActGen act(tabletId, actGen);
            std::unique_ptr<TEvBlobStorage::TEvVBlockResult> result(CreateResult(VCtx, checkStatus.Status,
                checkStatus.ErrorReason, &act, ev, now, SkeletonFrontIDPtr, SelfVDiskId, Db->GetVDiskIncarnationGuid()));
            if (checkStatus.ObsoleteVersion) {
                result->Record.SetIsTabletStorageInfoVersionObsolete(true);
            }

            if (checkStatus.Status != NKikimrProto::OK) {
                if (checkStatus.Postponed) {
                    Hull->PostponeReplyUntilCommitted(result.release(), ev->Sender, ev->Cookie, std::move(ev->TraceId),
                        checkStatus.Lsn);
                } else {
                    YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_BLOCK, "Dump VDiskLogPrefix, TEvVBlockResult, marker",
                        {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                        {"TEvVBlockResult", result->ToString()},
                        {"marker", "BSVS15"});
                    SendReply(ctx, std::move(result), ev, BS_VDISK_BLOCK);
                }

                return;
            }

            OverloadHandler->ActualizeWeights(ctx, Mask(EHullDbType::Blocks));

            std::unique_ptr<NPDisk::TEvLog> versionLogMsg;

            if (versionChanged) {
                NKikimrBlobStorage::TEvVBlock versionRecord;
                versionRecord.SetTabletId(~tabletId);
                versionRecord.SetGeneration(record.GetVersion());

                const TLsnSeg vSeg(seg.First, seg.First);
                auto versionSyncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(vSeg.Point(), ~tabletId,
                    record.GetVersion(), 0);
                auto *versionLoggedRec = new TLoggedRecVBlock(vSeg, true, ~tabletId, record.GetVersion(), 0, nullptr,
                    TActorId(), 0);
                versionLoggedRec->FreshAdmission = TakeFreshAdmission(FreshAdmissionForBlock());
                intptr_t versionLoggedRecId = LoggedRecsVault.Put(versionLoggedRec);
                versionLogMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureBlock,
                    versionRecord.SerializeAsString(), vSeg, reinterpret_cast<void *>(versionLoggedRecId),
                    std::move(versionSyncLogMsg), nullptr, writeSource, EHullLogMode::MultiLogItem);

                seg = {seg.Last, seg.Last};
            }

            // prepare synclog msg in advance
            auto syncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(seg.Point(), tabletId, gen,
                record.GetIssuerGuid());

            auto *loggedRec = new TLoggedRecVBlock(seg, true, tabletId, gen, issuerGuid, std::move(result), ev->Sender,
                ev->Cookie);
            loggedRec->FreshAdmission = TakeFreshAdmission(FreshAdmissionForBlock());
            intptr_t loggedRecId = LoggedRecsVault.Put(loggedRec);
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);

            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureBlock, ev->GetChainBuffer()->GetString(),
                seg, loggedRecCookie, std::move(syncLogMsg), nullptr, writeSource,
                versionLogMsg ? EHullLogMode::MultiLogItem : EHullLogMode::Single);

            // send prepared message to recovery log
            if (versionLogMsg) {
                auto multiLog = NActors::MakeEventUnique<NPDisk::TEvMultiLog>();
                multiLog->AddLog(std::move(versionLogMsg));
                multiLog->AddLog(std::move(logMsg), std::move(ev->TraceId));
                ctx.Send(Db->LoggerID, std::move(multiLog));
            } else {
                ctx.Send(Db->LoggerID, std::move(logMsg), 0, 0, std::move(ev->TraceId));
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // GET BLOCK SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Handle(TEvBlobStorage::TEvVGetBlock::TPtr &ev, const TActorContext &ctx) {
            using namespace NErrBuilder;
            IFaceMonGroup->GetBlockMsgs()++;
            TInstant now = TAppData::TimeProvider->Now();
            const NKikimrBlobStorage::TEvVGetBlock &record = ev->Get()->Record;
            const ui64 tabletId = record.GetTabletId();

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_BLOCK, "TEvVGetBlock",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"tabletId", tabletId},
                {"marker", "BSVS16"});

            std::unique_ptr<TEvBlobStorage::TEvVGetBlockResult> result;
            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                result = std::make_unique<TEvBlobStorage::TEvVGetBlockResult>(NKikimrProto::RACE, tabletId,
                    SelfVDiskId, now, ev->Get()->GetCachedByteSize(), &ev->Get()->Record, SkeletonFrontIDPtr,
                    IFaceMonGroup->GetBlockResMsgsPtr(), nullptr);
            } else {
                ui32 blockedGen = 0;
                bool isBlocked = Hull->GetBlocked(tabletId, &blockedGen);
                if (isBlocked) {
                    result = std::make_unique<TEvBlobStorage::TEvVGetBlockResult>(NKikimrProto::OK, tabletId, blockedGen,
                        SelfVDiskId, now, ev->Get()->GetCachedByteSize(), &ev->Get()->Record, SkeletonFrontIDPtr,
                        IFaceMonGroup->GetBlockResMsgsPtr(), nullptr);
                } else {
                    result = std::make_unique<TEvBlobStorage::TEvVGetBlockResult>(NKikimrProto::NODATA, tabletId,
                        SelfVDiskId, now, ev->Get()->GetCachedByteSize(), &ev->Get()->Record, SkeletonFrontIDPtr,
                        IFaceMonGroup->GetBlockResMsgsPtr(), nullptr);
                }
            }

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_BLOCK, "Dump VDiskLogPrefix, TEvVGetBlockResult, marker",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"TEvVGetBlockResult", result->ToString()},
                {"marker", "BSVS17"});
            SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, VCtx, {});
        }

        ////////////////////////////////////////////////////////////////////////
        // GARBAGE COLLECTION SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(THullCheckStatus status, TEvBlobStorage::TEvVCollectGarbage::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status.Status, status.ErrorReason, ev, now,
                SkeletonFrontIDPtr, SelfVDiskId, Db->GetVDiskIncarnationGuid(), GInfo));
            if (status.Postponed) {
                Hull->PostponeReplyUntilCommitted(res.release(), ev->Sender, ev->Cookie, std::move(ev->TraceId), status.Lsn);
            } else {
                SendReply(ctx, std::move(res), ev, BS_VDISK_GC);
            }
        }

        void Handle(TEvBlobStorage::TEvVCollectGarbage::TPtr &ev, const TActorContext &ctx) {
            if (!CheckIfWriteAllowed(ev, ctx)) {
                return;
            }
            if (FreshGate) {
                // One command writes a barrier and keep flags for blobs alike, and is admitted to both at once.
                const auto& record = ev->Get()->Record;
                TFreshAdmission admission;
                admission.Barriers.AddIndexOnly(record.HasCollectGeneration() ? 1 : 0);
                admission.LogoBlobs.AddIndexOnly(record.KeepSize() + record.DoNotKeepSize());
                auto refuse = [&] {
                    ReplyError({NKikimrProto::OUT_OF_SPACE, "out of space"}, ev, ctx, TAppData::TimeProvider->Now());
                };
                if (!AdmitToFresh(ev, std::move(admission), TOutOfSpaceLogic::FreshRefuseAtColorForGC(), true, ctx,
                        refuse, NPDisk::EAllocationPurpose::Maintenance)) {
                    return;
                }
            }
            Y_SCOPE_EXIT(&) { LandPendingFreshAdmission(ctx); };

            IFaceMonGroup->GCMsgs()++;
            TInstant now = TAppData::TimeProvider->Now();
            NKikimrBlobStorage::TEvVCollectGarbage &record = ev->Get()->Record;

            if (!OutOfSpaceLogic->Allow(ctx, ev)) {
                ReplyError({NKikimrProto::OUT_OF_SPACE, "out of space"}, ev, ctx, now);
                return;
            }

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError({NKikimrProto::RACE, "group generation mismatch"}, ev, ctx, now);
                return;
            }

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_GC, "Dump VDiskLogPrefix, TEvVCollectGarbage, marker",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"TEvVCollectGarbage", ev->Get()->ToString()},
                {"marker", "BSVS18"});

            TLsnSeg seg;
            TBarrierIngress ingress(HullCtx->IngressCache.Get());
            THullCheckStatus status = Hull->CheckGCCmdAndAllocLsn(ctx, record, ingress, &seg);
            if (status.Status != NKikimrProto::OK) {
                ReplyError(status, ev, ctx, now);
                return;
            }

            OverloadHandler->ActualizeWeights(ctx,
                Mask(EHullDbType::LogoBlobs) | Mask(EHullDbType::Barriers));

            std::unique_ptr<TEvBlobStorage::TEvVCollectGarbageResult> result(CreateResult(VCtx, NKikimrProto::OK, TString(), ev,
                now, SkeletonFrontIDPtr, SelfVDiskId, Db->GetVDiskIncarnationGuid()));

            // prepare synclog msg in advance
            auto syncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(Db->GType, seg.Last, record, ingress);

            auto traceId = ev->TraceId.Clone();
            TString data = ev->GetChainBuffer()->GetString();
            auto *loggedRec = new TLoggedRecVCollectGarbage(seg, true, ingress, std::move(result), ev);
            loggedRec->FreshAdmission = TakePendingFreshAdmission();
            intptr_t loggedRecId = LoggedRecsVault.Put(loggedRec);
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);
            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureGC, data, seg, loggedRecCookie,
                    std::move(syncLogMsg), nullptr,
                    WriteSourceFromProto(record.GetWriteSourceOp()));
            // send prepared message to recovery log
            ctx.Send(Db->LoggerID, logMsg.release(), 0, 0, std::move(traceId));
        }


        ////////////////////////////////////////////////////////////////////////
        // GET BARRIER SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVGetBarrier::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendVDiskResponse(ctx, ev->Sender, res.release(), ev->Cookie, VCtx, {});
        }

        void Handle(TEvBlobStorage::TEvVGetBarrier::TPtr &ev, const TActorContext &ctx) {
            IFaceMonGroup->GetBarrierMsgs()++;
            TInstant now = TAppData::TimeProvider->Now();
            NKikimrBlobStorage::TEvVGetBarrier &record = ev->Get()->Record;
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_GC, "Dump VDiskLogPrefix, TEvVGetBarrier, marker",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"TEvVGetBarrier", ev->Get()->ToString()},
                {"marker", "BSVS19"});

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
            } else if (!CheckVGetBarrierQuery(record)) {
                ReplyError(NKikimrProto::ERROR, "get barrier query invalid", ev, ctx, now);
            } else {
                std::unique_ptr<TEvBlobStorage::TEvVGetBarrierResult> result;
                result = std::make_unique<TEvBlobStorage::TEvVGetBarrierResult>(NKikimrProto::OK, SelfVDiskId,
                    now, ev->Get()->GetCachedByteSize(), &record, SkeletonFrontIDPtr,
                    IFaceMonGroup->GetBarrierResMsgsPtr(), nullptr);
                IActor *actor = CreateLevelIndexBarrierQueryActor(HullCtx, ctx.SelfID,
                    Hull->GetHullDs()->Barriers->GetIndexSnapshot(), ev, std::move(result));
                auto aid = ctx.Register(actor);
                ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
                // ReadBarrier is responsible for sending result to the recipient
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // STATUS SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Handle(TEvBlobStorage::TEvVStatus::TPtr &ev, const TActorContext &ctx) {
            IFaceMonGroup->StatusMsgs()++;
            TInstant now = TAppData::TimeProvider->Now();
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_OTHER, "TEvVStatus",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS20"});
            const TActorId aid = ctx.Register(CreateStatusRequestHandler(VCtx, Db->SkeletonID, Db->SyncerID, Db->SyncLogID,
                IFaceMonGroup, SelfVDiskId, Db->GetVDiskIncarnationGuid(), GInfo, ev, ctx.SelfID, now,
                ReplDone, IsDurabilityReplicated(), Config->BaseInfo.ReadOnly));
            ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
        }

        void Handle(TEvLocalStatus::TPtr &ev, const TActorContext &ctx) {
            std::unique_ptr<TEvLocalStatusResult> result(new TEvLocalStatusResult());
            // hull status
            Hull->StatusRequest(ctx, result.get());
            // local recovery status
            NKikimrBlobStorage::TLocalRecoveryInfo *localRecoveryStatus = result->Record.MutableLocalRecoveryInfo();
            LocalRecovInfo->FillIn(localRecoveryStatus);
            // return result
            ctx.Send(ev->Sender, result.release());
        }

        ////////////////////////////////////////////////////////////////////////
        // DBSTAT SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVDbStat::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendVDiskResponse(ctx, ev->Sender, res.release(), ev->Cookie, VCtx, {});
        }

        void Handle(TEvBlobStorage::TEvVDbStat::TPtr &ev, const TActorContext &ctx) {
            IFaceMonGroup->DbStatMsgs()++;
            TInstant now = TAppData::TimeProvider->Now();
            const NKikimrBlobStorage::TEvVDbStat &record = ev->Get()->Record;
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_OTHER, "TEvVDbStat",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS21"});

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
            } else {
                auto result = std::make_unique<TEvBlobStorage::TEvVDbStatResult>(NKikimrProto::OK, SelfVDiskId, now,
                    IFaceMonGroup->DbStatResMsgsPtr(), nullptr);
                IActor *actor = CreateDbStatActor(*Hull->GetHullDs(), HugeBlobCtx, ctx,
                        ctx.SelfID, ev, std::move(result));
                if (actor) {
                    auto aid = RunInBatchPool(ctx, actor);
                    ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
                }
                // CreateDbStatActor is responsible for sending result to the recipient
            }
        }

        void Handle(TEvGetLogoBlobIndexStatRequest::TPtr &ev, const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_OTHER, "TEvGetLogoBlobIndexStatRequest",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS42"});

            if (LogoBlobIndexStatActorId) {
                auto result = std::make_unique<TEvGetLogoBlobIndexStatResponse>(
                    NKikimrProto::TRYLATER, SelfVDiskId, ctx.Now(), nullptr, nullptr);
                result->Record.set_has_more(false);
                SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, VCtx, {});
                return;
            }

            auto result = std::make_unique<TEvGetLogoBlobIndexStatResponse>(NKikimrProto::OK, SelfVDiskId, ctx.Now(),
                nullptr, nullptr);
            IActor *actor = CreateLevelIndexStatActor(HullCtx, ctx.SelfID,
                Hull->GetHullDs()->LogoBlobs->GetIndexSnapshot(), ev, std::move(result));
            LogoBlobIndexStatActorId = RunInBatchPool(ctx, actor);
            ActiveActors.Insert(LogoBlobIndexStatActorId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
        }

        void Handle(TEvGetVDiskSpaceReportRequest::TPtr& ev, const TActorContext& ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_OTHER, "TEvGetVDiskSpaceReportRequest",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS46"});

            if (!VDiskSpaceReportManagerId) {
                auto response = std::make_unique<TEvGetVDiskSpaceReportResponse>(
                    NKikimrProto::NOTREADY,
                    "VDisk space report manager is not ready",
                    ctx.Now(),
                    nullptr,
                    nullptr);
                SendVDiskResponse(ctx, ev->Sender, response.release(), ev->Cookie, VCtx, {});
                return;
            }
            ctx.Send(ev->Forward(VDiskSpaceReportManagerId));
        }

        ////////////////////////////////////////////////////////////////////////
        // STREAM QUERIES
        ////////////////////////////////////////////////////////////////////////

        THashMap<TString, TActorId> MonStreamActors;

        void Handle(TEvBlobStorage::TEvMonStreamQuery::TPtr& ev, const TActorContext& ctx) {
            TActorId& actorId = MonStreamActors[ev->Get()->StreamId];
            if (actorId == TActorId()) {
                actorId = RunInBatchPool(ctx, CreateMonStreamActor(Hull->GetIndexSnapshot(), ev));
                ActiveActors.Insert(actorId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }
            ctx.Send(ev->Forward(actorId));
        }

        void Handle(TEvBlobStorage::TEvMonStreamActorDeathNote::TPtr& ev, const TActorContext& /*ctx*/) {
            auto it = MonStreamActors.find(ev->Get()->StreamId);
            Y_VERIFY_S(it != MonStreamActors.end(), VCtx->VDiskLogPrefix);
            ActiveActors.Erase(it->second);
            MonStreamActors.erase(it);
        }

        ////////////////////////////////////////////////////////////////////////
        // ASSIMILATION
        ////////////////////////////////////////////////////////////////////////

        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVAssimilate::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr,
                SelfVDiskId, Db->GetVDiskIncarnationGuid(), GInfo));
            SendVDiskResponse(ctx, ev->Sender, res.release(), ev->Cookie, VCtx, {});
        }

        void Handle(TEvBlobStorage::TEvVAssimilate::TPtr& ev, const TActorContext& ctx) {
            ProcessAssimilation(ev, ctx, true);
        }

        void ProcessAssimilation(TEvBlobStorage::TEvVAssimilate::TPtr& ev, const TActorContext& ctx, bool waitForLog) {
            if (!SelfVDiskId.SameDisk(ev->Get()->Record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, TAppData::TimeProvider->Now());
            } else if (!GInfo->DecommitBlocksWrites() && !ev->Get()->Record.GetIgnoreDecommitState()) {
                ReplyError(NKikimrProto::ERROR, "decommission didn't start yet", ev, ctx, TAppData::TimeProvider->Now());
            } else if (const auto lsn = LoggedRecsVault.GetLastLsnInFlight(); waitForLog && lsn) {
                // Requests admitted before a group generation change may still be logging. Their successful
                // replies must not become visible after the bridge syncer has taken a snapshot without them.
                PendingAssimilations.emplace_back(*lsn, ev.Release());
            } else {
                const TActorId actorId = RunInBatchPool(ctx, CreateAssimilationActor(Hull->GetIndexSnapshot(), ev, SelfVDiskId));
                ActiveActors.Insert(actorId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // COMPACT SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Reply(const NKikimrProto::EReplyStatus status, const TString& /*errorReason*/, TEvBlobStorage::TEvVCompact::TPtr &ev,
                   const TActorContext &ctx, const TInstant &/*now*/) {
            auto result = std::make_unique<TEvBlobStorage::TEvVCompactResult>(status, SelfVDiskId);
            SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, VCtx, {});
        }

        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVCompact::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            Reply(status, errorReason, ev, ctx, now);
        }

        void Handle(TEvBlobStorage::TEvVCompact::TPtr &ev, const TActorContext &ctx) {
            TInstant now = TAppData::TimeProvider->Now();
            const NKikimrBlobStorage::TEvVCompact &record = ev->Get()->Record;
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_OTHER, "TEvVCompact",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS22"});

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
            } else if (!VDiskCompactionState) {
                ReplyError(NKikimrProto::NOTREADY, "vdisk is not initialized", ev, ctx, now);
            } else {
                auto opType = record.GetOpType();

                switch (opType) {
                    case NKikimrBlobStorage::TEvVCompact::ASYNC:
                    {
                        Y_VERIFY_S(Db->LoggerID, VCtx->VDiskLogPrefix);
                        // forward this message to logger, because it knows correct lsn
                        ctx.Send(ev->Forward(Db->LoggerID));
                        // reply back
                        Reply(NKikimrProto::OK, TString(), ev, ctx, now);
                        break;
                    }
                    default:
                    {
                        // for SYNC option we can run an actor that sends local TEvCompactVDisk message
                        // to Skeleton, waits for result, and replies back to the client
                        // reply back: not implemented/don't understand the command
                        Reply(NKikimrProto::ERROR, TString(), ev, ctx, now);
                    }
                }
            }
        }

        // local message TEvCompactVDisk, replies back with TEvCompactVDiskResult when compaction finished
        void Handle(TEvCompactVDisk::TPtr &ev, const TActorContext &ctx) {
            std::optional<ui64> lsn = LoggedRecsVault.GetLastLsnInFlight();
            TVDiskCompactionState::TCompactionReq req;
            req.CompactLogoBlobs = bool(ev->Get()->Mask & Mask(EHullDbType::LogoBlobs));
            req.CompactBlocks = bool(ev->Get()->Mask & Mask(EHullDbType::Blocks));
            req.CompactBarriers = bool(ev->Get()->Mask & Mask(EHullDbType::Barriers));
            req.Mode = ev->Get()->Mode;
            req.Force = ev->Get()->Force;
            req.ClientId = ev->Sender;
            req.ClientCookie = ev->Cookie;
            req.Reply = NActors::MakeEventUnique<TEvCompactVDiskResult>();
            req.TablesToCompact = std::move(ev->Get()->TablesToCompact);
            VDiskCompactionState->Setup(ctx, lsn, std::move(req));
        }

        void Handle(TEvHullCompactResult::TPtr &ev, const TActorContext &ctx) {
            Y_VERIFY_S(VDiskCompactionState, VCtx->VDiskLogPrefix);
            VDiskCompactionState->Compacted(ctx, ev->Get()->RequestId, ev->Get()->Type, VCtx);
        }

        ////////////////////////////////////////////////////////////////////////
        // BALD SYNC LOG SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Reply(const NKikimrProto::EReplyStatus status, const TString& /*errorReason*/,
                TEvBlobStorage::TEvVBaldSyncLog::TPtr &ev, const TActorContext &ctx, const TInstant &/*now*/) {
            auto result = std::make_unique<TEvBlobStorage::TEvVBaldSyncLogResult>(status, SelfVDiskId);
            SendVDiskResponse(ctx, ev->Sender, result.release(), ev->Cookie, VCtx, {});
        }

        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVBaldSyncLog::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            Reply(status, errorReason, ev, ctx, now);
        }

        void Handle(TEvBlobStorage::TEvVBaldSyncLog::TPtr &ev, const TActorContext &ctx) {
            TInstant now = TAppData::TimeProvider->Now();
            const NKikimrBlobStorage::TEvVBaldSyncLog &record = ev->Get()->Record;
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_VDISK_OTHER, "TEvVBaldSyncLog",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS23"});

            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
            } else {
                Y_VERIFY_S(Db->SyncLogID, VCtx->VDiskLogPrefix);
                // forward this message to SyncLog
                ctx.Send(ev->Forward(Db->SyncLogID));
                // reply back
                Reply(NKikimrProto::OK, TString(), ev, ctx, now);
            }
        }


        ////////////////////////////////////////////////////////////////////////
        // SYNC SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVSync::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendVDiskResponse(ctx, ev->Sender, res.release(), ev->Cookie, VCtx, {});
        }

        void Handle(TEvBlobStorage::TEvVSync::TPtr &ev, const TActorContext &ctx) {
            if (!Config->BaseInfo.DonorMode) {
                ctx.Send(ev->Forward(Db->SyncLogID));
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // SYNC GUID SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVSyncGuid::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendVDiskResponse(ctx, ev->Sender, res.release(), ev->Cookie, VCtx, {});
        }

        // FIXME: check for RACE in other handlers!!!

        void Handle(TEvBlobStorage::TEvVSyncGuid::TPtr &ev, const TActorContext &ctx) {
            const NKikimrBlobStorage::TEvVSyncGuid &record = ev->Get()->Record;
            TInstant now = TAppData::TimeProvider->Now();
            if (!SelfVDiskId.SameGroupAndGeneration(record.GetSourceVDiskID())) {
                auto protoVDisk = VDiskIDFromVDiskID(record.GetSourceVDiskID());
                YDB_LOG_WARN_CTX_COMP(ctx, NKikimrServices::BS_SKELETON, "TSkeleton::Handle(TEvBlobStorage::TEvVSyncGuid): Source",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"self", SelfVDiskId},
                    {"source", protoVDisk},
                    {"marker", "BSVS24"});
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
                return;
            }
            if (!SelfVDiskId.SameDisk(record.GetTargetVDiskID())) {
                auto protoVDisk = VDiskIDFromVDiskID(record.GetTargetVDiskID());
                YDB_LOG_WARN_CTX_COMP(ctx, NKikimrServices::BS_SKELETON, "TSkeleton::Handle(TEvBlobStorage::TEvVSyncGuid): Target",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"self", SelfVDiskId},
                    {"source", protoVDisk},
                    {"marker", "BSVS25"});
                ReplyError(NKikimrProto::RACE, "group generation mismatch", ev, ctx, now);
                return;
            }

            ctx.Send(ev->Forward(Db->SyncerID));
        }

        ////////////////////////////////////////////////////////////////////////
        // LOCAL SYNC DATA SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(const NKikimrProto::EReplyStatus status, const TString& /*errorReason*/, TEvLocalSyncData::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            auto result = NActors::MakeEventUnique<TEvLocalSyncDataResult>(status, now, SyncLogIFaceGroup.LocalSyncResMsgsPtr(),
                nullptr);
            SendReply(ctx, std::move(result), ev, BS_VDISK_OTHER);
        }

        void Handle(TEvLocalSyncData::TPtr &ev, const TActorContext &ctx) {
#ifdef UNPACK_LOCALSYNCDATA
            Y_VERIFY_S(ev->Get()->Extracted.IsReady(), VCtx->VDiskLogPrefix);
#else
            ev->Get()->CalculateSizesFromData();
#endif

            if (!LocalSyncDataQueue.empty()) {
                LocalSyncDataQueue.push(ev);
                ProcessLocalSyncDataQueue(ctx);
                return;
            }

            if (!Config->EnableFreshSyncDataThrottling) {
                ProcessLocalSyncData(ev, ctx);
                return;
            }

            if (Config->EnableFreshSyncDataThrottling && !ProcessLocalSyncDataQueueWakeupScheduled) {
                ProcessLocalSyncDataQueueWakeupScheduled = true;
                ctx.Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvProcessLocalSyncDataQueueWakeup>());
            }

            auto calcFreeSpace = [] (ui64 space, ui64 inFlight) {
                return space < inFlight ? 0 : space - inFlight;
            };
            ui64 freeLogoBlobsSpace = calcFreeSpace(
                Hull->GetHullDs()->LogoBlobs->GetFreshFreeInPlaceSizeApproximation(),
                Hull->GetLogoBlobSyncDataSizeInFlight());
            ui64 freeBlocksSpace = calcFreeSpace(
                Hull->GetHullDs()->Blocks->GetFreshFreeInPlaceSizeApproximation(),
                Hull->GetBlockSyncDataSizeInFlight());
            ui64 freeBarriersSpace = calcFreeSpace(
                Hull->GetHullDs()->Barriers->GetFreshFreeInPlaceSizeApproximation(),
                Hull->GetBarrierSyncDataSizeInFlight());

            if (freeLogoBlobsSpace == 0 || freeBlocksSpace == 0 || freeBarriersSpace == 0) {
                LocalSyncDataQueue.push(ev);
                return;
            }

            ProcessLocalSyncData(ev, ctx);
        }

        void HandleFreshCompactionStarted(const TActorContext &ctx) {
            ProcessLocalSyncDataQueue(ctx);
        }

        void HandleProcessLocalSyncDataQueue(const TActorContext &ctx) {
            ProcessLocalSyncDataQueueScheduled = false;
            ProcessLocalSyncDataQueue(ctx);
        }

        void HandleProcessLocalSyncDataQueueWakeup(const TActorContext &ctx) {
            ProcessLocalSyncDataQueue(ctx);
            ctx.Schedule(TDuration::MilliSeconds(100), NActors::NewEvent<TEvPrivate::TEvProcessLocalSyncDataQueueWakeup>());
        }

        void ProcessLocalSyncData(TEvLocalSyncData::TPtr &ev, const TActorContext &ctx) {
            TInstant now = TAppData::TimeProvider->Now();
            SyncLogIFaceGroup.LocalSyncMsgs()++;

            if (!OutOfSpaceLogic->Allow(ctx, ev)) {
                ReplyError(NKikimrProto::OUT_OF_SPACE, "out of space", ev, ctx, now);
                return;
            }

#ifdef UNPACK_LOCALSYNCDATA
            Y_VERIFY_S(ev->Get()->Extracted.IsReady(), VCtx->VDiskLogPrefix);
            TLsnSeg seg = Hull->AllocateLsnForSyncDataCmd(ev->Get()->Extracted);
#else
            TLsnSeg seg = Hull->AllocateLsnForSyncDataCmd(ev->Get()->Data);
#endif
            auto result = NActors::MakeEventUnique<TEvLocalSyncDataResult>(NKikimrProto::OK, now, SyncLogIFaceGroup.LocalSyncResMsgsPtr(),
                nullptr);

            OverloadHandler->ActualizeWeights(ctx, AllEHullDbTypes);

            Hull->AddLocalSyncDataInFlight(ev->Get()->LogoBlobsSize, ev->Get()->BlocksSize, ev->Get()->BarriersSize);

            auto traceId = ev->TraceId.Clone();
            TString data = ev->Get()->Serialize();
            Y_ABORT_UNLESS(Db->SyncLogID);
            intptr_t loggedRecId = LoggedRecsVault.Put(new TLoggedRecLocalSyncData(seg, false, std::move(result), ev,
                    Db->SyncLogID));
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);
            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureLocalSyncData, data, seg,
                    loggedRecCookie, nullptr, nullptr, TWriteSource::SkeletonLocalSyncData);
            // send prepared message to recovery log
            ctx.Send(Db->LoggerID, logMsg.release(), 0, 0, std::move(traceId));
        }

        void ProcessLocalSyncDataQueue(const TActorContext &ctx) {
            auto calcFreeSpace = [] (ui64 space, ui64 inFlight) {
                return space <= inFlight ? 0 : space - inFlight;
            };
            ui64 freeLogoBlobsSpace = calcFreeSpace(
                Hull->GetHullDs()->LogoBlobs->GetFreshFreeInPlaceSizeApproximation(),
                Hull->GetLogoBlobSyncDataSizeInFlight());
            ui64 freeBlocksSpace = calcFreeSpace(
                Hull->GetHullDs()->Blocks->GetFreshFreeInPlaceSizeApproximation(),
                Hull->GetBlockSyncDataSizeInFlight());
            ui64 freeBarriersSpace = calcFreeSpace(
                Hull->GetHullDs()->Barriers->GetFreshFreeInPlaceSizeApproximation(),
                Hull->GetBarrierSyncDataSizeInFlight());

            ui64 processedSize = 0;

            while (!LocalSyncDataQueue.empty() && processedSize < (1 << 20)) {
                if (freeLogoBlobsSpace == 0 || freeBlocksSpace == 0 || freeBarriersSpace == 0) {
                    return;
                }
                TEvLocalSyncData::TPtr ev = LocalSyncDataQueue.front();

                freeLogoBlobsSpace -= Min(freeLogoBlobsSpace, ev->Get()->LogoBlobsSize);
                freeBlocksSpace -= Min(freeBlocksSpace, ev->Get()->BlocksSize);
                freeBarriersSpace -= Min(freeBarriersSpace, ev->Get()->BarriersSize);

                processedSize += ev->Get()->LogoBlobsSize + ev->Get()->BlocksSize + ev->Get()->BarriersSize;

                ProcessLocalSyncData(ev, ctx);

                LocalSyncDataQueue.pop();
            }

            if (!LocalSyncDataQueue.empty() && !ProcessLocalSyncDataQueueScheduled) {
                ProcessLocalSyncDataQueueScheduled = true;
                ctx.Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvProcessLocalSyncDataQueue>());
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // ANUBIS/OSIRIS SECTOR
        ////////////////////////////////////////////////////////////////////////
        TActorId StartOsiris(const TActorId& notifyId, bool lostData, const TActorContext& ctx) {
            // NOTE:
            // We take ordinary snapshot. Their can be a race, that LocalSyncData
            // may be in-flight at this moment, so we can't take lsn exclusively.
            // Alternatively we can make a barrier and wait until all data is written
            // and confirmed.
            const ui64 confirmedLsn = Db->LsnMngr->GetConfirmedLsnForHull();
            const auto& hullDs = Hull->GetHullDs();
            IActor *actor = CreateHullOsiris(notifyId, ctx.SelfID, ctx.SelfID, GInfo, hullDs->HullCtx,
                hullDs->LogoBlobs->GetIndexSnapshot(), hullDs->Barriers->GetMemViewSnapshot(),
                confirmedLsn, Config->AnubisOsirisMaxInFly, lostData);
            const TActorId aid = ctx.Register(actor);
            ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            return aid;
        }

        void Handle(TEvCallOsiris::TPtr& ev, const TActorContext& ctx) {
            StartOsiris(ev->Sender, true /*lostData*/, ctx);
        }

        void Handle(TEvPeerSyncedForGeneration::TPtr& ev, const TActorContext& ctx) {
            const auto& peer = ev->Get()->Peer;
            if (GenerationSync && SelfVDiskId.SameGroupAndGeneration(peer)
                    && (!GenerationSync->RequireMetadataSnapshot || ev->Get()->HasSnapshot)) {
                const TBlobStorageGroupInfo::TGroupVDisks disk(&GInfo->GetTopology(), peer);
                GenerationSync->Peers |= disk;
                // Legacy replies retain their original quorum path. They do
                // not establish the tail boundary for an Included-only read.
                if (ev->Get()->HasSnapshot && ev->Get()->HasGenerationStartLsn) {
                    GenerationSync->Snapshots |= disk;
                }
                TryFinishGenerationSync(ctx);
            }
        }

        void MarkMetadataReady() {
            GenerationSync->MetadataReady = true;
            GenerationSync->CommitPending = false;
            // Recheck old ingress and replay deferred updates under the same confirmed configuration.
            Hull->UpdateBarrierGroupInfo(GInfo);
            Hull->ResumeSoftBarriers();
        }

        bool RequestMetadataSnapshots() const {
            if (!PersistGroupConfig || !GenerationSync) {
                return false;
            }
            // After a rejoin the old sources can disappear before the first
            // sync. Start FullSync even with an adjacent checkpoint. Keep the
            // incremental quorum restricted until snapshots actually arrive.
            const auto included = Mirror3dcIncludedRealms(GInfo->GetMirror3dcState().FailRealmStates);
            return GroupConfig.HasPendingMetadataSourceRealms() && GroupConfig.GetPendingMetadataSourceRealms() != included;
        }

        void TryFinishGenerationSync(const TActorContext& ctx) {
            if (CurrentStateFunc() != &TThis::StateNormal || !GenerationSync || !DbBirthLsn
                    || PendingGenerationChange || GenerationSync->CommitPending || GInfo->IsFailRealmExcluded(SelfVDiskId.FailRealm)) {
                return;
            }
            if (!GenerationSync->MetadataReady) {
                if (Db->LsnMngr->GetConfirmedLsnForSyncLog() < GenerationStartLsn) {
                    return;
                }
                const TBlobStorageGroupInfo::TGroupVDisks self(&GInfo->GetTopology(), SelfVDiskId);
                GenerationSync->Peers |= self;
                const auto included = Mirror3dcIncludedRealms(GInfo->GetMirror3dcState().FailRealmStates);
                // Only an intact Hull and full snapshots with applied tails
                // can use the current Included realms without source history.
                const bool full = GroupConfig.GetIncarnationGuid()
                    && GInfo->CheckMetadataQuorumForGroup(GenerationSync->Snapshots | self, included);
                if (!full) {
                    const ui32 sources = GroupConfig.HasPendingMetadataSourceRealms()
                        ? GroupConfig.GetPendingMetadataSourceRealms() : included;
                    if (GenerationSync->RequireMetadataSnapshot) {
                        // After a wipe the new incarnation cannot contribute the former Hull.
                        const auto lostHull = *DbBirthLsn && !GroupConfig.GetIncarnationGuid()
                            ? self : TBlobStorageGroupInfo::TGroupVDisks(&GInfo->GetTopology());
                        if (!NQuorum::CheckMirror3dcSnapshotQuorum(*GInfo, GenerationSync->Peers, lostHull)) {
                            return;
                        }
                    } else if (PersistGroupConfig && sources
                            ? !GInfo->CheckMetadataQuorumForGroup(GenerationSync->Peers, sources)
                            : !GInfo->CheckQuorumForConfiguredGroup(GenerationSync->Peers)) {
                        return;
                    }
                }
                if (PersistGroupConfig) {
                    // MetadataActor writes snapshots in FIFO order. Later writes must
                    // include this progress even if its acknowledgement is still queued.
                    // A disk with a changed identity has now passed ordinary
                    // GUID recovery and synchronized the new placement.
                    GroupConfig.SetIncarnationGuid(Db->GetVDiskIncarnationGuid().Guid);
                    MarkMetadataSynced(GroupConfig);
                    GenerationSync->CommitPending = true;
                    CommitGroupConfig(MetadataReadyCookie | SelfVDiskId.GroupGeneration, ctx);
                    return;
                }
                MarkMetadataReady();
            }
            if (RepeatOsirisId || (Db->ReplID && !DurabilityReplDone)) {
                return;
            }
            if (GenerationSync->RepeatOsiris) {
                ReplOnlyPhantomsRemain = false;
                RepeatOsirisId = StartOsiris(SelfId(), false /*lostData*/, ctx);
            }
            GenerationSync.reset();
            UpdateReplState();
        }

        void Handle(TEvOsirisDone::TPtr& ev, const TActorContext& ctx) {
            if (ev->Sender != RepeatOsirisId) {
                return;
            }
            RepeatOsirisId = {};
            if (GenerationSync) {
                TryFinishGenerationSync(ctx);
                return;
            }
            DurabilityReplDone = false;
            if (Db->ReplID) {
                ctx.Send(Db->ReplID, new TEvents::TEvPoisonPill);
                ActiveActors.Erase(Db->ReplID);
            }
            StartReplActor(ctx);
        }

        void Handle(TEvAnubisOsirisPut::TPtr &ev, const TActorContext &ctx) {
            const auto *msg = ev->Get();

            // update basic counters
            TInstant now = TAppData::TimeProvider->Now();
            (msg->IsAnubis() ? IFaceMonGroup->AnubisPutMsgs() : IFaceMonGroup->OsirisPutMsgs())++;

            if (!OutOfSpaceLogic->Allow(ctx, ev)) {
                ReplyError(NKikimrProto::OUT_OF_SPACE, "out of space", ev, ctx, now);
                return;
            }

            THullDbInsert insert = msg->PrepareInsert(VCtx->Top.get(), VCtx->ShortSelfVDisk);
            TLsnSeg seg = Db->LsnMngr->AllocLsnForHullAndSyncLog();

            // Manage PDisk scheduler weights
            OverloadHandler->ActualizeWeights(ctx, Mask(EHullDbType::LogoBlobs));

            auto result = NActors::MakeEventUnique<TEvAnubisOsirisPutResult>(NKikimrProto::OK, now,
                (msg->IsAnubis() ? IFaceMonGroup->AnubisPutResMsgsPtr() : IFaceMonGroup->OsirisPutResMsgsPtr()), nullptr);
            // log data
            TAnubisOsirisPutRecoveryLogRec logRec(*msg);
            TString data = logRec.Serialize();

            // prepare synclog msg in advance
            auto syncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(Db->GType, seg.Point(), insert.Id, insert.Ingress);

            intptr_t loggedRecId = LoggedRecsVault.Put(new TLoggedRecAnubisOsirisPut(seg, true, insert, std::move(result), ev));
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);
            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignatureAnubisOsirisPut, data, seg,
                    loggedRecCookie, std::move(syncLogMsg), nullptr, TWriteSource::SkeletonAnubisOsirisPut);
            // send prepared message to recovery log
            ctx.Send(Db->LoggerID, logMsg.release());
        }

        void ReplyError(const NKikimrProto::EReplyStatus status,
                const TString& /*errorReason*/,
                TEvAnubisOsirisPut::TPtr &ev,
                const TActorContext &ctx,
                const TInstant &now) {
            std::unique_ptr<IEventBase> res(NActors::NewEvent<TEvAnubisOsirisPutResult>(status, now, IFaceMonGroup->PutResMsgsPtr(), nullptr));
            SendReply(ctx, std::move(res), ev, BS_VDISK_PUT);
        }

        ////////////////////////////////////////////////////////////////////////
        // TAKE SNAPSHOT SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Handle(TEvTakeHullSnapshot::TPtr &ev, const TActorContext &ctx) {
            auto fullSnap = ev->Get()->Index ? Hull->GetIndexSnapshot() : Hull->GetSnapshot();
            ctx.Send(ev->Sender, NActors::NewEvent<TEvTakeHullSnapshotResult>(std::move(fullSnap)));
        }

        ////////////////////////////////////////////////////////////////////////
        // SYNC FULL SECTOR
        ////////////////////////////////////////////////////////////////////////
        void ReplyError(const NKikimrProto::EReplyStatus status, const TString& errorReason, TEvBlobStorage::TEvVSyncFull::TPtr &ev,
                        const TActorContext &ctx, const TInstant &now) {
            using namespace NErrBuilder;
            std::unique_ptr<IEventBase> res(ErroneousResult(VCtx, status, errorReason, ev, now, SkeletonFrontIDPtr, SelfVDiskId,
                    Db->GetVDiskIncarnationGuid(), GInfo));
            SendVDiskResponse(ctx, ev->Sender, res.release(), ev->Cookie, VCtx, {});
        }

        void Handle(TEvBlobStorage::TEvVSyncFull::TPtr &ev, const TActorContext &ctx) {
            if (Config->BaseInfo.DonorMode) {
                return; // this is a race; donor disk can't answer TEvVSyncFull queries
            }
            Y_VERIFY(Db->SyncFullHandlerID);
            ev->Rewrite(ev->Type, Db->SyncFullHandlerID);
            ctx.Send(ev.Release());
        }

        ////////////////////////////////////////////////////////////////////////
        // LoggedRecord SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Handle(NPDisk::TEvLogResult::TPtr &ev, const TActorContext &ctx) {
            CHECK_PDISK_RESPONSE(VCtx, ev, ctx);
            const NPDisk::TEvLogResult::TResults &results = ev->Get()->Results;
            for (const auto &elem : results) {
                intptr_t loggedRecId = reinterpret_cast<intptr_t>(elem.Cookie);
                LWTRACK(VDiskSkeletonRecordLogged, elem.Orbit, elem.Lsn);

                std::unique_ptr<ILoggedRec> loggedRec(LoggedRecsVault.Extract(loggedRecId));
                Db->LsnMngr->ConfirmLsnForHull(loggedRec->Seg, loggedRec->ConfirmSyncLogAlso);
                loggedRec->Replay(*Hull, ctx);
                // The record is in Fresh now, and its segment accounts for it. Landing only after the replay keeps a
                // rotation it releases from moving the record into a segment nothing was reserved for.
                if (FreshGate) {
                    FreshGate->Land(loggedRec->FreshAdmission, ctx);
                }
            }
            if (FreshGate) {
                FreshGate->Kick(ctx);
            }
            if (GenerationSync && !GenerationSync->Peers[GInfo->GetOrderNumber(SelfVDiskId)]) {
                TryFinishGenerationSync(ctx);
            }
            if (VDiskCompactionState && !results.empty()) {
                VDiskCompactionState->Logged(ctx, results.back().Lsn);
            }
            while (!PendingAssimilations.empty() &&
                    PendingAssimilations.front().first <= Db->LsnMngr->GetConfirmedLsnForHull()) {
                auto request = std::move(PendingAssimilations.front().second);
                PendingAssimilations.pop_front();
                // Recheck the generation, but do not wait for writes admitted after this request.
                ProcessAssimilation(request, ctx, false);
            }
            if (ev->Get()->StatusFlags & ui32(NKikimrBlobStorage::StatusIsValid)) {
                i64 count = ev->Get()->LogChunkCount;
                OverloadHandler->SetLogChunkCount(count >= 0 ? (ui32)count : 0);
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // REPL SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Handle(TEvRecoveredHugeBlob::TPtr &ev, const TActorContext &ctx) {
            TInstant now = TAppData::TimeProvider->Now();
            IFaceMonGroup->RecoveredHugeBlobMsgs()++;

            const TEvRecoveredHugeBlob *msg = ev->Get();
            const TLogoBlobID& id = msg->Id;
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_REPL, "TSkeleton::Handle(TEvRecoveredHugeBlob)",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"id", id},
                {"marker", "BSVS26"});

            TRope buf = std::move(msg->Data);
            const ui64 bufSize = buf.GetSize();
            Y_VERIFY_S(bufSize <= Config->MaxLogoBlobDataSize, VCtx->VDiskLogPrefix <<
                    "TEvRecoveredHugeBlob: blob is huge bufSize# " << bufSize);
            UpdatePDiskWriteBytes(bufSize);

            auto oosStatus = VCtx->GetOutOfSpaceState().GetGlobalStatusFlags();
            auto result = std::make_unique<TEvBlobStorage::TEvVPutResult>(NKikimrProto::OK, id, SelfVDiskId, nullptr,
                oosStatus, now, 0, nullptr, nullptr, IFaceMonGroup->RecoveredHugeBlobResMsgsPtr(), nullptr, bufSize,
                0, TString());

            // pass the work to huge blob writer
            TIngress ingress = *TIngress::CreateIngressWithLocal(VCtx->Top.get(), SelfVDiskId, id);
            if (buf) {
                ctx.Send(Db->HugeKeeperID, NActors::NewEvent<TEvHullWriteHugeBlob>(ev->Sender, ev->Cookie, id, ingress, std::move(buf),
                    true, false, NKikimrBlobStorage::EPutHandleClass::AsyncBlob, std::move(result), nullptr,
                    TWriteSource::RecoveredHugeBlob, false));
            } else {
                ctx.Send(SelfId(), NActors::NewEvent<TEvHullLogHugeBlob>(0, id, ingress, TDiskPart(), true, false, ev->Sender,
                    ev->Cookie, NKikimrBlobStorage::EPutHandleClass::AsyncBlob, std::move(result), nullptr,
                    TWriteSource::RecoveredHugeBlob));
            }
        }

        void Handle(TEvDetectedPhantomBlob::TPtr& ev, const TActorContext& ctx) {
            TEvDetectedPhantomBlob *msg = ev->Get();

            for (const TLogoBlobID& logoBlobId : msg->Phantoms) {
                YDB_LOG_INFO_CTX(ctx, "Adding DoNotKeep to phantom",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"logoBlobId", logoBlobId},
                    {"marker", "BSVS27"});
            }

            TLsnSeg seg = Hull->AllocateLsnForPhantoms(msg->Phantoms);

            // generate sync log message with collected blobs
            auto syncLogMsg = NActors::MakeEventUnique<NSyncLog::TEvSyncLogPut>(Db->GType, seg.First, msg->Phantoms);

            // serialize message to pass it to log
            NKikimrVDiskData::TPhantomLogoBlobs record;
            for (const TLogoBlobID& id : msg->Phantoms) {
                LogoBlobIDFromLogoBlobID(id, record.AddLogoBlobs());
            }
            TString data;
            bool res = record.SerializeToString(&data);
            Y_VERIFY_S(res, VCtx->VDiskLogPrefix);

            intptr_t loggedRecId = LoggedRecsVault.Put(new TLoggedRecPhantoms(seg, true, ev));
            void *loggedRecCookie = reinterpret_cast<void *>(loggedRecId);
            // create log msg
            auto logMsg = CreateHullUpdate(HullLogCtx, TLogSignature::SignaturePhantomBlobs, data, seg,
                    loggedRecCookie, std::move(syncLogMsg), nullptr, TWriteSource::SkeletonPhantomBlobs);
            // send prepared message to recovery log
            ctx.Send(Db->LoggerID, logMsg.release());
        }

        ////////////////////////////////////////////////////////////////////////
        // RECOVERY SECTOR
        ////////////////////////////////////////////////////////////////////////
        void DumpDatabases(IOutputStream &resultStream) {
            using TDumper = TDbDumper<TKeyLogoBlob, TMemRecLogoBlob>;
            // create dumper
            const ui64 limitInBytes = 10u * 1024u * 1024u; // limit number of bytes in output
            THullDsSnap fullSnap = Hull->GetSnapshot();
            TDumper dumper(HullCtx, std::move(fullSnap.LogoBlobsSnap), limitInBytes, {}, {});

            // final stream
            TStringStream str;

            // dump db
            TStringStream dump;
            typename TDumper::EDumpRes status = dumper.Dump(dump);
            Y_VERIFY_S(status == TDumper::EDumpRes::OK, VCtx->VDiskLogPrefix);

            str << "========= " << VCtx->VDiskLogPrefix << " ==========\n";
            str << dump.Str() << "\n";
            str << "=======================================================\n";

            resultStream << str.Str();
        }

        void SkeletonIsUpAndRunning(const TActorContext &ctx, bool runRepl = false) {
            // Now, if we obtained DbBirthLsn, we can create full sync handler actor
            // run handler in the same mailbox
            // We start Skeleton without DbBirthLsn only in DonorMode,
            // which makes VDisk unable to sync with at all
            if (DbBirthLsn) {
                Db->SyncFullHandlerID.Set(ctx.RegisterWithSameMailbox(CreateHullSyncFullHandler(Db, HullCtx,
                    SelfVDiskId, ctx.SelfID, Db->SyncLogID, Hull, IFaceMonGroup, FullSyncGroup, *DbBirthLsn)));
                ActiveActors.Insert(Db->SyncFullHandlerID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }

            Y_ABORT_UNLESS(!VDiskSpaceReportManagerId);
            VDiskSpaceReportManagerId = ctx.RegisterWithSameMailbox(CreateVDiskSpaceReportManager(
                HullCtx,
                HugeBlobCtx,
                PDiskCtx,
                ctx.SelfID,
                Db->HugeKeeperID,
                Db->SyncLogID,
                Db->ChunkKeeperActorID,
                Config->EnableChunkKeeper,
                MinHugeBlobInBytes,
                Config->SpaceReportPeriodSeconds,
                Config->BaseInfo.PDiskId,
                Config->BaseInfo.VDiskSlotId));
            ActiveActors.Insert(VDiskSpaceReportManagerId, __FILE__, __LINE__, ctx,
                NKikimrServices::BLOBSTORAGE);

            Become(&TThis::StateNormal);
            VDiskMonGroup.VDiskState(NKikimrWhiteboard::EVDiskState::OK);
            YDB_LOG_INFO_CTX_COMP(ctx, BS_SKELETON, "SKELETON IS UP AND RUNNING",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS28"});
            // notify SkeletonFront
            ctx.Send(*SkeletonFrontIDPtr,
                NActors::NewEvent<TEvFrontRecoveryStatus>(TEvFrontRecoveryStatus::SyncGuidRecoveryDone,
                                                              NKikimrProto::OK,
                                                              (PDiskCtx ? PDiskCtx->Dsk : nullptr),
                                                              MinHugeBlobInBytes,
                                                              Db->GetVDiskIncarnationGuid()));
            ctx.Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()), NActors::NewEvent<NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionRequest>(
                NKikimrConsole::TConfigItem::BlobStorageConfigItem,
                SelfId()
            ));

            Hull->PermitGarbageCollection(ctx);
            // propagate status to Node Warden unless replication is on -- in that case it sets the status itself
            if (!runRepl) {
                ReplDone = true;
                DurabilityReplDone = true;
            }
            UpdateReplState();
            RunBalancing(ctx);
            ProcessShredQ();
        }

        void SkeletonErrorState(const TActorContext &ctx,
                                TEvFrontRecoveryStatus::EPhase phase,
                                NKikimrWhiteboard::EVDiskState state)
        {
            Become(&TThis::StateDatabaseError);
            VDiskMonGroup.VDiskState(state);
            // notify SkeletonFront
            ctx.Send(*SkeletonFrontIDPtr, NActors::NewEvent<TEvFrontRecoveryStatus>(phase,
                                                          NKikimrProto::ERROR,
                                                          (PDiskCtx ? PDiskCtx->Dsk : nullptr),
                                                          MinHugeBlobInBytes,
                                                          Db->GetVDiskIncarnationGuid(true)));
            // push the status
            UpdateVDiskStatus(NKikimrBlobStorage::ERROR);
        }

        void StartDefrag(const TActorContext &ctx) {
            auto defragCtx = std::make_shared<TDefragCtx>(VCtx, Config, HugeBlobCtx, PDiskCtx, ctx.SelfID,
                Db->HugeKeeperID, true);
            DefragId = ctx.Register(CreateDefragActor(defragCtx, GInfo));
            ActiveActors.Insert(DefragId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever
        }

        void StartScrubberActor(const TActorContext &ctx, NKikimrVDiskData::TScrubEntrypoint scrubEntrypoint, ui64 scrubEntrypointLsn) {
            auto scrubCtx = MakeIntrusive<TScrubContext>(
                VCtx,
                PDiskCtx,
                GInfo,
                SelfId(),
                Hull->GetHullDs()->LogoBlobs->LIActor,
                SelfId().NodeId(),
                Config->BaseInfo.PDiskId,
                Config->BaseInfo.VDiskSlotId,
                Config->BaseInfo.ScrubCookie,
                Db->GetVDiskIncarnationGuid(),
                Db->LsnMngr,
                Db->LoggerID,
                Db->LogCutterID,
                Config->EnableDeepScrubbing);
            ScrubId = ctx.Register(CreateScrubActor(std::move(scrubCtx), std::move(scrubEntrypoint), scrubEntrypointLsn));
            ActiveActors.Insert(ScrubId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
        }

        void Handle(TEvBlobStorage::TEvLocalRecoveryDone::TPtr &ev, const TActorContext &ctx) {
            LocalRecovInfo = ev->Get()->RecovInfo;
            LocalDbRecoveryID = TActorId();
            ActiveActors.Erase(ev->Sender);

            PDiskCtx = ev->Get()->PDiskCtx;
            HullCtx = ev->Get()->HullCtx;
            HugeBlobCtx = ev->Get()->HugeBlobCtx;
            Db->LocalRecoveryInfo = ev->Get()->RecovInfo;
            Db->LsnMngr = ev->Get()->LsnMngr;
            Db->SetVDiskIncarnationGuid(ev->Get()->VDiskIncarnationGuid);

            // check status
            if (ev->Get()->Status != NKikimrProto::OK) {
                YDB_LOG_INFO_CTX_COMP(ctx, BS_SKELETON, "SKELETON LOCAL RECOVERY FAILED",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"marker", "BSVS30"});
                auto phase = TEvFrontRecoveryStatus::LocalRecoveryDone;
                auto state = NKikimrWhiteboard::EVDiskState::LocalRecoveryError;
                SkeletonErrorState(ctx, phase, state);
                return;
            }

            if (Config->GroupSizeInUnits != GInfo->GroupSizeInUnits) {
                Config->GroupSizeInUnits = GInfo->GroupSizeInUnits;
                Y_VERIFY(PDiskCtx);
                Y_VERIFY(PDiskCtx->Dsk);
                ctx.Send(PDiskCtx->PDiskId,
                    NActors::NewEvent<NPDisk::TEvYardResize>(
                        PDiskCtx->Dsk->Owner,
                        PDiskCtx->Dsk->OwnerRound,
                        Config->GroupSizeInUnits));
            }

            // handle special case when donor disk starts and finds out that it has been wiped out
            if (ev->Get()->LsnMngr->GetOriginallyRecoveredLsn() == 0 && Config->BaseInfo.DonorMode) {
                // send drop donor cmd to NodeWarden
                const TVDiskID vdiskId(GInfo->GroupID, GInfo->GroupGeneration, VCtx->ShortSelfVDisk);
                Send(MakeBlobStorageNodeWardenID(SelfId().NodeId()), NActors::NewEvent<TEvBlobStorage::TEvDropDonor>(SelfId().NodeId(),
                    Config->BaseInfo.PDiskId, Config->BaseInfo.VDiskSlotId, vdiskId));

                // transit to error state and await deletion
                return SkeletonErrorState(ctx, TEvFrontRecoveryStatus::LocalRecoveryDone,
                    NKikimrWhiteboard::EVDiskState::LocalRecoveryError);
            }

            // place new incarnation guid on whiteboard
            using TEv = NNodeWhiteboard::TEvWhiteboard::TEvVDiskStateUpdate;
            ctx.Send(*SkeletonFrontIDPtr, new TEv(TEv::UpdateIncarnationGuid, Db->GetVDiskIncarnationGuid()));

            // we got a recovered local DB here
            YDB_LOG_INFO_CTX_COMP(ctx, BS_SKELETON, "SKELETON LOCAL RECOVERY SUCCEEDED",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS29"});

            const bool waitForLocalSyncDataCut =
                AppData(ctx)->FeatureFlags.GetEnableVDiskWaitForRecoveryLogCutOnLocalSyncDataReplay();
            const ui64 recoveredLocalSyncDataLsn = LocalRecovInfo->GetRecoveredLocalSyncDataLsn();
            StartupDataSyncBlockedUntilCutLsn =
                waitForLocalSyncDataCut && recoveredLocalSyncDataLsn ? recoveredLocalSyncDataLsn + 1 : 0;
            if (StartupDataSyncBlockedUntilCutLsn) {
                YDB_LOG_DEBUG_CTX(ctx, "Startup data sync will wait until replayed LocalSyncData is cut",
                    {"logPrefix", VCtx->VDiskLogPrefix},
                    {"recoveredLocalSyncDataLsn", recoveredLocalSyncDataLsn},
                    {"blockedUntilCutLsn", StartupDataSyncBlockedUntilCutLsn},
                    {"marker", "BSVS38"});
            }

            LocalRecoveryDoneEvent = std::move(ev);
            ContinueLocalRecovery(ctx);
        }

        void ContinueLocalRecovery(const TActorContext& ctx) {
            auto& ev = LocalRecoveryDoneEvent;
            auto& entry = ev->Get()->MetadataEntryPoint;
            const auto& info = PendingGenerationChange ? *PendingGenerationChange->Get()->NewInfo : *GInfo;
            const auto& flags = AppData(ctx)->FeatureFlags;
            if (Config->ShouldCheckGroupConfig(info, flags)) {
                const ui64 guid = Db->GetVDiskIncarnationGuid().Guid;
                auto current = MakeVDiskGroupConfig(info, guid);
                if (entry.HasGroupConfig()) {
                    const auto& stored = entry.GetGroupConfig();
                    const auto& before = stored.GetCurrentGroup();
                    if (stored.HasCurrentGroup() && before.GetGroupID() == current.GetCurrentGroup().GetGroupID()
                            && before.GetGroupGeneration() > info.GroupGeneration) {
                        // NodeWarden's cache can lag the disk. Keep the recovered data
                        // until a fresh configuration arrives, without starting I/O.
                        YDB_LOG_INFO_CTX_COMP(ctx, BS_SKELETON, "Waiting for current group configuration",
                            {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                            {"storedGeneration", before.GetGroupGeneration()},
                            {"currentGeneration", info.GroupGeneration});
                        return;
                    }
                    if (!CanStartWithGroupConfig(stored, current)) {
                        YDB_LOG_ERROR_CTX_COMP(ctx, BS_SKELETON, "Inconsistent VDisk group configuration, "
                            "increment group_generation when changing placement",
                            {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                            {"storedGroup", stored.GetCurrentGroup().GetGroupID()},
                            {"storedGeneration", stored.GetCurrentGroup().GetGroupGeneration()},
                            {"currentGeneration", info.GroupGeneration});
                        return SkeletonErrorState(ctx, TEvFrontRecoveryStatus::LocalRecoveryDone,
                            NKikimrWhiteboard::EVDiskState::LocalRecoveryError);
                    }
                }
                PersistGroupConfig = Config->ShouldPersistGroupConfig(info, flags);
                if (PersistGroupConfig) {
                    // On a fresh disk this binding is committed before the first
                    // GUID publication. An existing LocalFinal needs a matching
                    // binding on disk, even if it predates the first metadata sync.
                    const auto& data = ev->Get()->SyncerData;
                    if (entry.HasGroupConfig() || info.GroupGeneration != 1 || !data
                            || data->LocalSyncerState.State != NKikimrBlobStorage::TLocalGuidInfo::Empty) {
                        PrepareMetadataSync(entry.GetGroupConfig(), current);
                    }
                    HasUnreadableBlobs = ev->Get()->ScrubEntrypoint.UnreadableBlobsSize() != 0;
                    GroupConfig = std::move(current);
                    *entry.MutableGroupConfig() = GroupConfig;
                }
            }

            const bool writeMetadata = !Config->BaseInfo.ReadOnly && (PersistGroupConfig || ev->Get()->HasMetadata
                || AppData(ctx)->FeatureFlags.GetEnableTinyDisks() || LeaderElectionEnabled);
            if (LeaderElectionEnabled && ev->Get()->MetadataEntryPoint.HasElection()) {
                RecoveredElection = ev->Get()->MetadataEntryPoint.GetElection();
            }

            // run logger forwarder
            auto logWriter = CreateRecoveryLogWriter(PDiskCtx->PDiskId, Db->SkeletonID,
                    PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound, Db->LsnMngr->GetStartLsn(),
                    VCtx->VDiskCounters);
            Db->LoggerID.Set(ctx.Register(logWriter));
            ActiveActors.Insert(Db->LoggerID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever

            // run out of disk space tracker
            Db->DskSpaceTrackerID.Set(ctx.Register(CreateDskSpaceTracker(VCtx, PDiskCtx,
                Config->DskTrackerInterval)));
            ActiveActors.Insert(Db->DskSpaceTrackerID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever

            if (VCtx->CostTracker) {
                const bool publishResourceValues = !Config->BaseInfo.DonorMode;
                const TActorId publisher = Register(CreateDiskResourcePublisher(VCtx, Config->StatsUpdateInterval, publishResourceValues),
                    TMailboxType::HTSwap, AppData()->BatchPoolId);
                ActiveActors.Insert(publisher, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }

            // run LogCutter in the same mailbox
            TLogCutterCtx logCutterCtx = {VCtx, PDiskCtx, Db->LsnMngr, Config,
                    (TActorId)(Db->LoggerID), writeMetadata, ctx.SelfID};
            Db->LogCutterID.Set(ctx.RegisterWithSameMailbox(CreateRecoveryLogCutter(std::move(logCutterCtx))));
            ActiveActors.Insert(Db->LogCutterID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever

            // run metadata actor
            auto logCtx = MakeIntrusive<TVDiskLogContext>(VCtx, Db->LsnMngr, PDiskCtx,
                    (TActorId)(Db->LoggerID), (TActorId)(Db->LogCutterID), writeMetadata);
            auto metadataActor = CreateMetadataActor(logCtx, std::move(ev->Get()->MetadataEntryPoint));
            MetadataActorId = ctx.Register(metadataActor);
            ActiveActors.Insert(MetadataActorId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever

            // run chunk keeper actor
            IActor* chunkKeeperActor = CreateChunkKeeperActor(TChunkKeeperCtx{logCtx, Db->SkeletonID},
                    std::move(ev->Get()->ChunkKeeperData), Config->EnableChunkKeeper, Config->BaseInfo.ReadOnly);
            Db->ChunkKeeperActorID.Set(ctx.Register(chunkKeeperActor));
            ActiveActors.Insert(Db->ChunkKeeperActorID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever

            // A generation received while waiting is applied only after this commit.
            ctx.Send(MetadataActorId, NActors::NewEvent<TEvCommitVDiskMetadata>(), 0,
                PendingGenerationChange ? info.GroupGeneration : 0);
        }

        // Cookie 0 is the startup commit without a pending generation. A group generation is a ui32.
        static constexpr ui64 MetadataReadyCookie = ui64{1} << 32;

        void CommitGroupConfig(ui64 cookie, const TActorContext& ctx) {
            auto msg = NActors::MakeEventUnique<TEvCommitVDiskMetadata>();
            msg->GroupConfig = GroupConfig;
            ctx.Send(MetadataActorId, msg.release(), 0, cookie);
        }

        void HandleMetadata(TEvCommitVDiskMetadataDone::TPtr& done, const TActorContext& ctx) {
            Y_VERIFY_S(done->Sender == MetadataActorId && done->Get()->Status == NKikimrProto::OK,
                VCtx->VDiskLogPrefix);
            if (done->Cookie & MetadataReadyCookie) {
                // MetadataActor commits in FIFO order. A newer configuration may
                // already be queued, in which case leave soft barriers suspended.
                if (ui32(done->Cookie) == SelfVDiskId.GroupGeneration && !PendingGenerationChange
                        && GenerationSync && GenerationSync->CommitPending) {
                    MarkMetadataReady();
                    TryFinishGenerationSync(ctx);
                }
                return;
            }
            if (PendingGenerationChange) {
                if (done->Cookie != PendingGenerationChange->Get()->NewInfo->GroupGeneration) {
                    return;
                }
                auto change = std::move(PendingGenerationChange);
                ApplyGenerationChange(change, ctx);
            }
            if (CurrentStateFunc() != &TThis::StateLocalRecovery) {
                return;
            }
            auto& ev = LocalRecoveryDoneEvent;
            ApplyHugeBlobSize(ctx);
            Y_VERIFY_S(MinHugeBlobInBytes, VCtx->VDiskLogPrefix);

            if (LeaderElectionEnabled) {
                NKikimrBlobStorage::TVDiskOperatingState operatingState;
                operatingState.SetStatus(CurrentVDiskStatus);
                google::protobuf::Any state;
                state.PackFrom(operatingState);
                LeaderParticipantId = ctx.Register(CreateVDiskLeaderElectionParticipant(GInfo, SelfVDiskId,
                    std::exchange(RecoveredElection, std::nullopt), SelfId(), MetadataActorId, LeaderStateSeq,
                    std::move(state)));
                ActiveActors.Insert(LeaderParticipantId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            }

            // notify skeketon front about recovery status
            auto msg = NActors::MakeEventUnique<TEvFrontRecoveryStatus>(TEvFrontRecoveryStatus::LocalRecoveryDone,
                                                            NKikimrProto::OK,
                                                            PDiskCtx->Dsk,
                                                            MinHugeBlobInBytes,
                                                            Db->GetVDiskIncarnationGuid());
            msg->LeaderElectionStarted = bool(LeaderParticipantId);
            ctx.Send(*SkeletonFrontIDPtr, msg.release());

            // run HugeBlobKeeper
            TString localRecovInfoStr = Db->LocalRecoveryInfo ? Db->LocalRecoveryInfo->ToString() : TString("{}");
            auto hugeKeeperCtx = std::make_shared<THugeKeeperCtx>(VCtx, PDiskCtx, Db->LsnMngr,
                    ctx.SelfID, (TActorId)(Db->LoggerID), (TActorId)(Db->LogCutterID),
                    localRecovInfoStr, Config->BaseInfo.ReadOnly);
            hugeKeeperCtx->HugeBlobCtx = HugeBlobCtx;
            auto hugeKeeper = CreateHullHugeBlobKeeper(hugeKeeperCtx, ev->Get()->RepairedHuge);
            Db->HugeKeeperID.Set(ctx.Register(hugeKeeper));
            ActiveActors.Insert(Db->HugeKeeperID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever

            // run SyncLogActor
            std::unique_ptr<NSyncLog::TSyncLogRepaired> repairedSyncLog = std::move(ev->Get()->RepairedSyncLog);
            Y_VERIFY_S(SelfVDiskId == GInfo->GetVDiskId(VCtx->ShortSelfVDisk), VCtx->VDiskLogPrefix);
            auto slCtx = MakeIntrusive<NSyncLog::TSyncLogCtx>(
                    VCtx,
                    Db->LsnMngr,
                    PDiskCtx,
                    Db->LoggerID,
                    Db->LogCutterID,
                    Db->SkeletonID,
                    Db->ChunkKeeperActorID,
                    Config->SyncLogMaxDiskAmount,
                    Config->SyncLogMaxEntryPointSize,
                    Config->SyncLogMaxMemAmount,
                    Config->MaxResponseSize,
                    Db->SyncLogFirstLsnToKeep,
                    Config->BaseInfo.ReadOnly,
                    Config->EnablePhantomFlagStorage,
                    Config->EnablePersistentPhantomFlagStorage,
                    Config->PhantomFlagStorageLimit,
                    Config->VolatilePhantomFlagStorageBlobSizeLimit,
                    PersistGroupConfig);
            GenerationStartLsn = Db->LsnMngr->GetLastAllocatedLsnForSyncLog();
            Db->SyncLogID.Set(ctx.Register(CreateSyncLogActor(slCtx, GInfo, SelfVDiskId, GenerationStartLsn,
                std::move(repairedSyncLog))));
            ActiveActors.Insert(Db->SyncLogID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever

            // create HullLogCtx
            HullLogCtx = std::make_shared<THullLogCtx>(VCtx, PDiskCtx, Db->SkeletonID, Db->SyncLogID,
                Db->HugeKeeperID);

            // create Hull
            Hull = std::make_shared<THull>(Db->LsnMngr, PDiskCtx, HugeBlobCtx, MinHugeBlobInBytes,
                Db->SkeletonID, Config->BalancingEnableDelete, std::move(*ev->Get()->Uncond),
                TActivationContext::ActorSystem(), Config->BarrierValidation, Db->HugeKeeperID);
            // Managed disks install the new barrier quorum when metadata is ready.
            if (!HullCtx->WaitForMetadataOnStartup) {
                Hull->UpdateBarrierGroupInfo(GInfo);
            }
            ActiveActors.Insert(Hull->RunHullServices(Config, HullLogCtx, Db->SyncLogFirstLsnToKeep,
                Db->LoggerID, Db->LogCutterID, ctx), ctx, NKikimrServices::BLOBSTORAGE);

            // create VDiskCompactionState
            VDiskCompactionState = std::make_unique<TVDiskCompactionState>(
                VCtx->VDiskLogPrefix,
                Hull->GetHullDs()->LogoBlobs->LIActor,
                Hull->GetHullDs()->Blocks->LIActor,
                Hull->GetHullDs()->Barriers->LIActor);

            // initialize Out Of Space Logic
            OutOfSpaceLogic = std::make_shared<TOutOfSpaceLogic>(VCtx, Hull);

            // initialize QueryCtx
            QueryCtx = std::make_shared<TQueryCtx>(HullCtx, PDiskCtx, SelfId());

            // create overload handler
            auto vMovedPatch = [this] (const TActorContext &ctx, TEvBlobStorage::TEvVMovedPatch::TPtr ev) {
                this->PrivateHandle(ev, ctx);
            };
            auto vPatchStart = [this] (const TActorContext &ctx, TEvBlobStorage::TEvVPatchStart::TPtr ev) {
                this->PrivateHandle(ev, ctx);
            };
            auto vput = [this] (const TActorContext &ctx, TEvBlobStorage::TEvVPut::TPtr ev) {
                this->PrivateHandle(ev, ctx);
            };
            auto vMultiPutHandler = [this] (const TActorContext &ctx, TEvBlobStorage::TEvVMultiPut::TPtr ev) {
                this->PrivateHandle(ev, ctx);
            };
            NMonGroup::TSkeletonOverloadGroup overloadMonGroup(VCtx->VDiskCounters, "subsystem", "emergency");
            OverloadHandler = std::make_unique<TOverloadHandler>(Config, VCtx, PDiskCtx, Hull,
                std::move(overloadMonGroup), std::move(vMovedPatch), std::move(vPatchStart), std::move(vput),
                std::move(vMultiPutHandler));
            ScheduleWakeupEmergencyPutQueue(ctx);

            if (HullCtx->FreshChunkReservation) {
                FreshGate = std::make_unique<TFreshAdmissionGate>(VCtx, PDiskCtx, Hull,
                    [this](std::unique_ptr<IEventHandle> ev, const TActorContext& ctx) {
                        RedispatchFreshParked(std::move(ev), ctx);
                    });
            }

            // actualize weights before we start
            OverloadHandler->ActualizeWeights(ctx, AllEHullDbTypes, true);

            // run Anubis
            if (Config->RunAnubis && !Config->BaseInfo.DonorMode) {
                auto anubisCtx = std::make_shared<TAnubisCtx>(HullCtx, ctx.SelfID,
                    Config->ReplInterconnectChannel, Config->AnubisOsirisMaxInFly, Config->AnubisTimeout);
                Db->AnubisRunnerID.Set(ctx.Register(CreateAnubisRunner(anubisCtx, GInfo)));
            }

            if (Config->RunDefrag && AppData()->FeatureFlags.GetAllowVDiskDefrag()) {
                StartDefrag(ctx);
            }

            // create scrubber actor
            if (Config->RunScrubber) {
                StartScrubberActor(ctx, std::move(ev->Get()->ScrubEntrypoint), ev->Get()->ScrubEntrypointLsn);
            }

            if (Config->EnableFreshSyncDataThrottling) {
                ProcessLocalSyncDataQueueWakeupScheduled = true;
                ctx.Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvProcessLocalSyncDataQueueWakeup>());
            }

            // create syncer actor
            if (Config->RunSyncer && !Config->BaseInfo.DonorMode) {
                // switch to syncronization step
                Become(&TThis::StateSyncGuidRecovery);
                VDiskMonGroup.VDiskState(NKikimrWhiteboard::EVDiskState::SyncGuidRecovery);
                // create syncer context
                auto sc = MakeIntrusive<TSyncerContext>(VCtx,
                    Db->LsnMngr,
                    PDiskCtx,
                    ctx.SelfID,
                    Db->AnubisRunnerID,
                    Db->LoggerID,
                    Db->LogCutterID,
                    Db->SyncLogID,
                    Hull->GetHullDs()->LogoBlobs,
                    Hull->GetHullDs()->Blocks,
                    Hull->GetHullDs()->Barriers,
                    Config,
                    StartupDataSyncBlockedUntilCutLsn);
                if (HullCtx->WaitForMetadataOnStartup && !Config->BaseInfo.ReadOnly) {
                    auto& data = *ev->Get()->SyncerData;
                    if (PersistGroupConfig && CanConfirmLocalFinal(GroupConfig, SelfVDiskId.FailRealm)) {
                        data.ConfirmLocalFinalGeneration = SelfVDiskId.GroupGeneration;
                    }
                    GenerationSync = TGenerationSync{
                        .Peers = &GInfo->GetTopology(),
                        .Snapshots = &GInfo->GetTopology(),
                        .RequireMetadataSnapshot = PersistGroupConfig && NeedsMetadataSnapshot(GroupConfig),
                    };
                    data.StartFullSync = RequestMetadataSnapshots();
                }
                // syncer performs sync recovery
                Db->SyncerID.Set(ctx.Register(CreateSyncerActor(sc, GInfo, ev->Get()->SyncerData)));
                ActiveActors.Insert(Db->SyncerID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever
            } else {
                // continue without sync
                SkeletonIsUpAndRunning(ctx);
            }

            // Deliver CutLog that we may receive if not initialized
            DeliverDelayedCutLogIfAny(ctx);
        }

        void StartReplActor(const TActorContext& ctx) {
            std::shared_ptr<TReplCtx> replCtx = std::make_shared<TReplCtx>(VCtx, HullCtx, PDiskCtx, HugeBlobCtx, MinHugeBlobInBytes, Hull->GetHullDs(),
                GInfo, SelfId(), Config, PDiskWriteBytes, Config->ReplPausedAtStart);
            Db->ReplID.Set(ctx.Register(CreateReplActor(replCtx)));
            ActiveActors.Insert(Db->ReplID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE); // keep forever
            if (CommenceRepl) {
                TActivationContext::Send(IEventHandle::New(TEvBlobStorage::EvCommenceRepl, 0, Db->ReplID, SelfId(),
                    nullptr, 0));
            }
        }

        void Handle(TEvSyncGuidRecoveryDone::TPtr &ev, const TActorContext &ctx) {
            if (ev->Get()->Status == NKikimrProto::OK) {
                YDB_LOG_INFO_CTX_COMP(ctx, BS_SKELETON, "SKELETON SYNC GUID RECOVERY SUCCEEDED",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"marker", "BSVS31"});
                DbBirthLsn = ev->Get()->DbBirthLsn;
                Db->LsnMngr->AdvanceSyncLogRecoveryBase(*DbBirthLsn);
                // An intact disk may have restarted before the previous Skeleton completed its Osiris pass.
                const bool waitForSync = ev->Get()->IntactRestart && GenerationSync
                    && !GInfo->IsFailRealmExcluded(SelfVDiskId.FailRealm);
                if (waitForSync) {
                    GenerationSync->RepeatOsiris = true;
                }
                SkeletonIsUpAndRunning(ctx, Config->RunRepl);
                if (!waitForSync && Config->RunRepl) {
                    StartReplActor(ctx);
                }
                TryFinishGenerationSync(ctx);
            } else {
                YDB_LOG_INFO_CTX_COMP(ctx, BS_SKELETON, "SKELETON SYNC GUID RECOVERY FAILED",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"marker", "BSVS32"});
                auto phase = TEvFrontRecoveryStatus::SyncGuidRecoveryDone;
                auto state = NKikimrWhiteboard::EVDiskState::SyncGuidRecoveryError;
                SkeletonErrorState(ctx, phase, state);
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // MONITORING SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Handle(NMon::TEvHttpInfo::TPtr &ev, const TActorContext &ctx) {
            switch (auto subrequest = ev->Get()->SubRequestId) {
                case 0: {
                    // calculate id for the actor who'll tell us about local recovery
                    TActorId locRecovActor = LocalDbRecoveryID ? LocalDbRecoveryID : ctx.SelfID;
                    auto aid = ctx.Register(CreateSkeletonMonRequestHandler(Db, ev, ctx.SelfID, locRecovActor));
                    ActiveActors.Insert(aid, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
                    break;
                }
                case TDbMon::SkeletonStateId: {
                    TStringStream str;
                    RenderState(str, ctx);
                    ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), TDbMon::SkeletonStateId));
                    break;
                }
                case TDbMon::HullInfoId: {
                    TStringStream str;
                    if (Hull) {
                        Hull->OutputHtmlForDb(str);
                    }
                    ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), TDbMon::HullInfoId));
                    break;
                }
                case TDbMon::LocalRecovInfoId: {
                    TStringStream str;
                    if (LocalRecovInfo)
                        LocalRecovInfo->OutputHtml(str);
                    ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), TDbMon::LocalRecovInfoId));
                    break;
                }
                case TDbMon::DelayedCompactionDeleterId: {
                    TStringStream str;
                    if (Hull) {
                        Hull->OutputHtmlForHugeBlobDeleter(str);
                    }
                    ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), subrequest));
                    break;
                }
                case TDbMon::ScrubId:
                    if (ScrubId) {
                        ctx.Send(ev->Forward(ScrubId));
                    } else {
                        ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>("scrub actor is not started", subrequest));
                    }
                    break;
                case TDbMon::DbMainPageLogoBlobs:
                case TDbMon::DbMainPageBlocks:
                case TDbMon::DbMainPageBarriers: {
                    TStringStream str;
                    VDiskCompactionState->RenderHtml(str, TDbMon::ESubRequestID(subrequest));
                    ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>(str.Str(), subrequest));
                    break;
                }
                case TDbMon::Defrag:
                    if (DefragId) {
                        ctx.Send(ev->Forward(DefragId));
                    } else {
                        ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>("defrag actor is not started", subrequest));
                    }
                    break;
                case TDbMon::Shred:
                    if (ShredActorId) {
                        TActivationContext::Send(IEventHandle::Forward(ev, ShredActorId));
                    } else {
                        ctx.Send(ev->Sender, NActors::NewEvent<NMon::TEvHttpInfoRes>("shred actor is not started", subrequest));
                    }
                    break;
                default:
                    break;
            }
        }

        void Handle(TEvVDiskStatRequest::TPtr &ev, const TActorContext &ctx) {
            auto res = std::make_unique<TEvVDiskStatResponse>();
            if (Hull) {
                Hull->OutputProtoForDb(res->Record.mutable_statistic());
            }
            ctx.Send(ev->Sender, res.release());
        }

        void RenderState(IOutputStream &str, const TActorContext &ctx) {
            constexpr ui32 threshold = 10000u;
            std::pair<ui32, ui32> actorQueues = ctx.CountMailboxEvents(threshold);

            HTML(str) {
                DIV_CLASS("panel panel-info") {
                    DIV_CLASS("panel-heading") {
                        str << "Skeleton";
                    }
                    DIV_CLASS("panel-body") {
                        if (OverloadHandler) {
                            OverloadHandler->RenderHtml(str);
                        }

                        TABLE_CLASS ("table table-condensed") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() {str << "Queues";}
                                    TABLEH() {str << "Size";}
                                }
                            }
                            TABLEBODY() {
                                TABLER() {
                                    TABLED() {str << "ActorQueue";}
                                    TABLED() {
                                        if (actorQueues.first >= threshold)
                                            str << "More than " << threshold;
                                        else
                                            str << actorQueues.first;
                                    }
                                }
                                TABLER() {
                                    TABLED() {str << "MailboxQueue";}
                                    TABLED() {
                                        if (actorQueues.second >= threshold)
                                            str << "More than " << threshold;
                                        else
                                            str << actorQueues.second;
                                    }
                                }
                                TABLER() {
                                    TABLED() {str << "ElapsedTicksAsSeconds";}
                                    TABLED() {str << GetElapsedTicksAsSeconds();}
                                }
                                TABLER() {
                                    TABLED() {str << "HandledEvents";}
                                    TABLED() {str << GetHandledEvents();}
                                }
                            }
                        }

                        TABLE_CLASS("table table-condensed") {
                            TABLEHEAD() {
                                TABLER() {
                                    TABLEH() {str << "Setting";}
                                    TABLEH() {str << "Value";}
                                }
                            }
                            TABLEBODY() {
                                TABLER() {
                                    TABLED() {str << "SelfVDiskID";}
                                    TABLED() {str << SelfVDiskId.ToString();}
                                }
                                TABLER() {
                                    TABLED() {str << "StoragePoolName";}
                                    TABLED() {str << Config->BaseInfo.StoragePoolName;}
                                }
                                TABLER() {
                                    TABLED() {str << "Erasure";}
                                    TABLED() {str << Db->GType.GetErasure();}
                                }
                                TABLER() {
                                    TABLED() {str << "OrderNum/TotalVDisks";}
                                    TABLED() {
                                        if (HullCtx && HullCtx->IngressCache) {
                                            str << ui32(HullCtx->IngressCache->VDiskOrderNum) << "/"
                                                << ui32(HullCtx->IngressCache->TotalVDisks);
                                        } else {
                                            str << "Unknown/Unknown";
                                        }
                                    }
                                }
                                TABLER() {
                                    TABLED() {str << "VDiskKind";}
                                    TABLED() {str << Config->BaseInfo.Kind;}
                                }
                                TABLER() {
                                    TABLED() {str << "PDiskId";}
                                    TABLED() {str << Config->BaseInfo.PDiskId;}
                                }
                                TABLER() {
                                    TABLED() {str << "GroupSizeInUnits";}
                                    TABLED() {str << Config->GroupSizeInUnits;}
                                }
                                TABLER() {
                                    TABLED() {str << "BlobStorage GroupId (decimal)";}
                                    TABLED() {str << GInfo->GroupID;}
                                }
                                TABLER() {
                                    TABLED() {str << "VDiskIncarnationGuid";}
                                    TABLED() {str << Db->GetVDiskIncarnationGuid(true);}
                                }
                                TABLER() {
                                    TABLED() {str << "SyncLogMaxDiskAmount";}
                                    TABLED() {str << Config->SyncLogMaxDiskAmount;}
                                }
                                TABLER() {
                                    TABLED() {str << "SyncLogMaxMemAmount";}
                                    TABLED() {str << Config->SyncLogMaxMemAmount;}
                                }

                                if (PDiskCtx && PDiskCtx->Dsk) {
                                    NPDisk::EDeviceType trueMedia = PDiskCtx->Dsk->TrueMediaType;
                                    TABLER() {
                                        TABLED() {str << "TrueMediaType";}
                                        TABLED() {str << NPDisk::DeviceTypeStr(trueMedia, true); }
                                    }
                                    TABLER() {
                                        TABLED() {str << "BurstThresholdNs";}
                                        TABLED() {str << (i64)Config->CostMetricsParametersByMedia[trueMedia].BurstThresholdNs;}
                                    }
                                    TABLER() {
                                        TABLED() {str << "DiskTimeAvailableScale";}
                                        TABLED() {str << 0.001 * Config->CostMetricsParametersByMedia[trueMedia].DiskTimeAvailableScale;}
                                    }
                                }
                            }
                        }

                        if (PDiskCtx && PDiskCtx->Dsk)
                            PDiskCtx->Dsk->OutputHtml(str);

                        if (OutOfSpaceLogic) {
                            str << "<br/>";
                            COLLAPSED_BUTTON_CONTENT("outofspacedetails", "Out of Space Logic Details") {
                                OutOfSpaceLogic->RenderHtml(str);
                            }
                        }
                        if (FreshGate) {
                            FreshGate->RenderHtml(str);
                        }
                    }
                }
            }

        }

        ////////////////////////////////////////////////////////////////////////
        // CUT LOG FORWARDER SECTOR
        ////////////////////////////////////////////////////////////////////////
        void Handle(NPDisk::TEvCutLog::TPtr &ev, const TActorContext &ctx) {
            if (Config->BaseInfo.ReadOnly) {
                return;
            }
            std::unique_ptr<NPDisk::TEvCutLog> msg(ev->Release().Release());

            if (LocalDbInitialized) {
                Y_VERIFY_DEBUG_S(msg->Owner == PDiskCtx->Dsk->Owner, VCtx->VDiskLogPrefix);
                Y_VERIFY_S(!CutLogDelayedMsg, VCtx->VDiskLogPrefix);
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_LOGCUTTER, "Handle",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"msg", msg->ToString()},
                    {"actorid", ctx.SelfID},
                    {"marker", "BSVS33"});
                SpreadCutLog(std::move(msg), ctx);
            } else {
                YDB_LOG_DEBUG_CTX_COMP(ctx, BS_LOGCUTTER, "Handle DELAYED",
                    {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                    {"msg", msg->ToString()},
                    {"actorid", ctx.SelfID},
                    {"marker", "BSVS34"});
                CutLogDelayedMsg = std::move(msg);
            }
        }

        void Handle(TEvRecoveryLogCutDone::TPtr &ev, const TActorContext &ctx) {
            if (Db->SyncerID) {
                ctx.Send(ev->Forward(Db->SyncerID));
            }
        }

        void SpreadCutLog(std::unique_ptr<NPDisk::TEvCutLog> msg, const TActorContext &ctx) {
            Y_VERIFY_DEBUG_S(msg->Owner == PDiskCtx->Dsk->Owner, VCtx->VDiskLogPrefix);

            ui32 counter = 0;
            // setup FreeUpToLsn for Hull Database
            if (Hull) {
                Hull->CutRecoveryLog(ctx, std::unique_ptr<NPDisk::TEvCutLog>(msg->Clone()));
                ++counter;
            }
            // setup FreeUpToLsn for Syncer
            if (Db->SyncerID) {
                ctx.Send(Db->SyncerID, msg->Clone());
                ++counter;
            }
            // setup FreeUpToLsn for SyncLog
            if (Db->SyncLogID) {
                ctx.Send(Db->SyncLogID, msg->Clone());
                ++counter;
            }
            if (Db->HugeKeeperID) {
                ctx.Send(Db->HugeKeeperID, msg->Clone());
                ++counter;
            }
            if (Db->LogCutterID) {
                ctx.Send(Db->LogCutterID, msg->Clone());
                ++counter;
            }
            if (ScrubId) {
                ctx.Send(ScrubId, msg->Clone());
                ++counter;
            }
            if (MetadataActorId) {
                ctx.Send(MetadataActorId, msg->Clone());
                ++counter;
            }
            if (Db->ChunkKeeperActorID) {
                ctx.Send(Db->ChunkKeeperActorID, msg->Clone());
                ++counter;
            }

            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_LOGCUTTER, "SpreadCutLog: Handle DELAYED;",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"msg", msg->ToString()},
                {"counter", counter},
                {"actorid", ctx.SelfID},
                {"marker", "BSVS35"});
        }

        // NOTE: We can get NPDisk::TEvCutLog when local recovery is not finished.
        // We save this message in CutLogDelayedMsg and deliver it later after
        // completion local recovery
        void DeliverDelayedCutLogIfAny(const TActorContext &ctx) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, BS_LOGCUTTER, "DeliverDelayedCutLogIfAny",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"hasMsg", (CutLogDelayedMsg ? "true" : "false")},
                {"actorid", ctx.SelfID},
                {"marker", "BSVS36"});

            LocalDbInitialized = true;
            if (CutLogDelayedMsg) {
                Y_VERIFY_DEBUG_S(CutLogDelayedMsg->Owner == PDiskCtx->Dsk->Owner, VCtx->VDiskLogPrefix);
                SpreadCutLog(std::exchange(CutLogDelayedMsg, nullptr), ctx);
                Y_VERIFY_S(!CutLogDelayedMsg, VCtx->VDiskLogPrefix);
            }
        }

        ////////////////////////////////////////////////////////////////////////
        // OTHER MESSAGES SECTOR
        ////////////////////////////////////////////////////////////////////////
        static std::optional<EMirror3dcLayout> GetDurabilityLayout(const TBlobStorageGroupInfo& info) {
            if (info.Type.GetErasure() != TBlobStorageGroupType::ErasureMirror3dc) {
                return std::nullopt;
            }
            std::optional<TMirror3dcGroupLayouts> layouts = GetMirror3dcGroupLayouts(info.GetMirror3dcState().State);
            return layouts ? std::optional(layouts->Durability) : std::nullopt;
        }

        void ApplyGroupSizeInUnits(const TActorContext& ctx) {
            if (PDiskCtx && Config->GroupSizeInUnits != GInfo->GroupSizeInUnits) {
                Config->GroupSizeInUnits = GInfo->GroupSizeInUnits;
                UpdateWhiteboard(ctx);

                Y_VERIFY(PDiskCtx->Dsk);
                ctx.Send(PDiskCtx->PDiskId,
                    NActors::NewEvent<NPDisk::TEvYardResize>(
                        PDiskCtx->Dsk->Owner,
                        PDiskCtx->Dsk->OwnerRound,
                        Config->GroupSizeInUnits));
            }
        }

        void Handle(TEvVGenerationChange::TPtr &ev, const TActorContext &ctx) {
            if (LocalRecoveryDoneEvent && !MetadataActorId && CurrentStateFunc() == &TThis::StateLocalRecovery) {
                const auto& stored = LocalRecoveryDoneEvent->Get()->MetadataEntryPoint.GetGroupConfig();
                if (ev->Get()->NewInfo->GroupGeneration < stored.GetCurrentGroup().GetGroupGeneration()) {
                    return;
                }
                if (Config->BaseInfo.ReadOnly) {
                    ApplyGenerationChange(ev, ctx);
                } else {
                    PendingGenerationChange = std::move(ev);
                }
                return ContinueLocalRecovery(ctx);
            }
            if (PersistGroupConfig) {
                const auto& next = *ev->Get()->NewInfo;
                const ui32 latest = PendingGenerationChange
                    ? PendingGenerationChange->Get()->NewInfo->GroupGeneration : GInfo->GroupGeneration;
                if (next.GroupGeneration <= latest) {
                    return;
                }
                // Do not serve the new generation until its configuration has landed.
                auto config = MakeVDiskGroupConfig(next, Db->GetVDiskIncarnationGuid().Guid);
                PrepareMetadataSync(GroupConfig, config);
                GroupConfig = std::move(config);
                CommitGroupConfig(next.GroupGeneration, ctx);
                PendingGenerationChange = std::move(ev);
                return;
            }
            ApplyGenerationChange(ev, ctx);
        }

        void ApplyGenerationChange(TEvVGenerationChange::TPtr &ev, const TActorContext &ctx) {
            auto *msg = ev->Get();

            if (Config->BaseInfo.DonorMode && msg->NewVDiskId == SelfVDiskId &&
                    msg->NewInfo->GroupGeneration == GInfo->GroupGeneration) {
                GInfo = msg->NewInfo;
                ApplyGroupSizeInUnits(ctx);
                return;
            }

            if (msg->NewInfo->GroupGeneration > GInfo->GroupGeneration) {
                const std::optional<EMirror3dcLayout> previousDurability = GetDurabilityLayout(*GInfo);
                const std::optional<EMirror3dcLayout> nextDurability = GetDurabilityLayout(*msg->NewInfo);
                if (Hull && HullCtx->WaitForMetadataOnStartup && !Config->BaseInfo.ReadOnly && !Config->BaseInfo.DonorMode) {
                    Hull->GetHullDs()->Barriers->SuspendSoftBarriers();
                    GenerationSync = TGenerationSync{
                        .Peers = &msg->NewInfo->GetTopology(),
                        .Snapshots = &msg->NewInfo->GetTopology(),
                        .RepeatOsiris = previousDurability != nextDurability || RepeatOsirisId
                            || (GenerationSync && GenerationSync->RepeatOsiris),
                        .RequireMetadataSnapshot = PersistGroupConfig && NeedsMetadataSnapshot(GroupConfig),
                    };
                }
                GenerationStartLsn = Db->LsnMngr ? Db->LsnMngr->GetLastAllocatedLsnForSyncLog() : 0;
            }

            // Save locally
            GInfo = msg->NewInfo;
            VCtx->GetOutOfSpaceState().UpdateGroup(*GInfo);
            if (Hull) {
                if (!HullCtx->WaitForMetadataOnStartup) {
                    Hull->UpdateBarrierGroupInfo(GInfo);
                }
                ApplyHugeBlobSize(ctx);
            }
            LeaderState.AdvanceGeneration(msg->NewVDiskId);
            SelfVDiskId = msg->NewVDiskId;
            UpdateLeaderCounters();
            if (LeaderParticipantId) {
                ctx.Send(LeaderParticipantId, ev->Get()->Clone());
            }

            ApplyGroupSizeInUnits(ctx);

            // In-flight patches keep their queues alive until the last reference is released.
            VPatchCtx = nullptr;

            // send command to Synclog
            if (Db->SyncLogID) {
                ctx.Send(Db->SyncLogID, new TEvVGenerationChange(SelfVDiskId, GInfo, GenerationStartLsn));
            }
            // send command to Syncer
            auto* syncerUpdate = msg->Clone();
            syncerUpdate->StartFullSync = RequestMetadataSnapshots();
            syncerUpdate->ConfirmLocalFinalGeneration.reset();
            if (PersistGroupConfig && CanConfirmLocalFinal(GroupConfig, SelfVDiskId.FailRealm)) {
                syncerUpdate->ConfirmLocalFinalGeneration = SelfVDiskId.GroupGeneration;
            }
            ctx.Send(Db->SyncerID, syncerUpdate);
            // send command to Repl
            if (Db->ReplID) {
                ctx.Send(Db->ReplID, ev->Get()->Clone());
            }
            // send command to AnubisRunner
            ctx.Send(Db->AnubisRunnerID, ev->Get()->Clone());
            // send command to scrub actor
            ctx.Send(ScrubId, ev->Get()->Clone());
            // send command to defrag actor
            if (DefragId) {
                ctx.Send(DefragId, ev->Get()->Clone());
            }
            if (BalancingId) {
                ctx.Send(BalancingId, ev->Get()->Clone());
            }
            if (Db->SyncFullHandlerID) {
                ctx.Send(Db->SyncFullHandlerID, ev->Get()->Clone());
            }

            if (GenerationSync && CurrentStateFunc() == &TThis::StateNormal) {
                UpdateReplState();
            }
            TryFinishGenerationSync(ctx);
            if (ev->Cookie && ev->Sender == *SkeletonFrontIDPtr) {
                ctx.Send(ev->Sender, NActors::NewEvent<TEvVGenerationChangeResult>(), 0, ev->Cookie);
            }

            // FIXME: reconfigure handoff
        }

        void HandleReplDone(STFUNC_SIG) {
            if (ev->Sender != Db->ReplID || RepeatOsirisId) {
                return;
            }
            switch (static_cast<EReplDone>(ev->Cookie)) {
                case EReplDone::Finished:
                    ReplDone = true;
                    DurabilityReplDone = true;
                    ReplOnlyPhantomsRemain = false;
                    break;

                case EReplDone::OnlyPhantomsRemain: // semi-finished replication, only phantom blobs
                    ReplOnlyPhantomsRemain = true;
                    break;

                case EReplDone::NonPhantomsRemain:
                    ReplOnlyPhantomsRemain = false;
                    break;
            }
            TryFinishGenerationSync(TActivationContext::AsActorContext());
            UpdateReplState();
        }

        void Ignore(const TActorContext&)
        {}

        void UpdateVDiskStatus(NKikimrBlobStorage::EVDiskStatus status) {
            if (CurrentVDiskStatus != status) {
                CurrentVDiskStatus = status;
                if (LeaderParticipantId) {
                    NKikimrBlobStorage::TVDiskOperatingState operatingState;
                    operatingState.SetStatus(status);
                    google::protobuf::Any state;
                    state.PackFrom(operatingState);
                    Send(LeaderParticipantId, NActors::NewEvent<TEvVDiskLeaderUpdateState>(++LeaderStateSeq, std::move(state)));
                }
            }
            const auto& base = Db->Config->BaseInfo;
            // unreadable blobs found by scrubbing are not phantoms, so they also keep the disk replicating
            const bool onlyPhantomsRemain = status == NKikimrBlobStorage::REPLICATING && ReplOnlyPhantomsRemain &&
                !HasUnreadableBlobs;
            Send(NodeWardenServiceId, NActors::NewEvent<TEvStatusUpdate>(SelfId().NodeId(), base.PDiskId, base.VDiskSlotId, status,
                onlyPhantomsRemain));
            // Skeleton Front reports the same state to Whiteboard
            Send(*SkeletonFrontIDPtr, NActors::NewEvent<TEvStatusUpdate>(SelfId().NodeId(), base.PDiskId, base.VDiskSlotId, status,
                onlyPhantomsRemain));
        }

        ////////////////////////////////////////////////////////////////////////
        // STATES SECTOR
        ////////////////////////////////////////////////////////////////////////
        friend class TActorBootstrapped<TSkeleton>;

        void Bootstrap(const TActorContext &ctx) {
            VCtx->GetOutOfSpaceState().UpdateGroup(*GInfo);
            ctx.Mailbox.EnableStats();
            if (AppData(ctx)->FeatureFlags.GetEnableVDiskLeaderElection() && !Config->BaseInfo.DonorMode) {
                LeaderElectionEnabled = !Config->BaseInfo.ReadOnly;
                auto leaderGroup = VCtx->VDiskCounters.Regular->GetSubgroup("subsystem", "leader");
                LeaderRole = leaderGroup->GetCounter("IsLeader", false);
                LeaderHasQuorum = leaderGroup->GetCounter("HasQuorum", false);
                LeaderTerm = leaderGroup->GetCounter("Term", false);
                LeaderConnectedPeers = leaderGroup->GetCounter("ConnectedPeers", false);
            }

            YDB_LOG_INFO_CTX_COMP(ctx, BS_SKELETON, "SKELETON START",
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"marker", "BSVS37"});
            Become(&TThis::StateLocalRecovery);
            Db->SkeletonID.Set(ctx.SelfID);
            if (GInfo->IsFailRealmExcluded(SelfVDiskId.FailRealm)) {
                // An excluded realm must answer requests, but must not start recovery or background work.
                SkeletonErrorState(ctx, TEvFrontRecoveryStatus::LocalRecoveryDone,
                    NKikimrWhiteboard::EVDiskState::LocalRecoveryError);
                UpdateWhiteboard(ctx);
                return;
            }
            // generation independent self VDisk Id
            auto genIndSelfVDiskId = SelfVDiskId;
            genIndSelfVDiskId.GroupGeneration = -1;
            LocalDbRecoveryID = ctx.Register(CreateDatabaseLocalRecoveryActor(VCtx, GInfo, Config, genIndSelfVDiskId, SelfId(),
                *SkeletonFrontIDPtr, Arena));
            ActiveActors.Insert(LocalDbRecoveryID, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            UpdateWhiteboard(ctx);
        }

        void Handle(TEvents::TEvGone::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ctx);
            if (ev->Sender == ShredActorId) {
                ShredActorId = {};
            }
            if (ev->Sender == VDiskSpaceReportManagerId) {
                VDiskSpaceReportManagerId = {};
            }
            if (ev->Sender == LogoBlobIndexStatActorId) {
                LogoBlobIndexStatActorId = {};
            }
            ActiveActors.Erase(ev->Sender);
        }

        void HandlePoison(TEvents::TEvPoisonPill::TPtr &ev, const TActorContext &ctx) {
            Y_UNUSED(ev);
            // assimilation requests go without QoS, so their clients don't learn of the VDisk going away from the
            // connection, and they must get replies
            for (auto& [lsn, request] : std::exchange(PendingAssimilations, {})) {
                ReplyError(NKikimrProto::ERROR, "VDisk is going away", request, ctx, TAppData::TimeProvider->Now());
            }
            ActiveActors.KillAndClear(ctx);
            Die(ctx);
        }

        void HandleCommenceRepl(const TActorContext& /*ctx*/) {
            CommenceRepl = true;
            if (Db->ReplID) {
                TActivationContext::Send(IEventHandle::New(TEvBlobStorage::EvCommenceRepl, 0, Db->ReplID, SelfId(), nullptr, 0));
            }
        }

        void PassAway() override {
            if (LeaderParticipantId) {
                VCtx->VDiskCounters.Regular->GetSubgroup("subsystem", "leader")->ResetCounters();
            }
            Send(NConsole::MakeConfigsDispatcherID(SelfId().NodeId()), NActors::NewEvent<NConsole::TEvConfigsDispatcher::TEvRemoveConfigSubscriptionRequest>(
                SelfId()
            ));
            TActor::PassAway();
        }

        void ForwardToScrubActor(STFUNC_SIG) {
            Forward(ev, ScrubId);
        }

        void ForwardToDefragActor(STFUNC_SIG) {
            Forward(ev, DefragId);
        }

        void Handle(TEvReportScrubStatus::TPtr ev, const TActorContext& ctx) {
            HasUnreadableBlobs = ev->Get()->HasUnreadableBlobs;
            UpdateReplState();
            ctx.Send(ev->Forward(*SkeletonFrontIDPtr));
        }

        bool IsDurabilityReplicated() const {
            return DurabilityReplDone && !PendingGenerationChange && !GenerationSync && !RepeatOsirisId && !HasUnreadableBlobs;
        }

        void UpdateReplState() {
            // Generation sync and repeated Osiris gate DC transitions, not ordinary I/O.
            const bool ready = ReplDone && !HasUnreadableBlobs;
            UpdateVDiskStatus(ready ? NKikimrBlobStorage::READY : NKikimrBlobStorage::REPLICATING);
        }

        void Handle(TEvRestoreCorruptedBlob::TPtr ev, const TActorContext& ctx) {
            ctx.Register(CreateRestoreCorruptedBlobActor(SelfId(), ev, GInfo, VCtx, PDiskCtx, Config));
        }

        void Handle(TEvBlobStorage::TEvCaptureVDiskLayout::TPtr ev, const TActorContext& ctx) {
            ctx.Register(new TCaptureVDiskLayoutActor(ev, Hull->GetSnapshot()));
        }

        void ForwardToLogoBlobsLevelIndexActor(STFUNC_SIG) {
            Forward(ev, Hull->GetHullDs()->LogoBlobs->LIActor);
        }

        void Handle(NPDisk::TEvChunkForgetResult::TPtr ev) {
            CHECK_PDISK_RESPONSE(VCtx, ev, TActivationContext::AsActorContext());
        }

        void Handle(NPDisk::TEvYardResizeResult::TPtr &ev, const TActorContext &ctx) {
            CHECK_PDISK_RESPONSE(VCtx, ev, ctx);
        }

        void Handle(TEvBlobStorage::TEvVTakeSnapshot::TPtr ev, const TActorContext& ctx) {
            const auto& record = ev->Get()->Record;
            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                SendVDiskResponse(ctx, ev->Sender, new TEvBlobStorage::TEvVTakeSnapshotResult(NKikimrProto::RACE,
                    "group generation race", SelfVDiskId), ev->Cookie, VCtx, {});
            } else {
                const auto [it, inserted] = Snapshots.try_emplace(record.GetSnapshotId());
                TSnapshotInfo& snapshot = it->second;
                const TMonotonic expirationTimestamp = ctx.Monotonic() + TDuration::Seconds(record.GetTimeToLiveSec());
                NKikimrProto::EReplyStatus status = NKikimrProto::OK;
                if (inserted) {
                    snapshot.SnapshotId = it->first;
                    snapshot.Snap.emplace(Hull->GetQuerySnapshot());
                    snapshot.ExpirationIt = SnapshotExpirationMap.emplace(expirationTimestamp, &snapshot);
                } else {
                    status = NKikimrProto::ALREADY;
                    auto nh = SnapshotExpirationMap.extract(snapshot.ExpirationIt);
                    nh.key() = expirationTimestamp;
                    snapshot.ExpirationIt = SnapshotExpirationMap.insert(std::move(nh));
                }
                RescheduleSnapshotExpirationCheck();
                SendVDiskResponse(ctx, ev->Sender, new TEvBlobStorage::TEvVTakeSnapshotResult(status,
                    {}, SelfVDiskId), ev->Cookie, VCtx, {});
            }
        }

        void Handle(TEvBlobStorage::TEvVReleaseSnapshot::TPtr ev, const TActorContext& ctx) {
            const auto& record = ev->Get()->Record;
            if (!SelfVDiskId.SameDisk(record.GetVDiskID())) {
                SendVDiskResponse(ctx, ev->Sender, new TEvBlobStorage::TEvVReleaseSnapshotResult(NKikimrProto::RACE,
                    "group generation race", SelfVDiskId), ev->Cookie, VCtx, {});
            } else if (const auto it = Snapshots.find(record.GetSnapshotId()); it != Snapshots.end()) {
                TSnapshotInfo& snapshot = it->second;
                SnapshotExpirationMap.erase(snapshot.ExpirationIt);
                Snapshots.erase(it);
                SendVDiskResponse(ctx, ev->Sender, new TEvBlobStorage::TEvVReleaseSnapshotResult(NKikimrProto::OK,
                    {}, SelfVDiskId), ev->Cookie, VCtx, {});
            } else {
                SendVDiskResponse(ctx, ev->Sender, new TEvBlobStorage::TEvVReleaseSnapshotResult(NKikimrProto::NODATA,
                    {}, SelfVDiskId), ev->Cookie, VCtx, {});
            }
        }

        void RescheduleSnapshotExpirationCheck() {
            if (!SnapshotExpirationMap.empty()) {
                const TMonotonic when = SnapshotExpirationMap.begin()->first;
                if (SnapshotExpirationCheckSchedule.empty() || when < SnapshotExpirationCheckSchedule.front()) {
                    TActivationContext::Schedule(when, IEventHandle::New(TEvPrivate::EvCheckSnapshotExpiration, 0,
                        SelfId(), {}, nullptr, when.GetValue()));
                    SnapshotExpirationCheckSchedule.push_front(when);
                }
            }
        }

        void CheckSnapshotExpiration(TAutoPtr<IEventHandle> ev, const TActorContext& ctx) {
            auto schedIt = std::find(SnapshotExpirationCheckSchedule.begin(), SnapshotExpirationCheckSchedule.end(),
                TMonotonic::FromValue(ev->Cookie));
            Y_VERIFY_S(schedIt != SnapshotExpirationCheckSchedule.end(), VCtx->VDiskLogPrefix);
            SnapshotExpirationCheckSchedule.erase(schedIt);

            const TMonotonic now = ctx.Monotonic();
            TSnapshotExpirationMap::iterator it;
            // Erase snapshots that have expired (expiration time <= now)
            for (it = SnapshotExpirationMap.begin(); it != SnapshotExpirationMap.end() && it->first <= now; ++it) {
                Snapshots.erase(TString(it->second->SnapshotId));
            }
            SnapshotExpirationMap.erase(SnapshotExpirationMap.begin(), it);

            RescheduleSnapshotExpirationCheck();
        }

        void Handle(TEvReplInvoke::TPtr ev) {
            if (Db->ReplID) {
                TActivationContext::Send(ev->Forward(Db->ReplID));
            } else {
                HandleReplNotInProgress(ev);
            }
        }

        void HandleReplNotInProgress(TEvReplInvoke::TPtr ev) {
            ev->Get()->Callback({}, "replication is not in progress");
        }

        void RunBalancing(const TActorContext &ctx) {
            if (VCtx->GroupId.GetRawId() == 0) {
                // don't run balancing for the static group
                return;
            }
            bool balancingEnabled = Config->BalancingEnableSend || Config->BalancingEnableDelete;
            if (!balancingEnabled || VCtx->Top->GType.GetErasure() == TErasureType::ErasureMirror3of4) {
                return;
            }
            if (BalancingId) {
                Send(BalancingId, new NActors::TEvents::TEvPoison());
                ActiveActors.Erase(BalancingId);
            }
            TBalancingCfg balancingCfg{
                .EnableSend=Config->BalancingEnableSend,
                .EnableDelete=Config->BalancingEnableDelete,
                .BalanceOnlyHugeBlobs=Config->BalancingBalanceOnlyHugeBlobs,
                .JobGranularity=Config->BalancingJobGranularity,
                .BatchSize=Config->BalancingBatchSize,
                .MaxToSendPerEpoch=Config->BalancingMaxToSendPerEpoch,
                .MaxToDeletePerEpoch=Config->BalancingMaxToDeletePerEpoch,
                .ReadBatchTimeout=Config->BalancingReadBatchTimeout,
                .SendBatchTimeout=Config->BalancingSendBatchTimeout,
                .RequestBlobsOnMainTimeout=Config->BalancingRequestBlobsOnMainTimeout,
                .DeleteBatchTimeout=Config->BalancingDeleteBatchTimeout,
                .EpochTimeout=Config->BalancingEpochTimeout,
                .TimeToSleepIfNothingToDo=Config->BalancingTimeToSleepIfNothingToDo,
            };
            auto balancingCtx = std::make_shared<TBalancingCtx>(
                balancingCfg, VCtx, PDiskCtx, HugeBlobCtx, SelfId(), Hull->GetSnapshot(), Config, GInfo, MinHugeBlobInBytes);
            BalancingId = RunInBatchPool(ctx, CreateBalancingActor(balancingCtx));
            ActiveActors.Insert(BalancingId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
        }

        void CountStats() {
            auto stats = TlsActivationContext->Mailbox.GetElapsedSeconds();
            if (stats) {
                *SkeletonBusyTimeUs = *stats * 1e6;
            }
            if (LastEventsQueueSize) {
                --LastEventsQueueSize;
            }
            if (LastEventsQueueSize == 0) {
                auto events = TlsActivationContext->Mailbox.CountMailboxEvents(SelfId().LocalId(), 128);
                ActorQueueLight.Set(events.first >= 64, ++ActorQueueSeqNo);
                LastEventsQueueSize = events.first;
            }
        }

        ////////////////////////////////////////////////////////////////////////////////////////////////////////////////
        // Shredding support

        std::deque<std::unique_ptr<IEventHandle>> ShredQ;
        TActorId ShredActorId;

        template<typename TEvent>
        void HandleShredEnqueue(TAutoPtr<TEventHandle<TEvent>> ev) {
            YDB_LOG_DEBUG_COMP(BS_SHRED, "Enqueued shred event",
                {"marker", "BSSV00"},
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"type", ev->GetTypeRewrite()});
            ShredQ.emplace_back(ev.Release());
        }

        void ProcessShredQ() {
            for (auto& ev : std::exchange(ShredQ, {})) {
                TAutoPtr<IEventHandle> temp(ev.release());
                Receive(temp);
            }
        }

        void HandleShred(NPDisk::TEvPreShredCompactVDisk::TPtr ev) {
            YDB_LOG_DEBUG_COMP(BS_SHRED, "Processing TEvPreShredCompactVDisk",
                {"marker", "BSSV01"},
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"shredGeneration", ev->Get()->ShredGeneration});

            VDiskCompactionState->Setup(TActivationContext::AsActorContext(), LoggedRecsVault.GetLastLsnInFlight(), {
                .CompactLogoBlobs = true,
                .CompactBlocks = false,
                .CompactBarriers = false,
                .Mode = TEvCompactVDisk::EMode::FULL,
                .ClientId = ev->Sender,
                .ClientCookie = ev->Cookie,
                .Reply = NActors::MakeEventUnique<NPDisk::TEvPreShredCompactVDiskResult>(PDiskCtx->Dsk->Owner,
                    PDiskCtx->Dsk->OwnerRound, ev->Get()->ShredGeneration, NKikimrProto::OK, TString()),
            });
        }

        void HandleShred(NPDisk::TEvShredVDisk::TPtr ev) {
            YDB_LOG_DEBUG_COMP(BS_SHRED, "Processing TEvShredVDisk",
                {"marker", "BSSV02"},
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"shredGeneration", ev->Get()->ShredGeneration});

            if (!DefragId) {
                Send(ev->Sender, NActors::NewEvent<NPDisk::TEvShredVDiskResult>(PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound,
                    ev->Get()->ShredGeneration, NKikimrProto::ERROR, "defrag disabled, shred impossible"), 0, ev->Cookie);
                return;
            }

            auto&& ds = Hull->GetHullDs();
            auto shredCtx = std::make_shared<TShredCtx>(TShredCtx{
                .Lsn = Db->LsnMngr->GetLsn(), // current max lsn -- all operation from now on will be counted by actor
                .VCtx = VCtx,
                .PDiskCtx = PDiskCtx,
                .SkeletonId = SelfId(),
                .HugeKeeperId = Db->HugeKeeperID,
                .DefragId = DefragId,
                .SyncLogId = Db->SyncLogID,
                .ChunkKeeperId = Db->ChunkKeeperActorID,
            });

            const TActorContext& ctx = TActivationContext::AsActorContext();
            const TActorId actorId = RunInBatchPool(ctx, CreateSkeletonShredActor(ev, std::move(shredCtx)));
            ActiveActors.Insert(actorId, __FILE__, __LINE__, ctx, NKikimrServices::BLOBSTORAGE);
            if (const TActorId prev = std::exchange(ShredActorId, actorId)) {
                TActivationContext::Send(IEventHandle::New(TEvents::TSystem::Poison, 0, prev, SelfId(), nullptr, 0));
            }
        }

        void HandleShredError(NPDisk::TEvPreShredCompactVDisk::TPtr ev) {
            YDB_LOG_DEBUG_COMP(BS_SHRED, "Processing TEvPreShredCompactVDisk in error state",
                {"marker", "BSSV03"},
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"shredGeneration", ev->Get()->ShredGeneration});
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvPreShredCompactVDiskResult>(PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound,
                ev->Get()->ShredGeneration, NKikimrProto::ERROR, "VDisk is in error state"), 0, ev->Cookie);
        }

        void HandleShredError(NPDisk::TEvShredVDisk::TPtr ev) {
            YDB_LOG_DEBUG_COMP(BS_SHRED, "Processing TEvShredVDisk in error state",
                {"marker", "BSSV04"},
                {"VDiskLogPrefix", VCtx->VDiskLogPrefix},
                {"shredGeneration", ev->Get()->ShredGeneration});
            Send(ev->Sender, NActors::NewEvent<NPDisk::TEvShredVDiskResult>(PDiskCtx->Dsk->Owner, PDiskCtx->Dsk->OwnerRound,
                ev->Get()->ShredGeneration, NKikimrProto::ERROR, "VDisk is in error state"), 0, ev->Cookie);
        }

        void Handle(TEvNotifyChunksDeleted::TPtr ev) {
            TActivationContext::Send(IEventHandle::Forward(ev, ShredActorId));
        }

        void UpdateLeaderCounters() {
            if (!LeaderRole) {
                return;
            }
            const auto& snapshot = LeaderState.GetCurrentSnapshot();
            const bool isLeader = snapshot.LeaderToken && snapshot.LeaderToken->LeaderId == SelfVDiskId;
            *LeaderRole = isLeader;
            *LeaderHasQuorum = snapshot.HasQuorum;
            *LeaderTerm = snapshot.LeaderToken ? snapshot.LeaderToken->Term : 0;
            ui64 connectedPeers = 0;
            for (const auto& id : snapshot.ConnectedVDisks) {
                connectedPeers += id != SelfVDiskId;
            }
            *LeaderConnectedPeers = connectedPeers;
        }

        template<typename TEvent>
        void HandleVDiskLeaderElection(TAutoPtr<TEventHandle<TEvent>>& ev, const TActorContext& ctx) {
            if (LeaderParticipantId) {
                ctx.Send(ev->Forward(LeaderParticipantId));
            }
        }

        void Handle(TEvVDiskLeaderElected::TPtr& ev, const TActorContext&) {
            LeaderState.Handle(*ev->Get());
            UpdateLeaderCounters();
        }

        void Handle(TEvVDiskLeaderRemoved::TPtr& ev, const TActorContext&) {
            LeaderState.Handle(*ev->Get());
            UpdateLeaderCounters();
        }

        void Handle(TEvVDiskLeaderQuorumChanged::TPtr& ev, const TActorContext&) {
            LeaderState.Handle(*ev->Get());
            UpdateLeaderCounters();
        }

        void Handle(TEvVDiskLeaderVDiskConnected::TPtr& ev, const TActorContext&) {
            LeaderState.Handle(*ev->Get());
        }

        void Handle(TEvVDiskLeaderVDiskDisconnected::TPtr& ev, const TActorContext&) {
            LeaderState.Handle(*ev->Get());
        }

        void Handle(TEvVDiskLeaderVDiskStateChanged::TPtr& ev, const TActorContext&) {
            LeaderState.Handle(*ev->Get());
        }

        void Handle(const TEvGetSkeletonState::TPtr& ev) {
            auto result = NActors::MakeEventUnique<TEvGetSkeletonStateResult>(Db->ChunkKeeperActorID);
            result->LeaderState = LeaderState.GetSnapshot();
            Send(ev->Sender, result.release());
        }

        // NOTES: we have 4 state functions, one of which is an error state (StateDatabaseError) and
        // others are good: StateLocalRecovery, StateSyncGuidRecovery, StateNormal
        // We switch between states in the following manner:
        // 1. StateLocalRecovery. Initial state when we recover local DB from the recovery log.
        //    In this state we initialize Hull DB, Sync log, Syncer etc from snapshot and redo
        //    what we have in the recovery log.
        //    In this state we don't accept any request that changes local (and group) db
        // 2. StateSyncGuidRecovery. We determine can we trust our local database or not,
        //    i.e. did we loose the data. If we lost our data we peform data recovery that makes
        //    ourself trustable. We can't serve user requests in this state, because we may lie.
        // 3. StateNormal. After quorum sync we get into this state. We serve all requests in this
        //    state. We don't care about sync quorum anymore, it's responsibility of blobstorage
        //    proxy to perform some action if too many vdisks become unavailable.

#define COUNTED_STRICT_STFUNC(NAME, HANDLERS)                              \
    void NAME(STFUNC_SIG) {                                                \
        CountStats();                                                      \
        STRICT_STFUNC_BODY(HANDLERS)                                       \
    }

        COUNTED_STRICT_STFUNC(StateLocalRecovery,
            // We should not get these requests while performing LocalRecovery
            // TEvBlobStorage::TEvVPut
            // TEvDelLogoBlobDataSyncLog
            // TEvAddBulkSst
            // TEvBlobStorage::TEvVGet
            // TEvBlobStorage::TEvVBlock
            // TEvBlobStorage::TEvVGetBlock
            // TEvBlobStorage::TEvVCollectGarbage
            // TEvBlobStorage::TEvVGetBarrier
            // TEvBlobStorage::TEvVSync
            // TEvBlobStorage::TEvVSyncFull
            // TEvCallOsiris
            // TEvAnubisOsirisPut
            // TEvBlobStorage::TEvVSyncGuid
            // TEvSyncGuidRecoveryDone -- can't get in this state
            // TEvBlobStorage::TEvVStatus
            // TEvBlobStorage::TEvVDbStat
            // TEvBlobStorage::TEvVCompact
            IgnoreFunc(TEvBlobStorage::TEvVDefrag);
            // TEvHullCompactResult
            // TEvCompactVDisk
            // TEvBlobStorage::TEvVBaldSyncLog
            HFunc(TEvBlobStorage::TEvLocalRecoveryDone, Handle)
            HFunc(NMon::TEvHttpInfo, Handle)
            HFunc(TEvVDiskStatRequest, Handle)
            CFunc(TEvBlobStorage::EvTimeToUpdateStats, UpdateWhiteboard)
            HFunc(NPDisk::TEvCutLog, Handle)
            IgnoreFunc(TEvRecoveryLogCutDone)
            HFunc(TEvVGenerationChange, Handle)
            HFunc(TEvPeerSyncedForGeneration, Handle)
            HFunc(TEvCommitVDiskMetadataDone, HandleMetadata)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHello, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionRequestVote, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHeartbeat, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionStateReport, HandleVDiskLeaderElection)
            HFunc(TEvVDiskLeaderElected, Handle)
            HFunc(TEvVDiskLeaderRemoved, Handle)
            HFunc(TEvVDiskLeaderQuorumChanged, Handle)
            HFunc(TEvVDiskLeaderVDiskConnected, Handle)
            HFunc(TEvVDiskLeaderVDiskDisconnected, Handle)
            HFunc(TEvVDiskLeaderVDiskStateChanged, Handle)
            HFunc(NPDisk::TEvYardResizeResult, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvents::TEvGone, Handle)
            CFunc(TEvBlobStorage::EvCommenceRepl, HandleCommenceRepl)
            fFunc(TEvBlobStorage::EvScrubAwait, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvRecoverBlob, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvNonrestoredCorruptedBlobNotify, ForwardToScrubActor)
            HFunc(TEvProxyQueueState, Handle)
            hFunc(NPDisk::TEvChunkForgetResult, Handle)
            HFunc(NPDisk::TEvChunkReserveResult, Handle)
            FFunc(TEvPrivate::EvCheckSnapshotExpiration, CheckSnapshotExpiration)
            hFunc(TEvReplInvoke, HandleReplNotInProgress)
            hFunc(NPDisk::TEvPreShredCompactVDisk, HandleShredEnqueue)
            hFunc(NPDisk::TEvShredVDisk, HandleShredEnqueue)
            hFunc(TEvNotifyChunksDeleted, Handle)
            hFunc(TEvGetSkeletonState, Handle)
        )

        COUNTED_STRICT_STFUNC(StateSyncGuidRecovery,
            HFunc(TEvBlobStorage::TEvVPut, HandlePutSyncGuidRecovery)
            HFunc(TEvHullLogHugeBlob, Handle)
            HFunc(TEvDelLogoBlobDataSyncLog, Handle)
            HFunc(TEvAddBulkSst, Handle)
            // We should not get these requests while performing SyncGuidRecovery
            // TEvBlobStorage::TEvVGet
            // TEvBlobStorage::TEvVBlock
            // TEvBlobStorage::TEvVGetBlock
            // TEvBlobStorage::TEvVCollectGarbage
            // TEvBlobStorage::TEvVGetBarrier
            // TEvBlobStorage::TEvVSync
            // TEvBlobStorage::TEvVSyncFull
            HFunc(TEvCallOsiris, Handle)
            HFunc(TEvAnubisOsirisPut, Handle)
            HFunc(TEvBlobStorage::TEvVSyncGuid, Handle)
            HFunc(TEvSyncGuidRecoveryDone, Handle)
            HFunc(TEvLocalSyncData, Handle)
            // TEvBlobStorage::TEvVStatus
            // TEvBlobStorage::TEvVDbStat
            HFunc(TEvBlobStorage::TEvVCompact, Handle)
            fFunc(TEvBlobStorage::EvVDefrag, ForwardToDefragActor)
            HFunc(TEvCompactVDisk, Handle)
            HFunc(TEvHullCompactResult, Handle)
            HFunc(TEvBlobStorage::TEvVBaldSyncLog, Handle)
            HFunc(NPDisk::TEvLogResult, Handle)
            CFunc(TEvBlobStorage::EvCompactionFinished, LevelIndexCompactionFinished)
            CFunc(TEvBlobStorage::EvKickEmergencyPutQueue, KickEmergencyPutQueue)
            CFunc(TEvBlobStorage::EvWakeupEmergencyPutQueue, WakeupEmergencyPutQueue)
            HFunc(TEvTakeHullSnapshot, Handle)
            HFunc(NMon::TEvHttpInfo, Handle)
            HFunc(TEvVDiskStatRequest, Handle)
            CFunc(TEvBlobStorage::EvTimeToUpdateStats, UpdateWhiteboard)
            HFunc(TEvLocalStatus, Handle)
            HFunc(NPDisk::TEvCutLog, Handle)
            HFunc(TEvRecoveryLogCutDone, Handle)
            HFunc(NPDisk::TEvConfigureSchedulerResult, Handle)
            HFunc(TEvVGenerationChange, Handle)
            HFunc(TEvPeerSyncedForGeneration, Handle)
            HFunc(TEvCommitVDiskMetadataDone, HandleMetadata)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHello, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionRequestVote, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHeartbeat, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionStateReport, HandleVDiskLeaderElection)
            HFunc(TEvVDiskLeaderElected, Handle)
            HFunc(TEvVDiskLeaderRemoved, Handle)
            HFunc(TEvVDiskLeaderQuorumChanged, Handle)
            HFunc(TEvVDiskLeaderVDiskConnected, Handle)
            HFunc(TEvVDiskLeaderVDiskDisconnected, Handle)
            HFunc(TEvVDiskLeaderVDiskStateChanged, Handle)
            HFunc(NPDisk::TEvYardResizeResult, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvents::TEvGone, Handle)
            CFunc(TEvBlobStorage::EvCommenceRepl, HandleCommenceRepl)
            fFunc(TEvBlobStorage::EvControllerScrubStartQuantum, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvScrubAwait, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvRecoverBlob, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvNonrestoredCorruptedBlobNotify, ForwardToScrubActor)
            HFunc(TEvReportScrubStatus, Handle)
            HFunc(TEvRestoreCorruptedBlob, Handle)
            HFunc(TEvBlobStorage::TEvCaptureVDiskLayout, Handle)
            HFunc(TEvProxyQueueState, Handle)
            hFunc(NPDisk::TEvChunkForgetResult, Handle)
            HFunc(NPDisk::TEvChunkReserveResult, Handle)
            FFunc(TEvPrivate::EvCheckSnapshotExpiration, CheckSnapshotExpiration)
            hFunc(TEvReplInvoke, HandleReplNotInProgress)
            hFunc(NPDisk::TEvPreShredCompactVDisk, HandleShredEnqueue)
            hFunc(NPDisk::TEvShredVDisk, HandleShredEnqueue)
            hFunc(TEvNotifyChunksDeleted, Handle)
            hFunc(TEvGetSkeletonState, Handle)
            CFunc(TEvBlobStorage::EvFreshCompactionStarted, HandleFreshCompactionStarted)
            CFunc(TEvPrivate::EvProcessLocalSyncDataQueue, HandleProcessLocalSyncDataQueue)
            CFunc(TEvPrivate::EvProcessLocalSyncDataQueueWakeup, HandleProcessLocalSyncDataQueueWakeup)
        )

        COUNTED_STRICT_STFUNC(StateNormal,
            IgnoreFunc(NConsole::TEvConfigsDispatcher::TEvSetConfigSubscriptionResponse);
            HFunc(NConsole::TEvConsole::TEvConfigNotificationRequest, Handle);
            HFunc(TEvBlobStorage::TEvVMovedPatch, Handle)
            HFunc(TEvBlobStorage::TEvVPatchStart, Handle)
            HFunc(TEvBlobStorage::TEvVPatchDiff, HandleVPatchDiffResending)
            HFunc(TEvBlobStorage::TEvVPatchXorDiff, HandleVPatchDiffResending)
            hFunc(TEvVPatchDyingRequest, Handle)
            HFunc(TEvBlobStorage::TEvVPut, Handle)
            HFunc(TEvBlobStorage::TEvVMultiPut, Handle)
            HFunc(TEvHullLogHugeBlob, Handle)
            HFunc(TEvDelLogoBlobDataSyncLog, Handle)
            HFunc(TEvAddBulkSst, Handle)
            HFunc(TEvBlobStorage::TEvVGet, Handle)
            HFunc(TEvBlobStorage::TEvVBlock, Handle)
            HFunc(TEvBlobStorage::TEvVGetBlock, Handle)
            HFunc(TEvBlobStorage::TEvVCollectGarbage, Handle)
            HFunc(TEvBlobStorage::TEvVGetBarrier, Handle)
            HFunc(TEvBlobStorage::TEvVSync, Handle)
            HFunc(TEvBlobStorage::TEvVSyncFull, Handle)
            HFunc(TEvOsirisDone, Handle)
            // TEvCallOsiris
            HFunc(TEvAnubisOsirisPut, Handle)
            HFunc(TEvBlobStorage::TEvVSyncGuid, Handle)
            // TEvSyncGuidRecoveryDone
            HFunc(TEvLocalSyncData, Handle)
            HFunc(NPDisk::TEvLogResult, Handle)
            CFunc(TEvBlobStorage::EvCompactionFinished, LevelIndexCompactionFinished)
            CFunc(TEvBlobStorage::EvKickEmergencyPutQueue, KickEmergencyPutQueue)
            CFunc(TEvBlobStorage::EvWakeupEmergencyPutQueue, WakeupEmergencyPutQueue)
            HFunc(TEvRecoveredHugeBlob, Handle)
            HFunc(TEvDetectedPhantomBlob, Handle)
            HFunc(TEvBlobStorage::TEvVStatus, Handle)
            HFunc(TEvBlobStorage::TEvVAssimilate, Handle)
            HFunc(TEvBlobStorage::TEvVDbStat, Handle)
            HFunc(TEvGetLogoBlobIndexStatRequest, Handle)
            HFunc(TEvGetVDiskSpaceReportRequest, Handle)
            HFunc(TEvBlobStorage::TEvMonStreamQuery, Handle)
            HFunc(TEvBlobStorage::TEvMonStreamActorDeathNote, Handle)
            HFunc(TEvBlobStorage::TEvVCompact, Handle)
            fFunc(TEvBlobStorage::EvVDefrag, ForwardToDefragActor)
            HFunc(TEvCompactVDisk, Handle)
            HFunc(TEvHullCompactResult, Handle)
            HFunc(TEvBlobStorage::TEvVBaldSyncLog, Handle)
            HFunc(TEvBlobStorage::TEvVTakeSnapshot, Handle)
            HFunc(TEvBlobStorage::TEvVReleaseSnapshot, Handle)
            HFunc(TEvTakeHullSnapshot, Handle)
            HFunc(NMon::TEvHttpInfo, Handle)
            HFunc(TEvVDiskStatRequest, Handle)
            CFunc(TEvBlobStorage::EvTimeToUpdateStats, UpdateWhiteboard)
            HFunc(TEvLocalStatus, Handle)
            HFunc(NPDisk::TEvCutLog, Handle)
            HFunc(TEvRecoveryLogCutDone, Handle)
            HFunc(NPDisk::TEvConfigureSchedulerResult, Handle)
            HFunc(TEvVGenerationChange, Handle)
            HFunc(TEvPeerSyncedForGeneration, Handle)
            HFunc(TEvCommitVDiskMetadataDone, HandleMetadata)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHello, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionRequestVote, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHeartbeat, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionStateReport, HandleVDiskLeaderElection)
            HFunc(TEvVDiskLeaderElected, Handle)
            HFunc(TEvVDiskLeaderRemoved, Handle)
            HFunc(TEvVDiskLeaderQuorumChanged, Handle)
            HFunc(TEvVDiskLeaderVDiskConnected, Handle)
            HFunc(TEvVDiskLeaderVDiskDisconnected, Handle)
            HFunc(TEvVDiskLeaderVDiskStateChanged, Handle)
            HFunc(NPDisk::TEvYardResizeResult, Handle)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvents::TEvGone, Handle)
            fFunc(TEvBlobStorage::EvReplDone, HandleReplDone)
            CFunc(TEvBlobStorage::EvCommenceRepl, HandleCommenceRepl)
            fFunc(TEvBlobStorage::EvControllerScrubStartQuantum, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvScrubAwait, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvRecoverBlob, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvNonrestoredCorruptedBlobNotify, ForwardToScrubActor)
            HFunc(TEvReportScrubStatus, Handle)
            HFunc(TEvRestoreCorruptedBlob, Handle)
            HFunc(TEvBlobStorage::TEvCaptureVDiskLayout, Handle)
            HFunc(TEvProxyQueueState, Handle)
            hFunc(NPDisk::TEvChunkForgetResult, Handle)
            HFunc(NPDisk::TEvChunkReserveResult, Handle)
            FFunc(TEvPrivate::EvCheckSnapshotExpiration, CheckSnapshotExpiration)
            hFunc(TEvReplInvoke, Handle)
            CFunc(TEvStartBalancing::EventType, RunBalancing)
            hFunc(NPDisk::TEvPreShredCompactVDisk, HandleShred)
            hFunc(NPDisk::TEvShredVDisk, HandleShred)
            hFunc(TEvNotifyChunksDeleted, Handle)
            hFunc(TEvGetSkeletonState, Handle)
            CFunc(TEvBlobStorage::EvFreshCompactionStarted, HandleFreshCompactionStarted)
            CFunc(TEvPrivate::EvProcessLocalSyncDataQueue, HandleProcessLocalSyncDataQueue)
            CFunc(TEvPrivate::EvProcessLocalSyncDataQueueWakeup, HandleProcessLocalSyncDataQueueWakeup)
        )

        COUNTED_STRICT_STFUNC(StateDatabaseError,
            HFunc(TEvBlobStorage::TEvVSyncGuid, Handle)
            CFunc(TEvBlobStorage::EvCompactionFinished, LevelIndexCompactionFinished)
            CFunc(TEvBlobStorage::EvWakeupEmergencyPutQueue, WakeupEmergencyPutQueue)
            HFunc(NMon::TEvHttpInfo, Handle)
            HFunc(TEvVDiskStatRequest, Handle)
            CFunc(TEvBlobStorage::EvTimeToUpdateStats, UpdateWhiteboard)
            HFunc(TEvents::TEvPoisonPill, HandlePoison)
            HFunc(TEvents::TEvGone, Handle)
            HFunc(TEvVGenerationChange, Handle)
            HFunc(TEvPeerSyncedForGeneration, Handle)
            HFunc(TEvCommitVDiskMetadataDone, HandleMetadata)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHello, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionRequestVote, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionHeartbeat, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionLeaderRemoved, HandleVDiskLeaderElection)
            HFunc(TEvBlobStorage::TEvVDiskLeaderElectionStateReport, HandleVDiskLeaderElection)
            HFunc(TEvVDiskLeaderElected, Handle)
            HFunc(TEvVDiskLeaderRemoved, Handle)
            HFunc(TEvVDiskLeaderQuorumChanged, Handle)
            HFunc(TEvVDiskLeaderVDiskConnected, Handle)
            HFunc(TEvVDiskLeaderVDiskDisconnected, Handle)
            HFunc(TEvVDiskLeaderVDiskStateChanged, Handle)
            HFunc(NPDisk::TEvYardResizeResult, Handle)
            IgnoreFunc(TEvOsirisDone)
            CFunc(TEvBlobStorage::EvReplDone, Ignore)
            CFunc(TEvBlobStorage::EvCommenceRepl, HandleCommenceRepl)
            fFunc(TEvBlobStorage::EvControllerScrubStartQuantum, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvScrubAwait, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvRecoverBlob, ForwardToScrubActor)
            fFunc(TEvBlobStorage::EvNonrestoredCorruptedBlobNotify, ForwardToScrubActor)
            IgnoreFunc(TEvBlobStorage::TEvVDefrag);
            HFunc(TEvReportScrubStatus, Handle)
            HFunc(TEvRestoreCorruptedBlob, Handle)
            HFunc(TEvBlobStorage::TEvCaptureVDiskLayout, Handle)
            HFunc(TEvProxyQueueState, Handle)
            hFunc(TEvVPatchDyingRequest, Handle)
            hFunc(NPDisk::TEvChunkForgetResult, Handle)
            HFunc(NPDisk::TEvChunkReserveResult, Handle)
            FFunc(TEvPrivate::EvCheckSnapshotExpiration, CheckSnapshotExpiration)
            hFunc(TEvReplInvoke, HandleReplNotInProgress)
            hFunc(NPDisk::TEvPreShredCompactVDisk, HandleShredError)
            hFunc(NPDisk::TEvShredVDisk, HandleShredError)
            hFunc(TEvNotifyChunksDeleted, Handle)
            hFunc(TEvGetSkeletonState, Handle)
            CFunc(TEvBlobStorage::EvFreshCompactionStarted, HandleFreshCompactionStarted)
            CFunc(TEvPrivate::EvProcessLocalSyncDataQueue, HandleProcessLocalSyncDataQueue)
            CFunc(TEvPrivate::EvProcessLocalSyncDataQueueWakeup, HandleProcessLocalSyncDataQueueWakeup)
        )

        PDISK_TERMINATE_STATE_FUNC_DEF;

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::VDISK_SKELETON;
        }

        TSkeleton(TIntrusivePtr<TVDiskConfig> cfg,
                TIntrusivePtr<TBlobStorageGroupInfo> info,
                const TActorId &skeletonFrontID,
                const TVDiskContextPtr &vctx)
            : TActorBootstrapped<TSkeleton>()
            , Config(cfg)
            , VCtx(vctx)
            , Db(new TDb(cfg, vctx))
            , GInfo(info)
            , DeviceMinHugeBlobInBytes(cfg->MinHugeBlobInBytes)
            , Hull()
            , LocalRecovInfo()
            , SkeletonFrontIDPtr(new TActorId(skeletonFrontID))
            , LocalDbRecoveryID()
            , NodeWardenServiceId(MakeBlobStorageNodeWardenID(vctx->NodeId))
            , SelfVDiskId(GInfo->GetVDiskId(VCtx->ShortSelfVDisk))
            , LeaderState(SelfVDiskId)
            , Arena(std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate))
            , VDiskMonGroup(VCtx->VDiskCounters, "subsystem", "state")
            , ReplMonGroup(VCtx->VDiskCounters, "subsystem", "repl")
            , SyncLogIFaceGroup(VCtx->VDiskCounters, "subsystem", "synclog")
            , IFaceMonGroup(std::make_shared<NMonGroup::TVDiskIFaceGroup>(
                VCtx->VDiskCounters, "subsystem", "interface"))
            , FullSyncGroup(std::make_shared<NMonGroup::TFullSyncGroup>(
                VCtx->VDiskCounters.Regular, "subsystem", "fullsync"))
            , EnableVPatch(cfg->EnableVPatch)
        {
            auto cpuGroup = VCtx->VDiskCounters.Regular->GetSubgroup("subsystem", "cpu");
            SkeletonBusyTimeUs = cpuGroup->GetCounter("skeletonBusyTimeUs");
            ActorQueueLight.Initialize(cpuGroup, TLightCounterConfig::WithDefaultLightSet("Queue"));
        }

        virtual ~TSkeleton() {
        }

    private:
        struct TSnapshotInfo;
        using TSnapshotExpirationMap = std::multimap<TMonotonic, TSnapshotInfo*>;

        struct TSnapshotInfo {
            std::string_view SnapshotId;
            std::optional<THullQuerySnap> Snap;
            TSnapshotExpirationMap::iterator ExpirationIt;
        };

    private:
        TIntrusivePtr<TVDiskConfig> Config;
        TIntrusivePtr<TVDiskContext> VCtx;
        TIntrusivePtr<TDb> Db;
        TIntrusivePtr<TBlobStorageGroupInfo> GInfo;
        TPDiskCtxPtr PDiskCtx;
        THullCtxPtr HullCtx;
        THugeBlobCtxPtr HugeBlobCtx;
        std::shared_ptr<THullLogCtx> HullLogCtx;
        ui32 DeviceMinHugeBlobInBytes;
        ui32 MinHugeBlobInBytes = 0;
        std::shared_ptr<THull> Hull; // run it after local recovery
        std::shared_ptr<TOutOfSpaceLogic> OutOfSpaceLogic;
        // Set when EnableVDiskFreshSpaceProjection is; without it Fresh space is not managed at all.
        std::unique_ptr<TFreshAdmissionGate> FreshGate;
        // The admission of the operation being handled, less what its log records have taken so far.
        TFreshAdmission PendingFreshAdmission;
        std::shared_ptr<TQueryCtx> QueryCtx;
        TIntrusivePtr<TVPatchCtx> VPatchCtx;
        TIntrusivePtr<TLocalRecoveryInfo> LocalRecovInfo; // just info we got after local recovery
        std::unique_ptr<TOverloadHandler> OverloadHandler;
        TActorIDPtr SkeletonFrontIDPtr;
        TActorId LocalDbRecoveryID;
        const TActorId NodeWardenServiceId;
        TVDiskID SelfVDiskId;
        TVDiskLeaderState LeaderState;
        bool LeaderElectionEnabled = false;
        TActorId LeaderParticipantId;
        std::optional<NKikimrVDiskData::TElectionState> RecoveredElection;
        NKikimrBlobStorage::EVDiskStatus CurrentVDiskStatus = NKikimrBlobStorage::INIT_PENDING;
        ui64 LeaderStateSeq = 1;
        ::NMonitoring::TDynamicCounters::TCounterPtr LeaderRole;
        ::NMonitoring::TDynamicCounters::TCounterPtr LeaderHasQuorum;
        ::NMonitoring::TDynamicCounters::TCounterPtr LeaderTerm;
        ::NMonitoring::TDynamicCounters::TCounterPtr LeaderConnectedPeers;
        TMaybe<ui64> DbBirthLsn;
        TActiveActors ActiveActors;
        // fields for handling NPDisk::TEvCutLog
        std::unique_ptr<NPDisk::TEvCutLog> CutLogDelayedMsg;
        ui64 StartupDataSyncBlockedUntilCutLsn = 0;
        bool LocalDbInitialized = false;
        std::shared_ptr<TRopeArena> Arena;
        NMonGroup::TVDiskStateGroup VDiskMonGroup;
        NMonGroup::TReplGroup ReplMonGroup;
        NMonGroup::TSyncLogIFaceGroup SyncLogIFaceGroup;
        std::shared_ptr<NMonGroup::TVDiskIFaceGroup> IFaceMonGroup;
        std::shared_ptr<NMonGroup::TFullSyncGroup> FullSyncGroup;
        struct TGenerationSync {
            TBlobStorageGroupInfo::TGroupVDisks Peers;
            TBlobStorageGroupInfo::TGroupVDisks Snapshots;
            bool RepeatOsiris = false;
            bool RequireMetadataSnapshot = false;
            bool CommitPending = false;
            bool MetadataReady = false;
        };
        std::optional<TGenerationSync> GenerationSync;
        TVDiskGroupConfig GroupConfig;
        ui64 GenerationStartLsn = 0;
        TActorId RepeatOsirisId;
        bool ReplDone = false;
        bool DurabilityReplDone = false;
        bool ReplOnlyPhantomsRemain = false;
        TInstant WhiteboardUpdateTimestamp = TInstant::Zero();
        std::shared_ptr<std::atomic_uint64_t> PDiskWriteBytes = std::make_shared<std::atomic_uint64_t>();
        TLoggedRecsVault LoggedRecsVault;
        std::deque<std::pair<ui64, TEvBlobStorage::TEvVAssimilate::TPtr>> PendingAssimilations;
        bool CommenceRepl = false;
        TActorId ScrubId;
        TActorId DefragId;
        TActorId BalancingId;
        TActorId MetadataActorId;
        bool PersistGroupConfig = false;
        TEvVGenerationChange::TPtr PendingGenerationChange;
        TActorId VDiskSpaceReportManagerId;
        // A LogoBlob index statistics scan may retain a response-sized batch
        // while it waits for an acknowledgement. Keep at most one such scan
        // alive on this VDisk; concurrent callers receive TRYLATER.
        TActorId LogoBlobIndexStatActorId;
        bool HasUnreadableBlobs = false;
        std::unique_ptr<TVDiskCompactionState> VDiskCompactionState;
        TMemorizableControlWrapper EnableVPatch;
        THashMap<TLogoBlobID, TActorId> VPatchActors;

        std::unordered_map<TString, TSnapshotInfo> Snapshots;
        TSnapshotExpirationMap SnapshotExpirationMap;
        std::deque<TMonotonic> SnapshotExpirationCheckSchedule;

        ::NMonitoring::TDynamicCounters::TCounterPtr SkeletonBusyTimeUs;
        size_t LastEventsQueueSize = 0;
        TLight ActorQueueLight;
        ui16 ActorQueueSeqNo = 0;

        TEvBlobStorage::TEvLocalRecoveryDone::TPtr LocalRecoveryDoneEvent;

        std::queue<TEvLocalSyncData::TPtr> LocalSyncDataQueue;
        bool ProcessLocalSyncDataQueueScheduled = false;
        bool ProcessLocalSyncDataQueueWakeupScheduled = false;
    };

    ////////////////////////////////////////////////////////////////////////////
    // SKELETON CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor* CreateVDiskSkeleton(const TIntrusivePtr<TVDiskConfig> &cfg,
                                const TIntrusivePtr<TBlobStorageGroupInfo> &info,
                                const TActorId &skeletonFrontID,
                                const TVDiskContextPtr &vctx) {
        return new TSkeleton(cfg, info, skeletonFrontID, vctx);
    }

} // NKikimr
