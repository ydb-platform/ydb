#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/base/blobstorage_events.h>

namespace NKikimr {

    struct THullCtx;
    class TPDiskCtx;
    class TControlWrapper;


    //////////////////////////////////////////////////////////////////////////////////////
    // TQueryCtx - a context for VDisk get queries
    //////////////////////////////////////////////////////////////////////////////////////
    struct TQueryCtx {
        TIntrusivePtr<THullCtx> HullCtx;
        TPDiskCtxPtr PDiskCtx;
        NMonGroup::TInterfaceGroup MonGroup;
        NMonGroup::TReplGroup ReplMonGroup;
        std::atomic<ui64> PDiskReadBytes;
        TActorId SkeletonId;

        TQueryCtx(TIntrusivePtr<THullCtx> hullCtx, TPDiskCtxPtr pdiskCtx, TActorId skeletonId)
            : HullCtx(std::move(hullCtx))
            , PDiskCtx(std::move(pdiskCtx))
            , MonGroup(HullCtx->VCtx->VDiskCounters, "subsystem", "interface")
            , ReplMonGroup(HullCtx->VCtx->VDiskCounters, "subsystem", "repl")
            , PDiskReadBytes(0)
            , SkeletonId(skeletonId)
        {}
    };

    // a function for fast check of keep/don't keep
    using TReadQueryKeepChecker = std::function<bool (const TLogoBlobID& id,
        bool keepByIngress,
        TString *explanation)>;

    //////////////////////////////////////////////////////////////////////////////////////
    // CreateLevelIndexQueryActor
    // Handle a TEvVGet query on Hull database snapshot
    //////////////////////////////////////////////////////////////////////////////////////
    IActor *CreateLevelIndexQueryActor(
                std::shared_ptr<TQueryCtx> &queryCtx,
                TReadQueryKeepChecker &&keepChecker,
                const TActorContext &ctx,
                THullQuerySnap &&querySnap,
                const TActorId &parentId,
                TEvBlobStorage::TEvVGet::TPtr &ev,
                std::unique_ptr<TEvBlobStorage::TEvVGetResult> result,
                TActorId replSchedulerId);

    //////////////////////////////////////////////////////////////////////////////////////
    // TEvVGet query check
    //////////////////////////////////////////////////////////////////////////////////////
    bool CheckVGetQuery(const NKikimrBlobStorage::TEvVGet &record);


    ////////////////////////////////////////////////////////////////////////////
    // CreateLevelIndexBarrierQuery
    // Handle a TEvVGet query on Hull database snapshot
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateLevelIndexBarrierQueryActor(
                TIntrusivePtr<THullCtx> &hullCtx,
                const TActorId &parentId,
                TBarriersSnapshot &&barriersSnap,
                TEvBlobStorage::TEvVGetBarrier::TPtr &ev,
                std::unique_ptr<TEvBlobStorage::TEvVGetBarrierResult> result);

    ////////////////////////////////////////////////////////////////////////////
    // Check Barrier Query
    ////////////////////////////////////////////////////////////////////////////
    bool CheckVGetBarrierQuery(const NKikimrBlobStorage::TEvVGetBarrier &record);


    ////////////////////////////////////////////////////////////////////////////
    // CreateDbStatActor
    // Handle a TEvVDbStat query on Hull database snapshot
    ////////////////////////////////////////////////////////////////////////////
    class THugeBlobCtx;
    IActor *CreateDbStatActor(
            const TIntrusivePtr<THullCtx> &hullCtx,
            const std::shared_ptr<THugeBlobCtx> &hugeBlobCtx,
            const TActorContext &ctx,
            THullDsSnap &&fullSnap,
            const TActorId &parentId,
            TEvBlobStorage::TEvVDbStat::TPtr &ev,
            std::unique_ptr<TEvBlobStorage::TEvVDbStatResult> result);

    IActor *CreateDbStatActor(
            const TIntrusivePtr<THullCtx> &hullCtx,
            const std::shared_ptr<THugeBlobCtx> &hugeBlobCtx,
            const TActorContext &ctx,
            THullDsSnap &&fullSnap,
            const TActorId &parentId,
            TEvGetLogoBlobIndexStatRequest::TPtr &ev,
            std::unique_ptr<TEvGetLogoBlobIndexStatResponse> result);

    // Periodically collects and caches a weak, monitoring-only view of
    // VDisk-owned chunk space. Hull scanning is delegated to a batch-pool
    // worker that reacquires snapshots between short scan quanta.
    IActor *CreateVDiskSpaceReportManager(
            const TIntrusivePtr<THullCtx>& hullCtx,
            const std::shared_ptr<THugeBlobCtx>& hugeBlobCtx,
            const TPDiskCtxPtr& pdiskCtx,
            const TActorId& skeletonId,
            const TActorId& hugeKeeperId,
            const TActorId& syncLogId,
            const TActorId& chunkKeeperId,
            bool chunkKeeperEnabled,
            ui32 minHugeBlobInBytes,
            TControlWrapper periodSeconds,
            ui32 pdiskId,
            ui32 vdiskSlotId);

    IActor *CreateMonStreamActor(THullDsSnap&& fullSnap, TEvBlobStorage::TEvMonStreamQuery::TPtr& ev);

} // NKikimr
