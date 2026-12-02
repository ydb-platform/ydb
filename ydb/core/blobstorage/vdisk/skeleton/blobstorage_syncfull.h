#pragma once

#include "defs.h"
#include <ydb/core/blobstorage/vdisk/common/vdisk_events.h>
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>

namespace NKikimr {
    struct TEvUnorderedFullSyncRequest : TEventLocal<TEvUnorderedFullSyncRequest, TEvBlobStorage::EvUnorderedFullSyncRequest> {
        TEvBlobStorage::TEvVSyncFull::TPtr Request;
        THullDsSnap Snapshot;

        TEvUnorderedFullSyncRequest(TEvBlobStorage::TEvVSyncFull::TPtr request, THullDsSnap&& snapshot)
            : Request(request)
            , Snapshot(std::move(snapshot))
        {}
    };

    // Actor for legacy protocol
    // New instance of the actor is created to prepare every TEvVSyncFullResult message
    // Reads part of snapshot, starting from given key*
    // Passes away when TEvVSyncFullResult is sent
    class TDb;
    IActor* CreateHullSyncFullActorLegacyProtocol(
            const TIntrusivePtr<TVDiskConfig> &config,
            const TIntrusivePtr<THullCtx> &hullCtx,
            const TActorId &parentId,
            THullDsSnap &&fullSnap,
            const TSyncState& syncState,
            const TVDiskID& selfVDiskId,
            const std::shared_ptr<NMonGroup::TVDiskIFaceGroup>& ifaceMonGroup,
            const std::shared_ptr<NMonGroup::TFullSyncGroup>& fullSyncGroup,
            const TEvBlobStorage::TEvVSyncFull::TPtr& ev,
            const TKeyLogoBlob &keyLogoBlob,
            const TKeyBlock &keyBlock,
            const TKeyBarrier &keyBarrier,
            NKikimrBlobStorage::ESyncFullStage stage);

    // One actor per session keeps the scan position and uses a fresh snapshot for each request.
    // Passes away on Poison or when all data is sent.
    IActor* CreateHullSyncFullActorUnorderedDataProtocol(
        const TIntrusivePtr<TVDiskConfig> &config,
        const TIntrusivePtr<THullCtx> &hullCtx,
        const TActorId &parentId,
        const TActorId& syncLogActorId,
        THullDsSnap &&fullSnap,
        const TSyncState& syncState,
        const TVDiskID& selfVDiskId,
        const std::shared_ptr<NMonGroup::TVDiskIFaceGroup>& ifaceMonGroup,
        const std::shared_ptr<NMonGroup::TFullSyncGroup>& fullSyncGroup,
        const TEvBlobStorage::TEvVSyncFull::TPtr& ev);

} // NKikimr
