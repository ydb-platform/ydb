#pragma once

#include "defs.h"
#include "blobstorage_syncer_data.h"
#include <ydb/core/base/blobstorage.h>
#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>

namespace NKikimr {

    class TSyncerContext;

    namespace NSyncer {
        struct TSjCtx;
    } // NSyncer


    ////////////////////////////////////////////////////////////////////////////
    // TEvSyncerFullSyncedWithPeer
    ////////////////////////////////////////////////////////////////////////////
    struct TEvSyncerFullSyncedWithPeer
        : public TEventLocal<TEvSyncerFullSyncedWithPeer,
                             TEvBlobStorage::EvSyncerFullSyncedWithPeer>
    {
        // Fully synced with this vdisk
        const TVDiskID VDiskId;
        const NSyncer::TPeerSyncState State;
        const TActorId Tail;

        TEvSyncerFullSyncedWithPeer(const TVDiskID& vdisk, const NSyncer::TPeerSyncState& state, TActorId tail = {})
            : VDiskId(vdisk)
            , State(state)
            , Tail(tail)
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TSyncerRLDFullSyncProxyActor CREATOR
    ////////////////////////////////////////////////////////////////////////////
    IActor *CreateProxyForFullSyncWithPeer(const TIntrusivePtr<TSyncerContext> &sc,
                                           const TActorId &committerId,
                                           const TActorId &notifyId,
                                           const std::shared_ptr<NSyncer::TSjCtx> &jobCtx,
                                           const TVDiskID &targetVDiskId,
                                           const TActorId &targetActorId,
                                           const NSyncer::TPeerSyncState& prior);

} // NKikimr
