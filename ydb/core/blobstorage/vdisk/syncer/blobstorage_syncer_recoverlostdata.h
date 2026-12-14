#pragma once

#include "defs.h"
#include "blobstorage_syncer_data.h"
#include <ydb/core/blobstorage/vdisk/common/blobstorage_vdisk_guids.h>
#include <ydb/core/base/blobstorage.h>

#include <optional>

namespace NKikimr {

    struct TRecoveredPeer {
        NSyncer::TPeerSyncState State;
        TActorId Tail;
        std::optional<ui32> FullSyncGeneration;
    };

    ////////////////////////////////////////////////////////////////////////////
    // TEvSyncerLostDataRecovered
    ////////////////////////////////////////////////////////////////////////////
    struct TEvSyncerLostDataRecovered :
        public TEventLocal<TEvSyncerLostDataRecovered,
                           TEvBlobStorage::EvSyncerLostDataRecovered>
    {
        NSyncer::TLocalSyncerState LocalSyncerState;

        THashMap<TVDiskIdShort, TRecoveredPeer> Peers;

        TEvSyncerLostDataRecovered(const NSyncer::TLocalSyncerState &lss, THashMap<TVDiskIdShort, TRecoveredPeer> peers)
            : LocalSyncerState(lss)
            , Peers(std::move(peers))
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // CreateSyncerRecoverLostDataActor
    ////////////////////////////////////////////////////////////////////////////
    class TSyncerContext;
    class TBlobStorageGroupInfo;
    IActor *CreateSyncerRecoverLostDataActor(const TIntrusivePtr<TSyncerContext> &sc,
                                             const TIntrusivePtr<TBlobStorageGroupInfo> &info,
                                             const TActorId &committerId,
                                             const TActorId &notifyId,
                                             TVDiskEternalGuid guid,
                                             const TSyncNeighbors& neighbors);

} // NKikimr
