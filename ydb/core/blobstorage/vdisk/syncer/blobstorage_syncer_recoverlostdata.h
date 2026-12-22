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

    struct TEvSyncerFullSyncQuorumReady
        : TEventLocal<TEvSyncerFullSyncQuorumReady, TEvBlobStorage::EvSyncerFullSyncQuorumReady>
    {
        const ui32 Generation;
        const THashMap<TVDiskIdShort, TRecoveredPeer> Peers;

        TEvSyncerFullSyncQuorumReady(ui32 generation, const THashMap<TVDiskIdShort, TRecoveredPeer>& peers)
            : Generation(generation)
            , Peers(peers)
        {}
    };

    ////////////////////////////////////////////////////////////////////////////
    // TEvSyncerLostDataRecovered
    ////////////////////////////////////////////////////////////////////////////
    struct TEvSyncerLostDataRecovered :
        public TEventLocal<TEvSyncerLostDataRecovered,
                           TEvBlobStorage::EvSyncerLostDataRecovered>
    {
        NSyncer::TLocalSyncerState LocalSyncerState;

        explicit TEvSyncerLostDataRecovered(const NSyncer::TLocalSyncerState &lss)
            : LocalSyncerState(lss)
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
