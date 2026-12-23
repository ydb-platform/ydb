#pragma once

#include "defs.h"

#include <ydb/core/base/events.h>
#include <ydb/core/blobstorage/base/blobstorage_vdiskid.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo.h>
#include <ydb/core/blobstorage/groupinfo/blobstorage_groupinfo_mirror3dc_state.h>

#include <array>
#include <optional>

namespace NKikimrBlobStorage {
    class TEvVStatusResult;
}

namespace NKikimr::NGroupSyncer {

using TFailRealmStates = std::array<EMirror3dcFailRealmState, 3>;

struct TGroupReplicationInfo {
    ui32 Generation = 0;
    std::shared_ptr<TBlobStorageGroupInfo::TTopology> Topology;
    TFailRealmStates States;
    std::optional<EMirror3dcGroupState> GroupState;
    // A policy step needs a fresh durability quorum. Recovery steps also run repair first.
    std::optional<TMirror3dcGroupConfiguration> PolicyStep;
    struct TVDisk {
        TVDiskID Id;
        TActorId ActorId;
    };
    TVector<TVDisk> VDisks;
};

struct TEvGroupState {
    enum EEv {
        EvUpdate = EventSpaceBegin(TKikimrEvents::ES_PRIVATE) + 1000,
        EvPropose,
        EvProposalResult,
    };

    struct TEvUpdate : TEventLocal<TEvUpdate, EvUpdate> {
        ui32 GroupId;
        std::optional<TGroupReplicationInfo> Info;
        explicit TEvUpdate(ui32 groupId) : GroupId(groupId) {}
    };

    struct TEvPropose : TEventLocal<TEvPropose, EvPropose> {
        const ui32 GroupId;
        const ui32 Generation;
        const TMirror3dcGroupConfiguration Next;

        TEvPropose(ui32 groupId, ui32 generation, const TMirror3dcGroupConfiguration& next)
            : GroupId(groupId)
            , Generation(generation)
            , Next(next)
        {}
    };

    // Acknowledge the proposal cookie after processing. A committed generation arrives in TEvUpdate.
    struct TEvProposalResult : TEventLocal<TEvProposalResult, EvProposalResult> {};
};

bool ConfirmsTransition(const NKikimrBlobStorage::TEvVStatusResult& status, const TVDiskID& expected,
    const TMirror3dcGroupConfiguration& current, const TMirror3dcGroupConfiguration& next);

// The confirmed disks must both contain an ensured layout and intersect every
// possible ensured layout of the destination.
bool HasTransitionQuorum(const TMirror3dcGroupConfiguration& next,
    const TBlobStorageGroupInfo::TGroupVDisks& unconfirmed);

IActor* CreateGroupStateActor(const TActorId& ownerId);

} // namespace NKikimr::NGroupSyncer
