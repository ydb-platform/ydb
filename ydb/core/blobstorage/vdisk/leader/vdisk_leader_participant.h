#pragma once

#include "vdisk_leader_events.h"

#include <ydb/core/protos/blobstorage_vdisk_internal.pb.h>
#include <ydb/library/actors/core/event_local.h>

#include <util/datetime/base.h>
#include <util/generic/maybe.h>

namespace NKikimr {

class TBlobStorageGroupInfo;

struct TEvVDiskLeaderUpdateState : NActors::TEventLocal<TEvVDiskLeaderUpdateState,
        TEvBlobStorage::EvVDiskLeaderUpdateState> {
    ui64 StateSeq;
    google::protobuf::Any State;

    TEvVDiskLeaderUpdateState(ui64 stateSeq, google::protobuf::Any state)
        : StateSeq(stateSeq)
        , State(std::move(state))
    {}
};

struct TVDiskLeaderElectionSettings {
    TDuration ElectionTimeoutMin = TDuration::Seconds(5);
    TDuration ElectionTimeoutMax = TDuration::Seconds(10);
    TDuration PeerRetryTimeout = TDuration::Seconds(1);
    TDuration HeartbeatInterval = TDuration::Seconds(1);
    TDuration PeerLeaseTimeout = TDuration::Seconds(5);
};

NActors::IActor* CreateVDiskLeaderElectionParticipant(TIntrusivePtr<TBlobStorageGroupInfo> info,
    TVDiskID selfVDiskId, TMaybe<NKikimrVDiskData::TElectionState> recoveredElection,
    const NActors::TActorId& skeleton, const NActors::TActorId& metadataActor, ui64 stateSeq,
    google::protobuf::Any state, TVDiskLeaderElectionSettings settings = {});

} // namespace NKikimr
