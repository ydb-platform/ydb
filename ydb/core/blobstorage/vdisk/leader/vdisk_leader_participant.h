#pragma once

#include "vdisk_leader_events.h"

#include <ydb/core/protos/blobstorage_vdisk_internal.pb.h>

#include <util/datetime/base.h>

#include <optional>

namespace NKikimr {

class TBlobStorageGroupInfo;

struct TVDiskLeaderElectionSettings {
    TDuration ElectionTimeoutMin = TDuration::Seconds(5);
    TDuration ElectionTimeoutMax = TDuration::Seconds(10);
    TDuration PeerRetryTimeout = TDuration::Seconds(1);
    TDuration HeartbeatInterval = TDuration::Seconds(1);
    TDuration PeerLeaseTimeout = TDuration::Seconds(5);
};

NActors::IActor* CreateVDiskLeaderElectionParticipant(TIntrusivePtr<TBlobStorageGroupInfo> info,
    TVDiskID selfVDiskId, std::optional<NKikimrVDiskData::TElectionState> recoveredElection,
    const NActors::TActorId& skeleton, const NActors::TActorId& metadataActor, ui64 stateSeq,
    google::protobuf::Any state, TVDiskLeaderElectionSettings settings = {});

} // namespace NKikimr
