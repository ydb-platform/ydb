#pragma once

#include "vdisk_leader_events.h"

#include <ydb/library/actors/core/event_local.h>

#include <util/datetime/base.h>

#include <memory>

namespace NKikimr {

class TBlobStorageGroupInfo;

struct TEvVDiskLeaderPeerSend : NActors::TEventLocal<TEvVDiskLeaderPeerSend,
        TEvBlobStorage::EvVDiskLeaderPeerSend> {
    std::unique_ptr<NActors::IEventBase> Event;

    explicit TEvVDiskLeaderPeerSend(std::unique_ptr<NActors::IEventBase> event)
        : Event(std::move(event))
    {}
};

struct TEvVDiskLeaderPeerReset : NActors::TEventLocal<TEvVDiskLeaderPeerReset,
        TEvBlobStorage::EvVDiskLeaderPeerReset> {
    ui64 ConnectionEpoch;

    explicit TEvVDiskLeaderPeerReset(ui64 connectionEpoch)
        : ConnectionEpoch(connectionEpoch)
    {}
};

struct TEvVDiskLeaderPeerMessage : NActors::TEventLocal<TEvVDiskLeaderPeerMessage,
        TEvBlobStorage::EvVDiskLeaderPeerMessage> {
    TVDiskID VDiskId;
    ui64 RunGuid;
    ui64 ConnectionEpoch;
    ui64 ConnectionCookie;
    std::unique_ptr<NActors::IEventBase> Event;

    TEvVDiskLeaderPeerMessage(const TVDiskID& vdiskId, ui64 runGuid, ui64 connectionEpoch,
            ui64 connectionCookie, std::unique_ptr<NActors::IEventBase> event)
        : VDiskId(vdiskId)
        , RunGuid(runGuid)
        , ConnectionEpoch(connectionEpoch)
        , ConnectionCookie(connectionCookie)
        , Event(std::move(event))
    {}
};

NActors::IActor* CreateVDiskLeaderPeerSession(const NActors::TActorId& parent,
    TIntrusivePtr<TBlobStorageGroupInfo> info, TVDiskIdShort self, TVDiskIdShort target, ui64 runGuid,
    ui64 stateSeq, google::protobuf::Any state, TDuration retryTimeout = TDuration::Seconds(1));

} // namespace NKikimr
