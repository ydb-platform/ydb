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

struct TEvVDiskLeaderPeerUpdateState : NActors::TEventLocal<TEvVDiskLeaderPeerUpdateState,
        TEvBlobStorage::EvVDiskLeaderPeerUpdateState> {
    ui64 StateSeq;
    google::protobuf::Any State;

    TEvVDiskLeaderPeerUpdateState(ui64 stateSeq, google::protobuf::Any state)
        : StateSeq(stateSeq)
        , State(std::move(state))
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
    ui64 Cookie;
    std::unique_ptr<NActors::IEventBase> Event;

    TEvVDiskLeaderPeerMessage(const TVDiskID& vdiskId, ui64 runGuid, ui64 connectionEpoch,
            ui64 connectionCookie, ui64 cookie, std::unique_ptr<NActors::IEventBase> event)
        : VDiskId(vdiskId)
        , RunGuid(runGuid)
        , ConnectionEpoch(connectionEpoch)
        , ConnectionCookie(connectionCookie)
        , Cookie(cookie)
        , Event(std::move(event))
    {}
};

NActors::IActor* CreateVDiskLeaderPeerSession(const NActors::TActorId& parent,
    TIntrusivePtr<TBlobStorageGroupInfo> info, TVDiskIdShort self, TVDiskIdShort target, ui64 runGuid,
    ui64 stateSeq, google::protobuf::Any state, TDuration retryTimeout = TDuration::Seconds(1));

} // namespace NKikimr
