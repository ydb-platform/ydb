#pragma once

#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/event_pb.h>
#include <ydb/library/actors/core/events.h>
#include <ydb/library/actors/interconnect/poller/poller_tcp.h>

#include "interconnect_common.h"
#include "interconnect_impl.h"
#include "events_local.h"

#include <optional>

namespace NActors {
    static constexpr TDuration DEFAULT_HANDSHAKE_TIMEOUT = TDuration::Seconds(5);
    static constexpr ui64 INTERCONNECT_PROTOCOL_VERSION = 2;
    static constexpr ui64 INTERCONNECT_XDC_CONTINUATION_VERSION = 3;
    static constexpr ui64 INTERCONNECT_XDC_STREAM_VERSION = 4;

    using TSocketPtr = TIntrusivePtr<NInterconnect::TStreamSocket>;

    IActor* CreateOutgoingHandshakeActor(TInterconnectProxyCommon::TPtr common, const TActorId& self,
                                         const TActorId& peer, ui32 nodeId, ui64 nextPacket, TString peerHostName,
                                         TSessionParams params, std::optional<TString> peerDataCenter);

    IActor* CreateIncomingHandshakeActor(TInterconnectProxyCommon::TPtr common, TSocketPtr socket);

}
