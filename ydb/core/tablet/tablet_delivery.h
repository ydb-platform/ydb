#pragma once

#include <ydb/library/actors/core/events.h>

namespace NKikimr {

// A local failure to forward through a disconnected session says nothing about the remote actor.
inline bool IsTabletActorGone(NActors::IEventHandle& undelivered, ui32 localNodeId) {
    return undelivered.Get<NActors::TEvents::TEvUndelivered>()->Reason == NActors::TEvents::TEvUndelivered::ReasonActorUnknown
        && (undelivered.Sender.NodeId() == localNodeId || undelivered.InterconnectSession);
}

} // namespace NKikimr
