#pragma once

#include <ydb/core/tx/replication/scheme_events/proto/scheme_events.pb.h>

#include <util/generic/vector.h>

namespace NKikimr::NReplication::NSchemeEvents {

class TEventsBuffer {
public:
    using TEvent = NKikimrReplicationSchemeEvents::TEvent;

    void RegisterEvent(TEvent event);
    TVector<TEvent> ExtractEvents();

private:
    TVector<TEvent> Events;
};

}
