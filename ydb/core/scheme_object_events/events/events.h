#pragma once

#include <ydb/core/base/events.h>
#include <ydb/core/scheme_object_events/models/proto/events.pb.h>
#include <ydb/core/scheme_object_events/models/result.h>

#include <ydb/library/actors/core/event_local.h>

#include <util/generic/string.h>

namespace NKikimr::NSchemeObjectEvents {

struct TEvSchemeObjectEvents {
    enum EEv {
        EvBegin = EventSpaceBegin(TKikimrEvents::ES_SCHEME_OBJECT_EVENTS),

        EvBuildEventResult = EvBegin,
        EvEnqueue,
        EvDelivered,

        EvEnd,
    };

    static_assert(
        EvEnd < EventSpaceEnd(TKikimrEvents::ES_SCHEME_OBJECT_EVENTS),
        "expect EvEnd < EventSpaceEnd(ES_SCHEME_OBJECT_EVENTS)");

    struct TEvBuildEventResult : public NActors::TEventLocal<TEvBuildEventResult, EvBuildEventResult> {
        ui64 SeqNo = 0;
        TBuildResult Result;

        TEvBuildEventResult(ui64 seqNo, TBuildResult result);
        TString ToString() const override;
    };

    struct TEvEnqueue : public NActors::TEventLocal<TEvEnqueue, EvEnqueue> {
        ui64 SeqNo = 0;
        NKikimrSchemeObjectEvents::TEvent Event;

        TEvEnqueue(ui64 seqNo, NKikimrSchemeObjectEvents::TEvent event);
        TString ToString() const override;
    };

    struct TEvDelivered : public NActors::TEventLocal<TEvDelivered, EvDelivered> {
        ui64 SeqNo = 0;

        explicit TEvDelivered(ui64 seqNo);
        TString ToString() const override;
    };
};

}
