#pragma once

#include "call_result.h"

#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/core/event.h>

#include <util/generic/ptr.h>
#include <util/string/builder.h>

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TAutoPtr<NActors::IEventHandle>> SendTabletRequest(
    ui64 tabletId,
    ui32 replyEventType,
    THolder<NActors::IEventBase> request);

template <typename TReplyEvent>
NActors::async<TCallResult<typename TReplyEvent::TPtr>> CallTablet(
    ui64 tabletId,
    THolder<NActors::IEventBase> request)
{
    auto reply = co_await SendTabletRequest(tabletId, TReplyEvent::EventType, std::move(request));
    if (!reply) {
        co_return TError{
            Ydb::StatusIds::UNAVAILABLE,
            TStringBuilder() << "Tablet " << tabletId << " is unavailable",
        };
    }
    co_return typename TReplyEvent::TPtr(
        static_cast<NActors::TEventHandle<TReplyEvent>*>(reply.Release()));
}

}
