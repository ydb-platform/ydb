#pragma once

#include "tx_completion.h"

#include <ydb/core/scheme_object_events/external/coro/coro_context.h>
#include <ydb/core/scheme_object_events/models/proto/events.pb.h>
#include <ydb/core/scheme_object_events/models/result.h>
#include <ydb/core/scheme_object_events/models/traits.h>

#include <type_traits>
#include <utility>

namespace NKikimr::NSchemeObjectEvents {

class IEventBuilder {
public:
    virtual ~IEventBuilder() = default;
    virtual TBuildResult BuildEvent(const TSchemeTxCompletion& completion, TCoroContext& context) const = 0;
};

template <CEventPayload TPayload>
NKikimrSchemeObjectEvents::TEvent BuildEventEnvelope(
    const TSchemeTxCompletion& completion,
    TPayload payload,
    ui64 objectVersion = 0)
{
    using TTraits = TEventPayloadTraits<std::remove_cvref_t<TPayload>>;

    NKikimrSchemeObjectEvents::TEvent event;
    event.SetEventId(completion.SeqNo);
    event.SetEventType(TTraits::EventType);
    event.SetCreatedTsUs(completion.CreatedAtUs);

    auto* entity = event.MutableEntity();
    entity->SetKind(TTraits::EntityKind);
    entity->SetPath(completion.Target.Path);
    if (completion.Target.PathId) {
        entity->SetPathOwnerId(completion.Target.PathId.OwnerId);
        entity->SetLocalPathId(completion.Target.PathId.LocalPathId);
    }

    auto* version = event.MutableCreatedVersion();
    version->SetTxId(completion.TxId);
    version->SetPlanStep(completion.PlanStep);
    version->SetObjectVersion(objectVersion != 0 ? objectVersion : completion.Target.Version);

    TTraits::AssignPayload(event, std::move(payload));
    return event;
}

}
