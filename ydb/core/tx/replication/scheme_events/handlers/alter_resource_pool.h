#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

class TAlterResourcePoolHandler final : public ISchemeEventHandler {
public:
    NActors::async<TResponse> Handle(
        const NKikimrScheme::TTxEvent& event,
        const THandleContext& ctx) const override;
};

}
