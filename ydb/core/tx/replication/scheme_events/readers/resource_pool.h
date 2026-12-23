#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> RegisterResourcePoolUpserted(
    const NKikimrScheme::TTxEvent& event,
    const THandleContext& ctx);

}
