#pragma once

#include <ydb/core/tx/replication/scheme_events/handler.h>

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> ConfirmPathDropped(TPathId pathId, const THandleContext& ctx);

}
