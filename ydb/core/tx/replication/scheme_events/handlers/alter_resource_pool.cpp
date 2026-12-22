#include "alter_resource_pool.h"

#include <ydb/core/tx/replication/scheme_events/readers/resource_pool.h>

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> TAlterResourcePoolHandler::Handle(
    const NKikimrScheme::TTxEvent& event,
    const THandleContext& ctx) const
{
    co_return co_await RegisterResourcePoolUpserted(event, ctx);
}

}
