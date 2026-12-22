#include "drop_resource_pool.h"

namespace NKikimr::NReplication::NSchemeEvents {

NActors::async<TResponse> TDropResourcePoolHandler::Handle(
    const NKikimrScheme::TTxEvent&,
    const THandleContext& ctx) const
{
    TEventsBuffer::TEvent dropped;
    dropped.MutableResourcePoolDropped();
    ctx.EventsBuffer->RegisterEvent(std::move(dropped));
    co_return TOk{};
}

}
