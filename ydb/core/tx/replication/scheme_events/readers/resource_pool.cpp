#include "dropped_path.h"
#include "resource_pool.h"

namespace NKikimr::NReplication::NSchemeEvents {

namespace {

TEventsBuffer::TEvent MakeResourcePoolUpserted(const ISchemeCacheClient::TPathEntry& entry) {
    TEventsBuffer::TEvent upserted;
    upserted.SetOwner(entry.Self->Info.GetOwner());
    upserted.SetACL(entry.Self->Info.GetACL());

    auto& description = *upserted.MutableResourcePoolUpserted()->MutableDescription();
    description = entry.ResourcePoolInfo->Description;
    description.ClearPathId();
    return upserted;
}

}

NActors::async<TResponse> RegisterResourcePoolUpserted(
    const NKikimrScheme::TTxEvent& event,
    const THandleContext& ctx)
{
    const auto pathId = TPathId::FromProto(event.GetTarget().GetPathId());
    const auto result = co_await ctx.SchemeCache->DescribePath(pathId, event.GetTarget().GetVersion());
    if (const auto* timeout = std::get_if<TTimeout>(&result)) {
        co_return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&result)) {
        co_return *error;
    }

    const auto& entry = std::get<std::optional<ISchemeCacheClient::TPathEntry>>(result);
    if (!entry) {
        co_return co_await ConfirmPathDropped(pathId, ctx);
    }
    if (!entry->ResourcePoolInfo) {
        co_return TError{Ydb::StatusIds::BAD_REQUEST, "The path is not a resource pool"};
    }

    ctx.EventsBuffer->RegisterEvent(MakeResourcePoolUpserted(*entry));
    co_return TOk{};
}

}
