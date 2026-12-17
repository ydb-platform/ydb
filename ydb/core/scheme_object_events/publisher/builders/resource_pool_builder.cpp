#include "resource_pool_builder.h"

#include <ydb/core/scheme_object_events/external/coro/scheme_cache/actions.h>

namespace NKikimr::NSchemeObjectEvents {

TBuildResult TResourcePoolBuilder::BuildEvent(
    const TSchemeTxCompletion& completion,
    TCoroContext& context) const
{
    auto describeResult = context.Await<NCoro::TSchemeCache::TDescribePath>({
        .PathId = completion.Target.PathId,
        .Path = completion.Target.Path,
        .MinVersion = completion.Target.Version,
    });

    if (const auto* notFound = std::get_if<TNotFound>(&describeResult)) {
        return TSkip{.Reason = notFound->Reason};
    }
    if (const auto* timeout = std::get_if<TTimeout>(&describeResult)) {
        return *timeout;
    }
    if (const auto* error = std::get_if<TError>(&describeResult)) {
        return *error;
    }

    const auto& described = std::get<NCoro::TSchemeCache::TDescribePath::TResponse>(describeResult);
    if (!described.ResourcePool.has_value()) {
        return TSkip{.Reason = "Described path is not a resource pool"};
    }

    const auto& poolDescription = *described.ResourcePool;
    NKikimrSchemeObjectEvents::TResourcePoolAltered payload;
    payload.SetName(poolDescription.GetName());
    for (const auto& [propertyName, propertyValue] : poolDescription.GetProperties().GetProperties()) {
        (*payload.MutableProperties())[propertyName] = propertyValue;
    }

    TSchemeTxCompletion resolvedCompletion = completion;
    if (!described.Path.empty()) {
        resolvedCompletion.Target.Path = described.Path;
    }
    if (described.PathId) {
        resolvedCompletion.Target.PathId = described.PathId;
    }

    const ui64 objectVersion = described.GeneralVersion != 0
        ? described.GeneralVersion
        : poolDescription.GetVersion();
    return BuildEventEnvelope(resolvedCompletion, std::move(payload), objectVersion);
}

}
