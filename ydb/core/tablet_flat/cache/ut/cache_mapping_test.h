#pragma once

#include <ydb/core/tablet_flat/cache/cache_mapping.h>

namespace NKikimr::NSharedCache {

class TSpaceMappingTestAccess {
public:
    using EStep = TSpaceMapping::ETestStep;

    template <class TCallback>
    static void SetHook(TSpaceMapping& mapping, TCallback& callback) noexcept {
        mapping.SetTestHook(
            {
                .Context = &callback,
                .Function =
                    [](void* context, EStep step) noexcept {
                        return (*static_cast<TCallback*>(context))(step);
                    },
            });
    }

    static void ClearHook(TSpaceMapping& mapping) noexcept {
        mapping.SetTestHook({});
    }
};

} // namespace NKikimr::NSharedCache
