#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

namespace NYdb::inline Dev::NMetrics {

// Optional SDK adapter extension for observable series that aggregate their
// contributors across registry facades. Ordinary instruments use the original
// registry and retain their own wrapper state.
class ISharedObservableGaugeRegistryProvider {
public:
    virtual ~ISharedObservableGaugeRegistryProvider() = default;
    virtual std::shared_ptr<IMetricRegistry> GetSharedObservableGaugeRegistry() noexcept = 0;
};

inline std::shared_ptr<IMetricRegistry> ResolveSharedObservableGaugeRegistry(
    const std::shared_ptr<IMetricRegistry>& registry) noexcept
{
    if (auto* shared = dynamic_cast<ISharedObservableGaugeRegistryProvider*>(registry.get())) {
        return shared->GetSharedObservableGaugeRegistry();
    }
    return registry;
}

} // namespace NYdb::inline Dev::NMetrics
