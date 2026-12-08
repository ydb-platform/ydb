#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <utility>

namespace NYdb::inline Dev::NMetrics {

std::shared_ptr<IObservableGauge> RegisterObservableGauge(
    IMetricRegistry& registry,
    const std::string& name,
    IObservableGaugeRegistry::TObservableGaugeCallback callback,
    const TLabels& labels,
    const std::string& description,
    const std::string& unit)
{
    if (auto* observable = dynamic_cast<IObservableGaugeRegistry*>(&registry)) {
        return observable->ObservableGauge(name, std::move(callback), labels, description, unit);
    }
    return {};
}

} // namespace NYdb::NMetrics
