#pragma once

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/metrics/metrics.h>

#include <opentelemetry/version.h>
#include <opentelemetry/nostd/shared_ptr.h>

OPENTELEMETRY_BEGIN_NAMESPACE
namespace metrics {
class MeterProvider;
}
OPENTELEMETRY_END_NAMESPACE

namespace NYdb::inline Dev::NMetrics {

// The observable gauge capability requires the bundled SDK instrument for
// synchronous callback removal. Other instruments use the public OTel API.
// A gauge series that stops being observed after a non-zero value reports one 0 first,
// because cumulative OpenTelemetry readers keep the last value of an unobserved series.
// A callback that throws reports no point for that collection.
std::shared_ptr<IMetricRegistry> CreateOtelMetricRegistry(
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> meterProvider);

} // namespace NYdb::NMetrics
