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

// ObservableGauge requires the bundled OTel SDK instrument, whose RemoveCallback
// waits for in-flight callbacks. The bundled LastValue storage exports the
// observations from the current collection. Compatible external providers
// determine whether and how to retain points collected before removal.
// Configure application Views on a stock OTel provider before the SDK starts
// creating instruments on that provider. If OTel lacks concurrent View updates,
// create histograms with new bucket boundaries outside instrument-registration
// callbacks, since adding a View can wait for ongoing registrations.
std::shared_ptr<IMetricRegistry> CreateOtelMetricRegistry(
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> meterProvider);

} // namespace NYdb::NMetrics
