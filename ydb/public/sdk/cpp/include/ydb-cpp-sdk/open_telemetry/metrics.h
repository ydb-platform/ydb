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

// Counter, Gauge and Histogram use the public OTel API. ObservableGauge also
// requires the bundled SDK ObservableInstrument because it relies on that
// implementation's synchronous RemoveCallback and AsyncMetricStorage terminal
// update. It writes a final zero after the last same-series registration in
// this registry without retaining a terminal callback; another provider
// returns nullptr fail-open.
std::shared_ptr<IMetricRegistry> CreateOtelMetricRegistry(
    opentelemetry::nostd::shared_ptr<opentelemetry::metrics::MeterProvider> meterProvider);

} // namespace NYdb::NMetrics
