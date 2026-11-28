# Metrics with OpenTelemetry

{{ ydb-short-name }} SDK instruments Query Service operations and [topic](../../../../concepts/datamodel/topic.md) clients with [OpenTelemetry](https://opentelemetry.io/) metrics, allowing you to observe the client state — operation duration and count, session pool state, reading and writing topic messages — from application code to gRPC calls to YDB. Metrics are exported via the standard OTLP protocol and are compatible with Prometheus, Grafana, VictoriaMetrics, and any other backend that supports OpenTelemetry.

## List of metrics {#metrics-list}

### Operation metrics {#operation-metrics}

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.client.operation.duration` | Histogram | `s` | Duration of a single client operation attempt (`ExecuteQuery`, `Commit`, `Rollback`, `CreateSession`). |
| `ydb.client.operation.failed` | Counter | `{operation}` | Number of unsuccessful client operations. |

### Session pool metrics {#session-pool-metrics}

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.query.session.create_time` | Histogram | `s` | Duration of creating a new session. |
| `ydb.query.session.pending_requests` | Counter | `{request}` | Monotonic counter of requests for session acquisition that entered the wait queue since the pool was created. |
| `ydb.query.session.timeouts` | Counter | `{timeout}` | Monotonic counter of timeouts when waiting for a free session, since the pool was created. |
| `ydb.query.session.count` | Gauge | `{session}` | Current number of sessions in the pool, broken down by state. |
| `ydb.query.session.min` | Gauge | `{session}` | Configured minimum session pool size. |
| `ydb.query.session.max` | Gauge | `{session}` | Configured maximum size of the session pool. |

### Retry metrics {#retry-metrics}

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.client.retry.duration` | Histogram | `s` | Total client-visible duration of a logical operation performed through a retry policy, including all attempts and backoff delays. |
| `ydb.client.retry.attempts` | Histogram | `{attempt}` | Distribution of the number of attempts per logical operation. The value `1` means success on the first attempt. |

### Topic metrics {#topic-metrics}

Topic metrics describe the topic clients inside the application: the reader and the writer. They complement the [server-side topic metrics](../../../observability/metrics/index.md#topics): server-side metrics show the topic state and the consumer lag, while client-side metrics show what happens inside the SDK of a particular application instance.

{% note info %}

Topic metrics are supported in the Java SDK starting from version 2.5.0 and in the C# SDK (`Ydb.Sdk`) starting from version 0.36.0. Other SDKs do not support topic metrics yet.

{% endnote %}

#### Reader metrics {#topic-reader-metrics}

Metrics with the `topic` attribute are published separately for each topic being read. The other metrics describe the reader as a whole and are published without the `topic` attribute.

| Name | Type | Unit | `topic` | Description |
| --- | --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | Counter | `{message}` | Yes | Number of messages received by the SDK from the server. |
| `ydb.topic.reader.received.bytes` | Counter | `By` | No | Size of the received `ReadResponse` messages in bytes. |
| `ydb.topic.reader.delivered.messages` | Counter | `{message}` | Yes | Number of messages delivered by the SDK to application code. |
| `ydb.topic.reader.local_buffer.messages` | Gauge | `{message}` | No | Number of messages in the SDK buffer that have not been delivered to the application yet. |
| `ydb.topic.reader.local_buffer.message_age.max` | Gauge | `s` | No | Age of the oldest message in the SDK buffer that has not been delivered to the application yet. The age is counted from the moment the message is received, before decompression. Equals `0` when the buffer is empty. |
| `ydb.topic.reader.message.processing.duration` | Histogram | `s` | Yes | Time to prepare a message from its receipt by the SDK until it is ready to be delivered to the application, including queues and decompression. |
| `ydb.topic.reader.compression.duration` | Histogram | `s` | Yes | Decompression duration, excluding time spent waiting in a queue. |
| `ydb.topic.reader.credit_balance_bytes` | Gauge | `By` | No | Remaining amount of data the server may send to the reader without a new request from the SDK. |
| `ydb.topic.reader.session.errors` | Counter | `{error}` | No | Number of read stream session errors, followed either by a reconnect or by a final stop of the reader. |
| `ydb.topic.reader.commit.queued` | Counter | `{message}` | Yes | Number of messages in commit requests accepted by the SDK. |
| `ydb.topic.reader.commit.acknowledged` | Counter | `{message}` | Yes | Number of messages whose commit has been acknowledged by the server. |
| `ydb.topic.reader.commit_offset.lag.max` | Gauge | `{message}` | Yes | Maximum gap across partitions between the requested commit offset and the offset acknowledged by the server. |
| `ydb.topic.reader.partition_session.count` | Gauge | `{session}` | Yes | Current number of partition sessions open in the reader. |

The `message.processing.duration` and `compression.duration` metrics are published only for messages compressed with a codec (`codec` is not `RAW`). The C# SDK does not publish these metrics.

#### Writer metrics {#topic-writer-metrics}

A writer writes to a single topic, so all its metrics are published with the `topic` attribute.

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.topic.writer.sending.messages` | Counter | `{message}` | Number of messages accepted by the SDK from the application for sending. Retries and reconnects do not increase the counter. |
| `ydb.topic.writer.sending.bytes` | Counter | `By` | Size of the uncompressed bodies of accepted messages, excluding metadata. |
| `ydb.topic.writer.written.messages` | Counter | `{message}` | Number of messages whose write has been acknowledged by the server, including messages skipped as duplicates and messages written in a transaction. |
| `ydb.topic.writer.session.errors` | Counter | `{error}` | Number of write stream session errors, followed either by a reconnect or by a final stop of the writer. |
| `ydb.topic.writer.buffer.used.bytes` | Gauge | `By` | Occupied size of the writer buffer. |
| `ydb.topic.writer.buffer.limit.bytes` | Gauge | `By` | Configured limit of the writer buffer. |
| `ydb.topic.writer.buffer.wait.duration` | Histogram | `s` | Time spent waiting for free space in the buffer before a message is accepted. |
| `ydb.topic.writer.message.processing.duration` | Histogram | `s` | Time to prepare a message from its acceptance until it is ready to be sent, including queues and compression. |
| `ydb.topic.writer.compression.duration` | Histogram | `s` | Compression duration, excluding time spent waiting in a queue. |
| `ydb.topic.writer.message.ack.duration` | Histogram | `s` | Time from the first send of a message until it is acknowledged by the server. Retries and reconnects do not reset the timer. |
| `ydb.topic.writer.sending.oldest_age` | Gauge | `s` | Age of the oldest message that has been accepted but not yet acknowledged by the server. Equals `0` if there are no such messages. |

The `message.processing.duration` and `compression.duration` metrics are published only when compression is enabled (`codec` is not `RAW`). The C# SDK supports writing only without compression and does not publish these metrics. In the C# SDK, `message.ack.duration` is counted from the moment the message is accepted into the send buffer.

## Attributes {#attributes}

| Name | Applies to | Value |
| --- | --- | --- |
| `database` | `ydb.client.operation.duration`, `ydb.client.operation.failed` | Database name {{ ydb-short-name }}. |
| `endpoint` | `ydb.client.operation.duration`, `ydb.client.operation.failed` | Discovery-endpoint in the format `host:port`. |
| `operation.name` | `ydb.client.operation.duration`, `ydb.client.operation.failed`, `ydb.client.retry.duration`, `ydb.client.retry.attempts` | Client operation name: `ExecuteQuery`, `Commit`, `Rollback`, `CreateSession`. |
| `status_code` | `ydb.client.operation.failed` | Status code {{ ydb-short-name }} (for example, `BAD_REQUEST`, `SCHEME_ERROR`). |
| `ydb.query.session.pool.name` | All `ydb.query.session.*` metrics | Session pool name. By default, it is formed as `<endpoint>/<database>` and configured through the API of a specific SDK. |
| `ydb.query.session.state` | `ydb.query.session.count` | Session state: `idle` or `used`. |

### Topic metric attributes {#topic-attributes}

| Name | Applies to | Value |
| --- | --- | --- |
| `topic` | Reader metrics marked in the [table](#topic-reader-metrics) and all writer metrics | Path of the topic the measurement belongs to. |
| `consumer` | All `ydb.topic.reader.*` metrics | Consumer name. Absent when reading without a consumer. |
| `reader.name` | All `ydb.topic.reader.*` metrics | Reader name set by the application. |
| `writer.name` | All `ydb.topic.writer.*` metrics | Writer name set by the application. |
| `codec` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration` | Message compression codec, for example `gzip` or `zstd`. |
| `outcome` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration` | Operation result: `ok` or `error`. |
| `error.type` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration`, `ydb.topic.*.session.errors` | Error type. For histograms, it is published only with `outcome=error`. For `session.errors`, it is the error category: `transport_error`, `ydb_error`, `session_closed`, and others. |
| `retry_decision` | `ydb.topic.*.session.errors` | SDK decision after the error: `retry` means the session will be reconnected, `stop` means the reader or writer has stopped permanently. |
| `status_code` | `ydb.topic.*.session.errors` | {{ ydb-short-name }} status code the session ended with. |
| `endpoint`, `database` | All topic metrics in the C# SDK | Connection endpoint and database path. The Java SDK does not publish these attributes for topic metrics. |

Reader and writer names are set by the application. The name does not change on reconnect, and writers running at the same time must have different names, otherwise their metrics cannot be told apart. Partition numbers and session identifiers are not included in the attributes to avoid increasing the number of time series.

## Connecting to the SDK {#integration}

{% list tabs %}

- C++

  Include the OpenTelemetry metrics header from {{ ydb-short-name }} C++ SDK and register `MetricRegistry` in `TDriverConfig`:


  ```cpp
  #include <ydb-cpp-sdk/client/driver/driver.h>
  #include <ydb-cpp-sdk/open_telemetry/metrics.h>

  #include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_factory.h>
  #include <opentelemetry/exporters/otlp/otlp_http_metric_exporter_options.h>
  #include <opentelemetry/sdk/metrics/meter_provider.h>
  #include <opentelemetry/sdk/metrics/view/view_registry.h>
  #include <opentelemetry/sdk/metrics/export/periodic_exporting_metric_reader_factory.h>
  #include <opentelemetry/sdk/resource/resource.h>
  #include <opentelemetry/metrics/provider.h>

  namespace sdkmetrics = opentelemetry::sdk::metrics;
  namespace otlp      = opentelemetry::exporter::otlp;
  namespace resource  = opentelemetry::sdk::resource;
  using namespace NYdb;

  // 1. Initialize the OTel metrics provider
  otlp::OtlpHttpMetricExporterOptions opts;
  opts.url = "http://localhost:4318/v1/metrics";

  auto exporter = otlp::OtlpHttpMetricExporterFactory::Create(opts);

  sdkmetrics::PeriodicExportingMetricReaderOptions readerOpts;
  readerOpts.export_interval_millis = std::chrono::milliseconds(5000);
  auto reader = sdkmetrics::PeriodicExportingMetricReaderFactory::Create(
      std::move(exporter), readerOpts);

  auto res = resource::Resource::Create({{"service.name", "my-service"}});
  auto rawProvider = std::make_shared<sdkmetrics::MeterProvider>(
      std::unique_ptr<sdkmetrics::ViewRegistry>(new sdkmetrics::ViewRegistry()), res);
  rawProvider->AddMetricReader(std::move(reader));

  std::shared_ptr<opentelemetry::metrics::MeterProvider> meterProvider = rawProvider;
  opentelemetry::metrics::Provider::SetMeterProvider(meterProvider);

  // 2. Wrap in the YDB metrics registry
  auto ydbMetricRegistry = NMetrics::CreateOtelMetricRegistry(meterProvider);

  // 3. Create a YDB driver with metrics enabled
  auto driverConfig = TDriverConfig()
      .SetEndpoint("localhost:2136")
      .SetDatabase("/local")
      .SetMetricRegistry(ydbMetricRegistry);

  TDriver driver(driverConfig);
  ```


  Metrics and tracing can be enabled together by registering both `MetricRegistry` and `TraceProvider` in `TDriverConfig`.

- Go

  Install the OpenTelemetry adapter for the {{ ydb-short-name }} Go SDK:


  ```bash
  go get github.com/ydb-platform/ydb-go-sdk-otel
  ```


  Configure `MeterProvider`, get `Meter` from it, and pass it to the `ydbOtel.WithMetrics` adapter, which connects to the driver via the `ydb.Open` option. The granularity of collected metrics can be configured via `ydbOtel.WithDetailer`:


  ```go
  package main

  import (
      "context"
      "os"

      "go.opentelemetry.io/otel"
      "go.opentelemetry.io/otel/attribute"
      "go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc"
      "go.opentelemetry.io/otel/sdk/metric"
      "go.opentelemetry.io/otel/sdk/resource"

      "github.com/ydb-platform/ydb-go-sdk/v3"
      "github.com/ydb-platform/ydb-go-sdk/v3/trace"
      ydbOtel "github.com/ydb-platform/ydb-go-sdk-otel"
  )

  func main() {
      ctx := context.Background()

      exporter, err := otlpmetricgrpc.New(ctx,
          otlpmetricgrpc.WithEndpoint("localhost:4317"),
          otlpmetricgrpc.WithInsecure(),
      )
      if err != nil {
          panic(err)
      }
      res, _ := resource.Merge(resource.Default(), resource.NewSchemaless(
          attribute.String("service.name", "my-service"),
      ))
      mp := metric.NewMeterProvider(
          metric.WithReader(metric.NewPeriodicReader(exporter)),
          metric.WithResource(res),
      )
      defer mp.Shutdown(ctx)
      otel.SetMeterProvider(mp)

      db, err := ydb.Open(ctx,
          os.Getenv("YDB_CONNECTION_STRING"),
          ydbOtel.WithMetrics(
              mp.Meter("ydb-go-sdk"),
              ydbOtel.WithDetailer(trace.DetailsAll),
          ),
      )
      if err != nil {
          panic(err)
      }
      defer db.Close(ctx)
  }
  ```

- Java

  {% note info %}

  In the Java SDK, [session pool metrics](#session-pool-metrics) and [topic metrics](#topic-metrics) are currently supported.

  {% endnote %}

  Pass your `OpenTelemetry` to the SDK via the `OpenTelemetryMeter` adapter and the `QueryClient.Builder#withMeter` method:


  ```java
  import io.opentelemetry.api.OpenTelemetry;
  import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
  import io.opentelemetry.sdk.OpenTelemetrySdk;
  import io.opentelemetry.sdk.metrics.SdkMeterProvider;
  import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;

  import tech.ydb.core.grpc.GrpcTransport;
  import tech.ydb.core.metrics.OpenTelemetryMeter;
  import tech.ydb.query.QueryClient;

  SdkMeterProvider meterProvider = SdkMeterProvider.builder()
      .registerMetricReader(PeriodicMetricReader
          .builder(OtlpGrpcMetricExporter.getDefault())
          .build())
      .build();

  OpenTelemetry openTelemetry = OpenTelemetrySdk.builder()
      .setMeterProvider(meterProvider)
      .build();

  try (GrpcTransport transport = GrpcTransport
          .forConnectionString(System.getenv("YDB_CONNECTION_STRING"))
          .build();
       QueryClient queryClient = QueryClient.newClient(transport)
          .withMeter(OpenTelemetryMeter.fromOpenTelemetry(openTelemetry))
          .sessionPoolName("my-app")
          .build()) {
      // Use queryClient
  }
  meterProvider.close();
  ```


  If you have already configured a global `GlobalOpenTelemetry`, you can use `OpenTelemetryMeter.createGlobal()`. `TableClient` also supports `withMeter(...)`.

  **Topic metrics**

  Topic metrics are available starting from version 2.5.0 and are enabled separately for each reader and writer: pass a `Meter` and a name to the `withMeter(meter, name)` method of the `ReaderSettings` or `WriterSettings` builder. The name is required and is published in the `reader.name` and `writer.name` attributes:

  ```java
  import tech.ydb.core.metrics.Meter;
  import tech.ydb.core.metrics.OpenTelemetryMeter;
  import tech.ydb.topic.TopicClient;
  import tech.ydb.topic.read.SyncReader;
  import tech.ydb.topic.settings.ReaderSettings;
  import tech.ydb.topic.settings.TopicReadSettings;
  import tech.ydb.topic.settings.WriterSettings;
  import tech.ydb.topic.write.SyncWriter;

  Meter meter = OpenTelemetryMeter.fromOpenTelemetry(openTelemetry);

  try (TopicClient topicClient = TopicClient.newClient(transport).build()) {
      SyncWriter writer = topicClient.createSyncWriter(WriterSettings.newBuilder()
          .setTopicPath("orders")
          .setProducerId("orders-producer")
          .withMeter(meter, "orders-writer")
          .build());

      SyncReader reader = topicClient.createSyncReader(ReaderSettings.newBuilder()
          .setConsumerName("orders-consumer")
          .addTopic(TopicReadSettings.newBuilder().setPath("orders").build())
          .withMeter(meter, "orders-reader")
          .build());

      // Use writer and reader
  }
  ```

  Readers and writers created without `withMeter(...)` do not publish metrics. The same settings are used for asynchronous clients created with `createAsyncReader` and `createAsyncWriter`.

- Python

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- C#

  Add the NuGet package:


  ```bash
  dotnet add package Ydb.Sdk.OpenTelemetry
  ```


  Register the {{ ydb-short-name }} instrumentation in the OpenTelemetry metrics pipeline:


  ```csharp
  services.AddOpenTelemetry()
      .WithMetrics(builder => builder
          .AddYdb()
          .AddOtlpExporter());
  ```


  Or using a standalone `MeterProvider`:


  ```csharp
  using var meterProvider = Sdk.CreateMeterProviderBuilder()
      .SetResourceBuilder(ResourceBuilder.CreateDefault().AddService("my-service"))
      .AddYdb()
      .AddOtlpExporter()
      .Build();
  ```


  The session pool name is set by the `PoolName=` parameter in the `YdbDataSource` connection string. A full example with load and Grafana is in the SDK repository ( [Ydb.Sdk.AdoNet.OpenTelemetry/Metrics](https://github.com/ydb-platform/ydb-dotnet-sdk/blob/main/examples/Ydb.Sdk.AdoNet.OpenTelemetry/Metrics/Program.cs)).

  **Topic metrics**

  Topic metrics are available in `Ydb.Sdk` starting from version 0.36.0 and are published to a separate `Meter` named `Ydb.Sdk.Topic`. Add it to the metrics pipeline:

  ```csharp
  services.AddOpenTelemetry()
      .WithMetrics(builder => builder
          .AddYdb()
          .AddMeter("Ydb.Sdk.Topic")
          .AddOtlpExporter());
  ```

  Set the reader and writer names with the `ReaderName` and `WriterName` builder properties:

  ```csharp
  using Ydb.Sdk.Topic.Reader;
  using Ydb.Sdk.Topic.Writer;

  await using var writer = new WriterBuilder<string>(connectionString, "orders")
  {
      ProducerId = "orders-producer",
      WriterName = "orders-writer"
  }.Build();

  await using var reader = new ReaderBuilder<string>(connectionString)
  {
      ConsumerName = "orders-consumer",
      ReaderName = "orders-reader",
      SubscribeSettings = { new SubscribeSettings("orders") }
  }.Build();
  ```

  If the name is not set, the SDK generates one in the `reader-N` or `writer-N` format. Such a name changes when the application restarts, so set the name explicitly for dashboards. `WriterName` must be unique among the active writers of the process: creating a second writer with the same name throws `ArgumentException`.

- JavaScript

  Install the {{ ydb-short-name }} JavaScript SDK telemetry package and OpenTelemetry SDK:


  ```bash
  npm install @ydbjs/telemetry @opentelemetry/sdk-node @opentelemetry/exporter-metrics-otlp-http
  ```


  Initialize `NodeSDK` before creating `Driver` and register the instrumentation `@ydbjs/telemetry`:


  ```ts
  import { NodeSDK } from '@opentelemetry/sdk-node'
  import { OTLPMetricExporter } from '@opentelemetry/exporter-metrics-otlp-http'
  import { PeriodicExportingMetricReader } from '@opentelemetry/sdk-metrics'
  import { Driver } from '@ydbjs/core'
  import { query } from '@ydbjs/query'
  import { register } from '@ydbjs/telemetry'

  const sdk = new NodeSDK({
      serviceName: 'my-service',
      metricReader: new PeriodicExportingMetricReader({
          exporter: new OTLPMetricExporter({
              url: 'http://localhost:4318/v1/metrics',
          }),
      }),
  })
  sdk.start()

  // Must be called BEFORE creating the Driver: the package subscribes to
  // diagnostics_channel SDK events and converts them to OTel metrics.
  const instrumentation = register()

  const driver = new Driver(process.env.YDB_CONNECTION_STRING)
  await driver.ready()

  const sql = query(driver)
  await sql`SELECT 1`

  instrumentation.disable()
  await driver.close()
  await sdk.shutdown()
  ```


  Package `@ydbjs/telemetry` subscribes to events `node:diagnostics_channel` from `@ydbjs/core`, `@ydbjs/query`, `@ydbjs/auth`, and `@ydbjs/retry` and publishes metrics from [the list above](#metrics-list). Operation duration is exported as `db.client.operation.duration` (OpenTelemetry semantic conventions), not `ydb.client.operation.duration`. The current number of requests waiting for a session is gauge `ydb.query.session.acquire.pending`, not counter `ydb.query.session.pending_requests`. For more details, see the [JavaScript SDK repository](https://github.com/ydb-platform/ydb-js-sdk).

  In addition, the JavaScript SDK publishes its own retry metrics with names and semantics different from `ydb.client.retry.*`:

  | Name | Type | Unit | Description |
  | --- | --- | --- | --- |
  | `ydb.retry.attempts` | Counter | `{attempt}` | Monotonic counter of retry attempts with outcome tag `ydb.retry.outcome` (e.g., `success`, `retried`). Unlike the `ydb.client.retry.attempts` histogram, it does not show the distribution of the number of attempts per query. |
  | `ydb.retry.duration` | Histogram | `s` | Total duration of the retry cycle, including backoff (analogous to `ydb.client.retry.duration`). |

- Rust

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

  Track progress or vote for support in the Rust SDK: [ydb-rs-sdk#268](https://github.com/ydb-platform/ydb-rs-sdk/issues/268)

- PHP

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

{% endlist %}

## Diagnosing topics with metrics {#topic-diagnostics}

This section describes typical scenarios for diagnosing reading and writing with [topic metrics](#topic-metrics). In the scenarios, metric names are given without the `ydb.topic.reader.` and `ydb.topic.writer.` prefixes.

### Aggregation rules {#topic-aggregation}

| Metrics | Over time | Across application instances |
| --- | --- | --- |
| Counters (`received.*`, `delivered.messages`, `commit.*`, `sending.*`, `written.messages`, `session.errors`) | `rate` | `sum` for the total flow; per instance and name to find the one that lags behind |
| `local_buffer.message_age.max`, `commit_offset.lag.max`, `sending.oldest_age` | Current value and `max_over_time` | `max`, not `sum` |
| `local_buffer.messages`, `partition_session.count` | Current value | Per instance; `sum` gives the total value |
| `buffer.used.bytes`, `buffer.limit.bytes` | Current value | Check the buffer fill level per writer |
| Duration histograms | Quantiles and the number of measurements per interval | Merge buckets; do not average precomputed percentiles |

Histograms contain only completed measurements: for stuck messages, look at the age gauges (`local_buffer.message_age.max`, `sending.oldest_age`). Do not subtract percentiles of different histograms from each other.

The `received.messages` metric is published per topic, while `received.bytes` is published for the reader as a whole. To compare them, first sum `received.messages` over all topics of the same reader with the same `reader.name` and `consumer`.

### The reader reads slowly {#reader-slow}

1. Check the server-side lag using the [`topic.partition.lag_messages_max`](../../../observability/metrics/index.md#topics_partitions) metric. If the value is `0`, there are no unread messages on the server. If it grows, the reader is lagging behind; continue with the SDK metrics.
1. Check `rate(delivered.messages)`: the rate at which the SDK delivers messages to the application.
1. Check `local_buffer.messages` and `local_buffer.message_age.max`. If the buffer contains messages and their age grows, the SDK has already received the data, but the application does not take it fast enough. If the age does not grow, the buffer is moving.
1. Compare `rate(received.messages)`, summed over topics, with `rate(received.bytes)`:

    - both have dropped: the incoming flow from the server has decreased;
    - fewer messages but the same number of bytes: messages have become larger;
    - both are stable, but `rate(delivered.messages)` has dropped: there is a delay inside the SDK after the data is received.

1. Compare `message.processing.duration` and `compression.duration`. If both grow, check the data volume and decompression. If only the processing time grows, check the SDK queues.

The SDK does not measure how long the application code processes a message: this time starts after the message is delivered and is not included in `message.processing.duration`.

### Messages no longer reach the application {#reader-stopped}

1. `rate(delivered.messages)` is `0`: the SDK does not deliver messages to the application.
1. Check `partition_session.count`: whether the application instance has open partition sessions.
1. Check `local_buffer.messages`. If the buffer contains messages and `local_buffer.message_age.max` grows, the data is already in the SDK; check whether the application calls read. If the buffer is empty, the SDK is waiting for data from the server.
1. Check `session.errors`. Errors with `retry_decision="stop"` mean that the reader has stopped permanently. Constantly repeating errors with `retry_decision="retry"` indicate a reconnect loop.
1. Check `credit_balance_bytes`. If it is greater than zero while `rate(received.messages)` and `rate(received.bytes)` are `0`, the SDK is ready to receive data, but the server does not send it; check the server and the network. If it is close to zero while the buffer is empty, the SDK has not requested new data.

### Commit does not progress {#reader-commit}

Compare the growth rates of the counters in the `delivered.messages` → `commit.queued` → `commit.acknowledged` chain:

- `delivered.messages` grows but `commit.queued` does not: the application does not call commit or calls it less often than expected;
- `commit.queued` grows faster than `commit.acknowledged`: commits are waiting to be sent or acknowledged by the server;
- `commit_offset.lag.max` grows: the requested partition offset has not been acknowledged by the server yet.

On the server side, the number of uncommitted messages is shown by the [`topic.partition.committed_lag_messages_max`](../../../observability/metrics/index.md#topics_partitions) metric.

### Partitions are distributed unevenly {#reader-partitions}

Compare `partition_session.count` for the same `topic` across application instances: this shows which instances read many partitions and which are idle.

### Writing has stopped {#writer-stopped}

1. The application writes, but `rate(written.messages)` is `0`: acknowledgements from the server do not arrive.
1. Check `session.errors`: `retry_decision="stop"` means the writer has stopped, repeating errors with `retry_decision="retry"` mean attempts to restore the session.
1. Compare `rate(sending.messages)` and `sending.oldest_age`. If there is an incoming flow and the age grows, the SDK accepts messages, but the oldest one is not acknowledged. If there is no incoming flow, check the write calls and the [buffer fill level](#writer-buffer).

### Messages take long to prepare or to be acknowledged {#writer-slow}

1. Compare `message.processing.duration` and `compression.duration`. If both grow, check the message size and compression. If only the processing time grows, check the SDK queues.
1. If preparation is fast but `sending.oldest_age` grows, the message is waiting for the write stream to become ready or for the server acknowledgement.
1. If `message.ack.duration` grows, check `session.errors`, the network, and the [server-side topic metrics](../../../observability/metrics/index.md#topics).

### One writer is stuck while others keep writing {#writer-stuck}

1. Find the application instance and `writer.name` with the maximum `sending.oldest_age`.
1. For it, compare `rate(sending.messages)` and `rate(written.messages)` over the same interval and check `session.errors`.

The total flow can hide a stopped writer, so do not aggregate metrics over `writer.name` when diagnosing.

### The writer buffer fills up {#writer-buffer}

1. Compare `buffer.used.bytes` with `buffer.limit.bytes`. If there is not enough space for the next message, the write waits for the buffer to free up or fails, depending on the SDK and the write method.
1. Check `buffer.wait.duration`: the time spent waiting for buffer space. A short overflow between metric collections is visible here rather than in `buffer.used.bytes`.
1. Look for the cause of the fill-up in `message.ack.duration`, `message.processing.duration`, and `session.errors`.
1. Compare `rate(sending.messages)` and `rate(sending.bytes)`: growth of both means a higher load, growth of bytes only means a larger average message size.
