# Metrics with OpenTelemetry

{{ ydb-short-name }} SDK instruments Query Service operations and [topic](../../../../concepts/datamodel/topic.md) clients with [OpenTelemetry](https://opentelemetry.io/) metrics, allowing you to observe the client state — operation duration and count, session pool state, reading and writing messages to topics — from application code to gRPC calls to YDB. Metrics are exported via the standard OTLP protocol and are compatible with Prometheus, Grafana, VictoriaMetrics, and any other backend that supports OpenTelemetry.

## List of table metrics {#metrics-list}

### Operation metrics {#operation-metrics}

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.client.operation.duration` | Histogram | `s` | Duration of a single client operation attempt (`ExecuteQuery`, `Commit`, `Rollback`, `CreateSession`). |
| `ydb.client.operation.failed` | Counter | `{operation}` | Number of unsuccessful client operations. |

### Session pool metrics {#session-pool-metrics}

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.query.session.create_time` | Histogram | `s` | Duration of creating a new session. |
| `ydb.query.session.closed` | Counter | `{session}` | Monotonic counter of closed sessions, broken down by reason, since the pool was created. |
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

## List of topic metrics {#topic-metrics}

Topic metrics describe the operation of topic clients inside an application: the reader (Reader) and the writer (Writer). They complement the [server-side topic metrics](../../../observability/metrics/index.md#topics): server-side metrics show the state of the topic and consumer lag, while client-side metrics show what is happening in the SDK of a specific application instance.

### Reader metrics {#topic-reader-metrics}

Metrics with the `topic` attribute are published separately for each topic being read. The remaining metrics describe the Reader as a whole and are published without the `topic` attribute.

| Name | Type | Unit | `topic` | Description |
| --- | --- | --- | --- | --- |
| `ydb.topic.reader.received.messages` | Counter | `{message}` | Yes | Number of messages received by the SDK from the server. |
| `ydb.topic.reader.received.bytes` | Counter | `By` | No | Volume of received `ReadResponse` responses in bytes. |
| `ydb.topic.reader.delivered.messages` | Counter | `{message}` | Yes | Number of messages delivered by the SDK to the application code. |
| `ydb.topic.reader.local_buffer.messages` | Gauge | `{message}` | No | Number of messages in the SDK buffer that have not yet been delivered to the application. |
| `ydb.topic.reader.local_buffer.message_age.max` | Gauge | `s` | No | Age of the oldest message in the SDK buffer that has not yet been delivered to the application. Measured from the moment the message was received, before decompression. Equals `0` when the buffer is empty. |
| `ydb.topic.reader.message.processing.duration` | Histogram | `s` | Yes | Time to prepare a message from receipt by the SDK until it is ready to be delivered to the application, including queues and decompression. |
| `ydb.topic.reader.compression.duration` | Histogram | `s` | Yes | Decompression duration without waiting in queues. |
| `ydb.topic.reader.credit_balance_bytes` | Gauge | `By` | No | Remaining amount of data the server can send to the Reader without a new request from the SDK. |
| `ydb.topic.reader.session.errors` | Counter | `{error}` | No | Number of read streaming session errors — with subsequent reconnection or with the Reader stopping permanently. |
| `ydb.topic.reader.commit.queued` | Counter | `{message}` | Yes | Number of messages in commit requests accepted by the SDK. |
| `ydb.topic.reader.commit.acknowledged` | Counter | `{message}` | Yes | Number of messages whose commit was confirmed by the server. In the Java SDK, the counter grows by the advance of the acknowledged offset, so a repeated commit of an already acknowledged range does not increase it. |
| `ydb.topic.reader.commit_offset.lag.max` | Gauge | `{message}` | Yes | Maximum gap across partitions between the requested and server-confirmed commit offset. |
| `ydb.topic.reader.partition_session.count` | Gauge | `{session}` | Yes | Current number of partition sessions open on the Reader. |

The `message.processing.duration` and `compression.duration` metrics are published only for messages compressed with a codec (`codec` is not `RAW`). The C# SDK does not publish these metrics.

### Writer metrics {#topic-writer-metrics}

A Writer writes to a single topic, so all of its metrics are published with the `topic` attribute.

| Name | Type | Unit | Description |
| --- | --- | --- | --- |
| `ydb.topic.writer.sending.messages` | Counter | `{message}` | Number of messages accepted by the SDK from the application for sending. Retries and reconnections do not increase the counter. |
| `ydb.topic.writer.sending.bytes` | Counter | `By` | Volume of uncompressed bodies of accepted messages, excluding metadata. |
| `ydb.topic.writer.written.messages` | Counter | `{message}` | Number of messages whose write was confirmed by the server, including those skipped as duplicates and those written in transactions. |
| `ydb.topic.writer.session.errors` | Counter | `{error}` | Number of write streaming session errors — with subsequent reconnection or with the Writer stopping permanently. |
| `ydb.topic.writer.buffer.used.bytes` | Gauge | `By` | Occupied volume of the Writer buffer. |
| `ydb.topic.writer.buffer.limit.bytes` | Gauge | `By` | Configured Writer buffer limit. |
| `ydb.topic.writer.buffer.wait.duration` | Histogram | `s` | Time spent waiting for free space in the buffer before a message is accepted. The measurement is recorded only for accepted messages. In the Java SDK, asynchronous writing (`AsyncWriter.send`) does not wait: when there is no space, it immediately throws `QueueOverflowException`, so this metric is not published for it. |
| `ydb.topic.writer.message.processing.duration` | Histogram | `s` | Time to prepare a message from acceptance until it is ready to be sent, including queues and compression. |
| `ydb.topic.writer.compression.duration` | Histogram | `s` | Compression duration without waiting in queues. |
| `ydb.topic.writer.message.ack.duration` | Histogram | `s` | Time from the first send of a message until the server confirms it. Retries and reconnections do not reset the measurement. |
| `ydb.topic.writer.sending.oldest_age` | Gauge | `s` | Age of the oldest message that has been accepted but not yet confirmed by the server. Equals `0` if there are no such messages. |

The `message.processing.duration` and `compression.duration` metrics are published only when compression is enabled (`codec` is not `RAW`). The C# SDK supports writing without compression only and does not publish these metrics. In the C# SDK, `message.ack.duration` is measured from the moment the message is accepted into the send buffer.

## Table attributes {#attributes}

| Name | Applies to | Value |
| --- | --- | --- |
| `database` | `ydb.client.operation.duration`, `ydb.client.operation.failed` | Database name {{ ydb-short-name }}. |
| `endpoint` | `ydb.client.operation.duration`, `ydb.client.operation.failed` | Discovery-endpoint in the format `host:port`. |
| `operation.name` | `ydb.client.operation.duration`, `ydb.client.operation.failed`, `ydb.client.retry.duration`, `ydb.client.retry.attempts` | Client operation name: `ExecuteQuery`, `Commit`, `Rollback`, `CreateSession`. |
| `status_code` | `ydb.client.operation.failed` | Status code {{ ydb-short-name }} (for example, `BAD_REQUEST`, `SCHEME_ERROR`). |
| `ydb.query.session.pool.name` | All `ydb.query.session.*` metrics | Session pool name. By default, it is formed as `<endpoint>/<database>` and configured through the API of a specific SDK. |
| `ydb.query.session.state` | `ydb.query.session.count` | Session state: `idle` or `used`. |
| `reason` | `ydb.query.session.closed` | Reason for closing the session. Possible values are listed below. |

Possible values of the `reason` attribute:

- `pool_idle_timeout`: the pool removed an inactive session after an idle timeout;
- `pool_graceful_shutdown`: the pool shut down gracefully and closed its sessions;
- `client_timeout`: the query result stream exceeded the client transport timeout;
- `client_cancelled`: the client closed an unfinished query result stream;
- `attach_closed`: the server closed an active `AttachSession` stream;
- `transport_error`: the session was removed from service due to a transport error, including an `Unavailable` error during query execution or an `AttachSession` stream error;
- `node_shutdown`: the server notified the client that the node was shutting down gracefully;
- `session_shutdown`: the server notified the client that the session was closing normally;
- `bad_session`: the server returned the `BadSession` or `SessionExpired` status;
- `session_busy`: the server returned the `SessionBusy` status.

Supported `reason` values depend on the SDK: each SDK reports only the session closure reasons its implementation recognizes.

## Topic attributes {#topic-attributes}

| Name | Applies to | Value |
| --- | --- | --- |
| `topic` | Reader metrics marked in the [table](#topic-reader-metrics) and all Writer metrics | Path of the topic the measurement relates to. |
| `consumer` | All `ydb.topic.reader.*` metrics | Consumer name. When reading without a consumer, the attribute is absent. |
| `reader.name` | All `ydb.topic.reader.*` metrics | Reader name set by the application. |
| `writer.name` | All `ydb.topic.writer.*` metrics | Writer name set by the application. |
| `codec` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration` | Message compression codec, for example `gzip` or `zstd`. |
| `outcome` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration` | Operation result: `ok` or `error`. |
| `error.type` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration`, `ydb.topic.*.session.errors` | Error type. For histograms, it is published only when `outcome=error`. For `session.errors`, the error category: `transport_error`, `ydb_error`, `session_closed`, and others. |
| `retry_decision` | `ydb.topic.*.session.errors` | SDK decision after an error: `retry` — the session will be reconnected, `stop` — the Reader or Writer has stopped permanently. |
| `status_code` | `ydb.topic.*.session.errors` | {{ ydb-short-name }} status code with which the session ended. |
| `endpoint`, `database` | All topic metrics in the C# SDK | Connection address and database path. The Java SDK does not publish these attributes for topic metrics. |

Reader and Writer names are set by the application. The name does not change on reconnection, and simultaneously running Writers must be given different names, otherwise their metrics will be indistinguishable. Partition numbers and session IDs are not included in the attributes to avoid increasing the number of time series.

## Connecting to the SDK {#integration}

### Table metrics {#integration-tables}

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

  In the Java SDK, only [session pool metrics](#session-pool-metrics) are currently supported.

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

### Topic metrics {#integration-topics}

{% list tabs %}

- C++

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- Go

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- Java

  Topic metrics are available starting from version 2.5.0 and are enabled separately for each Reader and Writer: pass a `Meter` and a name to the `withMeter(meter, name)` method of the `ReaderSettings` or `WriterSettings` builder. The name is required; it is published in the `reader.name` and `writer.name` attributes. The following example is a fragment: add the imports at the top of the source file, and place the `Meter` creation and the `try (TopicClient ...)` block inside the `try` block of the Java example from the [Table metrics](#integration-tables) section, where `transport` is available. The `meterProvider.close()` call must remain after working with all clients.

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

  Readers and Writers without `withMeter(...)` do not publish metrics. The `withMeter(...)` method is also available on async client builders: the settings are passed to `createAsyncReader` and `createAsyncWriter` in the same way.

- Python

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- C#

  Topic metrics are available in `Ydb.Sdk` starting from version 0.36.0 and are published to a separate `Meter` named `Ydb.Sdk.Topic`. Add it to the metrics pipeline:

  ```csharp
  services.AddOpenTelemetry()
      .WithMetrics(builder => builder
          .AddYdb()
          .AddMeter("Ydb.Sdk.Topic")
          .AddOtlpExporter());
  ```

  Set the Reader and Writer names with the `ReaderName` and `WriterName` properties of the builders:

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

  If the name is not set, the SDK generates it in the format `reader-N` or `writer-N`; such a name changes when the application restarts, so set the name explicitly for dashboards. `WriterName` must be unique among the active Writers of the process: creating a second Writer with the same name fails with an `ArgumentException`.

- JavaScript

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- Rust

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- PHP

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

{% endlist %}

## Diagnosing topics by metrics {#topic-diagnostics}

Scenarios for finding the causes of delays in reading, writing, and acknowledging messages are given in the section ["Diagnosing topic clients by SDK metrics"](../../../../troubleshooting/topic-sdk-metrics.md).

### Aggregation rules {#topic-aggregation}

| Metrics | Over time | Across application instances |
| --- | --- | --- |
| Counters (`received.*`, `delivered.messages`, `commit.*`, `sending.*`, `written.messages`, `session.errors`) | `rate` | `sum` — for the overall flow; by individual instances and names — to find a lagging one |
| `local_buffer.message_age.max`, `commit_offset.lag.max`, `sending.oldest_age` | Current value and `max_over_time` | `max`, not `sum` |
| `local_buffer.messages`, `partition_session.count` | Current value | By individual instances; `sum` gives the total value |
| `buffer.used.bytes`, `buffer.limit.bytes` | Current value | Check fill level by individual Writers |
| Duration histograms | Quantiles and number of measurements per interval | Merge buckets; do not average ready-made percentiles |

Histograms contain only completed measurements: for stuck messages, look at the age (`local_buffer.message_age.max`, `sending.oldest_age`). Do not subtract percentiles of different histograms from each other.

The `received.messages` metric is published by topic, while `received.bytes` is published for the Reader as a whole. To compare them, first sum `received.messages` across all topics of one Reader with the same `reader.name` and `consumer`.
