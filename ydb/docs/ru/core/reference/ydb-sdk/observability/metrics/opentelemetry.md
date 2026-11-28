# Метрики с OpenTelemetry

{{ ydb-short-name }} SDK инструментируют операции Query Service и клиентов [топиков](../../../../concepts/datamodel/topic.md) метриками [OpenTelemetry](https://opentelemetry.io/), позволяя наблюдать состояние клиента — длительность и количество операций, состояние пула сессий, чтение и запись сообщений в топики — от кода приложения до gRPC-вызовов к YDB. Метрики экспортируются по стандартному протоколу OTLP и совместимы с Prometheus, Grafana, VictoriaMetrics и любым другим бэкендом, поддерживающим OpenTelemetry.

## Список метрик {#metrics-list}

### Метрики операций {#operation-metrics}

| Имя                             | Тип       | Единица       | Описание                                                                                                |
|---------------------------------|-----------|---------------|---------------------------------------------------------------------------------------------------------|
| `ydb.client.operation.duration` | Histogram | `s`           | Длительность одной попытки клиентской операции (`ExecuteQuery`, `Commit`, `Rollback`, `CreateSession`). |
| `ydb.client.operation.failed`   | Counter   | `{operation}` | Количество неуспешных клиентских операций.                                                              |

### Метрики пула сессий {#session-pool-metrics}

| Имя                                  | Тип         | Единица     | Описание                                                              |
|--------------------------------------|-------------|-------------|-----------------------------------------------------------------------|
| `ydb.query.session.create_time`      | Histogram   | `s`         | Длительность создания новой сессии.                                   |
| `ydb.query.session.closed`           | Counter     | `{session}` | Монотонный счётчик закрытых сессий, разделённый по причинам закрытия, с момента создания пула. |
| `ydb.query.session.pending_requests` | Counter     | `{request}` | Монотонный счётчик запросов на получение сессии, попавших в очередь ожидания, с момента создания пула. |
| `ydb.query.session.timeouts`         | Counter     | `{timeout}` | Монотонный счётчик таймаутов при ожидании свободной сессии, с момента создания пула.                   |
| `ydb.query.session.count`            | Gauge       | `{session}` | Текущее количество сессий в пуле, разделённое по состояниям.          |
| `ydb.query.session.min`              | Gauge       | `{session}` | Настроенный минимальный размер пула сессий.                           |
| `ydb.query.session.max`              | Gauge       | `{session}` | Настроенный максимальный размер пула сессий.                          |

### Метрики повторных попыток {#retry-metrics}

| Имя                          | Тип       | Единица     | Описание                                                                                                                            |
|------------------------------|-----------|-------------|-------------------------------------------------------------------------------------------------------------------------------------|
| `ydb.client.retry.duration`  | Histogram | `s`         | Полная видимая клиенту длительность логической операции, выполненной через политику повторов, включая все попытки и задержки backoff. |
| `ydb.client.retry.attempts`  | Histogram | `{attempt}` | Распределение числа попыток на одну логическую операцию. Значение `1` означает успех с первой попытки.                               |

### Метрики топиков {#topic-metrics}

Метрики топиков описывают работу клиентов топиков внутри приложения: читателя (Reader) и писателя (Writer). Они дополняют [серверные метрики топиков](../../../observability/metrics/index.md#topics): серверные метрики показывают состояние топика и отставание консьюмера, а клиентские — что происходит в SDK конкретного экземпляра приложения.

{% note info %}

Метрики топиков поддерживаются в Java SDK начиная с версии 2.5.0 и в C# SDK (`Ydb.Sdk`) начиная с версии 0.36.0. В остальных SDK метрики топиков пока не поддерживаются.

{% endnote %}

#### Метрики Reader {#topic-reader-metrics}

Метрики с атрибутом `topic` публикуются отдельно для каждого читаемого топика. Остальные метрики описывают Reader целиком и публикуются без атрибута `topic`.

| Имя | Тип | Единица | `topic` | Описание |
|-----|-----|---------|---------|----------|
| `ydb.topic.reader.received.messages` | Counter | `{message}` | Да | Количество сообщений, полученных SDK от сервера. |
| `ydb.topic.reader.received.bytes` | Counter | `By` | Нет | Объём полученных ответов `ReadResponse` в байтах. |
| `ydb.topic.reader.delivered.messages` | Counter | `{message}` | Да | Количество сообщений, отданных SDK коду приложения. |
| `ydb.topic.reader.local_buffer.messages` | Gauge | `{message}` | Нет | Количество сообщений в буфере SDK, ещё не отданных приложению. |
| `ydb.topic.reader.local_buffer.message_age.max` | Gauge | `s` | Нет | Возраст самого старого сообщения в буфере SDK, ещё не отданного приложению. Отсчитывается от момента получения сообщения, до декомпрессии. При пустом буфере равен `0`. |
| `ydb.topic.reader.message.processing.duration` | Histogram | `s` | Да | Время подготовки сообщения от получения SDK до готовности к выдаче приложению, включая очереди и декомпрессию. |
| `ydb.topic.reader.compression.duration` | Histogram | `s` | Да | Длительность декомпрессии без ожидания в очереди. |
| `ydb.topic.reader.credit_balance_bytes` | Gauge | `By` | Нет | Остаток объёма данных, который сервер может передать Reader без нового запроса от SDK. |
| `ydb.topic.reader.session.errors` | Counter | `{error}` | Нет | Количество ошибок потоковой сессии чтения — с последующим переподключением или с окончательной остановкой Reader. |
| `ydb.topic.reader.commit.queued` | Counter | `{message}` | Да | Количество сообщений в запросах commit, принятых SDK. |
| `ydb.topic.reader.commit.acknowledged` | Counter | `{message}` | Да | Количество сообщений, commit которых подтвердил сервер. |
| `ydb.topic.reader.commit_offset.lag.max` | Gauge | `{message}` | Да | Максимальный по партициям разрыв между запрошенным и подтверждённым сервером offset commit. |
| `ydb.topic.reader.partition_session.count` | Gauge | `{session}` | Да | Текущее количество сессий партиций, открытых у Reader. |

Метрики `message.processing.duration` и `compression.duration` публикуются только для сообщений, сжатых кодеком (`codec` не равен `RAW`). C# SDK эти метрики не публикует.

#### Метрики Writer {#topic-writer-metrics}

Writer пишет в один топик, поэтому все его метрики публикуются с атрибутом `topic`.

| Имя | Тип | Единица | Описание |
|-----|-----|---------|----------|
| `ydb.topic.writer.sending.messages` | Counter | `{message}` | Количество сообщений, принятых SDK от приложения на отправку. Повторные попытки и переподключения счётчик не увеличивают. |
| `ydb.topic.writer.sending.bytes` | Counter | `By` | Объём несжатых тел принятых сообщений, без метаданных. |
| `ydb.topic.writer.written.messages` | Counter | `{message}` | Количество сообщений, запись которых подтвердил сервер, включая пропущенные как дубликаты и записанные в транзакции. |
| `ydb.topic.writer.session.errors` | Counter | `{error}` | Количество ошибок потоковой сессии записи — с последующим переподключением или с окончательной остановкой Writer. |
| `ydb.topic.writer.buffer.used.bytes` | Gauge | `By` | Занятый объём буфера Writer. |
| `ydb.topic.writer.buffer.limit.bytes` | Gauge | `By` | Настроенный лимит буфера Writer. |
| `ydb.topic.writer.buffer.wait.duration` | Histogram | `s` | Время ожидания свободного места в буфере до приёма сообщения. |
| `ydb.topic.writer.message.processing.duration` | Histogram | `s` | Время подготовки сообщения от приёма до готовности к отправке, включая очереди и сжатие. |
| `ydb.topic.writer.compression.duration` | Histogram | `s` | Длительность сжатия без ожидания в очереди. |
| `ydb.topic.writer.message.ack.duration` | Histogram | `s` | Время от первой отправки сообщения до подтверждения сервером. Повторные попытки и переподключения отсчёт не сбрасывают. |
| `ydb.topic.writer.sending.oldest_age` | Gauge | `s` | Возраст самого старого принятого, но ещё не подтверждённого сервером сообщения. Если таких сообщений нет, равен `0`. |

Метрики `message.processing.duration` и `compression.duration` публикуются только при включённом сжатии (`codec` не равен `RAW`). C# SDK поддерживает запись только без сжатия и эти метрики не публикует. В C# SDK отсчёт `message.ack.duration` начинается с момента приёма сообщения в буфер отправки.

## Атрибуты {#attributes}

| Имя                           | Применяется к                                                  | Значение                                                                                                        |
|-------------------------------|----------------------------------------------------------------|-----------------------------------------------------------------------------------------------------------------|
| `database`                    | `ydb.client.operation.duration`, `ydb.client.operation.failed` | Имя базы данных {{ ydb-short-name }}.                                                                           |
| `endpoint`                    | `ydb.client.operation.duration`, `ydb.client.operation.failed` | Discovery-endpoint в формате `host:port`.                                                                       |
| `operation.name`              | `ydb.client.operation.duration`, `ydb.client.operation.failed`, `ydb.client.retry.duration`, `ydb.client.retry.attempts` | Имя клиентской операции: `ExecuteQuery`, `Commit`, `Rollback`, `CreateSession`.                                 |
| `status_code`                 | `ydb.client.operation.failed`                                  | Код статуса {{ ydb-short-name }} (например, `BAD_REQUEST`, `SCHEME_ERROR`).                                     |
| `ydb.query.session.pool.name` | Все метрики `ydb.query.session.*`                              | Имя пула сессий. По умолчанию формируется как `<endpoint>/<database>`; настраивается через API конкретного SDK. |
| `ydb.query.session.state`     | `ydb.query.session.count`                                      | Состояние сессии: `idle` или `used`.                                                                            |
| `reason`                      | `ydb.query.session.closed`                                     | Причина закрытия сессии. Допустимые значения перечислены ниже.                                                  |

Допустимые значения атрибута `reason`:

- `pool_idle_timeout` — пул удалил неактивную сессию по таймауту;
- `pool_graceful_shutdown` — пул штатно завершил работу и закрыл свои сессии;
- `client_timeout` — поток результатов запроса превысил клиентский транспортный таймаут;
- `client_cancelled` — клиент закрыл незавершённый поток результатов запроса;
- `attach_closed` — сервер закрыл работающий поток `AttachSession`;
- `transport_error` — сессия выведена из работы из-за транспортной ошибки, в том числе ошибки `Unavailable` при выполнении запроса или ошибки потока `AttachSession`;
- `node_shutdown` — сервер сообщил клиенту о штатном завершении работы узла;
- `session_shutdown` — сервер сообщил клиенту о штатном завершении сессии;
- `bad_session` — сервер вернул статус `BadSession` или `SessionExpired`;
- `session_busy` — сервер вернул статус `SessionBusy`.

Поддерживаемые значения `reason` зависят от SDK: каждый SDK передаёт только те причины закрытия сессии, которые распознаёт его реализация.

### Атрибуты метрик топиков {#topic-attributes}

| Имя | Применяется к | Значение |
|-----|---------------|----------|
| `topic` | Метрики Reader, отмеченные в [таблице](#topic-reader-metrics), и все метрики Writer | Путь топика, к которому относится измерение. |
| `consumer` | Все метрики `ydb.topic.reader.*` | Имя консьюмера. При чтении без консьюмера атрибут отсутствует. |
| `reader.name` | Все метрики `ydb.topic.reader.*` | Имя Reader, заданное приложением. |
| `writer.name` | Все метрики `ydb.topic.writer.*` | Имя Writer, заданное приложением. |
| `codec` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration` | Кодек сжатия сообщения, например `gzip` или `zstd`. |
| `outcome` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration` | Результат операции: `ok` или `error`. |
| `error.type` | `ydb.topic.*.message.processing.duration`, `ydb.topic.*.compression.duration`, `ydb.topic.*.session.errors` | Тип ошибки. Для гистограмм публикуется только при `outcome=error`. Для `session.errors` — категория ошибки: `transport_error`, `ydb_error`, `session_closed` и другие. |
| `retry_decision` | `ydb.topic.*.session.errors` | Решение SDK после ошибки: `retry` — сессия будет переподключена, `stop` — Reader или Writer окончательно остановлен. |
| `status_code` | `ydb.topic.*.session.errors` | Код статуса {{ ydb-short-name }}, с которым завершилась сессия. |
| `endpoint`, `database` | Все метрики топиков в C# SDK | Адрес подключения и путь базы данных. Java SDK эти атрибуты для метрик топиков не публикует. |

Имена Reader и Writer задаёт приложение. Имя не меняется при переподключении, а одновременно работающим Writer нужно задавать разные имена, иначе их метрики будут неразличимы. Номера партиций и идентификаторы сессий в атрибуты не входят, чтобы не увеличивать число временных рядов.

## Подключение к SDK {#integration}

{% list tabs %}

- C++

  Подключите заголовок метрик OpenTelemetry из {{ ydb-short-name }} C++ SDK и зарегистрируйте `MetricRegistry` в `TDriverConfig`:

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

  // 1. Инициализируем провайдер метрик OTel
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

  // 2. Оборачиваем в регистратор метрик YDB
  auto ydbMetricRegistry = NMetrics::CreateOtelMetricRegistry(meterProvider);

  // 3. Создаём драйвер YDB с включёнными метриками
  auto driverConfig = TDriverConfig()
      .SetEndpoint("localhost:2136")
      .SetDatabase("/local")
      .SetMetricRegistry(ydbMetricRegistry);

  TDriver driver(driverConfig);
  ```

  Метрики и трассировку можно подключить вместе, зарегистрировав в `TDriverConfig` одновременно `MetricRegistry` и `TraceProvider`.

- Go

  Установите адаптер OpenTelemetry для {{ ydb-short-name }} Go SDK:

  ```bash
  go get github.com/ydb-platform/ydb-go-sdk-otel
  ```

  Настройте `MeterProvider`, получите из него `Meter` и передайте его в адаптер `ydbOtel.WithMetrics`, который подключается к драйверу через опцию `ydb.Open`. Детализацию собираемых метрик можно настроить через `ydbOtel.WithDetailer`:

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

  В Java SDK на данный момент поддерживаются [метрики пула сессий](#session-pool-metrics) и [метрики топиков](#topic-metrics).

  {% endnote %}

  Передайте свой `OpenTelemetry` в SDK через адаптер `OpenTelemetryMeter` и метод `QueryClient.Builder#withMeter`:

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
      // Используйте queryClient
  }
  meterProvider.close();
  ```

  Если уже настроен глобальный `GlobalOpenTelemetry`, можно использовать `OpenTelemetryMeter.createGlobal()`. `TableClient` также поддерживает `withMeter(...)`.

  **Метрики топиков**

  Метрики топиков доступны начиная с версии 2.5.0 и включаются отдельно для каждого Reader и Writer: передайте `Meter` и имя в метод `withMeter(meter, name)` билдера `ReaderSettings` или `WriterSettings`. Имя обязательно, оно публикуется в атрибутах `reader.name` и `writer.name`:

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

      // Используйте writer и reader
  }
  ```

  Reader и Writer без `withMeter(...)` метрики не публикуют. Метод `withMeter(...)` есть и у билдеров асинхронных клиентов: настройки передаются в `createAsyncReader` и `createAsyncWriter` так же.

- Python

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- C#

  Добавьте NuGet-пакет:

  ```bash
  dotnet add package Ydb.Sdk.OpenTelemetry
  ```

  Зарегистрируйте инструментацию {{ ydb-short-name }} в конвейере OpenTelemetry-метрик:

  ```csharp
  services.AddOpenTelemetry()
      .WithMetrics(builder => builder
          .AddYdb()
          .AddOtlpExporter());
  ```

  Или с использованием standalone `MeterProvider`:

  ```csharp
  using var meterProvider = Sdk.CreateMeterProviderBuilder()
      .SetResourceBuilder(ResourceBuilder.CreateDefault().AddService("my-service"))
      .AddYdb()
      .AddOtlpExporter()
      .Build();
  ```

  Имя пула сессий задаётся параметром `PoolName=` в строке подключения `YdbDataSource`. Полный пример с нагрузкой и Grafana — в репозитории SDK ([Ydb.Sdk.AdoNet.OpenTelemetry/Metrics](https://github.com/ydb-platform/ydb-dotnet-sdk/blob/main/examples/Ydb.Sdk.AdoNet.OpenTelemetry/Metrics/Program.cs)).

  **Метрики топиков**

  Метрики топиков доступны в `Ydb.Sdk` начиная с версии 0.36.0 и публикуются в отдельный `Meter` с именем `Ydb.Sdk.Topic`. Добавьте его в конвейер метрик:

  ```csharp
  services.AddOpenTelemetry()
      .WithMetrics(builder => builder
          .AddYdb()
          .AddMeter("Ydb.Sdk.Topic")
          .AddOtlpExporter());
  ```

  Задайте имена Reader и Writer свойствами `ReaderName` и `WriterName` билдеров:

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

  Если имя не задано, SDK сгенерирует его в формате `reader-N` или `writer-N`; такое имя меняется при перезапуске приложения, поэтому для дашбордов задавайте имя явно. `WriterName` должно быть уникальным среди активных Writer процесса: создание второго Writer с тем же именем завершается исключением `ArgumentException`.

- JavaScript

  Установите пакет телеметрии {{ ydb-short-name }} JavaScript SDK и OpenTelemetry SDK:

  ```bash
  npm install @ydbjs/telemetry @opentelemetry/sdk-node @opentelemetry/exporter-metrics-otlp-http
  ```

  Инициализируйте `NodeSDK` до создания `Driver` и зарегистрируйте инструментацию `@ydbjs/telemetry`:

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

  // Должно быть вызвано ДО создания Driver: пакет подписывается на
  // diagnostics_channel события SDK и преобразует их в OTel metrics.
  const instrumentation = register()

  const driver = new Driver(process.env.YDB_CONNECTION_STRING)
  await driver.ready()

  const sql = query(driver)
  await sql`SELECT 1`

  instrumentation.disable()
  await driver.close()
  await sdk.shutdown()
  ```

  Пакет `@ydbjs/telemetry` подписывается на события `node:diagnostics_channel` из `@ydbjs/core`, `@ydbjs/query`, `@ydbjs/auth` и `@ydbjs/retry` и публикует метрики из [списка выше](#metrics-list). Длительность операций экспортируется как `db.client.operation.duration` (семантические конвенции OpenTelemetry), а не `ydb.client.operation.duration`. Текущее число ожидающих сессию запросов — gauge `ydb.query.session.acquire.pending`, а не counter `ydb.query.session.pending_requests`. Подробнее см. [репозиторий JavaScript SDK](https://github.com/ydb-platform/ydb-js-sdk).

  Кроме того, JavaScript SDK публикует собственные метрики повторных попыток с именами и семантикой, отличными от `ydb.client.retry.*`:

  | Имя                   | Тип       | Единица     | Описание                                                                                                                                              |
  |-----------------------|-----------|-------------|-------------------------------------------------------------------------------------------------------------------------------------------------------|
  | `ydb.retry.attempts`  | Counter   | `{attempt}` | Монотонный счётчик попыток повторного выполнения с тегом исхода `ydb.retry.outcome` (например, `success`, `retried`). В отличие от гистограммы `ydb.client.retry.attempts`, не показывает распределение числа попыток на один запрос. |
  | `ydb.retry.duration`  | Histogram | `s`         | Суммарная длительность цикла повторных попыток, включая backoff (аналог `ydb.client.retry.duration`).                                                  |

- Rust

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

  Отслеживать прогресс или проголосовать за поддержку в Rust SDK: [ydb-rs-sdk#268](https://github.com/ydb-platform/ydb-rs-sdk/issues/268)

- PHP

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

{% endlist %}

## Диагностика топиков по метрикам {#topic-diagnostics}

Ниже описаны типовые сценарии диагностики чтения и записи по [метрикам топиков](#topic-metrics). В сценариях имена метрик указаны без префиксов `ydb.topic.reader.` и `ydb.topic.writer.`.

### Правила агрегации {#topic-aggregation}

| Метрики | Во времени | Между экземплярами приложения |
|---------|-------------|-----------------------------------|
| Счётчики (`received.*`, `delivered.messages`, `commit.*`, `sending.*`, `written.messages`, `session.errors`) | `rate` | `sum` — для общего потока; по отдельным экземплярам и именам — для поиска отстающего |
| `local_buffer.message_age.max`, `commit_offset.lag.max`, `sending.oldest_age` | Текущее значение и `max_over_time` | `max`, не `sum` |
| `local_buffer.messages`, `partition_session.count` | Текущее значение | По отдельным экземплярам; `sum` даёт общее значение |
| `buffer.used.bytes`, `buffer.limit.bytes` | Текущее значение | Заполненность проверяйте по отдельным Writer |
| Гистограммы длительностей | Квантили и число измерений за интервал | Объединяйте бакеты; не усредняйте готовые перцентили |

Гистограммы содержат только завершённые измерения: для зависших сообщений смотрите возраст (`local_buffer.message_age.max`, `sending.oldest_age`). Не вычитайте перцентили разных гистограмм друг из друга.

Метрика `received.messages` публикуется по топикам, а `received.bytes` — для Reader целиком. Чтобы сравнить их, сначала просуммируйте `received.messages` по всем топикам одного Reader с одинаковыми `reader.name` и `consumer`.

### Reader читает медленно {#reader-slow}

1. Проверьте отставание на сервере по метрике [`topic.partition.lag_messages_max`](../../../observability/metrics/index.md#topics_partitions). Если значение равно `0`, непрочитанных сообщений на сервере нет. Если оно растёт, Reader отстаёт — перейдите к метрикам SDK.
1. Проверьте `rate(delivered.messages)` — скорость, с которой SDK отдаёт сообщения приложению.
1. Проверьте `local_buffer.messages` и `local_buffer.message_age.max`. Если в буфере есть сообщения и их возраст растёт, SDK уже получил данные, но приложение не успевает их забирать. Если возраст не растёт, буфер движется.
1. Сравните `rate(received.messages)`, просуммированный по топикам, с `rate(received.bytes)`:

    - оба снизились — уменьшился входящий поток с сервера;
    - сообщений стало меньше, а байтов столько же — сообщения стали крупнее;
    - оба стабильны, а `rate(delivered.messages)` снизился — задержка внутри SDK после приёма данных.

1. Сравните `message.processing.duration` и `compression.duration`. Если растут обе, проверьте объём данных и работу декомпрессии. Если растёт только время обработки, проверьте очереди SDK.

SDK не измеряет время обработки сообщения в коде приложения: оно начинается после выдачи сообщения и не входит в `message.processing.duration`.

### Сообщения перестали поступать приложению {#reader-stopped}

1. `rate(delivered.messages)` равен `0` — SDK не отдаёт сообщения приложению.
1. Проверьте `partition_session.count`: есть ли у экземпляра приложения открытые сессии партиций.
1. Проверьте `local_buffer.messages`. Если сообщения в буфере есть и `local_buffer.message_age.max` растёт, данные уже в SDK — проверьте, вызывает ли приложение чтение. Если буфер пуст, SDK ждёт данные от сервера.
1. Проверьте `session.errors`. Ошибки с `retry_decision="stop"` означают, что Reader окончательно остановлен. Постоянно повторяющиеся ошибки с `retry_decision="retry"` — цикл переподключений.
1. Проверьте `credit_balance_bytes`. Если он больше нуля, а `rate(received.messages)` и `rate(received.bytes)` равны `0`, SDK готов принимать данные, но сервер их не передаёт — проверьте сервер и сеть. Если он около нуля при пустом буфере, SDK не запросил новые данные.

### Commit не продвигается {#reader-commit}

Сравните скорость роста счётчиков в цепочке `delivered.messages` → `commit.queued` → `commit.acknowledged`:

- `delivered.messages` растёт, а `commit.queued` нет — приложение не вызывает commit или вызывает его реже ожидаемого;
- `commit.queued` растёт быстрее `commit.acknowledged` — commit ждёт отправки или подтверждения сервера;
- `commit_offset.lag.max` растёт — запрошенный offset партиции ещё не подтверждён сервером.

На стороне сервера число незакоммиченных сообщений показывает метрика [`topic.partition.committed_lag_messages_max`](../../../observability/metrics/index.md#topics_partitions).

### Партиции распределены неравномерно {#reader-partitions}

Сравните `partition_session.count` для одного и того же `topic` по экземплярам приложения: так видно, какие экземпляры читают много партиций, а какие простаивают.

### Запись остановилась {#writer-stopped}

1. Приложение пишет, но `rate(written.messages)` равен `0` — подтверждения от сервера не приходят.
1. Проверьте `session.errors`: `retry_decision="stop"` означает остановку Writer, повторяющиеся ошибки с `retry_decision="retry"` — попытки восстановить сессию.
1. Сопоставьте `rate(sending.messages)` и `sending.oldest_age`. Если входящий поток есть и возраст растёт, SDK принимает сообщения, но самое старое не подтверждено. Если входящего потока нет, проверьте вызовы записи и [заполнение буфера](#writer-buffer).

### Сообщения долго готовятся или ждут подтверждения {#writer-slow}

1. Сравните `message.processing.duration` и `compression.duration`. Если растут обе, проверьте размер сообщений и работу сжатия. Если растёт только время обработки, проверьте очереди SDK.
1. Если подготовка быстрая, но `sending.oldest_age` растёт, сообщение ждёт готовности потока записи или подтверждения сервера.
1. Если растёт `message.ack.duration`, проверьте `session.errors`, сеть и [серверные метрики топика](../../../observability/metrics/index.md#topics).

### Один Writer завис, остальные пишут {#writer-stuck}

1. Найдите экземпляр приложения и `writer.name` с максимальным `sending.oldest_age`.
1. Для него сравните `rate(sending.messages)` и `rate(written.messages)` за один интервал и проверьте `session.errors`.

Общий поток может скрыть остановку одного Writer, поэтому для диагностики не агрегируйте метрики по `writer.name`.

### Буфер Writer заполняется {#writer-buffer}

1. Сравните `buffer.used.bytes` с `buffer.limit.bytes`. Если места для следующего сообщения не хватает, запись ждёт освобождения буфера или завершается ошибкой — в зависимости от SDK и способа записи.
1. Проверьте `buffer.wait.duration` — время ожидания места в буфере. Короткое переполнение между сборами метрик видно именно здесь, а не по `buffer.used.bytes`.
1. Причину заполнения ищите в `message.ack.duration`, `message.processing.duration` и `session.errors`.
1. Сравните `rate(sending.messages)` и `rate(sending.bytes)`: рост обоих означает рост нагрузки, рост только байтов — увеличение среднего размера сообщения.
