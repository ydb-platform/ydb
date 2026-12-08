# Метрики топиков с OpenTelemetry

{{ ydb-short-name }} SDK позволяют наблюдать работу клиентов [топиков](../../../../concepts/datamodel/topic.md) с помощью метрик [OpenTelemetry](https://opentelemetry.io/). Метрики описывают чтение и запись сообщений внутри приложения и экспортируются по протоколу OTLP (OpenTelemetry Protocol).

## Список метрик топиков {#topic-metrics}

Метрики топиков описывают работу клиентов топиков внутри приложения: читателя (Reader) и писателя (Writer). Они дополняют [серверные метрики топиков](../../../observability/metrics/index.md#topics): серверные метрики показывают состояние топика и отставание консьюмера, а клиентские — что происходит в SDK конкретного экземпляра приложения.

### Метрики Reader {#topic-reader-metrics}

Метрики с атрибутом `topic` публикуются отдельно для каждого читаемого топика. Остальные метрики описывают Reader целиком и публикуются без атрибута `topic`. В C# SDK метрики `commit_offset.lag.max` и `partition_session.count` описывают Reader целиком и публикуются без атрибута `topic`.

| Имя | Тип | Единица | `topic` | Описание |
|-----|-----|---------|---------|----------|
| `ydb.topic.reader.received.messages` | Counter | `{message}` | Да | Количество сообщений, принятых SDK для активных сессий партиций. |
| `ydb.topic.reader.received.bytes` | Counter | `By` | Нет | Объём полученных ответов `ReadResponse` в байтах. |
| `ydb.topic.reader.delivered.messages` | Counter | `{message}` | Да | Количество сообщений, отданных SDK коду приложения. |
| `ydb.topic.reader.local_buffer.messages` | Gauge | `{message}` | Нет | Количество сообщений в буфере SDK, ещё не отданных приложению. |
| `ydb.topic.reader.local_buffer.message_age.max` | Gauge | `s` | Нет | Возраст самых старых данных, удерживаемых в буфере SDK. Отсчитывается от момента получения данных, до декомпрессии. Особенности C# SDK описаны ниже. |
| `ydb.topic.reader.message.processing.duration` | Histogram | `s` | Да | Время подготовки сообщения от получения SDK до готовности к выдаче приложению, включая очереди и декомпрессию. |
| `ydb.topic.reader.compression.duration` | Histogram | `s` | Да | Длительность декомпрессии без ожидания в очереди. |
| `ydb.topic.reader.credit_balance_bytes` | Gauge | `By` | Нет | Остаток объёма данных, который сервер может передать Reader без нового запроса от SDK. |
| `ydb.topic.reader.session.errors` | Counter | `{error}` | Нет | Количество ошибок потоковой сессии чтения — с последующим переподключением или с окончательной остановкой Reader. |
| `ydb.topic.reader.commit.queued` | Counter | `{message}` | Да | Количество сообщений в запросах commit, принятых SDK. |
| `ydb.topic.reader.commit.acknowledged` | Counter | `{message}` | Да | Количество сообщений, commit которых подтвердил сервер. |
| `ydb.topic.reader.commit_offset.lag.max` | Gauge | `{message}` | Да в Java SDK; нет в C# SDK | Максимальный по партициям разрыв между запрошенным и подтверждённым сервером offset commit. |
| `ydb.topic.reader.partition_session.count` | Gauge | `{session}` | Да в Java SDK; нет в C# SDK | Текущее количество сессий партиций, открытых у Reader. |

В C# SDK `local_buffer.message_age.max` показывает возраст удерживаемого пакета сообщений. Значение может расти после выдачи последнего сообщения пакета, пока следующий вызов чтения не удалит пакет из внутреннего буфера. Оценивайте эту метрику вместе с `local_buffer.messages`.

Метрики `message.processing.duration` и `compression.duration` публикуются только для сообщений, сжатых кодеком (`codec` не равен `RAW`). C# SDK эти метрики не публикует.

### Метрики Writer {#topic-writer-metrics}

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
| `ydb.topic.writer.sending.oldest_age` | Gauge | `s` | Возраст самого старого сообщения в буфере ожидания подтверждений, отсчитываемый от приёма сообщения SDK. Сообщения, ожидающие подготовки или первой передачи в сессию записи, в эту метрику не входят. При пустом буфере ожидания подтверждений значение равно `0`. |

В Java SDK метрика `compression.duration` публикуется только при включённом сжатии (`codec` не равен `RAW`), а `message.processing.duration` публикуется и для `RAW`. C# SDK поддерживает запись только без сжатия и эти метрики не публикует. В C# SDK отсчёт `message.ack.duration` начинается с момента приёма сообщения в буфер отправки.

## Атрибуты топиков {#topic-attributes}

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

## Подключение к SDK {#integration-topics}

{% list tabs %}

- C++

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- Go

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- Java

  Добавьте зависимости Maven:

  ```xml
  <dependency>
      <groupId>tech.ydb</groupId>
      <artifactId>ydb-sdk-topic</artifactId>
      <version>2.5.0</version>
  </dependency>
  <dependency>
      <groupId>io.opentelemetry</groupId>
      <artifactId>opentelemetry-sdk</artifactId>
      <version>1.59.0</version>
  </dependency>
  <dependency>
      <groupId>io.opentelemetry</groupId>
      <artifactId>opentelemetry-exporter-otlp</artifactId>
      <version>1.59.0</version>
  </dependency>
  ```

  Метрики топиков доступны начиная с версии 2.5.0 и включаются отдельно для каждого Reader и Writer: передайте `Meter` и имя в метод `withMeter(meter, name)` билдера `ReaderSettings` или `WriterSettings`. Имя обязательно, оно публикуется в атрибутах `reader.name` и `writer.name`. Пример ниже настраивает экспорт метрик по OTLP и создаёт Reader и Writer для топика `orders`. Создайте топик и консьюмер `orders-consumer` заранее, как описано в разделе [Работа с топиками](../../topic.md). Задайте строку подключения в переменной окружения `YDB_CONNECTION_STRING`. Добавьте импорты в начало исходного файла, а исполняемую часть примера поместите в метод приложения.

  ```java
  import io.opentelemetry.api.OpenTelemetry;
  import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
  import io.opentelemetry.sdk.OpenTelemetrySdk;
  import io.opentelemetry.sdk.metrics.SdkMeterProvider;
  import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
  import tech.ydb.core.grpc.GrpcTransport;
  import java.util.concurrent.TimeUnit;

  import tech.ydb.core.metrics.Meter;
  import tech.ydb.core.metrics.OpenTelemetryMeter;
  import tech.ydb.topic.TopicClient;
  import tech.ydb.topic.read.SyncReader;
  import tech.ydb.topic.settings.ReaderSettings;
  import tech.ydb.topic.settings.TopicReadSettings;
  import tech.ydb.topic.settings.WriterSettings;
  import tech.ydb.topic.write.SyncWriter;

  SdkMeterProvider meterProvider = SdkMeterProvider.builder()
      .registerMetricReader(PeriodicMetricReader
          .builder(OtlpGrpcMetricExporter.getDefault())
          .build())
      .build();
  OpenTelemetry openTelemetry = OpenTelemetrySdk.builder()
      .setMeterProvider(meterProvider)
      .build();
  Meter meter = OpenTelemetryMeter.fromOpenTelemetry(openTelemetry);

  try (GrpcTransport transport = GrpcTransport
          .forConnectionString(System.getenv("YDB_CONNECTION_STRING"))
          .build();
       TopicClient topicClient = TopicClient.newClient(transport).build()) {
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

      try {
          writer.initAndWait();
          reader.initAndWait();
          // Используйте writer и reader
      } finally {
          try {
              reader.shutdown();
          } finally {
              writer.shutdown(30, TimeUnit.SECONDS);
          }
      }
  } finally {
      meterProvider.close();
  }
  ```

  Метод, в который помещён пример, должен обрабатывать исключения или содержать `throws Exception`.

  Reader и Writer без `withMeter(...)` метрики не публикуют. Метод `withMeter(...)` есть и у билдеров асинхронных клиентов: настройки передаются в `createAsyncReader` и `createAsyncWriter` так же.

- Python

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- C#

  Метрики топиков доступны в `Ydb.Sdk` начиная с версии 0.36.0 и публикуются в отдельный `Meter` с именем `Ydb.Sdk.Topic`. Установите пакеты `Ydb.Sdk` версии 0.36.0 или новее, `Ydb.Sdk.OpenTelemetry`, `OpenTelemetry.Extensions.Hosting` и `OpenTelemetry.Exporter.OpenTelemetryProtocol`. Добавьте Meter в конвейер OpenTelemetry-метрик приложения. В следующем фрагменте `services` означает коллекцию сервисов приложения:

  ```csharp
  using Microsoft.Extensions.DependencyInjection;
  using OpenTelemetry.Metrics;
  using Ydb.Sdk.OpenTelemetry;

  services.AddOpenTelemetry()
      .WithMetrics(builder => builder
          .AddYdb()
          .AddMeter("Ydb.Sdk.Topic")
          .AddOtlpExporter());
  ```

  Задайте имена Reader и Writer свойствами `ReaderName` и `WriterName` билдеров. В следующем фрагменте `connectionString` содержит строку подключения к базе, где созданы топик `orders` и консьюмер `orders-consumer`:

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

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- Rust

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

- PHP

  {% include [feature-not-supported](../../../../_includes/feature-not-supported.md) %}

{% endlist %}

## Диагностика топиков по метрикам {#topic-diagnostics}

Сценарии поиска причин задержек чтения, записи и подтверждения сообщений приведены в разделе [«Диагностика клиентов топиков по метрикам SDK»](../../../../troubleshooting/topic-sdk-metrics.md).

### Правила агрегации {#topic-aggregation}

| Метрики | Во времени | Между экземплярами приложения |
|---------|-------------|-----------------------------------|
| Счётчики (`received.*`, `delivered.messages`, `commit.*`, `sending.*`, `written.messages`, `session.errors`) | `rate` | `sum` — для общего потока; по отдельным экземплярам и именам — для поиска отстающего |
| `local_buffer.message_age.max`, `commit_offset.lag.max`, `sending.oldest_age` | Текущее значение и `max_over_time` | `max`, не `sum` |
| `local_buffer.messages`, `partition_session.count` | Текущее значение | По отдельным экземплярам; `sum` даёт общее значение |
| `buffer.used.bytes`, `buffer.limit.bytes` | Текущее значение | Заполненность проверяйте по отдельным Writer |
| Гистограммы длительностей | Квантили и число измерений за интервал | Объединяйте бакеты; не усредняйте готовые перцентили |

Гистограммы содержат только завершённые измерения: для зависших сообщений смотрите возраст (`local_buffer.message_age.max`, `sending.oldest_age`). Нулевое значение `sending.oldest_age` не исключает задержку до первой отправки: дополнительно проверьте `buffer.used.bytes` и `session.errors`. Не вычитайте перцентили разных гистограмм друг из друга.

Метрика `received.messages` публикуется по топикам, а `received.bytes` — для Reader целиком. Чтобы сравнить их, сначала просуммируйте `received.messages` по всем топикам одного Reader с одинаковыми `reader.name` и `consumer`.
