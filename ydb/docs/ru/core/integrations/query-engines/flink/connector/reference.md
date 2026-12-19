# Справочник коннектора {{ ydb-short-name }} для Apache Flink

В статье описаны параметры таблицы `ydb-topic` в Flink SQL, метаданные сообщений, чтение и запись топиков, DataStream API, аутентификация, метрики и точки расширения коннектора.

## Параметры таблицы {#options}

Параметры задаются в секции `WITH` оператора `CREATE TABLE` Flink SQL. Одну таблицу можно использовать и для чтения, и для записи: параметры чтения не влияют на запись, и наоборот.

### Подключение {#connection-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `connector` | String | Нет | Обязательный. Значение `ydb-topic` |
| `endpoint` | String | Нет | Обязательный. [Эндпоинт](../../../../concepts/connect.md#endpoint) базы данных в формате `хост:порт`, без протокола и пути к базе данных, например `localhost:2136` |
| `database` | String | Нет | Обязательный. [Путь к базе данных](../../../../concepts/connect.md#database), например `/local` |
| `protocol` | Enum | `grpc` | Протокол подключения: `grpc` без шифрования или `grpcs` с TLS. Подробнее в разделе [Защищённое соединение](#tls) |
| `topic` | String | Нет | Обязательный. Путь к топику относительно базы данных, например `orders` |
| `format` | String | Нет | Обязательный. [Формат](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/overview/) Apache Flink для тела сообщения, например `json` или `raw`. Параметры формата задаются с префиксом формата, например `json.ignore-parse-errors` |
| `credentials` | String | `default-oauth` | Способ аутентификации: `default-oauth`, `options-oauth` или значение, которое обрабатывает собственный поставщик учётных данных. Подробнее в разделе [Аутентификация](#authentication) |
| `token` | String | Нет | Токен для способа `options-oauth` |

### Чтение {#reading-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `consumer` | String | Нет | Обязательный для чтения. Имя [читателя](../../../../concepts/datamodel/topic.md#consumer) топика. Коннектор не создаёт читателя |
| `scan.topic-partition-discovery.interval` | Duration | `5 min` | Интервал проверки новых партиций топика. Значение `0` отключает проверку |
| `scan.parallelism` | Integer | Нет | Параллелизм источника. По умолчанию используется параллелизм джобы |
| `properties.reader.read-delay.ms` | Long | `-1` | Задержка чтения в миллисекундах от времени создания сообщения. Значение `-1` отключает задержку, значения `0` и меньше `-1` недопустимы. Задержка применяется к пакету сообщений, подробнее в разделе [Отложенное чтение](#read-delay) |
| `properties.reader.local-rate-limit` | Integer | Нет | Ограничение скорости чтения для каждой подзадачи источника, сообщений в секунду. Значение должно быть не меньше 1. Нельзя задавать вместе с `properties.reader.global-rate-limit` |
| `properties.reader.global-rate-limit` | Integer | Нет | Ограничение скорости чтения для всех подзадач источника вместе, сообщений в секунду. Ограничение одной подзадачи равно значению, делённому на параллелизм источника, но не меньше 1 |
| `properties.reader.max-memory-usage` | Long | `25000000` | Ограничение объёма данных в байтах, которые читатель получил от сервера, но источник ещё не обработал. Учитываются сжатые данные, поэтому распакованные сообщения занимают в памяти больше |
| `properties.reader.grpc-thread-limit` | Integer | Вычисляется | Размер пула потоков клиента {{ ydb-short-name }} в каждой подзадаче источника. По умолчанию вычисляется по числу процессоров, доступных JVM, и числу слотов TaskManager. Задайте значение явно, чтобы ограничить число потоков на TaskManager, где работает много подзадач |
| `properties.register.reader.metrics` | Boolean | `true` | Регистрировать метрики группы `YdbTopicReader`. Подробнее в разделе [Метрики источника](#source-metrics) |

### Запись {#writing-options}

| Параметр | Тип | По умолчанию | Описание |
| --- | --- | --- | --- |
| `sink.delivery-guarantee` | Enum | `at-least-once` | Гарантия доставки: `at-least-once` или `none`. Подробнее в разделе [Гарантии доставки](#delivery-guarantees) |
| `sink.partitioner` | String | `fixed` | Стратегия распределения сообщений по партициям: `fixed`, `round-robin`, `random-group` или полное имя класса, унаследованного от `YdbTopicPartitioner`. Подробнее в разделе [Распределение по партициям](#partitioning) |
| `sink.parallelism` | Integer | Нет | Параллелизм приёмника. По умолчанию используется параллелизм джобы |
| `codec` | Enum | `gzip` | [Кодек](../../../../concepts/datamodel/topic.md#message-codec) сжатия сообщений: `raw`, `gzip` или `zstd`. Если у топика задан список поддерживаемых кодеков, кодек должен входить в этот список, иначе сервер завершит сессию записи с ошибкой |
| `writer.max-send-buffer-memory-size` | Long | `20971520` | Максимальный объём буфера записи в байтах. Учитываются данные, ожидающие сжатия, и сжатые сообщения, которые ещё не подтверждены сервером |
| `writer.max-send-buffer-message-count` | Integer | `100000` | Максимальное число сообщений, которые приёмник передал на запись, но сервер ещё не подтвердил |
| `writer.rate-limit.bytes-per-second` | Long | Нет | Ограничение скорости записи для каждой подзадачи приёмника, байт в секунду. Учитывается размер сообщений до сжатия. Ограничение действует, если значение больше 0 |
| `topic-prepare-strategy` | String | `noop` | Подготовка топика перед записью: `noop` ничего не делает, `ydb-autocreate` создаёт топик, если его нет. Подробнее в разделе [Подготовка топика](#topic-prepare-strategy) |
| `properties.writer.grpc-thread-limit` | Integer | Вычисляется | Размер пула потоков клиента {{ ydb-short-name }} в каждой подзадаче приёмника. По умолчанию вычисляется по числу процессоров, доступных JVM. Задайте значение явно, чтобы ограничить число потоков на TaskManager, где работает много подзадач |
| `properties.register.producer.metrics` | Boolean | `true` | Регистрировать метрики группы `YdbTopicProducer`. Подробнее в разделе [Метрики приёмника](#sink-metrics) |

Если буфер записи заполнен, приёмник повторяет отправку сообщения до пяти раз с нарастающей паузой. Если место в буфере так и не освободилось, джоба завершается с ошибкой.

Параметры, имена которых начинаются с `properties.`, коннектор передаёт читателю и приёмнику без префикса: например, `properties.reader.read-delay.ms` становится параметром `reader.read-delay.ms`. Apache Flink не проверяет имена таких параметров, поэтому параметр с опечаткой в имени не вызывает ошибку, а просто не применяется.

## Метаданные сообщений {#metadata}

Помимо тела, сообщение топика содержит служебные поля, например номер партиции, смещение и время записи, и пользовательские метаданные: пары ключ-значение, которые задаёт отправитель. В Flink SQL они доступны как [столбцы метаданных](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/create/#columns). Столбец объявляется с ключевым словом `METADATA`. Если имя столбца отличается от ключа метаданных, ключ указывается в конструкции `METADATA FROM '<ключ>'`. Тип столбца может отличаться от типа ключа, если Apache Flink может явно привести один тип к другому. Набор ключей при чтении и при записи различается. Столбцы метаданных, которые можно только читать, объявляйте с ключевым словом `VIRTUAL`: такие столбцы не участвуют в записи, и таблицу можно использовать как приёмник. Таблица со столбцами `headers` или `timestamp` подходит только для записи, потому что эти ключи нельзя прочитать. Примеры приведены в разделах [Метаданные сообщений](examples.md#metadata) и [Копирование сообщений между базами данных](examples.md#copy).

### Метаданные при чтении {#read-metadata}

| Ключ | Тип | Описание |
| --- | --- | --- |
| `topic` | `STRING NOT NULL` | Путь к топику |
| `partition` | `BIGINT NOT NULL` | Номер партиции |
| `offset` | `BIGINT NOT NULL` | [Смещение](../../../../concepts/datamodel/topic.md#offset) сообщения в партиции |
| `created_at` | `TIMESTAMP(3) NOT NULL` | Время создания сообщения в UTC, которое задал отправитель |
| `written_at` | `TIMESTAMP(3) NOT NULL` | Время записи сообщения на сервер в UTC |
| `producer_id` | `STRING NOT NULL` | [Идентификатор источника](../../../../concepts/datamodel/topic.md#producer-id) |
| `message_group` | `STRING NOT NULL` | Группа сообщений |
| `seq_no` | `BIGINT NOT NULL` | [Порядковый номер](../../../../concepts/datamodel/topic.md#seqno) сообщения |
| `message_meta` | `MAP<STRING, BYTES> NOT NULL` | [Пользовательские метаданные](../../../../reference/ydb-sdk/topic.md#messagemeta) сообщения |
| `session_id` | `BIGINT NOT NULL` | Идентификатор сессии чтения партиции, который назначил сервер |
| `endpoint` | `STRING NOT NULL` | Значение параметра `endpoint` таблицы |

### Метаданные при записи {#write-metadata}

| Ключ | Тип | Описание |
| --- | --- | --- |
| `headers` | `MAP<STRING, BYTES>` | Пользовательские метаданные сообщения. Пары с ключом или значением `NULL` не записываются |
| `timestamp` | `TIMESTAMP_LTZ(3)` | Время создания сообщения. Если столбец не задан или содержит `NULL`, SDK подставляет текущее время при создании сообщения |

## Чтение из топика {#reading}

Каждая [партиция](../../../../concepts/datamodel/topic.md#partitioning) топика становится отдельной единицей работы (split) источника. Партиции распределяются между [подзадачами](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/glossary/#sub-task) источника, то есть параллельными экземплярами оператора. Каждую партицию читает одна подзадача, поэтому сообщения одной партиции поступают в джобу в порядке записи. Если параллелизм источника больше числа партиций, лишние подзадачи простаивают. Источник проверяет наличие новых партиций каждые пять минут, интервал задаёт параметр `scan.topic-partition-discovery.interval`. Обнаружив новые партиции, источник пересоздаёт сессию чтения: новые партиции он читает с позиции, зафиксированной в читателе, а остальные продолжает читать с текущей позиции, без повторного чтения.

### Позиции чтения и восстановление {#offsets}

[Позиция чтения](../../../../concepts/datamodel/topic.md#consumer-offset) в партиции равна смещению следующего сообщения. Например, после обработки сообщения со смещением `42` источник сохраняет позицию `43`. При каждом [чекпоинте](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/) источник сохраняет позиции в состоянии джобы. После завершения чекпоинта он асинхронно отправляет их на фиксацию в читателе. По зафиксированной позиции можно оценить отставание чтения.

Если фиксация не удалась, джоба продолжает работать. При следующем завершённом чекпоинте источник отправит актуальную позицию. Если позиция не изменилась или уменьшилась, источник пропускает фиксацию. Если новая позиция меньше зафиксированной, в журнале появится ошибка. Проверьте, не использует ли этого читателя другая джоба или приложение. Выделяйте каждой джобе отдельного читателя.

Начальная позиция зависит от того, есть ли у джобы сохранённое состояние.

- При запуске без состояния источник начинает с позиции, зафиксированной в читателе. Если позиции нет, чтение начинается с самого раннего доступного сообщения или с момента, заданного параметром читателя `read_from` (см. [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md)). Без чекпоинтов источник не фиксирует позиции и при перезапуске может снова прочитать те же сообщения. Чтобы включить чекпоинты, задайте `execution.checkpointing.interval` в конфигурации Apache Flink.
- При восстановлении из чекпоинта или [точки сохранения](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/savepoints/) (savepoint) источник использует позицию из состояния джобы. Если она отличается от зафиксированной, коннектор записывает её в читателя до открытия сессии чтения. При восстановлении из старой точки сохранения это может сдвинуть позицию назад. Источник повторно прочитает сообщения начиная с этой позиции.

Если сохранённая позиция указывает на сообщения, удалённые по истечении [срока хранения](../../../../concepts/datamodel/topic.md#retention-time), чтение начинается с первого доступного сообщения. В журнале появится ошибка с числом пропущенных сообщений. Если позиция выходит за конец партиции, например после пересоздания топика, коннектор записывает ошибку в журнал и использует позицию читателя. При нулевом смещении в состоянии источник тоже начинает с позиции читателя. В старых снимках ноль мог означать, что источник ещё не получил ни одного сообщения.

Если при восстановлении коннектору не удалось получить описание читателя или записать в него позицию, джоба завершается с ошибкой и перезапускается по [стратегии восстановления](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/state/task_failure_recovery/) Apache Flink.

В коннекторе нет параметра для выбора начальной позиции. Чтобы начать чтение с другой позиции, создайте нового читателя с параметром `read_from` или сдвиньте позицию читателя командой [topic consumer offset commit](../../../../reference/ydb-cli/topic-consumer-offset-commit.md). Затем запустите джобу без восстановления состояния.

### Отложенное чтение {#read-delay}

Параметр `properties.reader.read-delay.ms` задерживает передачу сообщений в джобу, например при повторной обработке сообщений из очереди недоставленных сообщений (dead letter queue, DLQ). Задержка отсчитывается от времени создания сообщения и применяется к пакету сообщений, полученному от сервера: источник ждёт, пока с момента создания первого сообщения пакета пройдёт заданное время, и передаёт в джобу весь пакет. Остальные сообщения пакета могут поступить в джобу раньше, чем истечёт их собственная задержка. Если джоба отстаёт, сообщения поступают позже заданного срока. Пока источник ждёт, сообщения не попадают в состояние джобы, и позиции чтения для них не фиксируются. Если джоба перезапустится во время ожидания, источник прочитает эти сообщения заново и снова отсчитает задержку от времени их создания. Пример приведён в разделе [Отложенная повторная обработка](examples.md#read-delay).

## Запись в топик {#writing}

Каждая строка таблицы или запись потока становится одним сообщением. Тело сообщения формирует формат из параметра `format`, а время создания и пользовательские метаданные задают [столбцы метаданных](#write-metadata).

### Гарантии доставки {#delivery-guarantees}

Гарантию доставки задаёт параметр `sink.delivery-guarantee`:

- `at-least-once` (по умолчанию в Flink SQL): при каждом чекпоинте приёмник ждёт, пока сервер подтвердит все отправленные сообщения, и только после этого чекпоинт завершается. После сбоя сообщения не теряются, но сообщения, отправленные после последнего завершённого чекпоинта, могут быть записаны повторно;
- `none`: приёмник не даёт гарантий доставки. При сбоях сообщения могут быть потеряны или записаны повторно.

Гарантия at-least-once действует только при включённых чекпоинтах. В DataStream API гарантия по умолчанию `NONE`. Гарантия exactly-once не поддерживается, причина описана в разделе [Особенности и ограничения](index.md#limitations). Значение `exactly-once` приводит к ошибке валидации при запуске запроса `INSERT INTO`. Если сервер вернул ошибку записи, приёмник сообщает о ней при отправке следующего сообщения или на ближайшем чекпоинте. Джоба завершается с ошибкой и перезапускается по стратегии восстановления Apache Flink.

### Распределение по партициям {#partitioning}

Партицию выбирает стратегия из параметра `sink.partitioner`. Стратегия выбирает партицию один раз для каждой подзадачи приёмника, когда та начинает запись, а не для каждого сообщения, поэтому распределение по значению ключа не поддерживается:

- `fixed` (по умолчанию): подзадача с номером `i` пишет в партицию с номером `i mod N` в списке партиций топика, где `N` равно числу партиций. Если подзадач меньше, чем партиций, часть партиций не получает сообщений;
- `round-robin`: партицию для каждой сессии записи выбирает {{ ydb-short-name }}. После переподключения подзадача может писать в другую партицию;
- `random-group`: при начале записи подзадача получает случайный [идентификатор источника](../../../../concepts/datamodel/topic.md#producer-id) (producer id), он же группа сообщений, и {{ ydb-short-name }} привязывает его к одной из партиций. После перезапуска подзадача получает новый идентификатор и может писать в другую партицию;
- полное имя собственного класса, унаследованного от `YdbTopicPartitioner` (см. [Стратегия распределения по партициям](#partitioner)).

Стратегии `fixed` и `round-robin` пишут без идентификатора источника, то есть в [режиме без дедупликации](../../../../concepts/datamodel/topic.md#no-dedup): сервер не упорядочивает сообщения и не отбрасывает повторы. Стратегия `random-group` создаёт новый идентификатор источника при каждом запуске подзадачи. Для одной партиции рекомендуется не более 100 тысяч идентификаторов источника за 14 дней, поэтому при частых перезапусках джобы следите за их числом.

## DataStream API {#datastream}

Пример джобы, которая читает строки из топика `orders` локальной базы данных из [быстрого старта](quickstart.md) и записывает их в топик `orders_copy`. Для сборки нужен проект джобы Apache Flink 1.20 с зависимостями `flink-streaming-java` и `flink-connector-base` (см. [Конфигурация проекта](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/configuration/overview/) в документации Apache Flink) и зависимостью коннектора из раздела [Совместимость и установка](index.md#installation). Перед запуском создайте топик `orders_copy` запросом [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md) и добавьте в топик `orders` читателя `copy_job` запросом [ALTER TOPIC ... ADD CONSUMER](../../../../yql/reference/syntax/alter-topic.md#add-consumer).

```java
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import tech.ydb.auth.NopAuthProvider;
import tech.ydb.flink.connector.topic.sink.YdbTopicMessageSerializationSchema;
import tech.ydb.flink.connector.topic.sink.YdbTopicSink;
import tech.ydb.flink.connector.topic.source.YdbTopicSource;

public class CopyOrdersJob {
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10_000);

        YdbTopicSource<String> source = YdbTopicSource.<String>builder()
                .setEndpoint("localhost:2136")
                .setDatabase("/local")
                .setTopic("orders")
                .setConsumer("copy_job")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        YdbTopicSink<String> sink = YdbTopicSink.<String>builder()
                .setEndpoint("localhost:2136")
                .setDatabase("/local")
                .setTopic("orders_copy")
                .setAuthRpcProvider(() -> NopAuthProvider.INSTANCE)
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .setRecordSerializer(YdbTopicMessageSerializationSchema.<String>builder()
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();

        DataStream<String> orders = env.fromSource(source, WatermarkStrategy.noWatermarks(), "orders");
        orders.sinkTo(sink);

        env.execute("Copy orders");
    }
}
```

`SimpleStringSchema` преобразует тело сообщения в строку и обратно, `fromSource` добавляет источник в джобу без [водяных знаков](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/time/) (watermarks), а `sinkTo` направляет поток в приёмник. Структура джобы описана в [руководстве по DataStream API](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/overview/). Джоба подключается без аутентификации: источник по умолчанию использует анонимный доступ, а приёмнику передан анонимный поставщик учётных данных `NopAuthProvider`.

### Источник {#datastream-source}

| Метод `YdbTopicSource.builder()` | Описание |
| --- | --- |
| `setEndpoint(String)`, `setDatabase(String)`, `setProtocol(YdbTopicConnectorOptions.Protocol)` | Подключение: эндпоинт в формате `хост:порт`, путь к базе данных и протокол `GRPC` (по умолчанию) или `GRPCS`. Эндпоинт и путь обязательны |
| `setTopic(String)` или `setPartitions(Set<YdbTopicPartition>)` | Обязательный один из методов. Путь к топику или список партиций, если нужно читать только их |
| `setConsumer(String)` | Обязательный. Имя читателя топика |
| `setValueOnlyDeserializer(DeserializationSchema<OUT>)` или `setDeserializer(YdbTopicRecordDeserializationSchema<OUT>)` | Обязательный один из методов. Первый преобразует в запись потока тело сообщения, второй сообщение целиком: метод `deserialize(Message, Collector<OUT>)` получает сообщение {{ ydb-short-name }} Java SDK вместе со служебными полями и пользовательскими метаданными |
| `setAuthProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | Поставщик учётных данных. По умолчанию используется анонимный доступ |
| `setProperty(String, String)`, `setProperties(Properties)` | Параметры чтения без префикса `properties.`, например `reader.read-delay.ms` |

Источник присваивает каждой записи временную метку Apache Flink, равную времени создания сообщения. Источник читает один топик: методы `setTopics` принимают несколько топиков, но чтение нескольких топиков завершается ошибкой, потому что читатель коннектора поддерживает один топик в сессии чтения.

### Приёмник {#datastream-sink}

| Метод `YdbTopicSink.builder()` | Описание |
| --- | --- |
| `setEndpoint(String)`, `setDatabase(String)`, `setProtocol(YdbTopicConnectorOptions.Protocol)` | Подключение: эндпоинт в формате `хост:порт`, путь к базе данных и протокол `GRPC` (по умолчанию) или `GRPCS`. Эндпоинт и путь обязательны |
| `setTopic(String)` | Обязательный. Путь к топику |
| `setRecordSerializer(YdbTopicMessageSerializationSchema<IN>)` | Обязательный. Преобразует запись потока в сообщение. Объект создаёт построитель `YdbTopicMessageSerializationSchema.builder()`: метод `setValueSerializationSchema` задаёт преобразование записи в тело сообщения, а необязательный `setCreatedTimestampExtractor` вычисляет время создания сообщения по записи и её временной метке. По умолчанию используется временная метка записи в миллисекундах, если она больше нуля и меньше `Long.MAX_VALUE`. В остальных случаях SDK подставляет текущее время при создании сообщения |
| `setAuthRpcProvider(SerializableSupplier<AuthRpcProvider<? super GrpcAuthRpc>>)` | Обязательный. Поставщик учётных данных. Для анонимного доступа передайте `() -> NopAuthProvider.INSTANCE` |
| `setDeliveryGuarantee(DeliveryGuarantee)` | Гарантия доставки: `NONE` (по умолчанию) или `AT_LEAST_ONCE`. Значение `EXACTLY_ONCE` приводит к ошибке |
| `setPartitioner(YdbTopicPartitioner)` | Стратегия распределения по партициям. По умолчанию `fixed` |
| `setWriterConfig(YdbTopicWriterConfig)` | Параметры, которые в Flink SQL задают `codec` и `writer.*`. Объект создаёт построитель `YdbTopicWriterConfig.builder()` с методами `setCodec`, `setMaxSendBufferMemorySize`, `setMaxSendBufferMessageCount` и `setRateLimitBytesPerSecond`. Значения по умолчанию совпадают с Flink SQL. Класс `Codec` находится в пакете `tech.ydb.topic.description` {{ ydb-short-name }} Java SDK |
| `setTopicPrepareStrategy(TopicPrepareStrategy)` | Подготовка топика перед записью. По умолчанию топик не подготавливается |
| `setProperty(String, String)`, `setYdbTopicProducerConfig(Properties)` | Параметры записи без префикса `properties.`, например `writer.grpc-thread-limit` |

## Аутентификация {#authentication}

Способ аутентификации в Flink SQL задаёт параметр `credentials`. В DataStream API поставщик учётных данных передаётся методами `setAuthProvider` источника и `setAuthRpcProvider` приёмника. Способы аутентификации в {{ ydb-short-name }} описаны в разделе [Аутентификация](../../../../security/authentication.md).

Способ `default-oauth` используется по умолчанию: коннектор берёт токен из переменной окружения `YDB_TOKEN` процессов JobManager и TaskManager. Задайте переменную до запуска кластера Apache Flink, например экспортируйте её в терминале перед командой `./bin/start-cluster.sh`. Если переменная не задана, коннектор подключается без токена, то есть анонимно. Получить токен для профиля {{ ydb-short-name }} CLI можно командой [auth get-token](../../../../reference/ydb-cli/auth-get-token.md). Коннектор читает переменную один раз при подключении и не обновляет токен, поэтому для токенов с ограниченным сроком действия используйте [собственный поставщик учётных данных](#custom-auth). Со способом `options-oauth` токен задаётся параметром `token` таблицы. Этот способ нужен, если таблицам одной джобы требуются разные токены, например при копировании сообщений между базами данных.

### Собственный поставщик учётных данных {#custom-auth}

Для других способов аутентификации реализуйте интерфейс `tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider`:

- `supportsCredentials(String credentials)`: возвращает `true`, если поставщик обрабатывает указанное значение параметра `credentials`;
- `init(String credentials, ReadableConfig options)`: получает значение `credentials` и параметры таблицы при планировании запроса. Параметры с префиксом `properties.` поставщик получает без префикса;
- `get()`: возвращает объект `AuthRpcProvider` {{ ydb-short-name }} Java SDK, например `StaticCredentials` для аутентификации по [логину и паролю](../../../../security/authentication.md#static-credentials). Метод вызывается на JobManager и TaskManager, поэтому поставщик должен быть сериализуемым.

Чтобы зарегистрировать поставщика, добавьте в JAR-файл с реализацией файл `META-INF/services/tech.ydb.flink.connector.topic.common.auth.YdbCredentialsProvider` с полным именем класса, поместите JAR-файл в каталог `${FLINK_HOME}/lib` и перезапустите кластер Apache Flink. Если ни один поставщик не обрабатывает значение `credentials`, запрос завершается ошибкой `No YDB credentials provider found`. Если таких поставщиков несколько, запрос также завершается ошибкой.

### Защищённое соединение {#tls}

С параметром `'protocol' = 'grpcs'` коннектор подключается по TLS. Сертификат сервера проверяется по доверенным сертификатам JVM и сертификатам, встроенным в {{ ydb-short-name }} Java SDK. Указать собственный сертификат центра сертификации в параметрах коннектора нельзя, поэтому, если сертификат сервера выпущен собственным центром сертификации, добавьте его сертификат в хранилище доверенных сертификатов JVM на JobManager и TaskManager.

## Метрики {#metrics}

Коннектор регистрирует метрики в [системе метрик Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/metrics/). Метрики доступны в веб-интерфейсе Apache Flink и через настроенные репортеры метрик.

### Метрики источника {#source-metrics}

Метрики источника находятся в группе `YdbTopicSourceReader` группы метрик оператора. Метрики подгруппы `YdbTopicReader` регистрируются, если параметр `properties.register.reader.metrics` не равен `false`.

| Метрика | Тип | Описание |
| --- | --- | --- |
| `commitsSucceeded` | Counter | Число чекпоинтов, для которых коннектор отправил запросы на фиксацию или пропустил их без ошибок. Ответ сервера не учитывается |
| `commitsFailed` | Counter | Число чекпоинтов, для которых коннектор не смог подготовить или отправить запросы на фиксацию. Ответ сервера не учитывается |
| `topic.<топик>.partition.<партиция>.currentOffset` | Gauge | Смещение последнего сообщения партиции, полученного источником |
| `topic.<топик>.partition.<партиция>.committedOffset` | Gauge | Позиция партиции в последнем чекпоинте, учтённом в `commitsSucceeded`. Может отличаться от позиции в читателе |
| `YdbTopicReader.receivedByteTotal` | Gauge | Объём данных в байтах, полученных от сервера |
| `YdbTopicReader.messagesInBuffer` | Gauge | Число сообщений, которые получены от сервера, но ещё не переданы в джобу |
| `YdbTopicReader.lastMessageReceivedTimestampMs` | Gauge | Время последнего получения сообщений источником, Unix-время в миллисекундах |

### Метрики приёмника {#sink-metrics}

Если параметр `properties.register.producer.metrics` не равен `false`, метрики приёмника регистрируются в группе `YdbTopicProducer`:

| Метрика | Тип | Описание |
| --- | --- | --- |
| `pendingAcksCount` | Gauge | Число отправленных сообщений, которые сервер ещё не подтвердил |
| `pendingBytes` | Gauge | Объём в байтах отправленных сообщений, которые сервер ещё не подтвердил |
| `outgoingByteTotal` | Gauge | Объём отправленных данных в байтах |
| `outgoingMessagesTotal` | Gauge | Число отправленных сообщений |
| `rateLimitWaitNanosTotal` | Gauge | Суммарное время ожидания из-за ограничения скорости записи, в наносекундах |
| `rateLimitWaitEventsTotal` | Gauge | Число ожиданий из-за ограничения скорости записи |

## Точки расширения {#extension-points}

Стратегию распределения по партициям коннектор находит по имени класса. Стратегии подготовки топика, фабрики сервиса метаданных и поставщики учётных данных регистрируются через механизм [ServiceLoader](https://docs.oracle.com/en/java/javase/11/docs/api/java.base/java/util/ServiceLoader.html): JAR-файл с реализацией содержит файл `META-INF/services/<полное имя интерфейса>` со списком классов реализации. JAR-файл с реализацией помещается в каталог `${FLINK_HOME}/lib`.

### Стратегия распределения по партициям {#partitioner}

Абстрактный класс `tech.ydb.flink.connector.topic.sink.partitioners.YdbTopicPartitioner` выбирает партицию, идентификатор источника и группу сообщений для подзадачи приёмника. В Flink SQL полное имя класса реализации указывается в параметре `sink.partitioner`, в DataStream API экземпляр класса передаётся в метод `setPartitioner`. Для Flink SQL нужен открытый конструктор без аргументов. В классе можно переопределить следующие методы.

- `open(int parallelInstanceId, int parallelInstances, long[] partitions)`: вызывается один раз, когда подзадача начинает запись. Аргументы: номер подзадачи, число подзадач и номера партиций топика;
- `partitionId()`: номер партиции или `null`, если партицию выбирает {{ ydb-short-name }};
- `producerId()` и `groupId()`: идентификатор источника и группа сообщений или `null`. Значения этих методов должны совпадать.

### Подготовка топика {#topic-prepare-strategy}

Интерфейс `tech.ydb.flink.connector.topic.service.TopicPrepareStrategy` подготавливает топик перед записью: каждая подзадача приёмника вызывает метод `prepareTopic` при запуске. Метод `getName()` возвращает имя стратегии, по которому её выбирает параметр `topic-prepare-strategy`. Встроенные стратегии:

- `noop` (по умолчанию): ничего не делает, топик должен существовать;
- `ydb-autocreate`: если топика нет, создаёт его с настройками по умолчанию, то есть с одной партицией и без читателей. Если топик уже существует, ничего не делает. Если описание топика не удалось получить по другой причине, например из-за нехватки прав, джоба завершается с ошибкой.

### Сервис метаданных {#metadata-service}

Параметр таблицы `'dynamic' = 'true'` включает режим, в котором параметр `topic` задаёт идентификатор потока данных, а не путь к топику. Один поток может соответствовать топикам в нескольких инсталляциях {{ ydb-short-name }}, а сопоставление выполняет сервис метаданных. Сервис создаёт фабрика, которая реализует интерфейс `tech.ydb.flink.connector.topic.dynamic.metadata.YdbTopicMetadataServiceFactory`. Метод `getName()` возвращает имя фабрики, по которому её выбирает параметр `metadata-service-name`. Готовой реализации в коннекторе нет.
