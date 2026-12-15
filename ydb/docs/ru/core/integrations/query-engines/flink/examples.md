# Примеры использования коннектора {{ ydb-short-name }} для Apache Flink

Примеры показывают типовые сценарии работы с топиками {{ ydb-short-name }} в Flink SQL на потоке заказов из [быстрого старта](quickstart.md): фильтрацию потока, работу с метаданными сообщений, перенос сообщений в другую базу данных, распределение сообщений по партициям и отложенное чтение. Описание параметров приведено в [справочнике](reference.md), принципы работы коннектора описаны в [обзоре](index.md).

Примеры используют окружение из быстрого старта: локальную базу данных `/local`, топик `orders`, таблицы `orders_gen`, `orders` и `orders_read` и запущенную джобу записи. Запросы YQL выполняются в {{ ydb-ui-name }}, запросы Flink SQL выполняются в Flink SQL Client с включёнными чекпоинтами. Таблицы Flink SQL хранятся в памяти сеанса SQL Client, поэтому после перезапуска SQL Client снова выполните `SET 'execution.checkpointing.interval' = '10 s';` и создайте таблицы из шагов [5](quickstart.md#write-orders) и [6](quickstart.md#read-orders) быстрого старта.

Каждая джоба занимает слот TaskManager, и если свободных слотов нет, новая джоба не запустится. Список джоб выводит команда `SHOW JOBS;`, а остановить ненужную джобу можно командой `STOP JOB '<идентификатор_джобы>';`. Подробнее в [документации SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/#terminating-a-job).

## Фильтрация потока {#filter}

Джоба читает заказы из топика `orders`, оставляет только оплаченные заказы (`status = 'paid'`) и записывает их в топик `paid_orders`. Пример показывает, как ведёт себя джоба, которая одновременно читает и пишет топики: когда фиксируются позиции чтения и почему в выходном топике возможны дубликаты.

1. В {{ ydb-ui-name }} добавьте в топик `orders` читателя `paid_filter` для джобы фильтрации и создайте топик `paid_orders` с читателем `checker` для проверки результата:

   ```yql
   ALTER TOPIC `orders` ADD CONSUMER paid_filter;

   CREATE TOPIC `paid_orders` (
       CONSUMER checker
   );
   ```

   Новый читатель начинает чтение с самого раннего доступного сообщения, поэтому джоба обработает и заказы, записанные до её запуска.

1. В SQL Client создайте таблицы для чтения `orders` и записи `paid_orders` и запустите джобу:

   ```sql
   CREATE TABLE orders_source (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders',
       'consumer' = 'paid_filter',
       'format' = 'json'
   );

   CREATE TABLE paid_orders (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'paid_orders',
       'format' = 'json',
       'sink.delivery-guarantee' = 'at-least-once'
   );

   INSERT INTO paid_orders
   SELECT *
   FROM orders_source
   WHERE status = 'paid';
   ```

   Значение `'sink.delivery-guarantee' = 'at-least-once'` совпадает со значением по умолчанию и указано, чтобы показать, где задаётся гарантия доставки.

1. Проверьте результат с помощью [{{ ydb-short-name }} CLI](../../../reference/ydb-cli/install.md). Команда [topic read](../../../reference/ydb-cli/topic-read.md) читает топик `paid_orders` от имени читателя `checker`, выводит по одному сообщению в строке и ждёт новые сообщения, пока вы не нажмёте Ctrl+C:

   ```bash
   {{ ydb-cli }} -e grpc://localhost:2136 -d /local topic read paid_orders \
     --consumer checker \
     --format newline-delimited \
     --wait
   ```

   В выводе есть только заказы со статусом `paid`. По умолчанию команда не фиксирует позицию читателя `checker`, поэтому при повторном запуске выведет те же сообщения.

Джоба фильтрации работает так:

- при каждом чекпоинте источник сохраняет позиции чтения партиций `orders` в состоянии джобы, а приёмник ждёт, пока сервер подтвердит все отправленные в `paid_orders` сообщения;
- после завершения чекпоинта коннектор фиксирует позиции в читателе `paid_filter`;
- при сбое джоба восстанавливается из последнего завершённого чекпоинта. Источник повторно читает сообщения, полученные после этого чекпоинта, и приёмник записывает соответствующие оплаченные заказы ещё раз.

Поэтому в `paid_orders` возможны дубликаты, и получатели этого топика должны их обрабатывать, например отбрасывать повторы по `order_id`. Почему коннектор не обеспечивает гарантию exactly-once, описано в разделе [Ограничения](index.md#limitations).

## Метаданные и время создания сообщений {#metadata}

Помимо тела, сообщение топика содержит метаданные: время создания и время записи на сервер, [идентификатор источника](../../../concepts/datamodel/topic.md#producer-id), группу сообщений, [порядковый номер](../../../concepts/datamodel/topic.md#seqno) и [метаданные сообщения](../../../reference/ydb-sdk/topic.md#messagemeta), то есть произвольные пары ключ-значение. Время создания и метаданные сообщения задаёт отправитель, остальные значения назначает приёмник или сервер. Пример записывает заказы с временем создания и метаданными сообщения, а затем читает метаданные и вычисляет задержку доставки: время между созданием сообщения и его записью на сервер.

Для записи и чтения используются разные таблицы: набор метаданных при записи и при чтении различается, а столбцы метаданных, которые можно только читать, объявляются с ключевым словом `VIRTUAL` и не участвуют в записи.

1. В {{ ydb-ui-name }} создайте топик `orders_meta` с читателем `meta_reader`:

   ```yql
   CREATE TOPIC `orders_meta` (
       CONSUMER meta_reader
   );
   ```

1. В SQL Client создайте таблицу для записи и запустите джобу:

   ```sql
   CREATE TABLE orders_meta_sink (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3),
       headers MAP<STRING, BYTES> METADATA,
       msg_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_meta',
       'format' = 'json'
   );

   INSERT INTO orders_meta_sink
   SELECT
       order_id,
       user_id,
       amount,
       CASE status_code
           WHEN 0 THEN 'created'
           WHEN 1 THEN 'paid'
           ELSE 'cancelled'
       END AS status,
       event_time,
       MAP['source', CAST('flink-generator' AS BYTES)] AS headers,
       event_time AS msg_timestamp
   FROM orders_gen;
   ```

   Столбцы метаданных при записи:

   - `headers`: метаданные сообщения в виде отображения строковых ключей на байтовые значения. Конструктор [MAP](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-construction-functions) создаёт отображение, а [CAST](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#type-conversion-functions) преобразует строку в байты в кодировке UTF-8. Пары с ключом или значением `NULL` приёмник пропускает;
   - `msg_timestamp`: время создания сообщения. Здесь это время генерации заказа `event_time`. Если столбец не задан, временем создания становится момент отправки сообщения.

   Джоба использует новый экземпляр генератора `orders_gen`, поэтому номера заказов в `orders_meta` снова начинаются с 1.

1. Создайте таблицу для чтения и выполните запрос:

   ```sql
   CREATE TABLE orders_meta_source (
       order_id BIGINT,
       status STRING,
       message_meta MAP<STRING, BYTES> METADATA VIRTUAL,
       created_at TIMESTAMP(3) METADATA VIRTUAL,
       written_at TIMESTAMP(3) METADATA VIRTUAL,
       producer_id STRING METADATA VIRTUAL,
       message_group STRING METADATA VIRTUAL,
       seq_no BIGINT METADATA VIRTUAL
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_meta',
       'consumer' = 'meta_reader',
       'format' = 'json'
   );

   SELECT
       order_id,
       status,
       CAST(message_meta['source'] AS STRING) AS source_header,
       created_at,
       written_at,
       TIMESTAMPDIFF(SECOND, created_at, written_at) AS delivery_delay_sec,
       producer_id,
       message_group,
       seq_no
   FROM orders_meta_source;
   ```

   Таблица чтения объявляет только часть полей заказа: формат JSON пропускает поля сообщения, которых нет в таблице. Выражение `message_meta['source']` [извлекает](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#value-access-functions) значение по ключу, а `CAST(... AS STRING)` преобразует байты обратно в строку. Функция [TIMESTAMPDIFF](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#temporal-functions) вычисляет разницу между временем создания и временем записи в секундах.

Время создания и время записи при чтении имеют тип `TIMESTAMP(3)` и содержат время в UTC. При записи время создания задаётся типом `TIMESTAMP_LTZ(3)`, то есть абсолютным моментом времени, поэтому оно не зависит от часового пояса сеанса.

Значения `producer_id`, `message_group` и `seq_no` назначаются при записи и зависят от стратегии распределения по партициям. Со стратегией `fixed`, которая используется по умолчанию, приёмник пишет без идентификатора источника. Подробнее в примере [Распределение по партициям](#partitioning).

## Перенос сообщений в другую базу данных {#transfer}

Джоба копирует сообщения из топика одной базы данных {{ ydb-short-name }} в топик другой базы данных, в том числе на другом кластере, без разбора тела сообщения. Такой перенос нужен, например, при миграции между кластерами. В отличие от [трансфера](../../../concepts/transfer.md), который загружает сообщения из топика в таблицу, джоба копирует сообщения из топика в топик.

Тело сообщения передаётся без изменений в формате [raw](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/raw/): таблица с таким форматом содержит один физический столбец типа `BYTES` с телом сообщения. Метаданные сообщения и время создания переносятся через столбцы метаданных.

Перед запуском добавьте читателя в исходный топик и создайте целевой топик, как в [предыдущих примерах](#filter). Затем выполните в SQL Client:

```sql
SET 'table.local-time-zone' = 'UTC';

CREATE TABLE source_topic (
    body BYTES,
    message_meta MAP<STRING, BYTES> METADATA VIRTUAL,
    created_at TIMESTAMP(3) METADATA VIRTUAL
) WITH (
    'connector' = 'ydb-topic',
    'endpoint' = '<source_endpoint>',
    'database' = '<source_database>',
    'topic' = '<source_topic>',
    'consumer' = '<consumer>',
    'format' = 'raw'
);

CREATE TABLE target_topic (
    body BYTES,
    headers MAP<STRING, BYTES> METADATA,
    msg_timestamp TIMESTAMP_LTZ(3) METADATA FROM 'timestamp'
) WITH (
    'connector' = 'ydb-topic',
    'endpoint' = '<target_endpoint>',
    'database' = '<target_database>',
    'topic' = '<target_topic>',
    'format' = 'raw'
);

INSERT INTO target_topic
SELECT
    body,
    message_meta AS headers,
    CAST(created_at AS TIMESTAMP_LTZ(3)) AS msg_timestamp
FROM source_topic;
```

Где:

- `<source_endpoint>`: эндпоинт исходной базы данных без протокола, например `localhost:2136`;
- `<source_database>`: путь к исходной базе данных, например `/local`;
- `<source_topic>`: путь к исходному топику, например `orders`;
- `<consumer>`: читатель исходного топика, выделенный для этой джобы, например `orders_mirror`;
- `<target_endpoint>`: эндпоинт целевой базы данных без протокола, например `ydb.example.com:2135`;
- `<target_database>`: путь к целевой базе данных, например `/Root/analytics`;
- `<target_topic>`: путь к целевому топику, например `orders_copy`.

Время создания при чтении имеет тип `TIMESTAMP(3)` и содержит время в UTC, а столбец `timestamp` при записи ожидает абсолютный момент времени типа `TIMESTAMP_LTZ(3)`. Функция `CAST` интерпретирует `TIMESTAMP` в [часовом поясе сеанса](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/timezone/), поэтому команда `SET 'table.local-time-zone' = 'UTC'` нужна, чтобы время создания перенеслось без сдвига.

Источник получает тело сообщения уже распакованным, а приёмник сжимает его кодеком из параметра `codec` (по умолчанию `gzip`). Поэтому кодек сообщений в целевом топике не зависит от кодека в исходном.

Обе таблицы используют способ аутентификации из параметра `credentials`. Значение по умолчанию `default-oauth` берёт токен из переменной окружения `YDB_TOKEN`, одной для всей джобы. Если базам данных нужны разные токены, задайте токен для каждой таблицы параметрами `'credentials' = 'options-oauth'` и `'token'` либо подключите [собственный способ аутентификации](reference.md#custom-auth). Если база данных принимает только защищённые соединения, добавьте в таблицу параметр `'protocol' = 'grpcs'`. Подробнее в разделе [Аутентификация](reference.md#authentication) справочника.

Джоба переносит тело сообщения, метаданные сообщения и время создания. Не переносятся:

- идентификатор источника и группа сообщений: приёмник пишет со значениями, которые назначает его стратегия распределения по партициям;
- номера партиций: партицию в целевом топике выбирает стратегия распределения приёмника, поэтому сообщения из разных исходных партиций могут оказаться в одной партиции;
- смещения и порядковые номера: целевой топик назначает их заново.

## Распределение по партициям {#partitioning}

Стратегия распределения определяет, в какую партицию топика попадает сообщение и в каком порядке сообщения хранятся в партиции. Стратегию задаёт параметр `sink.partitioner`. Она выбирает партицию один раз для каждой подзадачи приёмника, когда подзадача начинает запись, а не для каждого сообщения.

| Значение `sink.partitioner` | Как выбирается партиция | Порядок сообщений |
| --- | --- | --- |
| `fixed` (по умолчанию) | Подзадача с номером `i` пишет в партицию с номером `i mod N` в списке партиций топика, где `N` равно числу партиций. Если подзадач меньше, чем партиций, часть партиций не получает сообщений. Если подзадач больше, в одну партицию пишут несколько подзадач | Сообщения одной подзадачи хранятся в партиции в порядке отправки |
| `round-robin` | Партицию для каждой сессии записи выбирает {{ ydb-short-name }}. После переподключения подзадача может писать в другую партицию | Порядок сохраняется в пределах одной сессии записи |
| `random-group` | При начале записи подзадача получает случайный идентификатор источника, он же группа сообщений. {{ ydb-short-name }} привязывает идентификатор к партиции при первом использовании | Сообщения с одним идентификатором источника хранятся в одной партиции в порядке отправки. После перезапуска подзадача получает новый идентификатор и может писать в другую партицию |
| Полное имя класса | Партицию выбирает собственный класс, унаследованный от `YdbTopicPartitioner` | Зависит от реализации |

Стратегии `fixed` и `round-robin` пишут без идентификатора источника, то есть в [режиме без дедупликации](../../../concepts/datamodel/topic.md#no-dedup): такая запись быстрее, но сервер не отбрасывает повторные сообщения. Стратегия `random-group` создаёт новый идентификатор источника при каждом запуске подзадачи. Для одной партиции рекомендуется не более 100 тысяч идентификаторов источника за 14 дней (см. [Источники](../../../concepts/datamodel/topic.md#producer-id)), поэтому при частых перезапусках джобы число идентификаторов быстро растёт.

Распределение по значению ключа в текущей версии коннектора не поддерживается: стратегия выбирает партицию для подзадачи, а не для отдельного сообщения.

### Запись в несколько партиций {#multiple-partitions}

Со стратегией `fixed` сообщения попадают во все партиции топика, если параллелизм приёмника равен числу партиций. В {{ ydb-ui-name }} создайте топик `orders_balanced` с двумя партициями:

```yql
CREATE TOPIC `orders_balanced` WITH (
    min_active_partitions = 2
);
```

В SQL Client создайте таблицу с параллелизмом приёмника 2 и запустите запись:

```sql
CREATE TABLE orders_balanced (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(10, 2),
    status_code INT,
    event_time TIMESTAMP_LTZ(3)
) WITH (
    'connector' = 'ydb-topic',
    'endpoint' = 'localhost:2136',
    'database' = '/local',
    'topic' = 'orders_balanced',
    'format' = 'json',
    'sink.parallelism' = '2'
);

INSERT INTO orders_balanced
SELECT * FROM orders_gen;
```

Параметр `sink.parallelism` задаёт число подзадач приёмника. Каждая из двух подзадач пишет в свою партицию, а записи между подзадачами распределяет Apache Flink. Джоба занимает два слота TaskManager. В {{ ydb-ui-name }} на вкладке Partitions топика `orders_balanced` видно, что сообщения есть в обеих партициях.

### Собственная стратегия {#custom-partitioner}

Чтобы подзадача писала с постоянным идентификатором источника, который не меняется при перезапуске, реализуйте собственную стратегию. Класс наследуется от `YdbTopicPartitioner` и переопределяет его методы:

- `open(int parallelInstanceId, int parallelInstances, long[] partitions)`: вызывается один раз, когда подзадача начинает запись. Аргументы: номер подзадачи, число подзадач и номера партиций топика;
- `partitionId()`: номер партиции, в которую пишет подзадача, или `null`, если партицию выбирает {{ ydb-short-name }};
- `producerId()` и `groupId()`: идентификатор источника и группа сообщений или `null`. Значения этих методов должны совпадать.

Пример стратегии, которая назначает каждой подзадаче идентификатор источника по её номеру:

```java
package com.example;

import tech.ydb.flink.connector.topic.sink.partitioners.YdbTopicPartitioner;

public class StableProducerPartitioner extends YdbTopicPartitioner {
    private String producerId;

    @Override
    public void open(int parallelInstanceId, int parallelInstances, long[] partitions) {
        producerId = "orders-writer-" + parallelInstanceId;
    }

    @Override
    public String producerId() {
        return producerId;
    }

    @Override
    public String groupId() {
        return producerId;
    }
}
```

После перезапуска подзадача пишет с тем же идентификатором источника, поэтому её сообщения продолжают попадать в ту же партицию и порядок сообщений подзадачи сохраняется. Сервер отбрасывает сообщение как дубликат, если его порядковый номер не больше уже записанного с тем же идентификатором источника, поэтому не используйте одинаковые идентификаторы в разных джобах, которые пишут в один топик. В примере за это отвечает префикс `orders-writer-`.

Класс должен иметь открытый конструктор без аргументов. Чтобы подключить стратегию:

1. Скомпилируйте класс с зависимостью `tech.ydb.flink:flink-connector-ydb` и упакуйте его в JAR-файл.
1. Поместите JAR-файл в каталог `${FLINK_HOME}/lib` и перезапустите кластер Apache Flink.
1. Укажите полное имя класса в параметре таблицы: `'sink.partitioner' = 'com.example.StableProducerPartitioner'`.

## Отложенное чтение {#read-delay}

Очередь недоставленных сообщений (dead letter queue, DLQ) хранит сообщения, которые не удалось обработать с первого раза, например заказы, для которых внешний сервис был временно недоступен. Повторную обработку разумно начинать не сразу, а через некоторое время после того, как сообщение попало в DLQ. Параметр `properties.reader.read-delay.ms` задерживает чтение: источник передаёт сообщение в джобу не раньше, чем через заданное число миллисекунд после времени создания сообщения.

В примере DLQ является топиком `orders_dlq`, а джоба через 5 минут возвращает заказы из него в топик `orders`.

1. В {{ ydb-ui-name }} создайте топик `orders_dlq` с читателем `dlq_retry`:

   ```yql
   CREATE TOPIC `orders_dlq` (
       CONSUMER dlq_retry
   );
   ```

1. В SQL Client создайте таблицу DLQ с задержкой чтения 300 000 мс (5 минут) и запустите джобу повторной обработки:

   ```sql
   CREATE TABLE orders_dlq (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders_dlq',
       'consumer' = 'dlq_retry',
       'format' = 'json',
       'properties.reader.read-delay.ms' = '300000'
   );

   INSERT INTO orders
   SELECT * FROM orders_dlq;
   ```

1. Запишите в DLQ тестовый заказ:

   ```sql
   INSERT INTO orders_dlq VALUES (100001, 42, 99.90, 'paid', CURRENT_TIMESTAMP);
   ```

   Параметры чтения таблицы `orders_dlq` при записи не используются. Примерно через 5 минут заказ `100001` появится в топике `orders`. Проверить это можно запросом `SELECT * FROM orders_read WHERE order_id = 100001;`.

Задержка работает так:

- задержка отсчитывается от времени создания сообщения, а не от момента чтения. Если с момента создания сообщения прошло больше заданного времени, источник передаёт его в джобу сразу. Если сообщения в DLQ записывает джоба Apache Flink, время создания можно задать столбцом метаданных `timestamp`, как в примере [Метаданные и время создания сообщений](#metadata);
- источник ждёт для каждого пакета сообщений, полученного от сервера, по времени создания первого сообщения пакета. Остальные сообщения пакета могут поступить в джобу раньше, чем истечёт их собственная задержка;
- значение `-1` (по умолчанию) отключает задержку. Значения `0` и меньше `-1` недопустимы и приводят к ошибке при запуске чтения;
- пока источник ждёт, сообщения не поступают в джобу. Они не попадают в состояние джобы, и позиции чтения для них не фиксируются в читателе;
- если джоба перезапустится во время ожидания, источник прочитает эти сообщения заново и снова отсчитает задержку от времени их создания, поэтому общее время ожидания не увеличится.

Задержка гарантирует, что сообщение не будет передано в джобу раньше срока, но не гарантирует точное время передачи: если джоба отстаёт, сообщение поступит позже.
