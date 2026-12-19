# Быстрый старт с коннектором {{ ydb-short-name }} для Apache Flink

В этом руководстве вы запустите локальную базу данных {{ ydb-short-name }} и кластер Apache Flink, создадите топик `orders` и запустите в Flink SQL Client джобу, которая записывает в топик сгенерированные заказы в формате JSON. Затем вы прочитаете записанные сообщения вместе с номером партиции, смещением и временем записи. Каждый заказ содержит поля `order_id`, `user_id`, `amount`, `status` и `event_time`. Этот же поток заказов используется в [примерах](examples.md).

Для выполнения шагов понадобятся Docker и Java 11 или новее. Проверить версию Java можно командой `java -version`.

## 1. Запустите {{ ydb-short-name }} {#start-ydb}

Запустите локальную базу данных {{ ydb-short-name }} в Docker по инструкции из раздела [Быстрый старт](../../../../quickstart.md#install), вкладка с Docker. После запуска:

- база данных принимает подключения по адресу `localhost:2136`, путь к базе данных `/local`;
- [{{ ydb-ui-name }}](../../../../reference/ydb-ui/index.md) открывается по адресу [localhost:8765](http://localhost:8765).

Если у вас уже есть база данных {{ ydb-short-name }}, этот шаг можно пропустить. В этом случае на следующих шагах укажите её [эндпоинт](../../../../concepts/connect.md#endpoint) без протокола в параметре `endpoint`, [путь](../../../../concepts/connect.md#database) в параметре `database` и настройте [аутентификацию](reference.md#authentication).

## 2. Создайте топик {#create-topic}

Создайте топик `orders` с двумя партициями и читателем `flink_quickstart`, от имени которого джоба будет читать топик. Откройте {{ ydb-ui-name }}, выберите базу данных `/local`, введите запрос и нажмите кнопку запуска:

```yql
CREATE TOPIC `orders` (
    CONSUMER flink_quickstart
) WITH (
    min_active_partitions = 2
);
```

Параметр `min_active_partitions` задаёт число партиций топика. Остальные параметры топика и читателя описаны в статье [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md).

## 3. Установите Apache Flink и коннектор {#install-flink}

1. Скачайте и распакуйте Apache Flink 1.20 по инструкции из [документации Apache Flink](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/local_installation/#downloading-flink). Каталог распакованного дистрибутива далее называется `${FLINK_HOME}`, команды на следующих шагах выполняются из него.

1. Поместите JAR-файл коннектора `flink-connector-ydb-<версия>-all.jar` в каталог `${FLINK_HOME}/lib`. Файл можно скачать из Maven Central или собрать из исходного кода, как описано в разделе [Совместимость и установка](index.md#installation).

1. Увеличьте число слотов TaskManager. Каждая джоба с параллелизмом 1 занимает один слот, а в этом руководстве одновременно работают две джобы: запись и чтение. По умолчанию у TaskManager один слот. Откройте файл `${FLINK_HOME}/conf/config.yaml` и в разделе `taskmanager` задайте параметру `numberOfTaskSlots` значение `4`, чтобы слотов хватило и для [примеров](examples.md). Фрагмент файла после изменения:

   ```yaml
   taskmanager:
     numberOfTaskSlots: 4
   ```

## 4. Запустите кластер Apache Flink и SQL Client {#start-flink}

1. Запустите кластер Apache Flink:

   ```bash
   ./bin/start-cluster.sh
   ```

   Веб-интерфейс Apache Flink откроется по адресу [localhost:8081](http://localhost:8081).

1. Запустите [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/):

   ```bash
   ./bin/sql-client.sh
   ```

1. Включите чекпоинты с интервалом 10 секунд:

   ```sql
   SET 'execution.checkpointing.interval' = '10 s';
   ```

   Без чекпоинтов приёмник не гарантирует доставку, а источник не фиксирует позиции чтения в читателе. Подробнее в разделе [Позиции чтения и восстановление](reference.md#offsets).

## 5. Запишите заказы в топик {#write-orders}

1. Создайте таблицу `orders_gen`, которая генерирует заказы:

   ```sql
   CREATE TABLE orders_gen (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status_code INT,
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'datagen',
       'rows-per-second' = '5',
       'fields.order_id.kind' = 'sequence',
       'fields.order_id.start' = '1',
       'fields.order_id.end' = '100000',
       'fields.user_id.min' = '1',
       'fields.user_id.max' = '100',
       'fields.amount.min' = '1',
       'fields.amount.max' = '1000',
       'fields.status_code.min' = '0',
       'fields.status_code.max' = '2'
   );
   ```

   Коннектор [datagen](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/datagen/) генерирует 5 заказов в секунду. Номера заказов `order_id` идут по порядку от 1 до 100 000, `user_id`, `amount` и `status_code` принимают случайные значения из заданных диапазонов, а `event_time` равно текущему времени. Из-за последовательности номеров источник ограниченный: джоба записи завершится после 100 000 заказов, примерно через 5,5 часа.

1. Создайте таблицу `orders`, которая описывает топик:

   ```sql
   CREATE TABLE orders (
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
       'format' = 'json'
   );
   ```

   Параметры таблицы:

   - `endpoint`: адрес базы данных в формате `хост:порт`, без протокола;
   - `database`: путь к базе данных;
   - `topic`: путь к топику относительно базы данных;
   - `format`: формат тела сообщения, здесь [JSON](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/formats/json/).

   Аутентификацию задаёт параметр `credentials`. По умолчанию коннектор берёт токен из переменной окружения `YDB_TOKEN`, а локальной базе данных из шага 1 токен не нужен. Остальные параметры описаны в [справочнике](reference.md#options).

1. Запустите джобу, которая записывает заказы в топик:

   ```sql
   INSERT INTO orders
   SELECT
       order_id,
       user_id,
       amount,
       CASE status_code
           WHEN 0 THEN 'created'
           WHEN 1 THEN 'paid'
           ELSE 'cancelled'
       END AS status,
       event_time
   FROM orders_gen;
   ```

   Выражение [CASE](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/functions/systemfunctions/#conditional-functions) превращает код статуса в статус заказа: `created`, `paid` или `cancelled`. SQL Client отправит джобу в кластер и выведет её идентификатор. Запрос выполняется асинхронно: джоба продолжает работать в кластере, а SQL Client готов принимать следующие команды.

   При параллелизме 1 все сообщения попадут в одну партицию: стратегия `fixed`, которая используется по умолчанию, направляет сообщения одной подзадачи в одну партицию. Как распределить сообщения по партициям, показано в примере [Распределение по партициям](examples.md#partitioning).

## 6. Прочитайте сообщения из топика {#read-orders}

1. Создайте таблицу `orders_read`, которая читает топик от имени читателя `flink_quickstart`:

   ```sql
   CREATE TABLE orders_read (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       status STRING,
       event_time TIMESTAMP_LTZ(3),
       partition_id BIGINT METADATA FROM 'partition' VIRTUAL,
       msg_offset BIGINT METADATA FROM 'offset' VIRTUAL,
       written_at TIMESTAMP(3) METADATA VIRTUAL
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders',
       'consumer' = 'flink_quickstart',
       'format' = 'json'
   );
   ```

   Помимо полей заказа, таблица содержит [столбцы метаданных](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sql/create/#columns): значения, которые коннектор берёт не из тела сообщения, а из его свойств. Конструкция `METADATA FROM` указывает ключ метаданных, если имя столбца отличается от ключа, а `VIRTUAL` означает, что столбец только читается. Столбцы этой таблицы:

   - `partition_id`: номер партиции;
   - `msg_offset`: смещение сообщения в партиции;
   - `written_at`: время записи сообщения на сервер в UTC.

   Полный список метаданных приведён в [справочнике](reference.md#metadata).

1. Переключите SQL Client в режим вывода результата прямо в терминал и запустите чтение:

   ```sql
   SET 'sql-client.execution.result-mode' = 'tableau';
   SELECT * FROM orders_read;
   ```

   В режиме `tableau` SQL Client выводит строки в терминал. С настройками из этого примера строки становятся видны после завершения соответствующего чекпоинта. Запрос `SELECT` запускает в кластере отдельную джобу, которая занимает второй слот TaskManager. Значения `event_time` выводятся в часовом поясе сеанса SQL Client, а `written_at` в UTC.

## 7. Проверьте результат {#check-results}

Пока работает джоба чтения, проверьте результат в веб-интерфейсах:

- в веб-интерфейсе Apache Flink по адресу [localhost:8081](http://localhost:8081) в списке запущенных джоб видны джобы записи и чтения. На странице джобы, на вкладке Checkpoints, видны завершённые чекпоинты;
- в {{ ydb-ui-name }} по адресу [localhost:8765](http://localhost:8765) откройте топик `orders` в базе данных `/local`. На вкладке Partitions выберите читателя `flink_quickstart`: для каждой партиции видны конечное смещение (End offset) и позиция, зафиксированная читателем (Committed offset). Позиция читателя в партиции, куда пишет джоба записи, растёт после того, как джоба чтения прочитает новые сообщения и успешно зафиксирует позицию после завершённого чекпоинта.

Чтобы остановить чтение, нажмите Ctrl+C в SQL Client: SQL Client остановит джобу чтения и вернётся к вводу команд. Джоба записи продолжит работать.

Вы записали поток заказов в топик {{ ydb-short-name }} и прочитали его с помощью коннектора.

## Остановка окружения {#stop}

Если вы планируете выполнить [примеры](examples.md), не останавливайте окружение: они используют кластер Apache Flink, локальную базу данных и топик `orders` из этого руководства.

Чтобы остановить окружение:

1. Выйдите из SQL Client командой `QUIT;` и остановите кластер Apache Flink:

   ```bash
   ./bin/stop-cluster.sh
   ```

1. Остановите контейнер {{ ydb-short-name }}, как описано в разделе [Остановка кластера](../../../../quickstart.md#stop).

## Что дальше {#whats-next}

- [Примеры](examples.md): фильтрация потока, метаданные сообщений, копирование сообщений между базами данных, распределение по партициям и отложенная повторная обработка;
- [Справочник](reference.md): параметры таблицы `ydb-topic`, метаданные сообщений, позиции чтения, гарантии доставки, DataStream API, аутентификация и метрики;
- [Обзор](index.md): установка коннектора, его особенности и ограничения.
