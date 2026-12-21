# Быстрый старт с Flink Connector {{ ydb-short-name }}

В этом руководстве вы запустите {{ ydb-short-name }} и Apache Flink, создадите топик, запишете в него данные джобой Apache Flink и прочитаете их.

Понадобятся Docker и Java 11 или новее.

## 1. Запустите {{ ydb-short-name }} {#start-ydb}

Запустите {{ ydb-short-name }} в Docker по инструкции из раздела [Быстрый старт](../../../../quickstart.md#install). База данных `/local` будет доступна по адресу `localhost:2136`, а [{{ ydb-ui-name }}](../../../../reference/ydb-ui/index.md) по адресу [localhost:8765](http://localhost:8765).

## 2. Создайте топик {#create-topic}

Создайте топик в {{ ydb-ui-name }} запросом [CREATE TOPIC](../../../../yql/reference/syntax/create-topic.md):

```yql
CREATE TOPIC `orders` (
    CONSUMER flink_quickstart
);
```

## 3. Установите Apache Flink и коннектор {#install-flink}

1. Скачайте и распакуйте Apache Flink 1.20 по [инструкции](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/try-flink/local_installation/#downloading-flink). Команды на следующих шагах выполняйте из каталога дистрибутива.

1. Поместите файл `flink-connector-ydb-<версия>-all.jar` в каталог `lib`. Файл можно скачать из Maven Central или собрать из исходного кода, см. [Совместимость и установка](index.md#installation).

1. В файле `conf/config.yaml` увеличьте число [слотов](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/concepts/flink-architecture/#task-slots-and-resources) TaskManager:

   ```yaml
   taskmanager:
     numberOfTaskSlots: 4
   ```

## 4. Запустите Apache Flink {#start-flink}

1. Запустите кластер Apache Flink:

   ```bash
   ./bin/start-cluster.sh
   ```

1. Запустите [Flink SQL Client](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/):

   ```bash
   ./bin/sql-client.sh
   ```

1. Включите [чекпоинты](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/datastream/fault-tolerance/checkpointing/). Коннектор фиксирует позиции чтения в [читателе](../../../../concepts/datamodel/topic.md#consumer) только при чекпоинтах.

   ```sql
   SET 'execution.checkpointing.interval' = '10 s';
   ```

## 5. Запишите данные в топик {#write}

1. Создайте источник [datagen](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/connectors/table/datagen/):

   ```sql
   CREATE TABLE orders_gen (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'datagen',
       'rows-per-second' = '50',
       'number-of-rows' = '1000',
       'fields.order_id.kind' = 'sequence',
       'fields.order_id.start' = '1',
       'fields.order_id.end' = '1000',
       'fields.user_id.min' = '1',
       'fields.user_id.max' = '100',
       'fields.amount.min' = '1',
       'fields.amount.max' = '1000'
   );
   ```

1. Создайте таблицу Flink SQL для топика. Параметры таблицы описаны в [справочнике](reference.md#options):

   ```sql
   CREATE TABLE orders (
       order_id BIGINT,
       user_id BIGINT,
       amount DECIMAL(10, 2),
       event_time TIMESTAMP_LTZ(3)
   ) WITH (
       'connector' = 'ydb-topic',
       'endpoint' = 'localhost:2136',
       'database' = '/local',
       'topic' = 'orders',
       'consumer' = 'flink_quickstart',
       'format' = 'json'
   );
   ```

1. Запустите джобу:

   ```sql
   INSERT INTO orders
   SELECT * FROM orders_gen;
   ```

1. Следите за джобой в веб-интерфейсе Apache Flink по адресу [localhost:8081](http://localhost:8081). Джоба запишет 1000 сообщений и завершится.

   ![Джоба записи в веб-интерфейсе Apache Flink](_assets/flink-quickstart-write-job.png)

## 6. Прочитайте данные из топика {#read}

1. Включите [режим вывода](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/dev/table/sqlclient/#sql-client-result-modes) `tableau` и запустите чтение:

   ```sql
   SET 'sql-client.execution.result-mode' = 'tableau';
   SELECT * FROM orders;
   ```

   SQL Client выведет записанные строки и продолжит ждать новые сообщения:

   ```text
   +----+----------------------+----------------------+--------------+-------------------------+
   | op |             order_id |              user_id |       amount |              event_time |
   +----+----------------------+----------------------+--------------+-------------------------+
   | +I |                    1 |                   82 |       579.14 | 2026-12-20 13:01:25.524 |
   | +I |                    2 |                   97 |       134.55 | 2026-12-20 13:01:25.526 |
   | +I |                    3 |                   36 |       258.18 | 2026-12-20 13:01:25.526 |
   | +I |                    4 |                   55 |       580.41 | 2026-12-20 13:01:25.526 |
   | +I |                    5 |                    7 |       916.31 | 2026-12-20 13:01:25.526 |
   ...
   ```

   Чтобы остановить чтение, нажмите Ctrl+C.

1. В {{ ydb-ui-name }} сообщения видны на вкладке **Data** топика `orders`:

   ![Сообщения топика в {{ ydb-ui-name }}](_assets/flink-quickstart-topic-data.png)

## Что дальше {#whats-next}

- [Примеры](examples.md): фильтрация потока, чтение метаданных сообщений, построение ODS из сырого слоя, распределение по партициям и повторная обработка из DLQ;
- [Справочник](reference.md): параметры коннектора, метаданные сообщений, аутентификация и метрики;
- [Обзор](index.md): установка коннектора, его особенности и ограничения.
