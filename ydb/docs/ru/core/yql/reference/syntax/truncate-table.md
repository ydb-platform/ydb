# TRUNCATE TABLE

`TRUNCATE TABLE` удаляет все строки из [строковой](../../../concepts/glossary.md#row-oriented-table) или [колоночной](../../../concepts/glossary.md#column-oriented-table) таблицы и очищает её индексы. Схема таблицы сохраняется.

{% if feature_flags.enable_truncate_column_table == false %}

В этой версии поддержка `TRUNCATE TABLE` для колоночных таблиц по умолчанию выключена. [Проверьте, включён ли в конфигурации кластера флаг `enable_truncate_column_table`](../../../reference/configuration/feature_flags.md#check-availability).

{% endif %}

## Синтаксис

```yql
TRUNCATE TABLE <table_name>;
```

Вместо `<table_name>` укажите имя таблицы или полный путь к ней, например `/Root/test/my_table`.

## Параллельное чтение и запись

* **Строковая таблица** блокируется на чтение и запись на время операции.
* **Колоночная таблица** остаётся доступной для чтения. В новых снимках удалённые строки уже не видны. Транзакция в режиме [Snapshot Read-Only](../../../concepts/transactions.md#snapshot-read-only), которая получила снимок до `TRUNCATE TABLE`, может продолжить чтение исходных данных. {{ ydb-short-name }} физически удаляет данные в фоне, когда они больше не нужны для чтения по старым снимкам. Параллельная транзакция с записью может завершиться с ошибкой при конфликте с `TRUNCATE TABLE`.

## Ограничения

* Колоночная таблица должна быть доступна для записи и не должна входить в состав колоночного хранилища. Пока `TRUNCATE TABLE` не поддерживает колоночные таблицы, для которых настроено [вытеснение данных во внешнее хранилище](create_table/with.md#time-to-live).
* Операцию нельзя прервать или отменить после начала выполнения.
* Операцию нельзя выполнить, если у таблицы есть:
    - [асинхронный вторичный индекс](../../../concepts/query_execution/secondary_indexes.md#async),
    - [поток изменений](alter_table/changefeed.md),
    - [асинхронная репликация](../../../concepts/async-replication.md).

## Примеры

Удаляет все данные из таблицы с полным путем `/Root/test/my_table`.

```yql
TRUNCATE TABLE `/Root/test/my_table`;
```

Удаляет все данные из таблицы `my_table` в текущей базе данных.

```yql
TRUNCATE TABLE `my_table`;
```

## См. также

* [CREATE TABLE](./create_table/index.md)
* [ALTER TABLE](./alter_table/index.md)
* [DROP TABLE](./drop_table.md)
