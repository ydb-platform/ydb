# Изменение настроек базы данных

{% include [alter-database-experimental-warning](../../../../_includes/alter-database-experimental-warning.md) %}

Изменяет настройки базы данных. Выполнить операцию может только администратор базы данных.

## Синтаксис

```yql
ALTER DATABASE path SET (key = value, ...)
```

### Параметры

* `path` — путь к базе данных.
* `key` — имя изменяемой настройки:
  * `MAX_PATHS` — [максимальное количество путей](../../../../concepts/limits-ydb.md#schema-object) (объектов в схеме) в базе данных.
  * `MAX_SHARDS` — [максимальное количество таблеток](../../../../concepts/limits-ydb.md#schema-object) в базе данных.
  * `MAX_CHILDREN_IN_DIR` — [максимальное количество объектов в директории](../../../../concepts/limits-ydb.md#schema-object).
  * `MAX_SHARDS_IN_PATH` — [максимальное количество таблеток, ассоциированных с одним объектом схемы](../../../../concepts/limits-ydb.md#schema-object). Например, максимальное количество партиций одной таблицы.
  * `MAX_ACL_BYTES_SIZE` — [максимальный размер ACL](../../../../concepts/limits-ydb.md#schema-object) одного объекта схемы, в байтах.
* `value` — значение изменяемой настройки.

## Примеры

Изменение ограничения на максимальное количество путей (объектов в схеме) в базе данных `/Root/test`:

```yql
ALTER DATABASE `/Root/test` SET (MAX_PATHS = 20000);
```
