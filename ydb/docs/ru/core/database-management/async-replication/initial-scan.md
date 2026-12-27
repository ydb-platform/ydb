# Запуск репликации с первоначальным сканированием

В этом примере вы создадите строковую таблицу в источнике, перенесёте её первую строку в приёмник и проверите, что последующие изменения тоже появляются в реплике.

## Подготовьте две базы

Убедитесь, что в базах доступна [асинхронная репликация](principles.md#init). Настройте [профили CLI](../../reference/ydb-cli/profile/index.md) `source` и `target` для двух тестовых баз. В приёмнике подготовьте [секрет](../../yql/reference/syntax/create-secret.md) `source_token` с токеном учётной записи источника. Проверьте [права источника, владельцев секрета и репликации](../../recipes/async-replication/migration.md#replication-permissions). Для примера также нужны права на создание таблицы, запись в неё в источнике и чтение реплики в приёмнике. Используйте свободные имена объектов, указанные ниже.

## Создайте таблицу и запишите первую строку

```bash
{{ ydb-cli }} -p source sql -s 'CREATE TABLE sample_source (id Uint64 NOT NULL, counter Uint64, PRIMARY KEY (id));'
{{ ydb-cli }} -p source sql -s 'UPSERT INTO sample_source (id, counter) VALUES (1u, 1u);'
```

## Создайте репликацию в приёмнике

В команде замените адрес и путь к базе в `CONNECTION_STRING` на [строку подключения](../../concepts/connect.md#connection_string) к вашему источнику. При `INITIAL_SCAN = TRUE` репликация создаёт таблицу `sample_replica` и переносит строки, которые уже есть в источнике. Параметры подключения и согласованности описаны в [справке CREATE ASYNC REPLICATION](../../yql/reference/syntax/create-async-replication.md#params).

```bash
{{ ydb-cli }} -p target sql -s "CREATE ASYNC REPLICATION sample_replication
FOR sample_source AS sample_replica
WITH (
    CONNECTION_STRING = 'grpcs://source.example.com:2135/?database=/Root/source',
    TOKEN_SECRET_PATH = 'source_token',
    INITIAL_SCAN = TRUE
);"
```

## Проверьте первоначальные данные и новое изменение

```bash
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM sample_replica WHERE id = 1u;'
```

Дождитесь появления строки со значением `1`. Если таблица ещё создаётся или строка пока не появилась, повторите запрос. Статус экземпляра и отставание можно посмотреть командой `{{ ydb-cli }} -p target scheme describe sample_replication --stats`.

Теперь измените строку в источнике и повторите чтение в приёмнике:

```bash
{{ ydb-cli }} -p source sql -s 'UPDATE sample_source SET counter = 2u WHERE id = 1u;'
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM sample_replica WHERE id = 1u;'
```

Если приёмник ещё возвращает `1`, повторите только `SELECT`. Когда запрос вернёт значение `2`, реплика получила изменение после первоначального переноса. Чтобы поддерживать копию для чтения, оставьте репликацию работающей. О дальнейших действиях см. [Управление репликацией](management.md).
