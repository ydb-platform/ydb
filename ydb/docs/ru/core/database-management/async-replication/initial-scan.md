# Запуск репликации с первоначальным сканированием

В этом примере вы создадите строковую таблицу в источнике, перенесёте её первую строку в приёмник и проверите, что последующие изменения тоже появляются в реплике.

Для миграции существующей таблицы начните с [запуска репликации](#start-scan) после подготовки подключения и секрета. Создание таблицы и тестовые записи нужны только для учебного примера.

## Подготовьте две базы

Убедитесь, что в базах доступна [асинхронная репликация](../../concepts/async-replication.md#init). Настройте [профили CLI](../../reference/ydb-cli/profile/index.md) `source` и `target` для двух тестовых баз. В приёмнике подготовьте [секрет](../../yql/reference/syntax/create-secret.md) `source_token` с токеном учётной записи источника. Проверьте [права источника, владельцев секрета и репликации](management.md#replication-permissions). Для примера также нужны права на создание таблицы, запись в неё в источнике и чтение реплики в приёмнике. Используйте свободные имена объектов, указанные ниже.

## Создайте таблицу и запишите первую строку

```bash
{{ ydb-cli }} -p source sql -s 'CREATE TABLE original_table (id Uint64 NOT NULL, counter Uint64, PRIMARY KEY (id));'
{{ ydb-cli }} -p source sql -s 'UPSERT INTO original_table (id, counter) VALUES (1u, 1u);'
```

## Запустите репликацию существующей таблицы {#start-scan}

Для миграции используйте свои таблицы и свободное имя экземпляра. В примере ниже используются таблицы `original_table` и `replica_table`, экземпляр `my_replication` и подготовленный секрет `source_token`.

Сохраните в `create-replication.sql` следующий запрос:

```yql
CREATE ASYNC REPLICATION my_replication
FOR original_table AS replica_table
WITH (
    CONNECTION_STRING = 'grpcs://<source-host>:<port>/?database=/Root/source',
    TOKEN_SECRET_PATH = 'source_token',
    CONSISTENCY_LEVEL = 'ROW',
    INITIAL_SCAN = TRUE
);
```

Где:

* `<source-host>:<port>` — endpoint исходной базы данных;

* `original_table AS replica_table` — соответствие исходной и целевой таблиц;

* `CONSISTENCY_LEVEL = 'ROW'` сохраняет порядок изменений одного ключа, но не обеспечивает атомарную видимость изменений нескольких строк. Если приложению нужна атомарная видимость, выберите `GLOBAL` и включите связанные таблицы в один экземпляр; см. [выбор таблиц](../../recipes/async-replication/index.md#replication-scope).

Для переноса нескольких таблиц перечислите все пары путей в `FOR`. Остальные параметры описаны в [CREATE ASYNC REPLICATION](../../yql/reference/syntax/create-async-replication.md#params).

Выполните запрос **в приёмнике** и получите описание репликации:

```bash
{{ ydb-cli }} -p target sql -f create-replication.sql
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64
```

Проверьте результат:

| Поле | Ожидаемый результат |
| --- | --- |
| `items` | Все выбранные таблицы с нужными `source_path` и `destination_path` |
| `items[].source_changefeed_name` | Имя созданного потока для каждого объекта; дождитесь заполнения |
| `running` | Присутствует при первоначальном сканировании через CDC |
| `error` | Отсутствует |

Если появился `error`, разберите указанную ошибку до продолжения. При ответе `UNIMPLEMENTED` согласуйте с поддержкой доступный способ наблюдения: ошибка интерфейса не доказывает отсутствие объекта. Не выполняйте повторный `CREATE` для диагностики.

## Дождитесь окончания сканирования {#check-scan}

При `INITIAL_SCAN = TRUE` сканирование уже запущено. Дождитесь его завершения:

```bash
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64
{{ ydb-cli }} -p source scheme describe original_table --format proto-json-base64
```

В описании репликации должен оставаться `running`, а не `error`. Прогресс сканирования доступен в статистике репликации и её объектов. В описании исходной таблицы поток после окончания сканирования переходит из `STATE_INITIAL_SCAN` в `STATE_ENABLED`. Проверьте каждый переносимый объект и наличие целевых таблиц.

Следующий шаг с тестовой записью предназначен для учебного примера. При миграции перейдите к [проверке отставания](../../recipes/async-replication/migration.md#replication-lag).

## Проверьте первоначальные данные и новое изменение

```bash
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM replica_table WHERE id = 1u;'
```

Дождитесь появления строки со значением `1`. Если таблица ещё создаётся или строка пока не появилась, повторите запрос. Статус экземпляра и отставание можно посмотреть командой `{{ ydb-cli }} -p target scheme describe my_replication --stats`.

Теперь измените строку в источнике и повторите чтение в приёмнике:

```bash
{{ ydb-cli }} -p source sql -s 'UPDATE original_table SET counter = 2u WHERE id = 1u;'
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM replica_table WHERE id = 1u;'
```

Если приёмник ещё возвращает `1`, повторите только `SELECT`. Когда запрос вернёт значение `2`, реплика получила изменение после первоначального переноса. Чтобы поддерживать копию для чтения, оставьте репликацию работающей. О дальнейших действиях см. [Управление репликацией](management.md).
