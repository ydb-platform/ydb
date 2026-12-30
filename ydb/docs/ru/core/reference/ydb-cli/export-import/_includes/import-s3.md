# Загрузка из S3-совместимого хранилища

Команда `import s3` запускает на стороне сервера процесс загрузки из S3-совместимого хранилища данных и информации об объектах схемы, в описанном в статье [Файловая структура](../file-structure.md) формате:

```bash
{{ ydb-cli }} [connection options] import s3 [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

В отличие от [команды `tools restore`](../tools-restore.md), команда `import s3` всегда создает объекты целиком, поэтому для её успешного выполнения ни один из загружаемых объектов (ни директорий, ни таблиц) не должен существовать.

Чтобы догрузить данные в существующие таблицы из несжатой резервной копии в формате CSV, можно скопировать её из S3 в файловую систему (например, с помощью [S3cmd](https://s3tools.org/s3cmd)) и воспользоваться [командой `tools restore`](../tools-restore.md).

## Восстановление резервной копии в формате Apache Parquet {#parquet}

{% include [parquet-import-experimental-warning](../../../../_includes/parquet-import-experimental-warning.md) %}

Для восстановления [резервной копии в формате Parquet, созданной командой `export s3`](../export-s3.md#parquet), на кластере назначения требуется сервер {{ ydb-short-name }} версии 26.4 или выше. [Проверьте, что флаг `enable_import_in_parquet` включён](../../../configuration/feature_flags.md#check-availability) на этом кластере.

Укажите префикс резервной копии в S3. Сервер автоматически определит [формат данных таблиц](../file-structure.md#datafiles). Команда `import s3` использует схему и метаданные таблицы из резервной копии и не принимает параметр `--file-format`.

Загрузка завершится с ошибкой, если группа строк не поместится в буфер чтения на сервере назначения. Если исходная таблица доступна, выгрузите её с новым префиксом и меньшим значением [`--parquet-row-group-size`](../export-s3.md#parquet) и повторите загрузку.

{% note info %}

Для загрузки отдельных файлов из S3, в том числе файлов Parquet без метаданных резервной копии {{ ydb-short-name }}, используйте [федеративные запросы](../../../../concepts/query_execution/federated_query/import_and_export.md#import) к [внешним таблицам](../../../../concepts/query_execution/federated_query/s3/external_table.md).

{% endnote %}

## Параметры командной строки {#pars}

`[options]` - параметры команды:

### Параметры S3 {#s3-params}

Команда загрузки из S3 требует указания [параметров соединения с S3](../auth-s3.md). Так как загрузка производится в асинхронном режиме сервером {{ ydb-short-name }}, указанный эндпоинт должен быть доступен для установки соединения со стороны сервера.

`--source-prefix PREFIX`: Префикс загрузки в бакете S3.

### Загружаемые объекты схемы базы данных {#objects}

{% include [import-objects-params.md](./import-objects-params.md) %}

{% cut "Альтернативный способ" %}

{% include [import-alternative-syntax.md](./import-alternative-syntax.md) %}

- `source`, `src` или `s` — префикс ключа в S3 с загружаемой директорией или таблицей.
- `destination`, `dst`, или `d` —  путь в базе данных для размещения загружаемой директории или таблицы. Конечный элемент пути не должен существовать. Все директории на пути будут созданы, если не существуют.

{% include [import-alternative-syntax-warning.md](./import-alternative-syntax-warning.md) %}

{% endcut %}

### Дополнительные параметры {#aux}

{% include [import-additional-params.md](import-additional-params.md) %}

- `--list`: Перечислить объекты в существующей выгрузке.

{% include [import-resource-broker-note.md](import-resource-broker-note.md) %}

## Выполнение загрузки {#exec}

{% include [server-import-workflow.md](server-import-workflow.md) %}

### Результат запуска {#result}

При успешном исполнении команда `import s3` выводит сводную информацию о поставленной в очередь операции загрузки из S3, в заданном опцией `--format` формате. Фактическая загрузка производится сервером асинхронно. В сводной информации выводится ID операции, который может быть использован в дальнейшем для проверки статуса и действий с операцией:

{% include [import-operation-result-pretty-intro.md](import-operation-result-pretty-intro.md) %}

  ```text
  ┌───────────────────────────────────────────┬───────┬─────...
  | id                                        | ready | stat...
  ├───────────────────────────────────────────┼───────┼─────...
  | ydb://import/8?id=281474976788395&kind=s3 | true  | SUCC...
  ├╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴...
  | Items:
  ...
  ```

{% include [import-operation-result-json-intro.md](import-operation-result-json-intro.md) %}

  ```json
  {"id":"ydb://import/8?id=281474976788395&kind=s3","ready":true, ... }
  ```

### Статус загрузки {#status}

{% include [import-operation-status-intro.md](import-operation-status-intro.md) %}

```bash
{{ ydb-cli }} -p quickstart operation get "ydb://import/8?id=281474976788395&kind=s3"
```

{% include [import-operation-status-after-get.md](import-operation-status-after-get.md) %}

### Завершение операции загрузки {#forget}

{% include [import-operation-forget-intro.md](import-operation-forget-intro.md) %}

```bash
{{ ydb-cli }} -p quickstart operation forget "ydb://import/8?id=281474976788395&kind=s3"
```

### Список операций загрузки {#list}

Для получения списка операций загрузки воспользуйтесь командой `operation list import/s3`:

```bash
{{ ydb-cli }} -p quickstart operation list import/s3
```

{% include [import-operation-list-tail.md](import-operation-list-tail.md) %}

## Примеры {#examples}

Для восстановления первоначальных данных перед запуском асинхронной репликации используйте [пошаговое руководство по переносу с помощью резервного копирования и восстановления](../../../../devops/async-replication-initial-sync.md). Репликация запускается после успешного импорта всех целевых таблиц.

{% include [ydb-cli-profile.md](../../../../_includes/ydb-cli-profile.md) %}

### Загрузка в корень базы данных {#example-full-db}

Загрузка в корень базы данных содержимого директории `export1` в бакете `mybucket` с использованием параметров аутентификации S3 из переменных окружения или файла `~/.aws/credentials`:

```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --source-prefix export1
```

### Загрузка нескольких директорий {#example-specific-dirs}

Загрузка объектов из директорий `dir1` и `dir2` выгрузки, которая находится в директории `export1` в бакете `mybucket`, в одноименные директории базы данных с использованием явно заданных параметров аутентификации в S3:

```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --source-prefix export1
  --include dir1 --include dir2
```

### Восстановление таблицы из резервной копии в формате Parquet {#example-parquet}

Восстановите таблицу `series` из [примера выгрузки в формате Parquet](../export-s3.md#example-parquet) под именем `series_copy`. Свойство `src` указывает на директорию таблицы в бакете `mybucket`. Таблица `series_copy` не должна существовать на момент загрузки.

```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --item src=export1/series,dst=series_copy
```

### Перечисление объектов в существующей зашифрованной выгрузке {#example-list}

Перечисление путей всех объектов в существующей зашифрованной выгрузке, которая находится в директории `export1` в бакете `mybucket`, с использованием секретного ключа из файла `~/my_secret_key`.

```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --source-prefix export1
  --encryption-key-file ~/my_secret_key
  --list
```

### Загрузка зашифрованной выгрузки {#example-encryption}

Загрузка одной таблицы, которая была выгружена по пути `dir/my_table`, в путь `dir1/dir/my_table` из зашифрованной выгрузки, расположенной по префиксу `export1` в бакете `mybucket`, с использованием секретного ключа из файла `~/my_secret_key`.

```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --source-prefix export1 --destination-path dir1 \
  --include dir/my_table \
  --encryption-key-file ~/my_secret_key
```

### Получение идентификаторов операций {#example-list-oneline}

Для получения перечня идентификаторов операций загрузки в удобном для обработки в скриптах bash формате вы можете применить утилиту [jq](https://stedolan.github.io/jq/download/):

```bash
{{ ydb-cli }} -p quickstart operation list import/s3 --format proto-json-base64 | jq -r ".operations[].id"
```

Вы получите вывод, где в каждой новой строке находится идентификатор операции, например:

```text
ydb://import/8?id=281474976789577&kind=s3
ydb://import/8?id=281474976789526&kind=s3
ydb://import/8?id=281474976788779&kind=s3
```

По этим идентификаторам может быть, например, запущен цикл для завершения всех текущих операций:

```bash
{{ ydb-cli }} -p quickstart operation list import/s3 --format proto-json-base64 | jq -r ".operations[].id" | while read line; do {{ ydb-cli }} -p quickstart operation forget $line;done
```
