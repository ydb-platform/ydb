# Выгрузка в S3-совместимое хранилище

Команда `export s3` запускает на стороне сервера процесс выгрузки в S3-совместимое хранилище данных и информации об объектах схемы, в описанном в статье [Файловая структура](../file-structure.md) формате:

```bash
{{ ydb-cli }} [connection options] export s3 [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

{% note warning %}

{% include [export-supported-object-types-s3.md](export-supported-object-types-s3.md) %}

{% endnote %}

{% note info %}

В качестве альтернативы для экспорта одиночных таблиц в S3-совместимое хранилище можно использовать [внешние источники данных](../../../../concepts/datamodel/external_data_source.md). Подробнее см. в статье [{#T}](../../../../concepts/query_execution/federated_query/s3/write_data.md#export-to-s3).

{% endnote %}

## Параметры командной строки {#pars}

`[options]` - параметры команды:

### Параметры S3 {#s3-params}

Команда выгрузки в S3 требует указания [параметров соединения с S3](../auth-s3.md). Так как выгрузка производится в асинхронном режиме сервером {{ ydb-short-name }}, указанный эндпоинт должен быть доступен для установки соединения со стороны сервера.

`--destination-prefix PREFIX`: Префикс ключа в бакете S3.

### Перечень выгружаемых объектов {#items}

{% include [export-root-include-exclude-params.md](export-root-include-exclude-params.md) %}

{% cut "Альтернативный способ" %}

Поддерживается альтернативный способ указания перечня объектов:

`--item STRING`: Описание объекта выгрузки. Параметр `--item` может быть указан несколько раз, если необходимо выполнить выгрузку нескольких объектов. `STRING` задается в формате `<свойство>=<значение>,...`, со следующими обязательными свойствами:

- `source`, `src`, или `s` — путь до выгружаемой директории или таблицы, `.` указывает на корневую директорию базы данных. При указании директории выгружаются все несистемные объекты в ней, а также рекурсивно все несистемные поддиректории.
- `destination`, `dst`, или `d` —  путь (префикс ключа) в S3 для размещения выгружаемых объектов.

`--exclude STRING`: Шаблон ([PCRE](https://www.pcre.org/original/doc/html/pcrepattern.html)) для исключения путей из выгрузки. Данный параметр может быть указан несколько раз для разных шаблонов.

{% include [export-alternative-syntax-warning.md](export-alternative-syntax-warning.md) %}

{% endcut %}

### Формат данных таблиц {#file-format}

Параметр `--file-format FORMAT` задаёт формат [файлов с данными таблиц](../file-structure.md#datafiles). Можно указать `csv` (по умолчанию) или `parquet`. Параметр `--format` влияет только на формат вывода команды.

#### Apache Parquet {#parquet}

{% include [parquet-export-experimental-warning](../../../../_includes/parquet-export-experimental-warning.md) %}

Чтобы выгрузить данные таблиц в [формате Apache Parquet](../file-structure.md#parquet), укажите `--file-format parquet`. Для этого требуются [{{ ydb-short-name }} CLI версии 2.36.0](../../../../changelog-cli.md#2-36-0) или выше и сервер {{ ydb-short-name }} версии 26.3 или выше. [Проверьте, что флаг `enable_export_in_parquet` включён](../../../configuration/feature_flags.md#check-availability) на исходном кластере.

Параметр `--parquet-row-group-size ROWS` задаёт максимальное число строк в одной группе Parquet. Он доступен только с `--file-format parquet` и принимает целые значения от `1` до `10000000` (по умолчанию `10000`). Сервер начинает новую группу раньше, если размер группы при добавлении следующей строки превысит лимит (по умолчанию 32 МиБ).

Шифрование резервных копий средствами {{ ydb-short-name }} пока недоступно для Parquet. Если нужно зашифровать копию, используйте CSV.

### Дополнительные параметры {#aux}

{% include [export-additional-params.md](export-additional-params.md) %}

## Выполнение выгрузки {#exec}

{% include [server-export-workflow.md](server-export-workflow.md) %}

### Результат запуска {#result}

При успешном исполнении команда `export s3` выводит сводную информацию о поставленной в очередь операции выгрузки в S3, в заданном опцией `--format` формате. Фактическая выгрузка производится сервером асинхронно. В сводной информации выводится ID операции, который может быть использован в дальнейшем для проверки статуса и действий с операцией:

{% include [export-operation-result-pretty-intro.md](export-operation-result-pretty-intro.md) %}

  ```text
  ┌───────────────────────────────────────────┬───────┬─────...
  | id                                        | ready | stat...
  ├───────────────────────────────────────────┼───────┼─────...
  | ydb://export/6?id=281474976788395&kind=s3 | true  | SUCC...
  ├╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴...
  | StorageClass: NOT_SET
  | Items:
  ...
  ```

{% include [export-operation-result-json-intro.md](export-operation-result-json-intro.md) %}

  ```json
  {"id":"ydb://export/6?id=281474976788395&kind=s3","ready":true, ... }
  ```

### Статус выгрузки {#status}

{% include [export-operation-status-intro.md](export-operation-status-intro.md) %}

```bash
{{ ydb-cli }} -p quickstart operation get "ydb://export/6?id=281474976788395&kind=s3"
```

{% include [export-operation-status-after-get.md](export-operation-status-after-get.md) %}

### Завершение операции выгрузки {#forget}

{% include [export-operation-forget-intro.md](export-operation-forget-intro.md) %}

```bash
{{ ydb-cli }} -p quickstart operation forget "ydb://export/6?id=281474976788395&kind=s3"
```

### Список операций выгрузки {#list}

Для получения списка операций выгрузки воспользуйтесь командой `operation list export/s3`:

```bash
{{ ydb-cli }} -p quickstart operation list export/s3
```

{% include [export-operation-list-tail.md](export-operation-list-tail.md) %}

## Примеры {#examples}

Для первоначальной синхронизации асинхронной репликации используйте [пошаговое руководство по переносу с помощью резервного копирования и восстановления](../../../../devops/async-replication-initial-sync.md). В этом сценарии потоки изменений должны быть готовы до запуска экспорта.

{% include [ydb-cli-profile.md](../../../../_includes/ydb-cli-profile.md) %}

### Выгрузка базы данных {#example-full-db}

Выгрузка всех несистемных объектов базы данных в директорию `export1` в бакете `mybucket` с использованием параметров аутентификации S3 из переменных окружения или файла `~/.aws/credentials`:

```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --destination-prefix export1
```

### Выгрузка нескольких директорий {#example-specific-dirs}

Выгрузка объектов из директорий `dir1` и `dir2` базы данных, в директорию `export1` в бакете `mybucket`, с использованием явно заданных параметров аутентификации в S3:

```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --destination-prefix export1 --include dir1 --include dir2
```

Либо с использованием альтернативного способа:

```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --item src=dir1,dst=export1/dir1 --item src=dir2,dst=export1/dir2
```

### Выгрузка таблицы в формате Parquet {#example-parquet}

Выгрузите таблицу `series` с префиксом `export1/series` в бакет `mybucket`. В этом примере используется [формат Parquet](#parquet) со сжатием Zstandard и ограничением в 50 000 строк на группу.

```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --item src=series,dst=export1/series \
  --file-format parquet --parquet-row-group-size 50000 --compression zstd
```

После [завершения выгрузки](#status) можно [восстановить таблицу командой `import s3`](../import-s3.md#example-parquet).

### Выгрузка с шифрованием {#example-encryption}

Выгрузка всей базы данных с шифрованием:

- С использованием алгоритма шифрования `AES-128-GCM`
- С генерацией случайного ключа утилитой `openssl` в файл `~/my_secret_key`
- С чтением сгенерированного ключа из файла `~/my_secret_key`
- В префикс пути `export1` в бакете S3 `mybucket`
- С использованием параметров аутентификации S3 из переменных окружения или файла `~/.aws/credentials`

```bash
openssl rand -out ~/my_secret_key 16
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket --destination-prefix export1 \
  --encryption-algorithm AES-128-GCM --encryption-key-file ~/my_secret_key
```

Выгрузка директории `dir1` базы данных с шифрованием:

- С использованием алгоритма шифрования `AES-256-GCM`
- С генерацией случайного ключа утилитой `openssl` в переменную окружения `YDB_ENCRYPTION_KEY`
- С чтением сгенерированного ключа из переменной окружения `YDB_ENCRYPTION_KEY`
- В префикс пути `export1` в бакете S3 `mybucket`
- С использованием параметров аутентификации S3 из переменных окружения или файла `~/.aws/credentials`

```bash
export YDB_ENCRYPTION_KEY=$(openssl rand -hex 32)
{{ ydb-cli }} -p quickstart export s3 \
  --root-path dir1 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket --destination-prefix export1 \
  --encryption-algorithm AES-256-GCM
```

### Получение идентификаторов операций {#example-list-oneline}

Для получения перечня идентификаторов операций выгрузки в удобном для обработки в скриптах bash формате вы можете применить утилиту [jq](https://stedolan.github.io/jq/download/):

```bash
{{ ydb-cli }} -p quickstart operation list export/s3 --format proto-json-base64 | jq -r ".operations[].id"
```

Вы получите вывод, где в каждой новой строке находится идентификатор операции, например:

```text
ydb://export/6?id=281474976789577&kind=s3
ydb://export/6?id=281474976789526&kind=s3
ydb://export/6?id=281474976788779&kind=s3
```

По этим идентификаторам может быть, например, запущен цикл для завершения всех текущих операций:

```bash
{{ ydb-cli }} -p quickstart operation list export/s3 --format proto-json-base64 | jq -r ".operations[].id" | while read line; do {{ ydb-cli }} -p quickstart operation forget $line;done
```
