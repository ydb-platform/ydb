# Файловая структура выгрузки

Описанная ниже файловая структура применяется для выгрузки как в файловую систему, так и в S3-совместимое объектное хранилище. При работе с S3 в ключ объекта записывается путь к файлу, а директория выгрузки является префиксом ключа. В случае зашифрованного файла к нему добавляется расширение `.enc`.

## Кластер {#cluster}

{% note info %}

Выгрузка кластера доступна только в файловую систему.

{% endnote %}

Кластеру соответствует директория в файловой структуре, в которой находятся:

- Директории, содержащие информацию о [базах данных](#db) в кластере, за исключением:
  - Схемных объектов базы данных
  - Пользователей и групп базы данных, не являющихся администраторами базы данных
- Файл `permissions.pb`, содержащий информацию об ACL корня кластера и его владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)
- Файл `create_user.sql`, содержащий информацию о пользователях кластера в формате YQL
- Файл `create_group.sql`, содержащий информацию о группах кластера в формате YQL
- Файл `alter_group.sql`, содержащий информацию о вхождении пользователей в группы кластера в формате YQL

## База данных {#db}

{% note info %}

Выгрузка в S3-совместимое объектное хранилище поддерживает только выгрузку схемных объектов базы данных.

{% endnote %}

Базе данных соответствует директория в файловой структуре, в которой находятся:

- Директории, содержащие информацию о схемных объектах базы данных, например, о [таблицах](#tables)
- Файл `database.pb`, содержащий информацию о настройках базы данных в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)
- Файл `permissions.pb`, содержащий информацию об ACL базы данных и её владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)
- Файл `create_user.sql`, содержащий информацию о пользователях базы данных в формате YQL
- Файл `create_group.sql`, содержащий информацию о группах базы данных в формате YQL
- Файл `alter_group.sql`, содержащий информацию о вхождении пользователей в группы базы данных в формате YQL

## Schema mapping {#schema-mapping}

При выгрузке в S3-совместимое объектное хранилище с указанием общего префикса создаётся файл `SchemaMapping/mapping.json`. В этом файле содержится список путей выгружаемых объектов, отображённых в соответствующие префиксы S3 относительно общего префикса.

В зашифрованных выгрузках это отображение анонимизирует исходные имена объектов базы данных, а также хранит дополнительные данные, используемые для расшифровки.

Пример содержимого файла `SchemaMapping/mapping.json`:

```json
{
    "exportedObjects": {
        "dir/table1": {
            "exportPrefix": "dir/table1"
        },
        "table2": {
            "exportPrefix": "table2"
        }
    }
}
```

## Директории {#dir}

Каждой директории в базе данных соответствует директория в файловой структуре. В каждой из них находится файл `permissions.pb`, содержащий информацию об ACL директории и её владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format). Иерархия директорий в файловой структуре соответствует иерархии директорий в базе данных. Если в какой-либо директории базы данных отсутствуют объекты (таблицы или поддиректории), то в файловой структуре такая директория содержит файл нулевого размера с именем `empty_dir`.

## Таблицы {#tables}

Каждой таблице в базе данных также соответствует одноименная директория в иерархии директорий файловой структуры, в которой находятся:

- Файл `scheme.pb`, содержащий информацию о структуре таблицы и её параметрах в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)
- Файл `permissions.pb`, содержащий информацию об ACL таблицы и её владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)
- Один или несколько файлов `data_XX.csv`, содержащих данные таблицы в формате `csv`, где `XX` - порядковый номер файла. Выгрузка начинается с файла `data_00.csv`, каждый следующий файл создается при превышении размера текущего файла в 100MB
- Директории для описания [потоков изменений](https://ydb.tech/docs/ru/concepts/cdc). Имя директории соответствует названию потока изменений. В директории находятся:
  - Файл `changefeed_description.pb`, содержащий информацию о потоке изменений в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)
  - Файл `topic_description.pb`, содержащий информацию о нижележащем топике в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)

## Топики {#topics}

Каждому топику в базе данных также соответствует одноименная директория в иерархии директорий файловой структуры, в которой находится файл `create_topic.pb`, содержащий информацию о параметрах топика, настройках партиционирования и консьюмерах в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)

## Представления (view) {#views}

Каждому представлению в базе данных соответствует одноименная директория в иерархии директорий файловой структуры, в которой находятся:

- Файл `create_view.sql`, содержащий YQL-запрос создания представления
- Файл `permissions.pb`, содержащий информацию об ACL представления и его владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)

## Асинхронные репликации {#async-replications}

Каждой асинхронной репликации в базе данных соответствует одноименная директория в иерархии директорий файловой структуры, в которой находятся:

- Файл `create_async_replication.sql`, содержащий YQL-запрос создания асинхронной репликации
- Файл `permissions.pb`, содержащий информацию об ACL репликации и её владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)

## Трансферы {#transfers}

Каждому трансферу в базе данных соответствует одноименная директория в иерархии директорий файловой структуры, в которой находятся:

- Файл `create_transfer.sql`, содержащий YQL-запрос создания трансфера
- Файл `permissions.pb`, содержащий информацию об ACL трансфера и его владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)

## Внешние источники данных {#external-data-sources}

Каждому внешнему источнику данных в базе данных соответствует одноименная директория в иерархии директорий файловой структуры, в которой находятся:

- Файл `create_external_data_source.sql`, содержащий YQL-запрос создания внешнего источника данных
- Файл `permissions.pb`, содержащий информацию об ACL внешнего источника данных и его владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)

## Внешние таблицы {#external-tables}

Каждой внешней таблице в базе данных соответствует одноименная директория в иерархии директорий файловой структуры, в которой находятся:

- Файл `create_external_table.sql`, содержащий YQL-запрос создания внешней таблицы
- Файл `permissions.pb`, содержащий информацию об ACL внешней таблицы и её владельце в формате [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format)

## Файлы с данными {#datafiles}

Формат файлов с данными - `.csv`, одна строка соответствует одной записи в таблице, без строки с заголовками колонок. Для строк применяется  представление в urlencoded формате. Например, строка файла для таблицы с колонками uint64 и utf8, содержащая число 1 и строку "Привет" соответственно, выглядит таким образом:

```text
1,"%D0%9F%D1%80%D0%B8%D0%B2%D0%B5%D1%82"
```

## Контрольные суммы {#checksums}

### Контрольные суммы файлов {#file-checksums}

При серверном экспорте в S3 или файловую систему контрольные суммы файлов сохраняются в отдельных файлах с суффиксом `.sha256`. За это отвечает флаг `enable_checksums_export`, включённый по умолчанию.

{{ ydb-short-name }} вычисляет контрольные суммы файлов до сжатия и шифрования. Перед ручной проверкой расшифруйте файл, если он зашифрован, затем распакуйте его, если он сжат. В примере утилита `sha256sum` проверяет файл схемы таблицы `scheme.pb`.

```sh
$ sha256sum -c scheme.pb.sha256
scheme.pb: OK
```

### Контрольные суммы таблиц {#table-checksums}

При включённом флаге [`enable_backup_table_checksum`](../../../configuration/feature_flags.md#functional-flags) серверный экспорт в S3 или файловую систему вычисляет одну контрольную сумму каждой базовой строковой таблицы во время чтения данных для выгрузки. Она включает число строк и совокупный хеш значений тех же столбцов, которые учитывает [`CHECKSUM TABLE`](../../../../yql/reference/syntax/checksum-table.md), включая значения `NULL`. Порядок строк и разбиение на шарды на неё не влияют. При ошибке расчёта экспорт завершается с ошибкой.

При расчёте хеша исключаются столбцы, имена которых начинаются с `_yql_`, `__ydb_row_id`, `__ydb_cluster`, `__ydb_create_time`, `__ydb_message_group_id`, `__ydb_offset`, `__ydb_partition_id`, `__ydb_seq_no`, `__ydb_user_attributes` или `__ydb_write_time`. Значения этих столбцов сохраняются в резервной копии.

Если экспорт содержит контрольную сумму, в `metadata.json` таблицы записывается `"table_checksum_enabled": true`. Контрольная сумма хранится в файле `table_checksum.json` в той же директории. При шифровании файлы называются `metadata.json.enc` и `table_checksum.json.enc`. Файл контрольной суммы содержит версию формата, алгоритм хеширования, число строк в виде десятичной строки и хеш в шестнадцатеричном виде.

```json
{"version":1,"algorithm":"CityHash64","count":"123","hash":"35AA8C37C0CAF564"}
```

При включённой проверке импорт читает файл контрольной суммы, если он указан в метаданных таблицы. Импорт вычисляет сумму при записи строк и по завершении восстановления таблицы сравнивает её со значением из резервной копии. При несовпадении, отсутствии объявленного файла, повреждении или неподдерживаемом формате контрольной суммы импорт завершается с ошибкой. Уже восстановленные таблицы и данные остаются в базе данных, включая таблицу с несовпавшей контрольной суммой. Для повторного импорта укажите свободный путь назначения.

При первой ошибке проверки суммы импорт прекращает запуск новой работы и запрашивает отмену остальных активных восстановлений. В результат операции также попадают несовпадения, уже сохранённые к началу отмены. Ошибки доступны через [`ydb operation get`](../../operation-get.md).

Опция CLI `--skip-checksum-validation` (параметр API `skip_checksum_validation`) отключает проверку контрольных сумм таблиц и файлов отдельных объектов. При импорте с общей картой объектов YDB проверяет контрольные суммы корневого файла `metadata.json`, а также файлов метаданных и карты в директории `SchemaMapping`, если корневые метаданные указывают на наличие контрольных сумм. По умолчанию опция выключена.

#### Требования к конфигурации {#table-checksum-requirements}

Флаг `enable_backup_table_checksum` по умолчанию выключен. Для S3 примените следующую настройку на исходном кластере до запуска экспорта и на кластере назначения до запуска импорта.

```yaml
feature_flags:
  enable_backup_table_checksum: true
```

Для экспорта и импорта через файловую систему или NFS также включите флаг `enable_fs_backups`, выключенный по умолчанию. Подробнее см. в разделе [требований к резервному копированию через NFS](../../../../recipes/backup/nfs-backup/nfs-backup.md#nfs-feature-flags).

{{ ydb-short-name }} считывает значение флага `enable_backup_table_checksum` при запуске каждой операции. Импорт может завершиться успешно без сравнения контрольной суммы таблицы, если `enable_backup_table_checksum` выключен на кластере назначения или метаданные резервной копии таблицы не указывают на наличие контрольной суммы. Проверьте [итоговую конфигурацию](../../../configuration/feature_flags.md#check-availability) узлов, обслуживающих исходную базу данных и базу данных назначения.

Для ручной проверки можно использовать [`CHECKSUM TABLE`](../../../../yql/reference/syntax/checksum-table.md) с алгоритмом из `table_checksum.json`. Для SQL-команды требуется отдельный флаг `enable_checksum_table`. Чтобы результат соответствовал восстановленным данным, таблица должна оставаться неизменной с окончания импорта до завершения запроса.

## Примеры {#example}

### Кластер {#example-cluster}

При выгрузке кластера с базыми данных `/Root/db1` и `/Root/db2` будет создана следующая структура файлов:

```text
backup
├─ Root
│  ├─ db1
│  │  ├─ alter_group.sql
│  │  ├─ create_group.sql
│  │  ├─ create_user.sql
│  │  ├─ permissions.pb
│  │  └─ database.pb
│  └─ db2
│    ├─ alter_group.sql
│    ├─ create_group.sql
│    ├─ create_user.sql
│    ├─ permissions.pb
│    └─ database.pb
├─ alter_group.sql
├─ create_group.sql
├─ create_user.sql
└─ permissions.pb
```

### Базы данных {#example-db}

При выгрузке базы данных c таблицей `episodes` будет создана следующая структура файлов:

```text
├─ episodes
│    ├─ data00.csv
│    ├─ scheme.pb
│    └─ permissions.pb
├─ alter_group.sql
├─ create_group.sql
├─ create_user.sql
├─ permissions.sql
└─ database.pb
```

### Таблицы {#example-table}

При выгрузке таблиц, созданных в разделе [{#T}]({{ quickstart-path }}) Начала работы, будет создана следующая файловая структура:

```text
├── episodes
│   ├── data_00.csv
│   ├── permissions.pb
│   └── scheme.pb
├── seasons
│   ├── data_00.csv
│   ├── permissions.pb
│   └── scheme.pb
└── series
    ├── data_00.csv
    ├── permissions.pb
    └── scheme.pb
    └── updates_feed
        └── changefeed_description.pb
        └── topic_description.pb
```

Содержимое файла `series/scheme.pb`:

```proto
columns {
  name: "series_id"
  type {
    optional_type {
      item {
        type_id: UINT64
      }
    }
  }
}
columns {
  name: "title"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
}
columns {
  name: "series_info"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
}
columns {
  name: "release_date"
  type {
    optional_type {
      item {
        type_id: UINT64
      }
    }
  }
}
primary_key: "series_id"
storage_settings {
  store_external_blobs: DISABLED
}
column_families {
  name: "default"
  compression: COMPRESSION_NONE
}
```

Содержимое файла `series/update_feed/changefeed_description.pb`:

```proto
name: "update_feed"
mode: MODE_UPDATES
format: FORMAT_JSON
state: STATE_ENABLED
```

Содержимое файла `series/update_feed/topic_description.pb`:

```proto
retention_period {
  seconds: 86400
}
consumers {
  name: "my_consumer"
  read_from {
  }
  attributes {
    key: "_service_type"
    value: "data-streams"
  }
}
```

### Директории {#example-directory}

При выгрузке пустой директории `series` будет создана следующая структура файлов:

```markdown
└── series
    ├── permissions.pb
    └── empty_dir
```

При выгрузке директории `series` с вложенной таблицей `episodes` будет создана следующая структура файлов:

```markdown
└── series
    ├── permissions.pb
    └── episodes
        ├── data_00.csv
        ├── permissions.pb
        └── scheme.pb
```
