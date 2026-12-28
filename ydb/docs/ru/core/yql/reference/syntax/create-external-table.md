# CREATE EXTERNAL TABLE

Вызов `CREATE EXTERNAL TABLE` создает [внешнюю таблицу](../../../concepts/datamodel/external_table.md) с указанной схемой данных.

```yql
CREATE [OR REPLACE] EXTERNAL TABLE [IF NOT EXISTS] table_name (
  column1 type1,
  column2 type2 NOT NULL,
  ...
  columnN typeN NULL
) WITH (
  DATA_SOURCE="data_source_name",
  LOCATION="path",
  FORMAT="format_name",
  COMPRESSION="compression_name",
  VALIDATE="true"
);
```

Где:

* `OR REPLACE` - если внешняя таблица с таким именем уже существует, она будет заменена новым определением; версия объекта при этом увеличивается.
* `IF NOT EXISTS` - не выводить ошибку, если внешняя таблица с таким именем уже существует; существующая таблица останется без изменений.
* `column1 type1`, `columnN typeN NULL` - колонка данных и ее тип;
* `data_source_name` - имя [подключения](../../../concepts/datamodel/external_data_source.md) к S3 ({{ objstorage-name }}).
* `path` - путь к файлу, префикс каталога с завершающим `/` или шаблон пути внутри бакета с данными.
* `format_name` - один из [допустимых типов хранения данных](../../../concepts/query_execution/federated_query/s3/formats.md).
* `compression_name` - один из [допустимых алгоритмов сжатия](../../../concepts/query_execution/federated_query/s3/formats.md#compression).

По умолчанию {{ ydb-short-name }} проверяет `LOCATION` при создании или замене внешней таблицы в S3 (`VALIDATE="true"`). {{ ydb-short-name }} запрашивает список объектов в бакете с учётными данными внешнего источника. Если бакет или путь не существует, доступ запрещён или S3 не отвечает, операция завершается ошибкой. При неудачной замене существующая таблица остаётся без изменений.

* Путь к файлу должен точно совпадать с ключом объекта. Файл может быть пустым.
* Шаблону пути, например `logs/*.csv`, должен соответствовать хотя бы один файл.
* Каталог должен содержать объект или подкаталог. Достаточно объекта-маркера с ключом вида `logs/`. Если задан параметр `PARTITIONED_BY`, путь считается каталогом даже без завершающего символа `/`.
* При `LOCATION="/"` бакет может быть пустым.

Для проверки требуется право на получение списка объектов бакета. Проверка не затрагивает содержимое файлов, `FILE_PATTERN` и проекции партиций.

Чтобы создать таблицу до загрузки данных, укажите `VALIDATE="false"` в секции `WITH`. В этом случае {{ ydb-short-name }} пропускает запрос в S3 и по-прежнему проверяет схему и параметры локально. Настройка действует только для текущего запроса.

Допускается использование только ограниченного подмножества типов данных:

- `Bool`.
- `Int8`, `Uint8`, `Int16`, `Uint16`, `Int32`, `Uint32`, `Int64`, `Uint64`.
- `Float`, `Double`.
- `Date`, `DateTime`.
- `String`, `Utf8`.

Без дополнительных модификаторов колонка приобретает [опциональный тип](../types/optional.md) тип, и допускает запись `NULL` в качестве значений. Для получения неопционального типа необходимо использовать `NOT NULL`.

## Пример

Запрос проверяет, что в бакете внешнего источника данных `bucket` существует каталог `folder/`, и создаёт таблицу для CSV-файлов, сжатых с помощью gzip.

```yql
CREATE EXTERNAL TABLE s3_test_data (
  key Utf8 NOT NULL,
  value Utf8 NOT NULL
) WITH (
  DATA_SOURCE="bucket",
  LOCATION="folder/",
  FORMAT="csv_with_names",
  COMPRESSION="gzip"
);
```



