# ALTER TABLE

При помощи команды `ALTER TABLE` можно изменить [состав колонок](columns.md) и [дополнительные параметры](set.md) {% if backend_name == "YDB" and oss == true %}[строковых](../../../../concepts/datamodel/table.md#row-oriented-tables) и [колоночных](../../../../concepts/datamodel/table.md#column-oriented-tables) таблиц{% else %}таблиц{% endif %}, а также управлять их [индексами](indexes.md), [статистикой](statistics.md) и [потоками изменений](changefeed.md). Команда также позволяет создавать и изменять [группы колонок](family.md), [переименовывать таблицу](rename.md) и запускать [принудительный компакшен](compact.md).

## Синтаксис {#syntax}

```yql
ALTER TABLE <table_name> {
    ADD [COLUMN] <column_name> <column_data_type>
        [FAMILY <family_name>] [NULL | NOT NULL] [DEFAULT <default_value>]
        [COMPRESSION([<compression_setting> [, ...]])]
        [ENCODING([OFF | DICT])]
  | DROP [COLUMN] <column_name>
  | ALTER COLUMN <column_name> SET FAMILY <family_name>
  | ALTER COLUMN <column_name> SET DEFAULT <default_value>
  | ALTER COLUMN <column_name> DROP DEFAULT
  | ALTER COLUMN <column_name> SET COMPRESSION([<compression_setting> [, ...]])
  | ALTER COLUMN <column_name> SET ENCODING([OFF | DICT])
  | ALTER COLUMN <column_name> DROP NOT NULL

  | ADD INDEX <index_name>
        { GLOBAL [SYNC | ASYNC]
        | GLOBAL UNIQUE [SYNC]
        | GLOBAL [SYNC] USING <index_type>
        | LOCAL USING <index_type> }
        ON (<column_name> [, ...])
        [COVER (<column_name> [, ...])]
        [WITH (<parameter_name> = <parameter_value> [, ...])]
  | ALTER INDEX <index_name> SET (<setting_name> = <setting_value> [, ...])
  | ALTER INDEX <index_name> SET <setting_name> <setting_value>
  | RENAME INDEX <index_name> TO <new_index_name>
  | DROP INDEX <index_name>

  | ADD STATISTICS <statistics_name>
        ON (<column_name> [, ...])
        [WITH (<statistics_type> [, ...])]
  | DROP STATISTICS <statistics_name>

  | ADD FAMILY <family_name> ([<setting_name> = <setting_value> [, ...]])
  | ALTER FAMILY <family_name> SET <setting_name> <setting_value>

  | SET (<setting_name> = <setting_value> [, ...])
  | SET <setting_name> <setting_value>
  | RESET (<setting_name> [, ...])

  | ADD CHANGEFEED <changefeed_name>
        WITH (<setting_name> = <setting_value> [, ...])
  | DROP CHANGEFEED <changefeed_name>

  | RENAME TO <new_table_name>
  | COMPACT [WITH (<setting_name> = <setting_value> [, ...])]
} [, ...];
```

`<table_name>` задаёт путь к существующей таблице. Путь можно заключить в обратные кавычки.

В одной команде можно объединять изменения [колонок](columns.md), [групп колонок](family.md), [настроек таблицы](set.md) и [статистики](statistics.md). [Переименование таблицы](rename.md), [операции с индексами](indexes.md), [добавление или удаление потока изменений](changefeed.md) и [компакшен](compact.md) выполняются отдельными командами: текущая реализация не позволяет смешивать их с другими видами изменений. За одну команду можно добавить или удалить только один индекс или поток изменений.

{% if feature_flags.enable_set_column_constraint == true %}

[`SET NOT NULL`](not_null.md) устанавливает ограничение `NOT NULL` для колонки строковой таблицы после проверки существующих данных. Эту операцию выполняют отдельно от других видов изменений таблицы.

```yql
ALTER TABLE <table_name> ALTER COLUMN <column_name> SET NOT NULL;
```

{% endif %}

## Действия и параметры

### Колонки {#columns}

[Добавление](columns.md#add-column) и [удаление](columns.md#drop-column) колонок:

| Действие | Назначение |
| --- | --- |
| [`ADD COLUMN`](columns.md#add-column) | Добавляет колонку с указанным именем, [типом данных](../../types/index.md) и опциями. Слово `COLUMN` необязательно. Опции можно перечислить через пробелы или в скобках через запятую; их порядок не фиксирован. |
| [`DROP COLUMN`](columns.md#drop-column) | Удаляет неключевую колонку. Слово `COLUMN` необязательно. |

Опции добавляемой колонки можно записать двумя способами:

```yql
ADD [COLUMN] <column_name> <column_data_type> [<column_option> ...]
ADD [COLUMN] <column_name> <column_data_type> (<column_option> [, ...])
```

Вместо `<column_option>` указывается одна из следующих опций:

| Опция | Назначение |
| --- | --- |
| [`FAMILY <family_name>`](family.md) | Помещает колонку в указанную группу колонок строковой таблицы. |
| [`NULL` / `NOT NULL`](columns.md#add-column) | Разрешает или запрещает `NULL`. По умолчанию колонка допускает `NULL`. При добавлении `NOT NULL`-колонки в строковую таблицу нужно указать `DEFAULT`, чтобы заполнить существующие строки. Добавление `NOT NULL`-колонки в колоночную таблицу пока не поддерживается. |
| [`DEFAULT <default_value>`](columns.md#add-column) | Задаёт значение по умолчанию для строковой таблицы. Допускаются литералы и константные выражения, совместимые с типом колонки. |
| [`COMPRESSION([<compression_setting> [, ...]])`](columns.md#compression) | Задаёт сжатие колонки колоночной таблицы. Настройки: `algorithm = <algorithm_name>` (`off`, `lz4`, `zstd`) и `level = <value>` (для `zstd`). Пустые скобки выбирают сжатие по умолчанию. |
| [`ENCODING([OFF \| DICT])`](columns.md#encoding) | Задаёт кодирование колонки колоночной таблицы: `DICT` включает словарное кодирование, `OFF` отключает его. Пустые скобки выбирают кодирование по умолчанию. |

[Изменение свойств существующей колонки](columns.md#alter-column):

| Действие | Назначение |
| --- | --- |
| [`SET FAMILY`](family.md) | Переносит колонку строковой таблицы в указанную группу. Чтобы вернуть колонку в основную группу, укажите `SET FAMILY default`. |
| [`SET DEFAULT` / `DROP DEFAULT`](columns.md#alter-column) | Устанавливает или убирает значение по умолчанию в строковой таблице. Уже записанные значения не меняются. |
| [`SET COMPRESSION` / `SET ENCODING`](columns.md#alter-column) | Изменяет сжатие или кодирование колонки колоночной таблицы. Для возврата к настройкам по умолчанию используются `SET COMPRESSION()` и `SET ENCODING()`. |
| [`DROP NOT NULL`](not_null.md) | Разрешает `NULL` в неключевой колонке строковой или колоночной таблицы. |

### Индексы {#indexes}

| Действие | Назначение |
| --- | --- |
| [`ADD INDEX`](indexes.md#add-index) | Создаёт индекс по колонкам из `ON`. `GLOBAL` задаёт глобальный индекс строковой таблицы; по умолчанию он синхронный (`SYNC`), `ASYNC` задаёт асинхронный индекс. `UNIQUE` включает проверку уникальности. `USING` выбирает тип специализированного индекса. `LOCAL USING` задаёт локальный индекс. `COVER` добавляет покрывающие колонки, `WITH` задаёт параметры индекса. Допустимые колонки, параметры и возможность использовать `COVER` зависят от типа индекса и таблицы. |
| [`ALTER INDEX`](indexes.md#alter-index) | Изменяет доступные для данного типа индекса настройки. Можно задать несколько настроек в скобках через запятую или одну без скобок и знака `=`. Сброс через `RESET` не поддерживается. |
| [`RENAME INDEX`](indexes.md#rename-secondary-index) | Переименовывает глобальный вторичный индекс. Новое имя не должно быть занято другим индексом таблицы. |
| [`DROP INDEX`](indexes.md#drop-index) | Удаляет индекс с указанным именем. |

### Статистика {#statistics}

| Действие | Назначение |
| --- | --- |
| [`ADD STATISTICS`](statistics.md) | Задаёт именованную многоколоночную статистику. `ON` перечисляет колонки, `WITH` выбирает [типы статистики](../create_table/statistics.md). Без `WITH` используются все поддерживаемые типы. Для сбора статистики выполните [`ANALYZE`](../analyze.md). |
| [`DROP STATISTICS`](statistics.md) | Удаляет статистику с указанным именем. |

### Группы колонок {#column-families}

| Действие | Назначение |
| --- | --- |
| [`ADD FAMILY`](family.md) | Создаёт группу колонок в строковой таблице. Настройки перечисляются в скобках; допускается пустой список `()`. Колонку можно связать с группой при добавлении или через `ALTER COLUMN ... SET FAMILY`. |
| [`ALTER FAMILY`](family.md) | Изменяет одну [настройку группы колонок](../create_table/family.md). Между именем настройки и значением знак `=` не ставится. |

### Настройки таблицы {#settings}

| Действие | Назначение |
| --- | --- |
| [`SET`](set.md) | Изменяет настройки таблицы. Можно перечислить несколько настроек в скобках или указать одну без скобок и знака `=`. Набор настроек зависит от типа таблицы. Форма значения определяется настройкой: например, `TTL = Interval("P1D") ON created_at`. |
| [`RESET`](set.md#additional-reset) | Сбрасывает настройки, для которых предусмотрена такая операция. Например, `RESET (TTL)` отключает удаление строк по TTL. Возможность задать настройку через `SET` сама по себе не означает, что её можно сбросить через `RESET`. |

### Потоки изменений {#changefeeds}

| Действие | Назначение |
| --- | --- |
| [`ADD CHANGEFEED`](changefeed.md) | Создаёт поток изменений строковой таблицы. Блок `WITH` обязателен: в нём задаются `MODE`, `FORMAT` и дополнительные [параметры потока](changefeed.md#changefeed-options). |
| [`DROP CHANGEFEED`](changefeed.md) | Удаляет поток изменений с указанным именем. |

### Переименование и компакшен {#table-operations}

| Действие | Назначение |
| --- | --- |
| [`RENAME TO`](rename.md) | Переименовывает таблицу или перемещает её по другому пути внутри базы данных. По новому пути не должно быть другой таблицы. |
| [`COMPACT`](compact.md) | Запускает принудительный компакшен. В `WITH` можно задать `CASCADE = TRUE` для обработки индексов вместе с таблицей и `PARALLEL = <value>` для ограничения числа одновременно обрабатываемых партиций. В бессерверных базах принудительный компакшен недоступен. |
