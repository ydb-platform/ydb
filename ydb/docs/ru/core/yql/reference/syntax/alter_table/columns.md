# Изменение состава колонок

{{ backend_name }} поддерживает возможность добавлять столбцы в {% if backend_name == "YDB" and oss == true %} строковые и колоночные таблицы{% else %} таблицы {% endif %}, а также удалять неключевые колонки из таблиц.

<<<<<<< HEAD
`ADD COLUMN` — добавляет столбец с указанными именем и типом. Приведенный ниже код добавит к таблице `episodes` столбец `views` с типом данных `Uint64`.
=======
## ADD COLUMN

Строит новую колонку с указанными именем, типом и опциями для указанной таблицы.

```yql
ALTER TABLE table_name ADD COLUMN column_name column_data_type [FAMILY <family_name>] [NULL | NOT NULL] [DEFAULT <default_value>] [COMPRESSION([algorithm=<algorithm_name>[, level=<value>]])] [ENCODING([OFF|DICT])];
```

При добавлении колонки с `DEFAULT` в строковую таблицу указанное значение записывается в новую колонку для существующих строк. Оно также используется при вставке новых строк, если значение этой колонки не задано.

{% include [add-column-default-experimental-warning](../../../../_includes/add-column-default-experimental-warning.md) %}

При добавлении колонки с ограничением `NOT NULL` в [строковую таблицу](../../../../concepts/datamodel/table.md#row-oriented-tables) необходимо также указать `DEFAULT`, чтобы заполнить новую колонку в существующих строках. В колоночную таблицу добавить колонку с ограничением `NOT NULL` нельзя, поскольку значения `DEFAULT` для таких таблиц не поддерживаются.

## Параметры запроса

### table_name

Путь таблицы, для которой требуется добавить новую колонку.

### column_name

Имя колонки, которая будет добавлена в указанную таблицу. При выборе имени для колонки учитывайте общие [правила именования колонок](../../../../concepts/datamodel/table.md#column-naming-rules).

### column_data_type

Тип данных колонки. Полный список типов данных, которые поддерживает {{ ydb-short-name }} доступен в разделе [{#T}](../../types/index.md).

{% include [column_option_list.md](../_includes/column_option_list.md) %}

## Пример

Приведённый ниже код добавит к таблице `episodes` колонку `views` с типом данных `Uint64`.
>>>>>>> ef06a69ef77 (docs: add feature-flag warning for ADD COLUMN DEFAULT)

```yql
ALTER TABLE episodes ADD COLUMN views Uint64;
```

`DROP COLUMN` — удаляет столбец с указанным именем. Приведенный ниже код удалит столбец `views` из таблицы `episodes`.

```yql
ALTER TABLE episodes DROP COLUMN views;
```