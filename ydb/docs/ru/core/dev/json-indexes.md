# JSON-индексы

JSON-индекс представляет собой вторичный индекс на основе [инвертированного индекса](https://ru.wikipedia.org/wiki/Инвертированный_индекс). Он ускоряет поиск по содержимому колонок типа `Json` и `JsonDocument`. Запрос может использовать индекс, если в `WHERE` есть подходящий предикат с [JSON_EXISTS](../yql/reference/builtins/json.md) или [JSON_VALUE](../yql/reference/builtins/json.md) и выражением [JsonPath](../yql/reference/builtins/json.md#jsonpath).

Общее описание поиска по JSON и устройства инвертированного индекса по путям JSON-документа см. в разделе [{#T}](../concepts/query_execution/json_search.md).

## Характеристики JSON-индексов {#characteristics}

JSON-индексы в {{ ydb-short-name }} позволяют:

* быстро фильтровать строки по [JSON_EXISTS](#json-exists) и [JSON_VALUE](#json-value) с выражениями [JsonPath](../yql/reference/builtins/json.md#jsonpath);
* комбинировать индексируемые условия операторами `AND` и `OR`;
* использовать значения параметров запроса, переданные приложением, при обработке проверяемых предикатов.

JSON-индекс является [глобальным синхронным](../concepts/glossary.md#secondary-index) индексом — его данные всегда согласованы с основной таблицей.

При выполнении запроса JSON-индекс может быть применён:

- явно — через оператор `<имя_таблицы> VIEW <имя_индекса>`;
- автоматически — [оптимизатором](../concepts/glossary.md#optimizer), если предикат подходит под формальные правила.

## Синтаксис JSON-индексов {#syntax}

Создание JSON-индекса:

* при создании таблицы: [INDEX (CREATE TABLE)](../yql/reference/syntax/create_table/json_index.md);
* добавление к существующей таблице: [ALTER TABLE](../yql/reference/syntax/alter_table/indexes.md#add-index).

Удаление JSON-индексов выполняется через [ALTER TABLE](../yql/reference/syntax/alter_table/indexes.md#drop-index):

```yql
ALTER TABLE documents DROP INDEX json_idx
```

Синтаксис запроса с явным указанием JSON-индекса:

* [VIEW (JSON-индекс)](../yql/reference/syntax/select/json_index.md).

Функции и выражения для работы с JSON в предикатах:

* [Функции для работы с JSON](../yql/reference/builtins/json.md) — `JSON_EXISTS` и `JSON_VALUE`;
* [JsonPath](../yql/reference/builtins/json.md#jsonpath) — язык запросов для обращения к значениям внутри JSON.

Готовые сценарии использования собраны в разделе [рецептов поиска по JSON-документам](../recipes/json-search/index.md).

## JSON-индексы с фильтрацией {#filtered}

JSON-индекс с фильтрацией ограничивает поиск строками с заданными значениями колонок фильтрации, например документами одного клиента. Для создания такого индекса укажите колонки фильтрации перед JSON-колонкой в `ON`. См. [пример создания](../yql/reference/syntax/create_table/json_index.md#filtered).

В запросе вместе с условием поиска по JSON требуется условие равенства для каждой колонки фильтрации. См. [пример запроса](../yql/reference/syntax/select/json_index.md#filtered).

## Обновление JSON-индексов {#update}

JSON-индексы автоматически поддерживаются при модификации данных и обновляются синхронно вместе с основной таблицей. Запрос через JSON-индекс видит строки, вставленные ранее в той же транзакции, до её фиксации. Таблицы с JSON-индексами поддерживают:

* `INSERT`
* `UPSERT`
* `REPLACE`
* `UPDATE`
* `DELETE`

Пакетные операции (`BATCH UPDATE` и `BATCH DELETE`) для таблиц с JSON-индексами не поддерживаются. При попытке выполнения такого запроса над таблицей, для которой создан JSON-индекс, этот запрос будет отклонен, в приложение будет возвращена соответствующая ошибка, а данные останутся в неизменном состоянии.

Вызов `BulkUpsert` для таблицы с JSON-индексом завершается ошибкой.

Для таблицы с JSON-индексом можно настроить [TTL](../concepts/ttl.md). Когда TTL удаляет строку, {{ ydb-short-name }} удаляет и соответствующие записи из JSON-индекса.

## Поддерживаемые предикаты {#predicates}

Для выполнения через JSON-индексы поддерживаются только выражения на основе функций `JSON_EXISTS` и `JSON_VALUE` в блоке `WHERE`, объединённые операторами `AND` / `OR` по правилам ниже.

В условиях равенства внутри JsonPath можно использовать параметры типа `Json`, переданные через `PASSING`, в том числе массивы искомых значений. См. [пример запроса](../yql/reference/syntax/select/json_index.md#json-parameters).

### JSON_EXISTS {#json-exists}

Проверка существования пути или значения внутри фильтра JsonPath.

**Разрешено:**

```yql
-- Цепочка ключей; индексы массивов «прозрачны»
WHERE JSON_EXISTS(doc, '$.user.name')
WHERE JSON_EXISTS(doc, '$.items[*].sku')
WHERE JSON_EXISTS(doc, '$.items[0 to last].active')

-- Фильтр ? (...) — предикаты внутри фильтра допустимы
WHERE JSON_EXISTS(doc, '$.items ? (@.price == 100)')
WHERE JSON_EXISTS(doc, '$.items ? (@.qty >= 1 && @.qty <= 10)')
WHERE JSON_EXISTS(doc, '$.items ? (@.tag == $t)' PASSING "sale"u AS t)

-- Методы JsonPath (путь индексируется до метода; точную проверку выполняет пост-фильтр)
WHERE JSON_EXISTS(doc, '$.value.type()')
WHERE JSON_EXISTS(doc, '$.arr.size()')

-- Комбинации на одной колонке
WHERE JSON_EXISTS(doc, '$.a') AND JSON_EXISTS(doc, '$.b')
WHERE JSON_EXISTS(doc, '$.a') OR JSON_EXISTS(doc, '$.b')
```

**Примеры предикатов, которые нельзя использовать для поиска по индексу:**

```yql
-- Проверка только корня документа
WHERE JSON_EXISTS(doc, '$')

-- Предикаты сравнения на верхнем уровне пути (вне ? (...))
WHERE JSON_EXISTS(doc, '$.key == 10')
WHERE JSON_EXISTS(doc, 'exists($.key)')
WHERE JSON_EXISTS(doc, '$.key starts with "a"')

-- Отрицание в JsonPath
WHERE JSON_EXISTS(doc, '!($.key == 10)')

-- ON ERROR TRUE
WHERE JSON_EXISTS(doc, '$.key' TRUE ON ERROR)

-- ERROR ON ERROR
WHERE JSON_EXISTS(doc, 'strict $.key' ERROR ON ERROR)

-- Путь без оператора контекста ($) — переданный документ не используется
WHERE JSON_EXISTS(doc, '1')
```

{% note info %}

Функция `JSON_EXISTS` возвращает `true` для любого непустого результата JsonPath. Предикат `$.key == 10`, указанный на верхнем уровне, дал бы «существование пути» даже когда сравнение ложно, что не соответствует ожидаемой семантике. Сравнения нужно выносить в вызовы `JSON_VALUE` или в фильтр вида `? (...)`.

{% endnote %}

### JSON_VALUE {#json-value}

`JSON_VALUE` извлекает скалярное значение. Для использования вызова в поиске по JSON-индексу укажите тип результата в `RETURNING`. Без `RETURNING` функция возвращает `Utf8`, поэтому сравнение может дать одинаковый результат для исходных значений разных типов.

```yql
$tmp = Json(@@["1", 1]@@);
SELECT JSON_VALUE($tmp, '$[0]') == "1"; -- true: корректно, строка сравнивается со строкой
SELECT JSON_VALUE($tmp, '$[1]') == "1"; -- true: некорректно, число сравнивается со строкой
```

Поддерживаемые типы для секции `RETURNING`: `Int8` … `Int64`, `Uint8` … `Uint64`, `Float`, `Double`, `Bytes` (`String`), `Text` (`Utf8`), `Bool`.

**Примеры предикатов, применяемых через JSON-индекс:**

```yql
-- Равенство (путь + значение попадают в индекс)
WHERE JSON_VALUE(doc, '$.user.age' RETURNING Int32) = 25
WHERE JSON_VALUE(doc, '$.flag' RETURNING Bool) = true
WHERE JSON_VALUE(doc, '$.name' RETURNING Utf8) = "Alice"u

-- Положительная проверка Bool
WHERE JSON_VALUE(doc, '$.active' RETURNING Bool)
WHERE JSON_VALUE(doc, '$.active' RETURNING Bool) != false

-- Параметры
WHERE JSON_VALUE(doc, '$.user.id' RETURNING Int64) = $id
WHERE JSON_VALUE(doc, '$.tag' RETURNING Utf8) = $tag

-- Сравнения (в индексе задействован только путь, сравнение выполняет пост-фильтр)
WHERE JSON_VALUE(doc, '$.score' RETURNING Int64) > 0
WHERE JSON_VALUE(doc, '$.score' RETURNING Int64) != 100
WHERE JSON_VALUE(doc, '$.score' RETURNING Int64) BETWEEN 1 AND 10
WHERE JSON_VALUE(doc, '$.score' RETURNING Int64) NOT BETWEEN 0 AND 5

-- IN: список литералов
WHERE JSON_VALUE(doc, '$.status' RETURNING Utf8) IN ("open"u, "pending"u)

-- IN: заданный параметр типа List<Utf8>
WHERE JSON_VALUE(doc, '$.status' RETURNING Utf8) IN $status_list

-- PASSING для переменных JsonPath
WHERE JSON_VALUE(doc, '$.x ? (@.y == $v).score' PASSING 42 AS v RETURNING Int64) = 10

-- Предикаты JsonPath внутри пути.
-- В отличие от JSON_EXISTS, разрешены предикаты на верхнем уровне.
WHERE JSON_VALUE(doc, '$.user ? (@.role == "admin").status' RETURNING Utf8) = "ok"u
WHERE JSON_VALUE(doc, '$.code starts with "A"' RETURNING Bool)
WHERE JSON_VALUE(doc, 'exists($.meta)' RETURNING Bool)

-- Комбинации AND / OR на одной колонке
WHERE JSON_VALUE(doc, '$.a' RETURNING Int32) = 1
   OR JSON_VALUE(doc, '$.b' RETURNING Int32) = 2
WHERE JSON_EXISTS(doc, '$.a') AND JSON_VALUE(doc, '$.a' RETURNING Int32) = 10
```

**Примеры предикатов, которые не могут быть применены через JSON-индекс:**

```yql
-- Вызов JSON_VALUE без RETURNING
WHERE JSON_VALUE(doc, '$.key') = "x"

-- DEFAULT при ON EMPTY / ON ERROR (кроме NULL)
WHERE JSON_VALUE(doc, '$.k' RETURNING Utf8 DEFAULT "x" ON ERROR) = "y"

-- ERROR ON EMPTY / ERROR ON ERROR
WHERE JSON_VALUE(doc, '$.k' RETURNING Utf8 ERROR ON EMPTY) = "x"u
WHERE JSON_VALUE(doc, '$.k' RETURNING Utf8 ERROR ON ERROR) = "x"u

-- Неподдерживаемый тип данных в RETURNING
WHERE JSON_VALUE(doc, '$.ts' RETURNING Timestamp) = ...

-- Неподдерживаемые проверки с RETURNING Bool
WHERE JSON_VALUE(doc, '$.flag' RETURNING Bool) >= true
WHERE JSON_VALUE(doc, '$.flag' RETURNING Bool) = false
WHERE JSON_VALUE(doc, '$.flag' RETURNING Bool) = $flag
WHERE JSON_VALUE(doc, '$.flag' RETURNING Bool) IN (true, false)

-- IS NULL / IS NOT NULL — семантически противоречат индексу «существования пути»
WHERE JSON_VALUE(doc, '$.k' RETURNING Utf8) IS NULL

-- Вложенные JSON_* в аргументах
WHERE JSON_VALUE(JSON_QUERY(doc, '$.a'), '$.b' RETURNING Utf8) = "x"
```

{% note info %}

Для проверки «значение равно `false`» или «значение равно `null`» используйте фильтр JsonPath внутри `JSON_EXISTS`, например `JSON_EXISTS(doc, '$.k ? (@ == false)')` или `JSON_EXISTS(doc, '$.k ? (@ == null)')`, а не `JSON_VALUE(...) IS NULL`.

{% endnote %}

Предикаты с `ERROR ON EMPTY` или `ERROR ON ERROR` не используются для поиска по индексу: пропуск строк мог бы скрыть ошибки. См. [обработку ошибок](../yql/reference/syntax/select/json_index.md#error-handling).

При сравнении с другой колонкой или с `JSON_VALUE` другой колонки индекс может отобрать строки по пути на индексированной стороне. Само сравнение проверяется после поиска.

## Ограничения {#limitations}

* JSON-индексы поддерживаются только для [строковых](../concepts/datamodel/table.md#row-oriented-tables) таблиц.
* В одном JSON-индексе индексируется ровно одна колонка типа `Json` или `JsonDocument`.
* Выражение `COVER` для JSON-индексов не поддерживается.
* Для таблиц с JSON-индексами [не поддерживается](#update) ряд операций и механизмов модификации данных.
* Тип параметра запроса чтения из индекса не может быть обёрнут в `Optional<T>` — опциональные параметры не поддерживаются.
* Сравнение по равенству с целочисленным литералом, абсолютное значение которого превышает 2⁵³, не ускоряется индексом по значению (такие числа не помещаются в численный тип, используемый в `Json` и `JsonDocument`) и сводится к проверке существования пути.
* Приведение вещественных литералов (`Float`, `Double`) к целочисленным типам при сравнении не выполняется — такое сравнение не ускоряется индексом.

## Рецепты {#recipes}

Готовые сценарии работы с JSON-индексом:

* [{#T}](../recipes/json-search/json-index-quickstart.md) — быстрый старт.
* [{#T}](../recipes/json-search/json-index-catalog.md) — каталог товаров со вложенными атрибутами.
* [{#T}](../recipes/json-search/json-index-parameters.md) — параметризованные запросы и переменные JsonPath.
* [{#T}](../recipes/json-search/json-index-typecheck.md) — проверка типа поля и наличия пути.

## Связанные материалы {#see-also}

- [Функции для работы с JSON](../yql/reference/builtins/json.md) — `JSON_EXISTS`, `JSON_VALUE`, `JSON_QUERY`, синтаксис JsonPath.
- [Вторичные индексы](secondary-indexes.md) — общие сведения о глобальных индексах и `VIEW`.
- [Полнотекстовые индексы](fulltext-indexes.md) — соседний механизм, построенный поверх инвертированного индекса по словам и фразам.
- [INDEX (CREATE TABLE)](../yql/reference/syntax/create_table/json_index.md) и [VIEW (JSON-индекс)](../yql/reference/syntax/select/json_index.md) — справка по синтаксису.
