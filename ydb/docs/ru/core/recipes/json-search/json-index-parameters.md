# Параметризованные запросы и переменные JsonPath

В большинстве приложений входные данные запроса не подставляются в текст SQL, а передаются через [параметры](../../yql/reference/syntax/declare.md). Типичные варианты использования параметров для работы с [JSON-индексами](../../dev/json-indexes.md):

1. прямое сравнение результата `JSON_VALUE` с параметром;
2. проверка наличия результата в списке значений через выражение `IN`;
3. передача параметра в выражение JsonPath через секцию `PASSING`;
4. поиск пересечения JSON-массивов с помощью параметра типа `Json`.

## Подготовка

Ниже приведён пример таблицы, JSON-индекса и заполнения данных.

```yql
CREATE TABLE documents (
    id Uint64,
    payload JsonDocument,
    PRIMARY KEY (id),
    INDEX json_idx GLOBAL USING json ON (payload)
);

UPSERT INTO documents (id, payload) VALUES
    (1, JsonDocument(@@{
        "owner_id": 100,
        "tag": "active",
        "tags": ["red", "large"],
        "archived": false,
        "content": {"x": 1, "y": 1}
    }@@)),
    (2, JsonDocument(@@{
        "owner_id": 100,
        "tag": "draft",
        "tags": ["blue"],
        "archived": false,
        "content": {"x": 1, "y": 2}
    }@@)),
    (3, JsonDocument(@@{
        "owner_id": 101,
        "tag": "active",
        "tags": ["green", "large"],
        "archived": true,
        "content": {"x": 2, "y": 1}
    }@@)),
    (4, JsonDocument(@@{
        "owner_id": 102,
        "tag": "pending",
        "tags": [],
        "archived": false,
        "content": {"x": 2, "y": 2}
    }@@));
```

## Прямое сравнение с параметром

Самый распространённый вариант — параметр подставляется как правый операнд сравнения, а левым операндом является вызов `JSON_VALUE` с явным `RETURNING`:

```yql
DECLARE $owner_id AS Int64;

SELECT id, payload
FROM documents VIEW json_idx
WHERE JSON_VALUE(payload, '$.owner_id' RETURNING Int64) = $owner_id
  AND JSON_EXISTS(payload, '$.archived ? (@ == false)');
```

В индекс попадает токен «путь + значение» (`$.owner_id = $owner_id`) — параметр учитывается как обычное значение. Это позволяет выполнить выборку с такой же селективностью, как и при сравнении с литералом.

Запуск с `$owner_id = 100` вернёт строки `1` и `2`.

## Поиск по списку значений

Для поиска по нескольким значениям одного поля удобно использовать `IN`:

```yql
DECLARE $tags AS List<Utf8>;

SELECT id
FROM documents VIEW json_idx
WHERE JSON_VALUE(payload, '$.tag' RETURNING Utf8) IN $tags;
```

Поведение индекса различается в зависимости от того, литерал это или параметр:

* `IN ("active"u, "pending"u)` — список литералов превращается в `OR` нескольких токенов «путь + значение», по одному на каждое значение списка.
* `IN $tags` — для каждого значения параметра во время выполнения запроса формируется токен «путь + значение» (`$.tag` + значение из списка). На этапе компиляции значения параметра ещё неизвестны, поэтому в плане запроса (`EXPLAIN`) такое условие отображается как пара «путь + параметр» (`{"path": "tag", "param": "$tags"}`).

В `IN` можно передать параметр `List<T>`, `Tuple<T, ...>`, `Dict<K, V>` или `Set<T>`. Словарь проверяется по ключам. Элементы коллекции или ключи словаря должны иметь поддерживаемые типы. Условия `IN` с `RETURNING Bool` или с `NULL` в списке не подходят для поиска по JSON-индексу.

Запуск с `$tags = ["active"u, "pending"u]` вернёт строки `1`, `3` и `4`.

## Параметры внутри JsonPath (PASSING)

Если параметр должен использоваться внутри фильтра JsonPath (`? (...)`), его передают в секции `PASSING`:

```yql
DECLARE $min_stock AS Int64;

SELECT id
FROM documents VIEW json_idx
WHERE JSON_EXISTS(
    payload,
    '$.content ? (@.y > $threshold)'
    PASSING $min_stock AS threshold
);
```

Для поиска по индексу используется токен пути `$.content.y`, а условие `@.y > $threshold` проверяется пост-фильтром.

Аналогично `PASSING` работает в `JSON_VALUE`:

```yql
DECLARE $v AS Int64;

SELECT id
FROM documents VIEW json_idx
WHERE JSON_VALUE(
    payload,
    '$.content ? (@.y == $val).x'
    PASSING $v AS val
    RETURNING Int64
) = 1;
```

Фильтр выбирает объекты `content` с `y = $v`, а `.x` извлекает скаляр для сравнения. При `$v = 1` запрос возвращает строку `1`.

Секция `PASSING` записывается перед `RETURNING`. Строковые значения для `PASSING` передавайте как `Utf8`, например `"sale"u`.

В индексируемых предикатах не поддерживаются `ERROR ON ERROR` в `JSON_EXISTS`, `ERROR ON EMPTY` и `ERROR ON ERROR` в `JSON_VALUE`. См. [обработку ошибок](../../yql/reference/syntax/select/json_index.md#error-handling).

## Пересечение JSON-массивов

Для документов `1: ["red", "large"]`, `2: ["blue"]`, `3: ["green", "large"]` и `4: []` один статический запрос принимает массив любой длины:

```yql
DECLARE $values AS Json;

SELECT id
FROM documents VIEW json_idx
WHERE JSON_EXISTS(
    payload,
    '$.tags[*] ? (@ == $values)'
    PASSING $values AS values
)
ORDER BY id;
```

При `$values = ["red", "large"]` сравнение по равенству `@ == $values` в режиме `lax` по умолчанию проверяет наличие хотя бы одной из меток. Индекс объединяет совпадения для `"red"` и `"large"` через `OR`, а полное условие JsonPath проверяет пост-фильтр. Запрос возвращает строки `1` и `3`. При `$values = []` запрос возвращает пустой результат.

## Поддерживаемые типы параметров

При сравнении с результатом `JSON_VALUE` и при использовании `IN` учитывайте тип в `RETURNING`. Например, `RETURNING Int64` допускает сравнение с параметром `Int64`, а `RETURNING Utf8` допускает `IN` со списком `List<Utf8>`. Сравнение `JSON_VALUE` с `RETURNING Bool` и параметром типа `Bool` не подходит для поиска по индексу.

Для переменных `PASSING` при поиске по индексу поддерживаются целые типы `Int8` … `Int64` и `Uint8` … `Uint64`, `Float`, `Double`, `Utf8` и `Bool`. В условиях равенства внутри JsonPath можно также передавать параметр типа `Json`, в том числе массив значений. Опциональные параметры для поиска по JSON-индексу не поддерживаются.

Подробнее о типах см. в [{#T}](../../dev/json-indexes.md#json-value).

## Подробнее

* [{#T}](json-index-quickstart.md) — базовый сценарий использования JSON-индекса.
* [Передача параметров в предикаты JSON-индекса](../../dev/json-indexes.md#json-value) — детальное описание всех вариантов.
* [JsonPath](../../yql/reference/builtins/json.md#jsonpath) — синтаксис языка JsonPath.
