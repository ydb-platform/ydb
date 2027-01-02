# KNN

## Введение {#introduction}

Одним из частных случаев {% if backend_name == 'YDB' %}[векторного поиска](../../../../concepts/query_execution/vector_search.md){% else %}векторного поиска{% endif %} является задача [k-NN](https://en.wikipedia.org/wiki/K-nearest_neighbors_algorithm), где требуется найти `k` ближайших точек к точке запроса. Это может быть полезно в различных приложениях, таких как классификация изображений, рекомендательные системы и многое другое.

Решения задачи k-NN разбивается на два крупных подкласса методов: точные и приближенные.

### Точный метод {#exact-method}

{% include [vector_search_exact.md](../../_includes/vector_search_exact.md) %}

### Приближенные методы  {#approximate-methods}

{% include [vector_search_approximate.md](../../_includes/vector_search_approximate.md) %}

{% note info %}

Рекомендуется проводить замеры, обеспечивает ли такое преобразование достаточную точность/полноту.

{% endnote %}

## Типы данных {#data-types}

В математике для хранения точек используется вектор вещественных или целых чисел.
В этом модуле вектора представлены типом данных `String`, который является бинарным сериализованным представлением вектора.

## Функции {#functions}

Функции работы с векторами реализовываются в виде пользовательских функций (UDF) в модуле `Knn`.

### Функции преобразования вектора в бинарное представление {#functions-convert}

Функции преобразования нужны для сериализации векторов во внутреннее бинарное представление и обратно.

Все функции сериализации упаковывают возвращаемые данные типа `String` в [Tagged](../../types/special.md) тип.

{% if backend_name == "YDB" %}
Бинарное представление вектора можно сохранить в {{ ydb-short-name }} колонку.

{% note info %}

В настоящий момент {{ ydb-short-name }} не поддерживает хранение `Tagged` типов и поэтому перед сохранением бинарного представления векторов нужно извлечь `String` с помощью функции [Untag](../../builtins/basic.md#as-tagged).

{% endnote %}



{% endif %}

#### Сигнатуры функций {#functions-convert-signature}

```yql
Knn::ToBinaryStringFloat(List<Float>{Flags:AutoMap})->Tagged<String, "FloatVector">
Knn::ToBinaryStringFloat16(List<Float>{Flags:AutoMap})->Tagged<String, "Float16Vector">
Knn::ToBinaryStringBFloat16(List<Float>{Flags:AutoMap})->Tagged<String, "BFloat16Vector">
Knn::ToBinaryStringFloat8E4M3(List<Float>{Flags:AutoMap})->Tagged<String, "Float8E4M3Vector">
Knn::ToBinaryStringFloat8E5M2(List<Float>{Flags:AutoMap})->Tagged<String, "Float8E5M2Vector">
Knn::ToBinaryStringUint8(List<Uint8>{Flags:AutoMap})->Tagged<String, "Uint8Vector">
Knn::ToBinaryStringInt8(List<Int8>{Flags:AutoMap})->Tagged<String, "Int8Vector">
Knn::ToBinaryStringUint4(List<Uint8>{Flags:AutoMap})->Tagged<String, "Uint4Vector">
Knn::ToBinaryStringInt4(List<Int8>{Flags:AutoMap})->Tagged<String, "Int4Vector">
Knn::ToBinaryStringBit(List<Double>{Flags:AutoMap})->Tagged<String, "BitVector">
Knn::ToBinaryStringBit(List<Float>{Flags:AutoMap})->Tagged<String, "BitVector">
Knn::ToBinaryStringBit(List<Uint8>{Flags:AutoMap})->Tagged<String, "BitVector">
Knn::ToBinaryStringBit(List<Int8>{Flags:AutoMap})->Tagged<String, "BitVector">
Knn::FloatFromBinaryString(String{Flags:AutoMap})->List<Float>?
```

#### Формат сериализации {#functions-convert-format}

Функции сериализации векторных данных преобразуют массив элементов в байтовую строку следующего формата:

- **Основная часть** — непрерывный массив элементов ([knn-serializer-shared.h](https://github.com/ydb-platform/ydb/blob/4b6ee4f96913d1f7e21f7674fca6ab4abb1bc091/ydb/library/yql/udfs/common/knn/knn-serializer-shared.h))
- **Тип** — 1 байт в конце строки, обозначающий тип данных ([knn-defines.h](https://github.com/ydb-platform/ydb/blob/4b6ee4f96913d1f7e21f7674fca6ab4abb1bc091/ydb/library/yql/udfs/common/knn/knn-defines.h)):
  - `1` — `Float` (4 байта на элемент);
  - `2` — `Uint8` (1 байт на элемент);
  - `3` — `Int8` (1 байт на элемент);
  - `4` — `Float16` (2 байта на элемент, [IEEE-754 binary16](https://en.wikipedia.org/wiki/Half-precision_floating-point_format));
  - `5` — `BFloat16` (2 байта на элемент, [bfloat16](https://en.wikipedia.org/wiki/Bfloat16_floating-point_format));
  - `6`: `Float8E4M3` (1 байт на элемент, [E4M3FN](https://en.wikipedia.org/wiki/Minifloat#Machine_learning));
  - `7`: `Float8E5M2` (1 байт на элемент, [E5M2](https://en.wikipedia.org/wiki/Minifloat#Machine_learning));
  - `8`: `Uint4` (4 бита на элемент);
  - `9`: `Int4` (4 бита на элемент);
  - `10` — `Bit` (1 бит на элемент).

Например, вектор из 5 элементов типа `Float` сериализуется в строку длиной 21 байт: 4 байта × 5 элементов (основная часть) + 1 байт (тип) = 21 байт.

Формат `Bit` содержит дополнительный байт перед маркером типа с количеством неиспользованных битов в последнем байте данных.

Форматы `Uint4` и `Int4` упаковывают две координаты в один байт: первая занимает младшие четыре бита, вторая занимает старшие четыре бита. `Int4` использует дополнительный код.

Дополнительный байт перед маркером типа хранит число неиспользованных четырёхбитных позиций: `0` при чётной размерности и `1` при нечётной. При нечётной размерности неиспользованные старшие четыре бита последнего байта данных должны быть нулевыми.

Длина сериализованного вектора из `N` координат составляет `ceil(N / 2) + 2` байта. Например, пять координат занимают пять байт: три байта данных, один байт с числом неиспользованных позиций и один байт типа.

#### Детали имплементации {#functions-convert-details}

`ToBinaryStringFloat16` и `ToBinaryStringBFloat16` округляют координаты `Float` до ближайшего представимого значения, при равенстве расстояний — до чётного. `FloatFromBinaryString` преобразует их обратно в `Float`. Для векторных индексов с такими форматами укажите `vector_type=float16` или `vector_type=bfloat16`.

`ToBinaryStringBit` преобразует в `1` все координаты, которые больше `0`. Остальные координаты преобразуются в `0`.

`ToBinaryStringFloat8E4M3` и `ToBinaryStringFloat8E5M2` преобразуют `List<Float>` в E4M3FN (максимальное конечное значение по модулю 448) и E5M2 (57344) соответственно без масштабирования. Обе функции округляют до ближайшего представимого значения, при равенстве расстояний — до чётного, ограничивают переполнение и бесконечности максимальным конечным значением с тем же знаком и преобразуют входные NaN в каноническое представление NaN. Вычисления выполняются в `Float`. Для векторных индексов укажите `vector_type="float8_e4m3"` или `vector_type="float8_e5m2"`.

`ToBinaryStringInt4` и `ToBinaryStringUint4` преобразуют `List<Int8>` и `List<Uint8>` в упакованные 4-битные векторы, ограничивая координаты диапазонами [-8, 7] и [0, 15] соответственно без масштабирования. Функции расстояния и сходства возвращают `NULL` для некорректных упакованных данных. Для векторных индексов укажите `vector_type="int4"` или `vector_type="uint4"`.

`FloatFromBinaryString` декодирует эти форматы в `List<Float>` с квантованными координатами. Сериализуйте векторы запросов в тот же формат, что и хранимые векторы.

{% if backend_name == "YDB" %}

### Функция вызова удалённого эмбеддера {#applyremoteembedder}

`ApplyRemoteEmbedder` вызывает удалённую модель для преобразования текста в векторы. Функция принимает один текст или пакет строк.
Сервис должен поддерживать [OpenAI Embeddings API](https://developers.openai.com/api/reference/resources/embeddings/methods/create).
См. [примеры вызова удалённого эмбеддера](#applyremoteembedder-examples).

#### Сигнатура для одного текста {#applyremoteembedder-scalar}

```text
Knn::ApplyRemoteEmbedder(
    Text: String, Model: String, BaseUrl: String, SecretPath: String,
    MaxRetries: Uint32?, Timeout: Uint32?
) -> Struct<Embedding: String, Status: Uint32>
```

#### Сигнатура для пакетной обработки {#applyremoteembedder-batch}

```text
Knn::ApplyRemoteEmbedder(
    InputStream: Stream<Struct<Text: String, PassThrough: T>>,
    Model: String, BaseUrl: String, SecretPath: String,
    BatchSize: Uint32?, MaxTokensPerSecond: Uint32?, MaxRetries: Uint32?, Timeout: Uint32?
) -> Stream<Struct<Embedding: String, PassThrough: T, Status: Uint32>>
```

#### Параметры {#applyremoteembedder-options}

| Аргумент | По умолчанию | Назначение |
| --- | --- | --- |
| `InputStream` | Обязательный для пакетного вызова | Поток, в каждой строке которого ровно два поля. `Text` типа `String` содержит текст для модели. `PassThrough` произвольного типа `T` содержит метаданные, которые функция возвращает вместе с вектором. Например, передайте идентификатор документа, чтобы связать результат с исходной таблицей. |
| `Text` | Обязательный для одиночного вызова | Текст, который функция отправляет модели. |
| `Model` | Обязательный | Идентификатор модели, которую поддерживает сервис. |
| `BaseUrl` | Обязательный | Абсолютный HTTPS-адрес, доступный с узлов базы данных. Может содержать порт и префикс пути. Функция отклоняет URL с учётными данными, строкой запроса (в том числе с параметром версии API) или фрагментом. |
| `SecretPath` | Обязательный | Абсолютный путь к секрету базы данных с API-токеном сервиса в виде литерала типа `String`. При отправке токена {{ ydb-short-name }} добавляет префикс `Bearer`. Чтобы сохранить токен, используйте команду [CREATE SECRET](../../syntax/create-secret.md). Пользователю, который выполняет запрос, нужно [право `SELECT ROW` на секрет](../../../../concepts/datamodel/secrets.md#secret_access). |
| `BatchSize` | `32` | Максимальное число строк в одном пакетном запросе. Значение должно быть больше нуля. |
| `MaxTokensPerSecond` | `0` | Целевое число входных токенов в секунду при пакетной обработке. При `0` ограничение отключено. |
| `MaxRetries` | `5` | Число повторных попыток при транспортной ошибке или ответе HTTP `408`, `429` либо `5xx`. При `0` функция делает одну попытку. |
| `Timeout` | `60` | Тайм-аут одной попытки HTTP-запроса в секундах, больше нуля. Общий лимит на все попытки и паузы для одного текста или одного пакета составляет `2 × Timeout` секунд. Например, при `Timeout = 30` одна попытка длится до 30 секунд, а все попытки и паузы вместе занимают до 60 секунд. |

#### Детали реализации

Функция добавляет `/embeddings` к базовому пути и отправляет JSON-запрос методом `POST` для получения координат в формате `float`. Например, базовому адресу `https://api.openai.com/v1` соответствует путь `/v1/embeddings`.

Пакет вмещает до 1024 строк и до 1 МиБ входных данных по оценке функции, включая служебные данные строк и те значения `PassThrough`, размер которых можно оценить. Функция сопоставляет каждый вектор с исходной строкой по полю `index` в ответе сервиса.

Если функция не может оценить размер значения `PassThrough`, например словаря `Dict`, она отправляет эту строку отдельным пакетом независимо от `BatchSize`. Чтобы размер пакетов был предсказуемым, передавайте в `PassThrough` небольшой идентификатор документа.

Если задан лимит токенов, функция учитывает один токен на байт и минимум один токен на текст.

##### Результаты и ошибки {#applyremoteembedder-results}

При успехе `Status` содержит HTTP-код `2xx`, а `Embedding` содержит [вектор типа `Float` в бинарном формате](#functions-convert-format). Его можно сразу записать в колонку типа `String` или передать в [функцию расстояния](#functions-distance). Чтобы посмотреть координаты, используйте `FloatFromBinaryString`.

При неудачном обращении к сервису `Embedding` содержит пустую строку. Для каждой исходной строки функция возвращает её значение `PassThrough` и общий для пакета `Status`.

| `Status` | Причина |
| --- | --- |
| `0` | Последняя попытка завершилась транспортной ошибкой, например по тайм-ауту. |
| `300`-`499` | Сервис вернул ошибку. Повторные попытки зависят от кода ответа и параметра `MaxRetries`. Например, после ответа `429` функция может повторить запрос, даже если тело ответа превышает 16 МиБ. Если этот ответ последний, функция возвращает `429`. |
| `5xx` | Сервис вернул ошибку. Функция повторяет запрос до `MaxRetries` раз. Если последний ответ тоже `5xx`, функция возвращает код ответа сервиса. |
| `502` | Функция получила некорректный HTTP-ответ, например ответ с заголовками больше 64 КиБ или ответ HTTP `2xx` со сжатым телом. |
| `502` | Тело ответа HTTP `2xx` превышает 16 МиБ. Функция сразу завершает обработку ответа. |
| `502` | Ответ HTTP `2xx` содержит некорректные данные, например в нём отсутствует вектор для одной из строк. Функция сразу завершает обработку ответа. |
| `502` | При включённом ограничении скорости счётчик `usage.prompt_tokens` превышает оценку функции на `2 × Timeout × MaxTokensPerSecond` токенов или больше. Функция отбрасывает векторы всего пакета даже при HTTP `200`. Чтобы поднять этот порог, увеличьте `Timeout` или `MaxTokensPerSecond`. |

YQL-запрос завершается с ошибкой в следующих случаях.

| Ошибка | Причина |
| --- | --- |
| Некорректные аргументы | Например, `Timeout` равен нулю. |
| Недоступный секрет | Функция не может получить секрет, указанный в `SecretPath`. |
| Превышение лимита размера текста | При одиночном вызове размер текста превышает 1 МиБ. |
| Превышение лимита размера строки | Строка входного пакета превышает 1 МиБ. |
| Превышение лимита времени | Пауза для соблюдения лимита токенов равна оставшемуся времени на обработку пакета или превышает его. |

{% endif %}

### Функции расстояния и сходства {#functions-distance}

Функции расстояния и сходства принимают на вход два сериализованных вектора (`String`) и возвращают расстояние/сходство между ними.

{% note info %}

Функции расстояния возвращают малое значение для близких векторов, функции сходства возвращают большие значения для близких векторов. Это следует учитывать в порядке сортировки.

{% endnote %}

Функции сходства:

* скалярное произведение `InnerProductSimilarity` (сумма произведений координат)
* косинусное сходство `CosineSimilarity` (скалярное произведение разделенное на произведение длин векторов)

Функции расстояния:

* косинусное расстояние `CosineDistance` (1 - косинусное сходство)
* манхэттенское расстояние `ManhattanDistance`, также известно как `L1 distance`  (сумма модулей покоординатной разности)
* Евклидово расстояние `EuclideanDistance`, также известно как `L2 distance` (корень суммы квадратов покоординатной разности)

#### Сигнатуры функций {#functions-distance-signatures}

```yql
Knn::InnerProductSimilarity(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::CosineSimilarity(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::CosineDistance(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::ManhattanDistance(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::EuclideanDistance(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
```

В случае отличающихся длины или формата, эти функции возвращают `NULL`.

{% note info %}

Все функции расстояния и сходства поддерживают перегрузки с аргументами одного из типов `Tagged<String, "FloatVector">`, `Tagged<String, "Float16Vector">`, `Tagged<String, "BFloat16Vector">`, `Tagged<String, "Float8E4M3Vector">`, `Tagged<String, "Float8E5M2Vector">`, `Tagged<String, "Uint8Vector">`, `Tagged<String, "Int8Vector">`, `Tagged<String, "Uint4Vector">`, `Tagged<String, "Int4Vector">`, `Tagged<String, "BitVector">`.

Если оба аргумента `Tagged`, то значение тега должно совпадать, иначе запрос завершится с ошибкой.

Пример:

```text
Error: Failed to find UDF function: Knn.CosineDistance, reason: Error: Module: Knn, function: CosineDistance, error: Arguments should have same tags, but 'FloatVector' is not equal to 'Uint8Vector'
```

{% endnote %}

### Отбор непохожих результатов с помощью Knn::Mmr {#mmr}

Когда ближайшие результаты повторяют друг друга, алгоритм максимальной предельной релевантности (Maximal Marginal Relevance, MMR) помогает выбрать разные по содержанию документы.
Функция `Knn::Mmr` работает с готовым списком кандидатов, например с результатами [поиска ближайших векторов](#exact-vector-search-k-nearest).

```yql
Knn::Mmr(query: String, candidates: List<Tuple<String, T>>, limit: Uint64, lambda: Double) -> List<T>
```

Каждый кандидат содержит вектор и значение типа `T`, например идентификатор документа или структуру с идентификатором и исходной оценкой.
Функция возвращает до `limit` значений в порядке отбора. При нулевом лимите или пустом типизированном списке результатом будет пустой список.

Первым функция выбирает кандидата с наибольшим косинусным сходством с вектором запроса `query`.
На каждом следующем шаге она максимизирует `lambda * relevance - (1 - lambda) * overlap`. Здесь `relevance` обозначает косинусное сходство с запросом, а `overlap` обозначает наибольшее косинусное сходство с уже выбранными кандидатами.
Задайте `lambda` от `0.0` (после первого шага важны только различия между результатами) до `1.0` (важно только сходство с запросом).
При равных оценках функция выбирает кандидата, который стоит раньше в списке. Чтобы получить воспроизводимый порядок при использовании [AGGREGATE_LIST](../../builtins/aggregation.md#agg-list), отсортируйте список по уникальному ключу перед вызовом `Knn::Mmr`.

В примере векторы `copy` и `backup` почти совпадают. При весе `0.3` функция вернёт `["backup", "restore"]`.

```yql
$query = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
$candidates = [
    ($query, "backup"u),
    (Knn::ToBinaryStringFloat([1.0f, 0.1f]), "copy"u),
    (Knn::ToBinaryStringFloat([0.0f, 1.0f]), "restore"u)
];

SELECT Knn::Mmr($query, $candidates, 2ul, 0.3) AS selected;
```

Чтобы ограничить затраты на попарные сравнения, функция принимает до 256 кандидатов. Размер каждого вектора ограничен 65 537 байтами с учётом байта формата.
Используйте [сериализованные векторы](#functions-convert) одного формата и одной размерности. Можно сочетать `String` из таблицы с вектором типа `Tagged`.
При необходимости нормализуйте векторы перед сериализацией. Чтобы избежать деления на ноль и переполнения при вычислении косинусного сходства, квадрат нормы должен лежать в диапазоне от 2⁻⁶² до 2⁶³.
При недопустимом весе, некорректном или отсутствующем векторе кандидата и при превышении ограничений запрос завершится с ошибкой.
Если вектор запроса или типизированный список кандидатов равен `NULL`, функция вернёт `NULL`. Значение `NULL` в данных типа `T` сохраняется.

## Примеры точного поиска {#exact-vector-search-examples}

{% if backend_name == "YDB" %}

### Создание таблицы {#exact-vector-search-examples-create}

```yql
CREATE TABLE Facts (
    id Uint64,        -- Id of fact
    user Utf8,        -- User name
    fact Utf8 NULL,   -- Human-readable description of a user fact
    embedding String, -- Binary representation of embedding vector (result of Knn::ToBinaryStringFloat)
    PRIMARY KEY (id)
);
```

### Добавление векторов {#exact-vector-search-examples-upsert}

```yql
$vector = [1.f, 2.f, 3.f, 4.f];
UPSERT INTO Facts (id, user, fact, embedding)
VALUES (123, "Williams", "Full name is John Williams", Untag(Knn::ToBinaryStringFloat($vector), "FloatVector"));
```

{% else %}

### Декларация данных {#exact-vector-search-examples-create-list}

```yql
$vector = [1.f, 2.f, 3.f, 4.f];
$facts = AsList(
    AsStruct(
        123 AS id,  -- Id of fact
        "Williams" AS user,  -- User name
        "Full name is John Williams" AS fact,  -- Human-readable description of a user fact
        Knn::ToBinaryStringFloat($vector) AS embedding,  -- Binary representation of embedding vector
    ),
);
```

{% endif %}

### Точный поиск K ближайших векторов {#exact-vector-search-k-nearest}

{% if backend_name == "YDB" %}

```yql
$K = 10;
$TargetEmbedding = Knn::ToBinaryStringFloat([1.2f, 2.3f, 3.4f, 4.5f]);

SELECT * FROM Facts
WHERE user="Williams"
ORDER BY Knn::CosineDistance(embedding, $TargetEmbedding)
LIMIT $K;
```

{% else %}

```yql
$K = 10;
$TargetEmbedding = Knn::ToBinaryStringFloat([1.2f, 2.3f, 3.4f, 4.5f]);

SELECT * FROM AS_TABLE($facts)
WHERE user="Williams"
ORDER BY Knn::CosineDistance(embedding, $TargetEmbedding)
LIMIT $K;
```

{% endif %}

### Точный поиск векторов, находящихся в радиусе R {#exact-vector-search-radius}

{% if backend_name == "YDB" %}

```yql
$R = 0.1f;
$TargetEmbedding = Knn::ToBinaryStringFloat([1.2f, 2.3f, 3.4f, 4.5f]);

SELECT * FROM Facts
WHERE Knn::CosineDistance(embedding, $TargetEmbedding) < $R;
```

{% else %}

```yql
$R = 0.1f;
$TargetEmbedding = Knn::ToBinaryStringFloat([1.2f, 2.3f, 3.4f, 4.5f]);

SELECT * FROM AS_TABLE($facts)
WHERE Knn::CosineDistance(embedding, $TargetEmbedding) < $R;
```

{% endif %}

## Примеры приближенного поиска {#approximate-vector-search-examples}

Данный пример отличается от [примера с точным поиском](#exact-vector-search-examples) использованием битового квантования.
Это позволяет сначала делать грубый предварительный поиск по колонке `embedding_bit`, а затем уточнять результаты по основной колонке с векторами `embedding`.

{% if backend_name == "YDB" %}

### Создание таблицы {#approximate-vector-search-examples-create}

```yql
CREATE TABLE Facts (
    id Uint64,            -- Id of fact
    user Utf8,            -- User name
    fact Utf8,            -- Human-readable description of a user fact
    embedding String,     -- Binary representation of embedding vector (result of Knn::ToBinaryStringFloat)
    embedding_bit String, -- Binary representation of embedding vector (result of Knn::ToBinaryStringBit)
    PRIMARY KEY (id)
);
```

### Добавление векторов {#approximate-vector-search-examples-upsert}

```yql
$vector = [1.f, 2.f, 3.f, 4.f];
UPSERT INTO Facts (id, user, fact, embedding, embedding_bit)
VALUES (123, "Williams", "Full name is John Williams", Untag(Knn::ToBinaryStringFloat($vector), "FloatVector"), Untag(Knn::ToBinaryStringBit($vector), "BitVector"));
```

{% else %}

### Декларация данных {#approximate-vector-search-examples-create-list}

```yql
$vector = [1.f, 2.f, 3.f, 4.f];
$facts = AsList(
    AsStruct(
        123 AS id,  -- Id of fact
        "Williams" AS user,  -- User name
        "Full name is John Williams" AS fact,  -- Human-readable description of a user fact
        Knn::ToBinaryStringFloat($vector) AS embedding,  -- Binary representation of embedding vector
        Knn::ToBinaryStringBit($vector) AS embedding_bit,  -- Binary representation of embedding vector
    ),
);
```

{% endif %}

### Скалярное квантование {#approximate-vector-search-scalar-quantization}

ML модель может выполнять квантование или это можно сделать вручную с помощью YQL.

Ниже приведены примеры квантования в YQL.

#### Float -> FP8 {#approximate-vector-search-scalar-quantization-fp8}

```yql
$vector = Knn::ToBinaryStringFloat8E4M3([1.0625f, 2.0f]);
SELECT Knn::FloatFromBinaryString($vector); -- [1.0, 2.0]
```

#### Int8/Uint8 -> Int4/Uint4 {#approximate-vector-search-scalar-quantization-int4}

```yql
$signed = Knn::ToBinaryStringInt4([-128t, -9t, 8t, 127t]);
$unsigned = Knn::ToBinaryStringUint4([0ut, 15ut, 16ut, 255ut]);
SELECT Knn::FloatFromBinaryString($signed); -- [-8.0, -8.0, 7.0, 7.0]
SELECT Knn::FloatFromBinaryString($unsigned); -- [0.0, 15.0, 15.0, 15.0]
```

#### Float -> Int8 {#approximate-vector-search-scalar-quantization-map}

```yql
$MapInt8 = ($x) -> {
    $min = -5.0f;
    $max =  5.0f;
    $range = $max - $min;
  RETURN CAST(Math::Round(IF($x < $min, -127, IF($x > $max, 127, ($x / $range) * 255))) As Int8)
};

$FloatList = [-1.2f, 2.3f, 3.4f, -4.7f];
SELECT ListMap($FloatList, $MapInt8);
```

### Приближенный поиск K ближайших векторов: битовое квантование {#approximate-vector-search-scalar-quantization-example}

Алгоритм приближенного поиска:

* производится приближенный поиск с использованием битового квантования;
* получается приближенный список векторов;
* в этом списке производим поиск без использования квантования.

{% if backend_name == "YDB" %}

```yql
$K = 10;
$Target = [1.2f, 2.3f, 3.4f, 4.5f];
$TargetEmbeddingBit = Knn::ToBinaryStringBit($Target);
$TargetEmbeddingFloat = Knn::ToBinaryStringFloat($Target);

$Ids = SELECT id FROM Facts
ORDER BY Knn::CosineDistance(embedding_bit, $TargetEmbeddingBit)
LIMIT $K * 10;

SELECT * FROM Facts
WHERE id IN $Ids
ORDER BY Knn::CosineDistance(embedding, $TargetEmbeddingFloat)
LIMIT $K;
```

{% else %}

```yql
$K = 10;
$Target = [1.2f, 2.3f, 3.4f, 4.5f];
$TargetEmbeddingBit = Knn::ToBinaryStringBit($Target);
$TargetEmbeddingFloat = Knn::ToBinaryStringFloat($Target);

$Ids = SELECT id FROM AS_TABLE($facts)
ORDER BY Knn::CosineDistance(embedding_bit, $TargetEmbeddingBit)
LIMIT $K * 10;

SELECT * FROM AS_TABLE($facts)
WHERE id IN $Ids
ORDER BY Knn::CosineDistance(embedding, $TargetEmbeddingFloat)
LIMIT $K;
```

{% endif %}

{% if backend_name == "YDB" %}

## Примеры вызова удалённого эмбеддера {#applyremoteembedder-examples}

### Вектор для поисковой фразы

Запрос получает вектор для поисковой фразы, отводит 30 секунд на каждую попытку обращения к сервису, использует токен из секрета `/Root/embedder_token`.

```yql
$embedding = (SELECT Knn::ApplyRemoteEmbedder(
    'Как сбросить пароль?', 'text-embedding-3-small',
    'https://api.openai.com/v1', '/Root/embedder_token', 30u AS Timeout
));

SELECT id, fact, Knn::CosineDistance(embedding, $embedding.Embedding) AS distance
FROM Facts
ORDER BY distance ASC
LIMIT 10;

```

### Пакетный расчёт векторов

Запрос рассчитывает вектора по текстам в пакетном режиме. Запросы на сервер отправляются пакетами, то есть на вход отправляется пакет текстов, в ответ от сервера ожидается пакет векторов.

Колонка `fact` в [таблице `Facts`](#exact-vector-search-examples-create) допускает значения `NULL`. Запрос пропускает строки, в которых `fact` равен `NULL`. Выражение `CAST(fact AS String)` возвращает `String?`, а [`Unwrap`](../../builtins/basic.md#unwrap) извлекает из него `String` для поля `Text`.

Конструкция `PROCESS ... USING` передаёт строки в функцию через `TableRows()`. Итоговый `SELECT` возвращает каждый успешно полученный вектор с идентификатором факта.

```yql
$input = SELECT
    Unwrap(CAST(fact AS String)) AS Text,
    id AS PassThrough
FROM Facts
WHERE fact IS NOT NULL AND Length(fact) > 0;

$results = PROCESS $input
    USING Knn::ApplyRemoteEmbedder(
        TableRows(), 'text-embedding-3-small', 'https://api.openai.com/v1',
        '/Root/embedder_token', 16u
    );

SELECT PassThrough AS id, Embedding
FROM $results
WHERE Status BETWEEN 200u AND 299u;
```

{% endif %}

