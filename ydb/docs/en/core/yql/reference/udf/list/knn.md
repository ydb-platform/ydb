# KNN

## Introduction {#introduction}

One specific case of [vector search](../../../../concepts/query_execution/vector_search.md) is the [k-NN](https://en.wikipedia.org/wiki/K-nearest_neighbors_algorithm) problem, where it is required to find the `k` nearest points to the query point. This can be useful in various applications such as image classification, recommendation systems, etc.

The k-NN problem solution is divided into two major subclasses of methods: exact and approximate.

### Exact method {#exact-method}

{% include [vector_search_exact.md](../../_includes/vector_search_exact.md) %}

### Approximate methods {#approximate-methods}

{% include [vector_search_approximate.md](../../_includes/vector_search_approximate.md) %}

{% note info %}

It is recommended to measure if such quantization provides sufficient accuracy/recall.

{% endnote %}

## Data types {#data-types}

In mathematics, a vector of real or integer numbers is used to store points.
In this module, vectors are stored in the `String` data type, which is a binary serialized representation of a vector.

## Functions {#functions}

Vector functions are implemented as user-defined functions (UDF) in the `Knn` module.

### Functions for converting between vector and binary representations {#functions-convert}

Conversion functions are needed to serialize vectors into an internal binary representation and vice versa.

All serialization functions wrap returned `String` data into [Tagged](../../types/special.md) types.

{% if backend_name == "YDB" %}

The binary representation of the vector can be stored in the {{ ydb-short-name }} table column.

{% note info %}

Currently {{ ydb-short-name }} does not support storing `Tagged`, so before storing binary representation vectors you must call [Untag](../../builtins/basic.md#as-tagged).

{% endnote %}



{% endif %}

#### Function signatures {#functions-convert-signature}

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

#### Convert format {#functions-convert-format}

Conversion functions for vector data convert an array of elements into a byte string with the following format:

- **Main part** — a contiguous array of elements ([knn-serializer-shared.h](https://github.com/ydb-platform/ydb/blob/4b6ee4f96913d1f7e21f7674fca6ab4abb1bc091/ydb/library/yql/udfs/common/knn/knn-serializer-shared.h))
- **Type** — 1 byte at the end of the string that specifies the data type ([knn-defines.h](https://github.com/ydb-platform/ydb/blob/4b6ee4f96913d1f7e21f7674fca6ab4abb1bc091/ydb/library/yql/udfs/common/knn/knn-defines.h)):
  - `1` — `Float` (4 bytes per element)
  - `2` — `Uint8` (1 byte per element)
  - `3` — `Int8` (1 byte per element)
  - `4` — `Float16` (2 bytes per element, [IEEE-754 binary16](https://en.wikipedia.org/wiki/Half-precision_floating-point_format))
  - `5` — `BFloat16` (2 bytes per element, [bfloat16](https://en.wikipedia.org/wiki/Bfloat16_floating-point_format))
  - `6`: `Float8E4M3` (1 byte per element, [E4M3FN](https://en.wikipedia.org/wiki/Minifloat#Machine_learning))
  - `7`: `Float8E5M2` (1 byte per element, [E5M2](https://en.wikipedia.org/wiki/Minifloat#Machine_learning))
  - `8`: `Uint4` (4 bits per element)
  - `9`: `Int4` (4 bits per element)
  - `10` — `Bit` (1 bit per element)

For example, a vector of 5 elements of type `Float` will be serialized into a 21-byte string:
4 bytes × 5 elements (main part) + 1 byte (type) = 21 bytes.

The `Bit` format has an additional byte before the type marker storing the number of unused bits in the last data byte.

The `Uint4` and `Int4` formats pack two coordinates per byte: the first occupies the low four bits, and the second occupies the high four bits. `Int4` uses two's complement.

An additional byte before the type marker stores the number of unused four-bit positions: `0` for an even dimension and `1` for an odd dimension. For an odd dimension, the unused high four bits of the last data byte must be zero.

The serialized length is `ceil(N / 2) + 2` bytes for `N` coordinates. For example, five coordinates occupy five bytes: three bytes of coordinate data, one padding-count byte, and one type byte.

#### Implementation details {#functions-convert-details}

`ToBinaryStringFloat16` and `ToBinaryStringBFloat16` round `Float` coordinates to the nearest representable value, with ties to even. `FloatFromBinaryString` converts them back to `Float`. Use `vector_type=float16` or `vector_type=bfloat16` for vector indexes storing these formats.

The `ToBinaryStringBit` function maps coordinates that are greater than `0` to `1`. All other coordinates are mapped to `0`.

`ToBinaryStringFloat8E4M3` and `ToBinaryStringFloat8E5M2` convert `List<Float>` to E4M3FN (maximum finite magnitude 448) and E5M2 (57344), respectively, without scaling. Both round to the nearest representable value, with ties to even, saturate overflow and infinities to the maximum finite value with the same sign, and convert NaN inputs to a canonical NaN. Calculations use `Float`. For vector indexes, use `vector_type="float8_e4m3"` or `vector_type="float8_e5m2"`.

`ToBinaryStringInt4` and `ToBinaryStringUint4` convert `List<Int8>` and `List<Uint8>` to packed 4-bit vectors, clamping coordinates to [-8, 7] and [0, 15], respectively, without scaling. Distance and similarity functions return `NULL` for malformed packed data. For vector indexes, use `vector_type="int4"` or `vector_type="uint4"`.

`FloatFromBinaryString` decodes these formats to `List<Float>` containing the quantized coordinates. Serialize query vectors using the same format as the stored vectors.

{% if backend_name == "YDB" %}

### Text embedder {#applyremoteembedder}

`ApplyRemoteEmbedder` calls a remote model from YQL to convert text into numeric vectors for vector search. The function accepts a single string or a batch of rows. It sends rows from the table to the service in batches. The service must support the [OpenAI Embeddings API](https://developers.openai.com/api/reference/resources/embeddings/methods/create). See the [text embedding examples](#applyremoteembedder-examples).

#### Scalar signature {#applyremoteembedder-scalar}

```text
Knn::ApplyRemoteEmbedder(
    Text: String, Model: String, BaseUrl: String, SecretPath: String,
    MaxRetries: Uint32?, Timeout: Uint32?
) -> Struct<Embedding: String, Status: Uint32>
```

#### Batch signature {#applyremoteembedder-batch}

```text
Knn::ApplyRemoteEmbedder(
    InputStream: Stream<Struct<Text: String, PassThrough: T>>,
    Model: String, BaseUrl: String, SecretPath: String,
    BatchSize: Uint32?, MaxTokensPerSecond: Uint32?, MaxRetries: Uint32?, Timeout: Uint32?
) -> Stream<Struct<Embedding: String, PassThrough: T, Status: Uint32>>
```

#### Parameters {#applyremoteembedder-options}

| Argument | Default | Effect |
| --- | --- | --- |
| `InputStream` | Required for batch calls | A stream with exactly two fields in each row. `Text` is a `String` containing the text for the model. `PassThrough` can have any type `T` and contains metadata that the function returns with the embedding. For example, pass a document ID to join the result with the source table. |
| `Text` | Required for scalar calls | Text the function sends to the model. |
| `Model` | Required | ID of a model supported by the service. |
| `BaseUrl` | Required | Absolute HTTPS URL reachable from the database nodes. It can include a port and a path prefix. The function rejects URLs with embedded credentials, a query string (including API version parameters), or a fragment. |
| `SecretPath` | Required | Absolute path to the schema secret containing the service's API token, supplied as a `String` literal. {{ ydb-short-name }} adds the `Bearer` prefix when it sends the token. To store the token, use the [CREATE SECRET](../../syntax/create-secret.md) statement. The user running the query needs the [`SELECT ROW` permission on the secret](../../../../concepts/datamodel/secrets.md#secret_access). |
| `BatchSize` | `32` | Maximum rows per batch request. Must be greater than zero. |
| `MaxTokensPerSecond` | `0` | Target number of input tokens per second during batch processing. Use `0` for no limit. |
| `MaxRetries` | `5` | Number of additional attempts after a transport error or HTTP `408`, `429`, or `5xx`. Use `0` for one attempt. |
| `Timeout` | `60` | Timeout in seconds for each HTTP attempt. Must be greater than zero. All attempts and waits for one text or one batch share a limit of `2 × Timeout` seconds. For example, with `Timeout = 30`, one attempt can take up to 30 seconds, and all attempts and waits can take up to 60 seconds in total. |

#### Implementation details

The function appends `/embeddings` to the base path and sends a JSON `POST` request for `float` coordinates. For example, the base URL `https://api.openai.com/v1` yields the path `/v1/embeddings`.

A batch holds at most 1,024 rows and 1 MiB of estimated input, including row overhead and measurable `PassThrough` data. The function matches each vector to its input row by the `index` in the service response.

If the UDF cannot estimate the size of a `PassThrough` value, as with a dictionary (`Dict`), it sends that row in a batch of its own regardless of `BatchSize`. Pass a small document ID for predictable batching.

When rate limiting is enabled, the function estimates one token per input byte, with a minimum of one per text.

##### Results and errors {#applyremoteembedder-results}

On success, `Status` contains the HTTP `2xx` status and `Embedding` contains a [binary `Float` vector](#functions-convert-format). You can write it directly to a `String` column, pass it to a [distance function](#functions-distance), or inspect its coordinates with `FloatFromBinaryString`.

On a failed request, `Embedding` is an empty string. A failed batch returns one row per input, each with its original `PassThrough` and the same `Status`.

| `Status` | Cause |
| --- | --- |
| `0` | The final attempt failed with a transport error, such as a timeout. |
| `300`-`499` | The service returned an error. Retries depend on the response status and `MaxRetries`. For example, a `429` response is eligible for retry even if its body exceeds 16 MiB. If it is the final response, the function returns `429`. |
| `502` | The function received an invalid HTTP response, such as a response with more than 64 KiB of headers or a `2xx` response with a compressed body. |
| `502` | The HTTP `2xx` response body exceeds 16 MiB. The function stops processing the response immediately. |
| `502` | The HTTP `2xx` response contains invalid embedding data, for example a row's vector is missing. The function stops processing the response immediately. |
| `502` | With rate limiting enabled, the count in `usage.prompt_tokens` exceeds the function's estimate by at least `2 × Timeout × MaxTokensPerSecond` tokens. The function discards the entire batch's vectors even after HTTP `200`. To raise this threshold, increase `Timeout` or `MaxTokensPerSecond`. |

The YQL query fails in the following cases.

| Cause | Condition |
| --- | --- |
| Invalid arguments | For example, `Timeout` is zero. |
| Unavailable secret | The function cannot retrieve the secret specified by `SecretPath`. |
| Text size limit | The input text exceeds 1 MiB in a scalar call. |
| Row size limit | An input row exceeds the size limit in bytes. |
| Time limit | The delay required by the token rate limit reaches or exceeds the time remaining for the batch. |

{% endif %}

### Distance and similarity functions {#functions-distance}

The distance and similarity functions take two serialized vectors (`String`) as input and return the distance/similarity between them.

{% note info %}

Distance functions return small values for close vectors, while similarity functions return large values for close vectors. This should be taken into account when defining the sorting order.

{% endnote %}

Similarity functions:

* inner product `InnerProductSimilarity`, it's the dot product, also known as the scalar product (sum of products of coordinates)
* cosine similarity `CosineSimilarity` (dot product divided by product of vector lengths)

Distance functions:

* cosine distance `CosineDistance` (1 - cosine similarity)
* manhattan distance `ManhattanDistance`, also known as `L1 distance` (sum of modules of coordinate differences)
* euclidean distance `EuclideanDistance`, also known as `L2 distance` (square root of the sum of squares of coordinate differences)

#### Function signatures {#functions-distance-signatures}

```yql
Knn::InnerProductSimilarity(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::CosineSimilarity(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::CosineDistance(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::ManhattanDistance(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
Knn::EuclideanDistance(String{Flags:AutoMap}, String{Flags:AutoMap})->Float?
```

In case of mismatched lengths or formats, these functions return `NULL`.

{% note info %}

All distance and similarity functions support overloads when first or second arguments are `Tagged<String, "FloatVector">`, `Tagged<String, "Float16Vector">`, `Tagged<String, "BFloat16Vector">`, `Tagged<String, "Float8E4M3Vector">`, `Tagged<String, "Float8E5M2Vector">`, `Tagged<String, "Uint8Vector">`, `Tagged<String, "Int8Vector">`, `Tagged<String, "Uint4Vector">`, `Tagged<String, "Int4Vector">`, `Tagged<String, "BitVector">`.

If both arguments are `Tagged`, tag values should match, or the query will raise an error.

Example:

```text
Error: Failed to find UDF function: Knn.CosineDistance, reason: Error: Module: Knn, function: CosineDistance, error: Arguments should have same tags, but 'FloatVector' is not equal to 'Uint8Vector'
```

{% endnote %}

### Diversify search results with Knn::Mmr {#mmr}

When the nearest results repeat the same information, use maximal marginal relevance (MMR) to select a diverse subset.
`Knn::Mmr` reranks a list of candidates that you have already retrieved, for example with [nearest neighbor search](#exact-vector-search-k-nearest).

```yql
Knn::Mmr(query: String, candidates: List<Tuple<String, T>>, limit: Uint64, lambda: Double) -> List<T>
```

Each candidate pairs a vector with a value of type `T`, such as a document ID or a structure containing the ID and the original score.
The function returns up to `limit` values in selection order. A zero limit or an empty typed list produces an empty list.

The first candidate has the highest cosine similarity to `query`.
Each subsequent pick maximizes `lambda * relevance - (1 - lambda) * overlap`, where `relevance` is the cosine similarity to the query and `overlap` is the highest cosine similarity to any previous pick.
Set `lambda` between `0.0` (maximum diversity after the first pick) and `1.0` (query similarity only).
Ties favor the earlier candidate. If you use [AGGREGATE_LIST](../../builtins/aggregation.md#agg-list), sort the list by a stable key before calling `Knn::Mmr` to make ties reproducible.

In this example, the vector for `copy` is close to the one for `backup`. With a weight of `0.3`, the result is `["backup", "restore"]`.

```yql
$query = Knn::ToBinaryStringFloat([1.0f, 0.0f]);
$candidates = [
    ($query, "backup"u),
    (Knn::ToBinaryStringFloat([1.0f, 0.1f]), "copy"u),
    (Knn::ToBinaryStringFloat([0.0f, 1.0f]), "restore"u)
];

SELECT Knn::Mmr($query, $candidates, 2ul, 0.3) AS selected;
```

To bound the cost of pairwise comparisons, the function accepts at most 256 candidates and up to 65,537 bytes per serialized vector, including the format byte.
Use [serialized vectors](#functions-convert) of the same format and dimension. A stored `String` can be used alongside a tagged vector.
Normalize vectors before serialization if necessary. To avoid a zero denominator or overflow in cosine similarity, the squared norm must be between 2⁻⁶² and 2⁶³.
An invalid weight, an invalid or missing candidate vector, or a size violation fails the query.
A `NULL` query vector or a typed `NULL` candidate list produces `NULL`. A `NULL` value of type `T` is preserved.

## Exact search examples {#exact-vector-search-examples}

{% if backend_name == "YDB" %}

### Creating a table {#exact-vector-search-examples-create}

```yql
CREATE TABLE Facts (
    id Uint64,        -- Id of fact
    user Utf8,        -- User name
    fact Utf8 NULL,   -- Human-readable description of a user fact
    embedding String, -- Binary representation of embedding vector (result of Knn::ToBinaryStringFloat)
    PRIMARY KEY (id)
);
```

### Adding vectors {#exact-vector-search-examples-upsert}

```yql
$vector = [1.f, 2.f, 3.f, 4.f];
UPSERT INTO Facts (id, user, fact, embedding)
VALUES (123, "Williams", "Full name is John Williams", Untag(Knn::ToBinaryStringFloat($vector), "FloatVector"));
```

{% else %}

### Data declaration {#exact-vector-search-examples-create-list}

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

### Exact search of K nearest vectors {#exact-vector-search-k-nearest}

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

### Exact search of vectors in radius R {#exact-vector-search-radius}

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

## Approximate search examples {#approximate-vector-search-examples}

This example differs from the [exact search example](#exact-vector-search-examples) by using bit quantization.

This enables an approximate preliminary search on the `embedding_bit` column, followed by refinement using the original vector column `embedding`.

{% if backend_name == "YDB" %}

### Creating a table {#approximate-vector-search-examples-create}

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

### Adding vectors {#approximate-vector-search-examples-upsert}

```yql
$vector = [1.f, 2.f, 3.f, 4.f];
UPSERT INTO Facts (id, user, fact, embedding, embedding_bit)
VALUES (123, "Williams", "Full name is John Williams", Untag(Knn::ToBinaryStringFloat($vector), "FloatVector"), Untag(Knn::ToBinaryStringBit($vector), "BitVector"));
```

{% else %}

### Data declaration {#approximate-vector-search-examples-create-list}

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

### Scalar quantization {#approximate-vector-search-scalar-quantization}

An ML model can do quantization, or it can be done manually with YQL.

The following examples show quantization in YQL.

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

### Approximate search of K nearest vectors: bit quantization {#approximate-vector-search-scalar-quantization-example}

Approximate search algorithm:

* an approximate search is performed using bit quantization;
* an approximate list of vectors is obtained;
* we search this list without using quantization.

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

## Embedding computation examples {#applyremoteembedder-examples}

### Compute vector for a search phrase

This query computes a vector for a search phrase and returns the ten closest facts by cosine distance. Use the same model, `text-embedding-3-small`, for the vectors stored in `Facts.embedding`. Each attempt to call the embedding service has a 30-second timeout and uses the token stored at `/Root/embedder_token`.

```yql
$embedding = (SELECT Knn::ApplyRemoteEmbedder(
    'How do I reset my password?', 'text-embedding-3-small',
    'https://api.openai.com/v1', '/Root/embedder_token', 30u AS Timeout
));

SELECT id, fact, Knn::CosineDistance(embedding, $embedding.Embedding) AS distance
FROM Facts
ORDER BY distance ASC
LIMIT 10;
```

### Compute vectors in batches

This query sends batches of texts from the [`Facts` table](#exact-vector-search-examples-create) to the embedding service and receives a batch of vectors for each request. It skips rows where `fact` is `NULL` or an empty string. `CAST(fact AS String)` yields `String?`, and [`Unwrap`](../../builtins/basic.md#unwrap) extracts the `String` required for `Text`.

`PROCESS ... USING` passes the rows to the function through `TableRows()`. The final `SELECT` returns each successful embedding with its fact ID.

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

