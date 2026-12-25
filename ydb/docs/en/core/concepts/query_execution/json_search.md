# Searching JSON document contents

JSON search is a way to find table rows by the content of a JSON document stored in a column of type `Json` or `JsonDocument`: by the existence of a path in the document and by the value located at the specified path. The path is specified using a [JsonPath](../../yql/reference/builtins/json.md#jsonpath) expression, and the checks are performed using the existing functions [JSON_EXISTS](../../yql/reference/builtins/json.md#json_exists) and [JSON_VALUE](../../yql/reference/builtins/json.md#json_value). Typical scenarios:

* Search for documents with a specific nested field
* Search for documents whose field at a given path equals the required value.
* filtering semi-structured data without a pre-defined schema.

In {{ ydb-short-name }}, JSON search can be performed in two main ways:

* Without an index: scanning the table and applying the `JSON_EXISTS` or `JSON_VALUE` functions to each row. The approach is simple but scales poorly: the amount of scanning work grows with the table size.
* with a JSON index — creating a [JSON index](../../dev/json-indexes.md) on a JSON column. This approach is designed for scalable search.

## JSON search with a JSON index {#json-search-index}

A [JSON index](../../dev/json-indexes.md) uses an [inverted index](https://en.wikipedia.org/wiki/Inverted_index) to map paths and path-value pairs to table rows. The index encodes paths and, for equality checks, scalar values at those paths as tokens. It uses the tokens to find rows with the requested path or value.

The JSON index does not store a copy of the entire JSON document, but decomposes it into individual tokens:

* Paths within the document have path-existence tokens;
* if a path leads to a scalar value (string, number, boolean, or `null`), a «path + value» token is additionally created.

Arrays are transparent in this case: array elements are indexed under the same path as the array itself, so the index responds equally to queries to `$.items`, `$.items[0]`, and `$.items[*]`.

For example, for a document:


```json
{
    "id": 42042,
    "name": "Michael",
    "email": null,
    "items": [null, "str"],
    "parts": {
        "key": "k1",
        "value": false
    }
}
```


Conceptually, the following tokens are indexed (without regard to the specifics of the internal representation):

| Token | What it finds |
| --- | --- |
| `$.id` / `$.id == 42042` | path `id` exists / equals `42042` |
| `$.name` / `$.name == "Michael"` | path `name` exists / equals `"Michael"` |
| `$.email` / `$.email == null` | path `email` exists / equals `null` |
| `$.items` / `$.items == null` / `$.items == "str"` | path `items` exists / contains element `null` / contains element `"str"` |
| `$.parts` | path `parts` exists |
| `$.parts.key` / `$.parts.key == "k1"` | nested path exists / equals `"k1"` |
| `$.parts.value` / `$.parts.value == false` | nested path exists or equals `false` |

JSON index allows:

* find rows by path existence using [JSON_EXISTS](../../yql/reference/builtins/json.md#json_exists)
* find rows by a value in a path using [JSON_VALUE](../../yql/reference/builtins/json.md#json_value) or a filter predicate within `JSON_EXISTS`.

The [optimizer](../glossary.md#optimizer) can select a JSON index automatically when the `WHERE` clause contains a supported `JSON_EXISTS` or `JSON_VALUE` predicate. You can also specify the index explicitly using `VIEW IndexName`. See the [rules for automatic index selection](../../yql/reference/syntax/select/json_index.md#auto).

A check of the document root alone through `JSON_EXISTS(doc, '$')` produces no index lookup token.

If the predicate cannot be converted into an index access, the behavior of {{ ydb-short-name }} depends on whether the required JSON index was explicitly specified in the query:

* When the optimizer automatically selects an index, the query is simply executed without index acceleration (the result remains correct).
* When explicitly specifying an index via the `VIEW` expression, an error is returned.

For more information, see [{#T}](../../yql/reference/syntax/select/json_index.md).

Additional information:

* [JSON indexes](../../dev/json-indexes.md) — an overview of supported capabilities, predicates, and limitations.
* [JSON functions](../../yql/reference/builtins/json.md) — reference on `JSON_EXISTS`, `JSON_VALUE`, and the JsonPath language.
* [VIEW (JSON index)](../../yql/reference/syntax/select/json_index.md) — syntax for queries with a JSON index.
