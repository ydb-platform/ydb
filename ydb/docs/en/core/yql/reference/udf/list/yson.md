# Yson

<!-- markdownlint-disable no-trailing-punctuation -->

YSON is a JSON-like data format developed at Yandex.


* Similarities with JSON:

  * Does not have a strict scheme.
  * Besides simple data types, it supports dictionaries and lists in arbitrary combinations.

* Some differences from JSON:

  * It also has a binary representation in addition to the text representation.
  * The text representation uses semicolons instead of commas and equal signs instead of colons.

* The concept of "attributes" is supported, that is, named properties that can be assigned to a node in the tree.

Implementation specifics and functionality of the module:

* Along with YSON, this module also supports standard JSON to expand the application scope in a way.
* It works with a DOM representation of YSON in memory that in YQL terms is passed between functions as a "resource" (see the [description of special data types](../../types/special.md)). Most of the module's functions have the semantics of a query to perform a specified operation with a resource and return an empty [optional](../../types/optional.md) type if the operation failed because the actual data type mismatched the expected one.
* Provides several main classes of functions (find below a complete list and detailed description of functions):

  * `Yson::Parse***`: Getting a resource with a DOM object from serialized data, with all further operations performed on the obtained resource.
  * `Yson::From`: Getting a resource with a DOM object from simple YQL data types or containers (lists or dictionaries).
  * `Yson::As***`,`Yson::TryAs***`: converting a resource to the required data type;
  * `Yson::ConvertTo***`: Converting a resource to [primitive data types](../../types/primitive.md) or [containers](../../types/containers.md).
  * `Yson::Lookup***`: Getting a single list item or a dictionary with optional conversion to the relevant data type.
  * `Yson::YPath***`: Getting one element from the document tree based on the relative path specified, optionally converting it to the relevant data type.
  * `Yson::Serialize***`: Getting a copy of data from the resource and serializing the data in one of the formats.

* For convenience, when serialized Yson and Json are passed to functions expecting a resource with a DOM object, implicit conversion using `Yson::Parse` or `Yson::ParseJson` is done automatically. In SQL syntax, the dot or square brackets operator automatically adds a `Yson::Lookup` call. To serialize a resource, you still need to call `Yson::ConvertTo***` or `Yson::Serialize***`. It means that, for example, to get the "foo" element as a string from the Yson column named mycolumn and serialized as a dictionary, you can write: `SELECT Yson::ConvertToString(mycolumn["foo"]) FROM mytable;` or `SELECT Yson::ConvertToString(mycolumn.foo) FROM mytable;`. In the variant with a dot, special characters can be escaped by [general rules for IDs](../../syntax/lexer.md#keywords-and-ids).

The module's functions must be considered as "building blocks" from which you can assemble different structures, for example:

* `Yson::Parse*** -> Yson::Serialize***`: Converting from one format to other.
* `Yson::Parse*** -> Yson::Lookup -> Yson::Serialize***`: Extracting the value of the specified subtree in the source YSON tree.
* `Yson::Parse*** -> Yson::ConvertToList -> ListMap -> Yson::Lookup***`: Extracting items by a key from the YSON list.



## Examples

```yql
$node = Json(@@
  {"abc": {"def": 123, "ghi": "hello"}}
@@);
SELECT Yson::SerializeText($node.abc) AS `yson`;
-- {"def"=123;"ghi"="\xD0\xBF\xD1\x80\xD0\xB8\xD0\xB2\xD0\xB5\xD1\x82"}
```

```yql
$node = Yson(@@
  <a=z;x=y>[
    {abc=123; def=456};
    {abc=234; xyz=789};
  ]
@@);
$attrs = Yson::YPath($node, "/@");

SELECT
  ListMap(Yson::ConvertToList($node), ($x) -> { return Yson::LookupInt64($x, "abc") }) AS abcs,
  Yson::ConvertToStringDict($attrs) AS attrs,
  Yson::SerializePretty(Yson::Lookup($node, "7", Yson::Options(false AS Strict))) AS miss;

/*
- abcs: `[123; 234]`
- attrs: `{"a"="z";"x"="y"}`
- miss: `NULL`
*/
```

## Yson::Parse... {#ysonparse}

```yql
Yson::Parse(Yson{Flags:AutoMap}) -> Resource<'Yson2.Node'>
Yson::ParseJson(Json{Flags:AutoMap}) -> Resource<'Yson2.Node'>
Yson::ParseJsonDecodeUtf8(Json{Flags:AutoMap}) -> Resource<'Yson2.Node'>

Yson::Parse(String{Flags:AutoMap}) -> Resource<'Yson2.Node'>? -- accepts YSON in any format
Yson::ParseJson(String{Flags:AutoMap}) -> Resource<'Yson2.Node'>?
Yson::ParseJsonDecodeUtf8(String{Flags:AutoMap}) -> Resource<'Yson2.Node'>?
```

The result of all three functions is a DOM resource. Functions from the Yson library can process this resource directly. When a `SELECT` result contains this resource, YQL implicitly serializes it to `Yson`, including resources nested in containers. Use [Yson::Serialize](#ysonserialize) to request serialization explicitly.

{% note info %}

The `Yson::ParseJsonDecodeUtf8` expects that characters outside the ASCII range must be additionally escaped.

{% endnote %}

## Yson::From {#ysonfrom}

```yql
Yson::From(T) -> Resource<'Yson2.Node'>
```

`Yson::From` is a polymorphic function that converts most primitive data types and containers (lists, dictionaries, tuples, structures, and so on) into a Yson resource. The source object type must be Yson-compatible. For example, in dictionary keys, you can only use the `String` or `Utf8` data types, but not `String?` or `Utf8?` .

### Example

```yql
SELECT Yson::Serialize(Yson::From(TableRow())) FROM table1;
```

## Yson::WithAttributes

```yql
Yson::WithAttributes(Resource<'Yson2.Node'>{Flags:AutoMap}, Resource<'Yson2.Node'>{Flags:AutoMap}) -> Resource<'Yson2.Node'>?
```

Adds attributes (the second argument) to the Yson node (the first argument). The attributes must constitute a map node.

## Yson::Equals

```yql
Yson::Equals(Resource<'Yson2.Node'>{Flags:AutoMap}, Resource<'Yson2.Node'>{Flags:AutoMap}) -> Bool
```

Checking trees in memory for equality. The operation is tolerant to the source serialization format and the order of keys in dictionaries.

## Yson::GetHash

```yql
Yson::GetHash(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Uint64
```

Calculating a 64-bit hash from an object tree.

## Yson::Is...

```yql
Yson::IsEntity(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsString(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsDouble(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsUint64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsInt64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsBool(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsList(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsDict(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
Yson::IsUtf8(Resource<'Yson2.Node'>{Flags:AutoMap}) -> bool
```

Checking that the current node has the appropriate type. The Entity is `#`.

The `Yson::IsUtf8` function is available starting with version [YQL 2026.01](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2026.01.md#changes-in-the-yson-module-yson-module). It returns true for string nodes marked as Utf8, for example those obtained after `Yson::ParseJson`/`Yson::ParseJsonDecodeUtf8` or if the string node was constructed using `Yson::From` from the `Utf8` type.

## Yson::GetLength

```yql
Yson::GetLength(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Uint64?
```

Getting the number of elements in a list or dictionary.

## Yson::ConvertTo... {#ysonconvertto}

```yql
Yson::ConvertTo(Resource<'Yson2.Node'>{Flags:AutoMap}, Type<T>) -> T
Yson::ConvertToBool(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Bool?
Yson::ConvertToInt64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Int64?
Yson::ConvertToUint64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Uint64?
Yson::ConvertToDouble(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Double?
Yson::ConvertToString(Resource<'Yson2.Node'>{Flags:AutoMap}) -> String?
Yson::ConvertToList(Resource<'Yson2.Node'>?) -> List<Resource<'Yson2.Node'>>
Yson::ConvertToBoolList(Resource<'Yson2.Node'>?) -> List<Bool>
Yson::ConvertToInt64List(Resource<'Yson2.Node'>?) -> List<Int64>
Yson::ConvertToUint64List(Resource<'Yson2.Node'>?) -> List<Uint64>
Yson::ConvertToDoubleList(Resource<'Yson2.Node'>?) -> List<Double>
Yson::ConvertToStringList(Resource<'Yson2.Node'>?) -> List<String>
Yson::ConvertToDict(Resource<'Yson2.Node'>?) -> Dict<String,Resource<'Yson2.Node'>>
Yson::ConvertToBoolDict(Resource<'Yson2.Node'>?) -> Dict<String,Bool>
Yson::ConvertToInt64Dict(Resource<'Yson2.Node'>?) -> Dict<String,Int64>
Yson::ConvertToUint64Dict(Resource<'Yson2.Node'>?) -> Dict<String,Uint64>
Yson::ConvertToDoubleDict(Resource<'Yson2.Node'>?) -> Dict<String,Double>
Yson::ConvertToStringDict(Resource<'Yson2.Node'>?) -> Dict<String,String>
```

{% note warning %}

With `AutoConvert` disabled, conversions generally require a matching node type. Exceptions include integer nodes converted to `Double` and the strings `"true"` and `"false"` converted to `Bool`.

Since version 2025.05, it is recommended to use the [As*/TryAs*](#ysonas) functions to check the exact type of a Yson node and extract its value. They do not convert between types or use `AutoConvert`: for example, `TryAsInt64` returns `NULL` for a `Double` node containing `5.5`, whereas `AsInt64` fails the query. If you need type conversion, use the corresponding `ConvertTo*` function with the required [options](#ysonoptions). Use `Yson::ConvertTo` to convert nested containers.

{% endnote %}

`Yson::ConvertTo` is a polymorphic function that converts a Yson node to the data type specified in the second argument and supports nested containers (lists, dictionaries, tuples, structures, and so on).

### Example

```yql
$data = Yson(@@{
    "name" = "Anya";
    "age" = 15u;
    "params" = {
        "ip" = "95.106.17.32";
        "last_time_on_site" = 0.5;
        "region" = 213;
        "user_agent" = "Mozilla/5.0"
    }
}@@);
SELECT Yson::ConvertTo($data,
    Struct<
        name: String,
        age: Uint32,
        params: Dict<String,Yson>
    >
);
```

## Yson::Contains {#ysoncontains}

```yql
Yson::Contains(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Bool?
```

Checks for a key in the dictionary. If the object type is a map, then it searches among the keys.
If the object type is a list, then the key must be a decimal number, i.e., an index in the list.

## Yson::Lookup... {#ysonlookup}

```yql
Yson::Lookup(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Resource<'Yson2.Node'>?
Yson::LookupBool(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Bool?
Yson::LookupInt64(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Int64?
Yson::LookupUint64(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Uint64?
Yson::LookupDouble(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Double?
Yson::LookupString(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> String?
Yson::LookupDict(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Dict<String,Resource<'Yson2.Node'>>?
Yson::LookupList(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> List<Resource<'Yson2.Node'>>?
```

The above functions are short notations for a typical use case: `Yson::YPath`: go to a level in the dictionary and then extract the value — `Yson::ConvertTo***`. For all the listed functions, the second argument is a key name from the dictionary (unlike YPath, it has no `/`prefix) or an index from the list (for example, `7`).

{% note warning %}

Since version 2025.05, it is recommended to use `Yson::Lookup` to retrieve a node by key and the [As*/TryAs*](#ysonas) functions to check its exact type. If you need automatic type conversion with `AutoConvert`, use the typed `Lookup*` functions with the required [options](#ysonoptions): `As*/TryAs*` do not replace this conversion.

In most cases, instead of multiple `Yson::Lookup` functions, consider converting data using the `Yson::ConvertTo` function to a set of dictionaries, lists, and primitive types.

{% endnote %}

With the default conversion options, when replacing `Lookup` with `ConvertTo`, declare potentially missing struct fields as optional: converting `'{a=1}'y` to `Struct<a:Int64,b:Int64?>` produces `NULL` for `b`, whereas required `b:Int64` causes an error.

## Yson::YPath {#ysonypath}

```yql
Yson::YPath(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Resource<'Yson2.Node'>?
Yson::YPathBool(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Bool?
Yson::YPathInt64(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Int64?
Yson::YPathUint64(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Uint64?
Yson::YPathDouble(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Double?
Yson::YPathString(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> String?
Yson::YPathDict(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> Dict<String,Resource<'Yson2.Node'>>?
Yson::YPathList(Resource<'Yson2.Node'>{Flags:AutoMap}, String) -> List<Resource<'Yson2.Node'>>?
```

Lets you get a part of the resource based on the source resource and the part's path in YPath format.

{% note warning %}

Since version 2025.05, it is recommended to use `Yson::YPath` to retrieve a node by path and the [As*/TryAs*](#ysonas) functions to check its exact type. If you need automatic type conversion with `AutoConvert`, use the typed `YPath*` functions with the required [options](#ysonoptions): `As*/TryAs*` do not replace this conversion.

In most cases, instead of multiple `Yson::YPath` functions, consider converting data using the `Yson::ConvertTo` function to a set of dictionaries, lists, and primitive types.

{% endnote %}

## Yson::Attributes {#ysonattributes}

```yql
Yson::Attributes(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Dict<String,Resource<'Yson2.Node'>>
```

Getting all node attributes as a dictionary.

## Yson::Serialize... {#ysonserialize}

```yql
Yson::Serialize(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Yson -- A binary representation
Yson::SerializeText(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Yson
Yson::SerializePretty(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Yson -- To get a text result, wrap it in ToBytes(...)
```

## Yson::SerializeJson {#ysonserializejson}

```yql
Yson::SerializeJson(Resource<'Yson2.Node'>{Flags:AutoMap}, [Resource<'Yson2.Options'>?, SkipMapEntity:Bool?, EncodeUtf8:Bool?, WriteNanAsString:Bool?]) -> Json?
```

* `SkipMapEntity` serializes `#` values in dictionaries. The value of attributes is not affected by the flag. By default, `false`.
* `EncodeUtf8` responsible for escaping non-ASCII characters. By default, `false`.
* `WriteNanAsString` allows serializing `NaN` and `Inf` values as strings. By default, `false`.

The `Yson` and `Json` data types returned by serialization functions are special cases of a string that is known to contain data in the given format (Yson/Json).

## Yson::Options {#ysonoptions}

```yql
Yson::Options([AutoConvert:Bool?, Strict:Bool?]) -> Resource<'Yson2.Options'>
```

It's passed in the last optional argument (omitted for brevity) to the methods `Parse...`, `ConvertTo...`, `Contains`, `Lookup...`, and `YPath...` that accept the result of the `Yson::Options` call. By default, all the `Yson::Options` fields are false and when enabled (true), they modify the behavior as follows:

* **AutoConvert**: If the value passed to Yson doesn't match the result data type exactly, the value is converted where possible. For example, `Yson::ConvertToInt64` in this mode will convert even Double numbers to Int64.
* **Strict**: By default, functions that accept `Yson::Options` return an error in case of issues during query execution (for example, an attempt to parse a string that is not Yson/Json, or an attempt to search by a key in a scalar type, or when a conversion to an incompatible data type has been requested, and so on). If you disable the strict mode, `NULL` is returned instead of an error in most cases. When converting to a dictionary or list (`ConvertTo<Type>Dict` or `ConvertTo<Type>List`), items that cannot be converted are excluded only when both `Strict` and `AutoConvert` are disabled. An absent optional node produces an empty collection.

Please note: if you explicitly pass the `Yson::Options` object, the default values of its fields may differ from the settings used when no options are provided at all. For example, the `Yson::Parse` method operates in strict mode by default, but if you create and pass an options object without specifying the value of the `Strict` field, it will be set to `false` and the method will work in non-strict mode.

The [`As*` and `TryAs*`](#ysonas) functions do not accept `Yson::Options`: on a type mismatch, `As*` fails the query and `TryAs*` returns `NULL`, independently of `Strict`.

### Example

```yql
$yson = @@{y = true; x = 5.5}@@y;
SELECT Yson::LookupBool($yson, "z"); --- null
SELECT Yson::LookupBool($yson, "y"); --- true

-- SELECT Yson::LookupInt64($yson, "x"); --- Error
SELECT Yson::LookupInt64($yson, "x", Yson::Options(false as Strict)); --- null
SELECT Yson::LookupInt64($yson, "x", Yson::Options(true as AutoConvert)); --- 5

-- SELECT Yson::ConvertToBoolDict($yson); --- Error
SELECT Yson::ConvertToBoolDict($yson, Yson::Options(false as Strict)); --- { "y": true }
SELECT Yson::ConvertToDoubleDict($yson, Yson::Options(false as Strict)); --- { "x": 5.5 }
```

If you need to use the same Yson library settings throughout the query, it's more convenient to use [PRAGMA yson.AutoConvert;](../../syntax/pragma.md#yson.autoconvert) and/or [PRAGMA yson.Strict;](../../syntax/pragma.md#yson.strict). Only with these `PRAGMA` you can affect implicit calls to the Yson library occurring when you work with Yson/Json data types.

## Yson::Iterate... {#ysoniterate}

```yql
Yson::Iterate(Resource<'Yson2.Node'>{Flags:AutoMap}) -> List<Variant<
'BeginAttributes':Void,
'BeginList':Void,
'BeginMap':Void,
'EndAttributes':Void,
'EndList':Void,
'EndMap':Void,
'Item':Void,
'Key':String,
'PostValue':Resource<'Yson2.Node'>,
'PreValue':Resource<'Yson2.Node'>,
'Value':Resource<'Yson2.Node'>>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Get a list of all events during a Yson tree traversal.
Leaf nodes (`Entity`, `Bool`, `Int64`, `Uint64`, `Double`, `String`) are passed as `Value` events.

For a node of type `List`, the following sequence is returned:

* `PreValue` with the node itself
* `BeginList`
* `Item` - before each `List` element
* events for the `List` element
* `EndList`
* `PostValue` with the node itself

For a node of type `Map`, the following sequence is returned:

* 'PreValue' with the node itself
* `BeginMap`
* 'Key' - before each `Map` element
* events for the `Map` element
* `EndMap`
* `PostValue` with the node itself

The order in which keys are returned is arbitrary.

For a node with non-empty attributes, the following sequence is returned:

* `PreValue` with the node itself
* `BeginAttributes`
* `Key` - before each attribute name
* events for the attribute
* `EndAttributes`
* events for the node without attributes
* `PostValue` with the node itself

The order of attributes is arbitrary.

### Examples

```yql
-- View the entire output of the Yson::Iterate function
$dump = ($x) -> (
    (
        Way($x),
        $x.Key,
        Yson::Serialize($x.PreValue),
        Yson::Serialize($x.Value),
        Yson::Serialize($x.PostValue)
    )
);

SELECT ListMap(Yson::Iterate('{a=1;b=<c="foo">[2u;%true;#;-3.2]}'y), $dump);

/*
Events:
    PreValue [1]
    BeginMap
    Key a
    Value 1
    Key b
    PreValue [2]
    BeginAttributes
    Key c
    Value foo
    EndAttributes
    PreValue [3]
    BeginList
    Item
    Value 2
    Item
    Value %true
    Item
    Value #
    Item
    Value -3.2
    EndList
    PostValue [3]
    PostValue [2]
    EndMap
    PostValue [1]
*/
```

```yql
-- Getting all leaf values ​​- expanding all lists
$yson = '[[1;2];[3;4]]'y;
SELECT ListFlatMap(Yson::Iterate($yson), ($x)->(IF($x.Value IS NOT NULL, $x.Value))); -- [1;2;3;4]
```

```yql
-- Search for a key with a given name at any level (including attribute names)
$yson = '{a={b={c=1}};e={f=2}}'y;
SELECT ListHasItems(ListFilter(Yson::Iterate($yson), ($x)->($x.Key == 'b'))); -- true
```

```yql
-- Search for a string in values ​​at any level
$yson = '{a={b={c="x"}};e={f="y"}}'y;
SELECT ListHasItems(ListFilter(Yson::Iterate($yson), ($x)->(Yson::ConvertToString($x.Value, Yson::Options(false AS Strict)) == 'y'))); -- true
```

```yql
-- Get name values for all Map nodes without the children key
$yson = @@{
    name=foo;
    children=[
        {
            name=bar
        }
    ]
}@@y;

SELECT ListFlatMap(Yson::Iterate($yson), ($x)->(
    -- In this example, name values must be strings.
    IF(Yson::IsDict($x.PreValue) and not DictHasItems(Yson::Attributes($x.PreValue)) and not Yson::Contains($x.PreValue,'children'), Yson::LookupString($x.PreValue, 'name')))); -- [bar]
```

## Yson::As... and Yson::TryAs... {#ysonas}

```yql
Yson::AsString(Resource<'Yson2.Node'>{Flags:AutoMap}) -> String
Yson::AsDouble(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Double
Yson::AsUint64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Uint64
Yson::AsInt64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Int64
Yson::AsBool(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Bool
Yson::AsList(Resource<'Yson2.Node'>{Flags:AutoMap}) -> List<Resource<'Yson2.Node'>>
Yson::AsDict(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Dict<String, Resource<'Yson2.Node'>>
Yson::AsUtf8(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Utf8

Yson::TryAsString(Resource<'Yson2.Node'>{Flags:AutoMap}) -> String?
Yson::TryAsDouble(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Double?
Yson::TryAsUint64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Uint64?
Yson::TryAsInt64(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Int64?
Yson::TryAsBool(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Bool?
Yson::TryAsList(Resource<'Yson2.Node'>{Flags:AutoMap}) -> List<Resource<'Yson2.Node'>>?
Yson::TryAsDict(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Dict<String, Resource<'Yson2.Node'>>?
Yson::TryAsUtf8(Resource<'Yson2.Node'>{Flags:AutoMap}) -> Utf8?
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Extract the value of a node of the specified type. `AsString` and `TryAsString` also accept string nodes marked as `Utf8` and return `String`. `AsUtf8` and `TryAsUtf8` require this mark: valid UTF-8 bytes in an ordinary string node are insufficient.
The `TryAs*` functions return `NULL` if the Yson node type is invalid, while the `As*` functions will result in a query error.
To process a node with the `Entity` ('#') type, use the [`IsEntity`](#ysonis) function.

The `Yson::AsUtf8` and `Yson::TryAsUtf8` functions are available since version [YQL 2026.01](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2026.01.md#changes-in-the-yson-module-yson-module).
See the description of the [`Yson::IsUtf8`](#ysonis) function for information on when a node can be cast to this type.

## In-place modifications to Yson nodes {#yson-modify}

Starting since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module), it is now possible to work with a mutable Yson tree based on [linear](../../types/linear.md) types. To create a new tree, use the [`MutCreate`](#mutcreate) function, and to import an existing immutable tree into a mutable form, use the [`Mutate`](#mutate) function.
The actual tree construction or transformation should be performed within the [`Block`](../../builtins/basic.md#block) function, and the mutable Yson tree should ultimately be converted to an immutable one using the [`MutFreeze`](#mutfreeze) function.
Each instance of a mutable Yson tree has a single current node, which can be moved, creating new nodes as needed.

With the default server backport policy, mutable Yson values require a selected language version of at least 2025.04. Examples using `LinearDestroy` require at least 2025.05. If compatible function backports are disabled, use at least 2025.05 for these Yson functions.

## Yson::MutCreate {#mutcreate}

```yql
Yson::MutCreate() -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Creates a new empty tree with a single node in the `Invalid` state - with an undefined type (the value of this node can be changed, for example, using the [`MutUpsert`](#mutupsert) function). This sets the current node to the root of the tree.

To tie creation of the mutable tree to a particular evaluation, specify a dependency through [`Udf`](../../builtins/basic.md#udf), for example `$arg AS Depends` inside `Block`. This is especially important when repeated evaluations need independent tree instances.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::MutCreate, $arg as Depends)();
    return Yson::MutFreeze($m); -- Error: Invalid or deleted node is not allowed
})
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::MutCreate, $arg as Depends)();
    $m = Yson::MutUpsert($m, '1'y);
    return Yson::MutFreeze($m); -- 1
});
```

## Yson::Mutate {#mutate}

With the default server backport policy, mutable Yson values require the [selected language version](../../types/linear.md) to be 2025.04 or later. Examples using `LinearDestroy` require 2025.05 or later. If compatible function backports are disabled, these Yson functions require 2025.05 or later.

```yql
Yson::Mutate(Resource<Yson2.Node>) -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Creates a mutable Yson tree from an immutable one. This sets the current node to the root of the tree.

To tie creation of the mutable tree to a particular evaluation, specify a dependency through [`Udf`](../../builtins/basic.md#udf), for example `$arg AS Depends` inside `Block`. This is especially important when repeated evaluations need independent tree instances.

### Examples

```yql
SELECT Block(($arg)->{
$m = Udf(Yson::Mutate, $arg as Depends)('1'y);
return Yson::MutFreeze($m); -- 1
});
```

## Yson::MutFreeze {#mutfreeze}

```yql
Yson::MutFreeze(Linear<Resource<Yson2.MutNode>>) -> Resource<Yson2.Node>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Converts a mutable Yson tree to an immutable one, removing all nodes from dictionaries and lists in the `Deleted` state. The root node in the tree being frozen must not be in the `Invalid` or `Deleted` state, and no child nodes must be in the `Invalid` state, otherwise the transformation will fail.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('1'y);
    return Yson::MutFreeze($m); -- 1
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::MutCreate, $arg as Depends)(); -- Root node is in the Invalid state
    return Yson::MutFreeze($m); -- Error: Invalid or deleted node is not allowed
})
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('1'y);
    $m = Yson::MutRemove($m); -- Set the node to the Deleted state
    return Yson::MutFreeze($m); -- Error: Invalid or deleted node is not allowed
})
```

## Yson::MutUpsert {#mutupsert}

```yql
Yson::MutUpsert(Linear<Resource<Yson2.MutNode>>, Resource<Yson2.Node>) -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Replaces the current node in the Yson tree being modified with the specified Yson subtree.

In this version, container attributes saved when a descent attempt materializes the container remain after value replacement. For example, descending to `b` in `<a=1>{b=2}`, rewinding, and replacing the root with `3` produces `<a=1>3`. Replacing the root before descending produces `3`. This also applies to value replacement by [`MutInsert`](#mutinsert) and [`MutUpdate`](#mutupdate). Do not rely on these functions to remove attributes. This can happen even after `MutTryDown` returns `false`: looking up a missing key in `<a=1>{b=2}` leaves the cursor at the root, but a subsequent replacement with `3` retains the saved attribute and produces `<a=1>3`.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('1'y);
    $m = Yson::MutUpsert($m, '2'y);
    return Yson::MutFreeze($m); -- 2
});
```

## Yson::MutInsert {#mutinsert}

```yql
Yson::MutInsert(Linear<Resource<Yson2.MutNode>>, Resource<Yson2.Node>) -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Replaces the current node in the mutable Yson tree with the specified Yson subtree if the current node is in the `Invalid` or `Deleted` state.

Attributes may remain after value replacement, as described for [`MutUpsert`](#mutupsert).

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::MutCreate, $arg as Depends)();
    $m = Yson::MutInsert($m, '1'y);
    $m = Yson::MutInsert($m, '2'y); -- no effect
    return Yson::MutFreeze($m); -- 1
});
```

## Yson::MutUpdate {#mutupdate}

```yql
Yson::MutUpdate(Linear<Resource<Yson2.MutNode>>, Resource<Yson2.Node>) -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Replaces the current node in the Yson tree being modified with the specified Yson subtree, unless the current node is in the `Invalid` or `Deleted` state.

Attributes may remain after value replacement, as described for [`MutUpsert`](#mutupsert).

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::MutCreate, $arg as Depends)();
    $m = Yson::MutUpdate($m, '1'y); -- has no effect
    $m = Yson::MutInsert($m, '2'y);
    $m = Yson::MutUpdate($m, '3'y);
    return Yson::MutFreeze($m); -- 3
});
```

## Yson::MutRemove {#mutremove}

```yql
Yson::MutRemove(Linear<Resource<Yson2.MutNode>>) -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Sets the current node to the `Deleted` state.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('1'y);
    $m = Yson::MutRemove($m);
    $m = Yson::MutInsert($m, '2'y);
    return Yson::MutFreeze($m); -- 2
});
```

## Yson::MutRewind {#mutrewind}

```yql
Yson::MutRewind(Linear<Resource<Yson2.MutNode>>) -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Moves the current node to the root of the tree.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('{a=1;b=2}'y);
    $m = Yson::MutDown($m, 'a'); -- moved to the key 'a' in the dictionary
    $m = Yson::MutRewind($m); -- moved to the root
    $m = Yson::MutUpsert($m, '1'y); -- replaced the tree at the root
    return Yson::MutFreeze($m); -- 1
});
```

## Yson::MutUp {#mutup}

```yql
Yson::MutUp(Linear<Resource<Yson2.MutNode>>) -> Linear<Resource<Yson2.MutNode>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Moves the current node one level closer to the root of the tree. If the current node is already at the root of the tree, an error is generated.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('{a=1;b=2}'y);
    $m = Yson::MutDown($m, 'a'); -- moved to the 'a' key in the dictionary
    $m = Yson::MutUp($m); -- moved to the root
    $m = Yson::MutUpsert($m, '1'y); -- replaced the tree at the root
    return Yson::MutFreeze($m); -- 1
});
```

## Yson::MutDown, Yson::MutDownOrCreate, Yson::MutTryDown {#mutdown}

```yql
Yson::MutDown(Linear<Resource<Yson2.MutNode>>,location:String) -> Linear<Resource<Yson2.MutNode>>
Yson::MutDownOrCreate(Linear<Resource<Yson2.MutNode>>,location:String) -> Linear<Resource<Yson2.MutNode>>
Yson::MutTryDown(Linear<Resource<Yson2.MutNode>>,location:String) -> Tuple<Linear<Resource<Yson2.MutNode>>, Bool>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Moves the current node to a dictionary or list element, possibly creating a new node in the `Invalid` state.

The current implementation uses the original location string when looking up a dictionary key. Do not rely on escape-sequence decoding.
If the location string begins with `<`, `=`, or `>`, it must be followed by a list index as a decimal number (starting at 0), `first` (the 0th element of the list), or `last` (the last element of the list). Otherwise, location is interpreted as a dictionary key.
The location string must be nonempty, even if an empty-string dictionary key exists. An empty string fails the query, including in `MutTryDown`.
For an empty list, `first` and `last` describe the position beyond the end of the list.

The `MutDown` function is not allowed to create new keys in dictionaries. It can only use the `=` modifier for lists. It generates an error if moving the current node is not possible. The `MutTryDown` function returns `false` in the second element of the tuple, for example, if the key or index is missing or the current node is in the `Invalid` or `Deleted` state. It does not suppress all errors: an empty location, an invalid list index, or a mismatch between the original node type and the location type may cause the query to fail. A `true` result confirms a successful move, not the presence of a value: removing a child, returning to its parent, and calling `MutTryDown` with the same key or index can return `true` while `MutExists` returns `false`. Use `MutExists` to check the selected node state.
If the current node has the `Invalid` or `Deleted` state, the `MutDownOrCreate` function first creates it as an empty list or dictionary, depending on the location type.
For `MutDownOrCreate`, use a location that matches the current node type: a key for a dictionary, or an index with a modifier for a list. `MutDown` raises an error when the node type does not match the location type.

For `MutTryDown`, a `true` result reports a successful cursor move; it does not guarantee that the target node has a value. A deleted dictionary entry can still be found. Use [`MutExists`](#mutexists) to check whether the current node exists.

Choose the location based on the known type of the current node. In this version, `MutDownOrCreate` can also silently remain at the parent when the node type does not match the location type. For example, for `[1;2]`, after `MutDown($m, '=0')` and `MutRewind($m)`, calling `MutDownOrCreate($m, 'a')` does not move the position, and a subsequent `MutUpsert($m, '3'y)` replaces the whole list with `3`. In other states, such a mismatch may raise an error, so the absence of an error does not confirm a successful descent.

In this version, `MutDownOrCreate` does not report a list index outside the allowed range and does not move the current position. If the current node was `Invalid` or `Deleted`, it may still be initialized as an empty list. The `=` modifier selects existing elements only: `=2` in `[1;2]` does not move the position, so a subsequent `MutUpsert` replaces the whole current list. Use `>last` to append an element.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('{a=1;b=2}'y);
    $m = Yson::MutDown($m, 'a'); -- moved to key 'a' in the dictionary
    $m = Yson::MutUpsert($m, '3'y); -- replaced the current node
    return Yson::MutFreeze($m); -- {a=3;b=2}
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('{a=1;b=2}'y);
    $m = Yson::MutDownOrCreate($m, 'c'); -- navigated to key 'c' in the dictionary - it was created in the Invalid state
    $m = Yson::MutUpsert($m, '3'y); -- replaced the current node
    return Yson::MutFreeze($m); -- {a=1;b=2;c=3}
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('{a=1;b=2}'y);
    $m = Yson::MutDown($m, 'c'); -- moved to key 'c' in the dictionary, error, because it doesn't exist
    return Yson::MutFreeze($m);
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('{a=1;b=2}'y);
    $m, $ok = Yson::MutTryDown($m, 'c'); -- attempted to move to the key 'c' in the dictionary, returned false
    return (Yson::MutFreeze($m), $ok); -- ({a=1;b=2}, false)
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('[1;2]'y);
    $m = Yson::MutDownOrCreate($m, '>last'); -- added a node to the end of the list in the Invalid state
    $m = Yson::MutUpsert($m, '3'y); -- replaced the current node
    return Yson::MutFreeze($m); -- [1;2;3]
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('[1;2]'y);
    $m = Yson::MutDownOrCreate($m, '<1'); -- added a node before the node with index 1 (value '2')
    $m = Yson::MutUpsert($m, '3'y); -- replaced the current node
    return Yson::MutFreeze($m); -- [1;3;2]
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('[1;2]'y);
    $m = Yson::MutDownOrCreate($m, '<first'); -- added a node to the beginning of the list
    $m = Yson::MutUpsert($m, '3'y); -- replaced the current node
    return Yson::MutFreeze($m); -- [3;1;2]
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('[1;2]'y);
    $m = Yson::MutDown($m, '=last'); -- moved to the last node in the list
    $m = Yson::MutUpsert($m, '3'y); -- replaced the current node
    return Yson::MutFreeze($m); -- [1;3]
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('[1;2]'y);
    $m = Yson::MutDown($m, 'a'); -- error, current node is not a dictionary
    return Yson::MutFreeze($m);
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('{a=1;b=2}'y);
    $m = Yson::MutDownOrCreate($m, '=0'); -- error, current node is not a list
    return Yson::MutFreeze($m);
});
```

## Yson::MutExists {#mutexists}

```yql
Yson::MutExists(Linear<Resource<Yson2.MutNode>>) -> Tuple<Linear<Resource<Yson2.MutNode>>,Bool>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Checks that the current node is not in the `Invalid` or `Deleted` state.
The tree being modified remains unchanged, as does the current node's position within it.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::MutCreate, $arg as Depends)();
    $m, $exists = Yson::MutExists($m); -- the current node is Invalid
    return LinearDestroy($exists, $m); -- return $exists=false, consuming the linear type of $m
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('1'y);
    $m, $exists = Yson::MutExists($m); -- the current node is not Invalid
    return LinearDestroy($exists, $m); -- return $exists=true, consuming the linear type of $m
});
```

## Yson::MutView {#mutview}

```yql
Yson::MutView(Linear<Resource<Yson2.MutNode>>) -> Tuple<Linear<Resource<Yson2.MutNode>>, Optional<Resource<Yson2.Node>>>
```

Available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md#changes-in-the-yson-module-yson-module).
Returns an immutable Yson tree starting with the current node, unless it is in the `Invalid` or `Deleted` state; otherwise, returns `NULL`.
As with the `MutFreeze` function, there must be no child nodes of the current node in the `Invalid` state, and `Deleted` nodes will be skipped when constructing the resulting Yson tree. The tree being modified remains unchanged, as does the position of the current node within it.

### Examples

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::MutCreate, $arg as Depends)();
    $m, $view = Yson::MutView($m); -- the current node is in the Invalid state
    return LinearDestroy($view, $m); -- return $view=NULL, consuming the linear type of $m
});
```

```yql
SELECT Block(($arg)->{
    $m = Udf(Yson::Mutate, $arg as Depends)('1'y);
    $m, $view = Yson::MutView($m); -- the current node is not Invalid
    return LinearDestroy($view, $m); -- return the value $view='1'y, consuming the linear type of $m
});
```

## See also

* [{#T}](../../recipes/accessing-json.md)
* [{#T}](../../recipes/modifying-json.md)
