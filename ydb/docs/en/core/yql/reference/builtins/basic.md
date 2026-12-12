<!-- markdownlint-disable MD022 MD031 -->

# Basic built-in functions

Below are the general-purpose functions. For specialized functions, there are separate articles: [aggregate functions](aggregation.md){% if feature_window_functions %}, [window functions](window.md){% endif %}, and functions for [lists](list.md), [dictionaries](dict.md), [structures](struct.md), [data types](types.md){% if feature_codegen %}, and [code generation](codegen.md){% endif %}.



## COALESCE {#coalesce}

Iterates through the arguments from left to right and returns the first non-empty argument found. To be sure that the result is non-empty (not of an [optional type](../types/optional.md)), the rightmost argument must be of this type (often a literal is used for this). With a single argument, returns this argument unchanged.

Lets you pass potentially empty values to functions that can't handle them by themselves.

A short format using the low-priority `??` operator is available (lower than the Boolean operations). You can use the `NVL` alias.

### Examples

```yql
SELECT COALESCE(
  maybe_empty_column,
  "it's empty!"
) FROM my_table;
```

```yql
SELECT
  maybe_empty_column ?? "it's empty!"
FROM my_table;
```

```yql
SELECT NVL(
  maybe_empty_column,
  "it's empty!"
) FROM my_table;
```

All three examples above are equivalent.

## NullIf {#nullif}

Returns NULL if both arguments are equal; otherwise, returns the first argument.

### Signature

```yql
NullIf(T, U)->T?
NullIf(T?, U)->T?
```

Here, `T` and `U` denote comparable native types; the optional-result signatures above do not describe PostgreSQL types or the untyped `NULL` type.

This function is available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md).

### Examples

```yql
SELECT NullIf(1,2); -- 1
SELECT NullIf(1,1); -- NULL
```

PostgreSQL types already represent null values, so the result keeps the first argument's PostgreSQL type. An untyped `NULL` first argument produces the `Null` type.

```yql
SELECT FormatType(TypeOf(NullIf(1p, 1p))); -- pgint4
SELECT FormatType(TypeOf(NullIf(NULL, 1))); -- Null
```

## LENGTH {#length}

Returns the length of the string in bytes. This function is also available under the `LEN` name .

### Examples

```yql
SELECT LENGTH("foo");
```

```yql
SELECT LEN("bar");
```

{% note info %}

To calculate the length of a string in Unicode characters, you can use the function [Unicode::GetLength](../udf/list/unicode.md).<br/><br/>To get the number of elements in the list, use the function [ListLength](list.md#listlength).

{% endnote %}


## SUBSTRING {#substring}

Returns a substring.

Required arguments:

* Source string;
* Position: The offset from the beginning of the string in bytes (integer) or `NULL` meaning "from the beginning".

Optional arguments:

* Substring length: The number of bytes starting from the specified position (an integer, or the default `NULL` meaning "up to the end of the source string").

Indexing starts from zero. If the specified position and length are beyond the string, returns an empty string.
If the input string is optional, the result is also optional.

### Examples

```yql
SELECT SUBSTRING("abcdefg", 3, 1); -- d
```

```yql
SELECT SUBSTRING("abcdefg", 3); -- defg
```

```yql
SELECT SUBSTRING("abcdefg", NULL, 3); -- abc
```

## Concat {#concat}

Concatenate one or more strings.

### Signature

```yql
Concat((String|Utf8)[?], ...)->(String|Utf8)[?]
```

This function is available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md).
If at least one input string is of type `Optional`, then the result is also of type `Optional`.
If all input strings are of type `Utf8`, then the result is also of type `Utf8`; otherwise, it is `String`.
If at least one input string has a `NULL` value, the result also has a `NULL` value.

### Examples

```yql
SELECT Concat("abc", "de", "f"); -- "abcdef"
```


## FIND {#find}

Finding the position of a substring in a string.

Required arguments:

* Source string;
* The substring being searched for.

Optional arguments:

* A position in bytes to start the search with (an integer or `NULL` by default that means "from the beginning of the source string").

Returns the first substring position found or `NULL` (meaning that the desired substring hasn't been found starting from the specified position).

### Examples

```yql
SELECT FIND("abcdefg_abcdefg", "abc"); -- 0
```

```yql
SELECT FIND("abcdefg_abcdefg", "abc", 1); -- 8
```

```yql
SELECT FIND("abcdefg_abcdefg", "abc", 9); -- null
```

## RFIND {#rfind}

Reverse finding the position of a substring in a string, from the end to the beginning.

Required arguments:

* Source string;
* The substring being searched for.

Optional arguments:

* A position in bytes to start the search with (an integer or `NULL` by default, meaning "from the end of the source string").

Returns the first substring position found or `NULL` (meaning that the desired substring hasn't been found starting from the specified position).

### Examples

```yql
SELECT RFIND("abcdefg_abcdefg", "bcd"); -- 9
```

```yql
SELECT RFIND("abcdefg_abcdefg", "bcd", 8); -- 1
```

```yql
SELECT RFIND("abcdefg_abcdefg", "bcd", 0); -- null
```



## StartsWith, EndsWith {#starts_ends_with}

Checking for a prefix or suffix in a string.

Required arguments:

* Source string;
* The substring being searched for.

The arguments can be of the `String` or `Utf8` type and can be optional.

### Examples

```yql
SELECT StartsWith("abc_efg", "abc") AND EndsWith("abc_efg", "efg"); -- true
```

```yql
SELECT StartsWith("abc_efg", "efg") OR EndsWith("abc_efg", "abc"); -- false
```

```yql
SELECT StartsWith("abcd", NULL); -- null
```

```yql
SELECT EndsWith(NULL, Utf8("")); -- null
```



## IF {#if}

Checks the condition: `IF(condition_expression, then_expression, else_expression)`.

It's a simplified alternative for [CASE WHEN ... THEN ... ELSE ... END](../syntax/expressions.md#case).

You may omit the `else_expression` argument. In this case, if the condition is false (`condition_expression` returned `false`), an empty value is returned with the type corresponding to `then_expression` and allowing for `NULL`. Hence, the result will have an [optional data type](../types/optional.md).

### Examples

```yql
SELECT
  IF(foo > 0, bar, baz) AS bar_or_baz,
  IF(foo > 0, foo) AS only_positive_foo
FROM my_table;
```



## NANVL {#nanvl}

Replaces the values of `NaN` (not a number) in expressions like `Float`, `Double`, or [Optional](../types/optional.md).

Arguments:

1. The expression where you want to make a replacement.
2. The value to replace `NaN`.

If one of the arguments is `Double`, the result is`Double`, otherwise, it's `Float`. If one of the arguments is `Optional`, then the result is `Optional`.

### Examples

```yql
SELECT
  NANVL(double_column, 0.0)
FROM my_table;
```



## Random... {#random}

Generates a pseudorandom number:

* `Random()`: A floating point number (Double) from 0 to 1.
* `RandomNumber()`: An integer from the complete Uint64 range.
* `RandomUuid()`: [Uuid version 4](https://tools.ietf.org/html/rfc4122#section-4.4).

### Signatures

```yql
Random(T1[, T2, ...])->Double
RandomNumber(T1[, T2, ...])->Uint64
RandomUuid(T1[, T2, ...])->Uuid
```

No arguments are used for random number generation: they are only needed to control the time of the call. A new random number is returned at each call. Therefore:

{% if ydb_non_deterministic_functions %}

* If Random is called again within a **same query** and with a same set of arguments does not guarantee getting the same sets of random numbers. The values will be equal if the Random calls fall into the same execution phase.

{% else %}

* If Random is called again within a **same query** and with a same set of arguments, the same set of random numbers is returned. Keep in mind that we mean the arguments themselves (i.e., the text between parentheses) rather than their values.

{% endif %}

* Calling of Random with the same set of arguments in **different queries** returns different sets of random numbers.

{% note warning %}

If Random is used in [named expressions](../syntax/expressions.md#named-nodes), its one-time calculation is not guaranteed. Depending on the optimizers and runtime environment, it can be counted both once and multiple times. To make sure it's only counted once, materialize a named expression into a table.

{% endnote %}

Use cases:

* `SELECT RANDOM(1);`: Get one random value for the entire query and use it multiple times (to get multiple random values, you can pass various constants of any type).
* `SELECT RANDOM(1) FROM table;`: The same random number for each row in the table.
* `SELECT RANDOM(1), RANDOM(2) FROM table;`: Two random numbers for each row of the table, all the numbers in each of the columns are the same.
* `SELECT RANDOM(some_column) FROM table;`: Different random numbers for each row in the table.
* `SELECT RANDOM(some_column), RANDOM(some_column) FROM table;`: Different random numbers for each row of the table, but two identical numbers within the same row.
* `SELECT RANDOM(some_column), RANDOM(some_column + 1) FROM table;` or `SELECT RANDOM(some_column), RANDOM(other_column) FROM table;`: Two columns, with different numbers in both.

### Examples

```yql
SELECT
    Random(key) -- [0, 1)
FROM my_table;
```

```yql
SELECT
    RandomNumber(key) -- [0, Max<Uint64>)
FROM my_table;
```

```yql
SELECT
    RandomUuid(key) -- Uuid version 4
FROM my_table;
```

```yql
SELECT
    RANDOM(column) AS rand1,
    RANDOM(column) AS rand2, -- same as rand1
    RANDOM(column, 1) AS randAnd1, -- different from rand1/2
    RANDOM(column, 2) AS randAnd2 -- different from randAnd1
FROM my_table;
```

## Udf {#udf}

Builds a `Callable` given a function name and optional `external user types`, `RunConfig` and `TypeConfig`.

* `Udf(Foo::Bar)` — Function `Foo::Bar` without additional parameters.
* `Udf(Foo::Bar)(1, 2, 'abc')` — Call udf `Foo::Bar`.
* `Udf(Foo::Bar, Int32, @@{"device":"AHCI"}@@ as TypeConfig)(1, 2, 'abc')` — Call udf `Foo::Bar` with additional type `Int32` and specified `TypeConfig`.
* `Udf(Foo::Bar, "1e9+7" as RunConfig)(1, 'extended' As Precision)` — Call udf `Foo::Bar` with specified `RunConfig` and named parameters.
* `Udf(Foo::Bar, $parent as Depends)(1)` — Call udf `Foo::Bar` with specified computation dependency on specified node - since version [YQL 2025.03](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.03.md).

{% if feature_mapreduce %}

You can also specify additional settings as named arguments; their type must be `String` or numeric literal:

* Cpu - a factor describing how much CPU the udf consumes. Must be a positive number. The default value is "1". The higher this value, the more parallelism is required to call such a udf. Example: "4.5".
* ExtraMem - the additional memory required by the udf in bytes. The default value is "0".
  Supported formats:
  1. Value in bytes (non-negative integer)
  2. String representations with suffixes: "K", "M", "G" (for example, "2048M", "1G", "512K")

{% endif %}

### Signatures

```yql
Udf(Module::Function[, T1, T2, ..., T_N][, V1 as TypeConfig][, V2 as RunConfig][, D as Depends])
```

The first argument must name a function as `Module::Function`. The result is a UDF descriptor used to call that function, rather than a first-class `Callable` value. To pass it to a higher-order function, wrap the call in a lambda, for example `ListMap(["aaa"], ($s) -> ($match($s)))`, where `$match = Udf(Re2::Match, AsTuple("a+", NULL) AS RunConfig)`.

Where `T1`, `T2`, etc. are additional (`external`) user types.

### Examples

```yql
$IsoParser = Udf(DateTime2::ParseIso8601);
SELECT $IsoParser("2022-01-01");
```

```yql
SELECT Udf(Unicode::IsUtf)("2022-01-01")
```

```yql
$match = Udf(Re2::Match, AsTuple("a+", NULL) AS RunConfig);
SELECT $match("aaa"); -- true
```

{% if feature_mapreduce %}

```yql
SELECT Udf(Foo::Bar, 4.5 as Cpu, 100000000 as ExtraMem)(1);
```

```yql
SELECT Udf(Foo::Bar, "4.5" as Cpu, "100M" as ExtraMem)(1);
```

{% endif %}

## CurrentUtc... {#current-utc}

`CurrentUtcDate()`, `CurrentUtcDatetime()` and `CurrentUtcTimestamp()`: Getting the current date and/or time in UTC. The result data type is specified at the end of the function name.

The arguments are optional and work same as [RANDOM](#random).

### Examples

```yql
SELECT CurrentUtcDate();
```

```yql
SELECT CurrentUtcTimestamp(TableRow()) FROM my_table;
```



## CurrentTz... {#current-tz}

`CurrentTzDate()`, `CurrentTzDatetime()`, and `CurrentTzTimestamp()`: Get the current date and/or time in the [IANA time zone](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones) specified in the first argument. The result data type is specified at the end of the function name.

The arguments that follow are optional and work same as [RANDOM](#random).

### Examples

```yql
SELECT CurrentTzDate("Europe/Moscow");
```

```yql
SELECT CurrentTzTimestamp("Europe/Moscow", TableRow()) FROM my_table;
```

## AddTimezone

Adding the time zone information to the date/time in UTC. In the result of `SELECT` or after `CAST`, a `String` will be subject to the time zone rules used to calculate the time offset.

Arguments:

1. Date: the type is `Date`/`Datetime`/`Timestamp`.
2. [The IANA name of the time zone](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones).

Result type: `TzDate`/`TzDatetime`/`TzTimestamp`, depending on the input data type.

### Examples

```yql
SELECT AddTimezone(Datetime("2018-02-01T12:00:00Z"), "Europe/Moscow");
```

## RemoveTimezone

Removing the time zone data and converting the value to date/time in UTC.

Arguments:

1. Date: the type is `TzDate`/`TzDatetime`/`TzTimestamp`.

Result type: `Date`/`Datetime`/`Timestamp`, depending on the input data type.

### Examples

```yql
SELECT RemoveTimezone(TzDatetime("2018-02-01T12:00:00,Europe/Moscow"));
```



## Version {#version}

`Version()` returns a string describing the current version of the node processing the request. In some cases, such as during rolling upgrades, it might return different strings depending on which node processes the request. It does not accept any arguments.

### Examples

```yql
SELECT Version();
```

## CurrentLanguageVersion {#current-language-version}

`CurrentLanguageVersion()` returns a string describing the current version of the language selected for the current request if it is defined, or an empty string.

### Examples

```yql
SELECT CurrentLanguageVersion();
```


## MAX_OF, MIN_OF, GREATEST, and LEAST {#max-min}

Returns the minimum or maximum among N arguments. Those functions let you replace the SQL standard statement `CASE WHEN a < b THEN a ELSE b END` that would be too sophisticated for N more than two.

The argument types must be mutually castable and accept `NULL`.

`GREATEST` is a synonym for `MAX_OF` and `LEAST` is a synonym for `MIN_OF`.

### Examples

```yql
SELECT MIN_OF(1, 2, 3);
```



## AsTuple, AsStruct, AsList, AsDict, AsSet, AsListStrict, AsDictStrict and AsSetStrict {#as-container}

Creates containers of the applicable types. For container literals, [operator notation](#containerliteral) is also supported.

Specifics:

* The container elements are passed in arguments. Hence, the number of elements in the resulting container is equal to the number of arguments passed, except when the dictionary keys repeat.
* `AsTuple` and `AsStruct` can be called without arguments, and also the arguments can have different types.
* The field names in `AsStruct` are set using `AsStruct(field_value AS field_name)`.
* Creating a list requires at least one argument if you need to output the element types. To create an empty list with the given type of elements, use the function [ListCreate](list.md#list-create). You can create an empty list as an `AsList()` call without arguments. In this case, this expression will have the `EmptyList` type.
* Creating a dictionary requires at least one argument if you need to output the element types. To create an empty dictionary with the given type of elements, use the function [DictCreate](dict.md#dictcreate). You can create an empty dictionary as an `AsDict()` call without arguments, in this case, this expression will have the `EmptyDict` type.
* Creating a set requires at least one argument if you need to output element types. To create an empty set with the given type of elements, use the function [SetCreate](dict.md#setcreate). You can create an empty set as an `AsSet()` call without arguments, in this case, this expression will have the `EmptySet` type.
* `AsList` outputs the common type of elements in the list. A type error is raised in the case of incompatible types.
* `AsDict` separately outputs the common types for keys and values. A type error is raised in the case of incompatible types.
* `AsSet` outputs common types for keys. A type error is raised in the case of incompatible types.
* `AsListStrict`, `AsDictStrict`, `AsSetStrict` require the same type for their arguments.
* `AsDict` and `AsDictStrict` expect `Tuple` of two elements as arguments (key and value, respectively). If the keys repeat, only the value for the first key remains in the dictionary.
* `AsSet` and `AsSetStrict` expect keys as arguments.

### Examples

```yql
SELECT
  AsTuple(1, 2, "3") AS `tuple`,
  AsStruct(
    1 AS a,
    2 AS b,
    "3" AS c
  ) AS `struct`,
  AsList(1, 2, 3) AS `list`,
  AsDict(
    AsTuple("a", 1),
    AsTuple("b", 2),
    AsTuple("c", 3)
  ) AS `dict`,
  AsSet(1, 2, 3) AS `set`
```



## Container literals {#containerliteral}

Some containers support operator notation for their literal values:

* Tuple: `(value1, value2...)`;
* Structure: `<|name1: value1, name2: value2...|>`;
* List: `[value1, value2,...]`;
* Dictionary: `{key1: value1, key2: value2...}`;
* Set: `{key1, key2...}`.

In every case, you can use an insignificant trailing comma. For a tuple with one element, this comma is required: `(value1,)`.
For field names in the structure literal, you can use an expression that can be calculated at evaluation time, for example, string literals or identifiers (including those enclosed in backticks).

For nested lists, use [AsList](#as-container), for nested dictionaries, use [AsDict](#as-container), for nested sets, use [AsSet](#as-container), for nested tuples, use [AsTuple](#as-container), for nested structures, use [AsStruct](#as-container).

### Examples

```yql
$name = "computed " || "member name";
SELECT
  (1, 2, "3") AS `tuple`,
  <|
    `complex member name`: 2.3,
    b: 2,
    $name: "3",
    "inline " || "computed member name": false
  |> AS `struct`,
  [1, 2, 3] AS `list`,
  {
    "a": 1,
    "b": 2,
    "c": 3,
  } AS `dict`,
  {1, 2, 3} AS `set`
```



## Variant {#variant}

`Variant()` creates a variant value over a tuple or structure.

Arguments:

* Value
* String with a field name or tuple index
* Variant type

### Example

```yql
$var_type = Variant<foo: Int32, bar: Bool>;

SELECT
   Variant(6, "foo", $var_type) as Variant1Value,
   Variant(false, "bar", $var_type) as Variant2Value;
```

### Variant over a tuple

#### Tuple: several values together

A tuple (`Tuple`) combines several values into one. For example, you can pass a user ID and a name together as a single record:

```yql
$user = (42, "Alice");

SELECT
    $user.0 AS user_id,    -- 42
    $user.1 AS user_name;  -- "Alice"
```

`$user` holds both the number `42` and the string `"Alice"` at the same time. The parentheses create a tuple, and the order of the values determines their indexes: `.0` accesses the first element and `.1` accesses the second. Indexes start at zero.

`AS user_id` and `AS user_name` name the result columns. These names were chosen for the example: the tuple elements themselves have indexes, not these names.

Tuple elements can have different types. For example, `Tuple<Int32, String>` describes a tuple with two elements: an `Int32` number followed by a `String` value. This is a type description, while `(42, "Alice")` creates a concrete value.

#### Variant: one of the allowed values

Use a tuple when you need all the values at once. To store either a number or a string, use `Variant`.

`Variant` lets a variable hold a value of one of several predefined types. For example, a worker thread count setting could contain the number `8` or the string `"auto"`. The number specifies how many threads to use, while `"auto"` tells the application to choose automatically. This is an example of an application setting, not a built-in YDB setting.

The type `Variant<Int32, String>` can represent this value. It holds either a number or a string, along with an index identifying the selected type. The allowed choices are called alternatives and are numbered from zero: `0` corresponds to `Int32`, and `1` corresponds to `String`.

#### Creating a value

First, declare the allowed types, then create a value:

```yql
$setting_type = Variant<Int32, String>;
$setting = Variant("auto", "1", $setting_type);
```

The first line defines only the type; it does not store a setting yet. The second line creates a value. The arguments to `Variant()` are ordered as follows:

1. `"auto"`: the value to store.
1. `"1"`: the index of the selected alternative, which is `String` in this case.
1. `$setting_type`: the declared variant type.

Now `$setting` holds the string `"auto"` with index `1`. It contains no number. To store the number `8` using the same `$setting_type`, use `Variant(8, "0", $setting_type)`.

#### Reading a value

Access an alternative by placing its index after a dot. If a different alternative is selected, the result is `NULL`:

```yql
$setting_type = Variant<Int32, String>;
$setting = Variant("auto", "1", $setting_type);

SELECT
    $setting.1 AS mode,                   -- "auto"
    $setting.0 AS thread_count,           -- NULL
    Way($setting) AS alternative_index;   -- 1 (Uint32)
```

Here, `$setting.1` returns the string `"auto"`, and `$setting.0` returns `NULL` because no number was specified. `AS mode`, `AS thread_count`, and `AS alternative_index` assign arbitrary names to the result columns. They are not part of the `Variant` type.

[Way](#way) returns the index of the selected alternative. The application can use it to decide how to handle the setting: use the specified thread count or choose the count automatically. To handle each alternative directly in YQL, use [Visit](#visit).

Access through dot notation returns `Optional<T>`, where `T` is the type of the requested alternative. The index after the dot must be known at compile time. `Way()` returns the index as `Uint32`. `Variant()` takes the index as a string because the same argument is used for the field name in a variant over a structure.

## AsVariant {#asvariant}

`AsVariant()` creates a value of a [variant over a structure](../types/containers.md) including one field. This value can be implicitly converted to any variant over a structure that has a matching data type for this field name and might include more fields with other names.

Arguments:

* Value
* A string with the field name

### Example

```yql
SELECT
   AsVariant(6, "foo") as VariantValue
```

## Visit, VisitOrDefault {#visit}

Processes the possible values of a variant over a structure or tuple using the provided handler functions for each field/element of the variant.

### Signature

```yql
Visit(Variant<key1: K1, key2: K2, ...>, K1->R AS key1, K2->R AS key2, ...)->R
Visit(Variant<K1, K2, ...>, K1->R, K2->R, ...)->R

VisitOrDefault(Variant<K1, K2, ...>{Flags:AutoMap}, R, [K1->R, [K2->R, ...]])->R
VisitOrDefault(Variant<key1: K1, key2: K2, ...>{Flags:AutoMap}, R, [K1->R AS key1, [K2->R AS key2, ...]])->R
```

### Arguments

* For a variant over structure: accepts the variant as the positional argument and named arguments (handlers) corresponding to each field of the variant.
* For a variant over tuple: accepts the variant and handlers for each element of the variant as positional arguments.
* `VisitOrDefault` includes an additional positional argument (on the second place) for the default value, enabling the omission of certain handlers.

### Example

```yql
$vartype = Variant<num: Int32, flag: Bool, str: String>;
$handle_num = ($x) -> { return 2 * $x; };
$handle_flag = ($x) -> { return If($x, 200, 10); };
$handle_str = ($x) -> { return Unwrap(CAST(LENGTH($x) AS Int32)); };

$visitor = ($var) -> { return Visit($var, $handle_num AS num, $handle_flag AS flag, $handle_str AS str); };
SELECT
    $visitor(Variant(5, "num", $vartype)),                -- 10
    $visitor(Just(Variant(True, "flag", $vartype))),      -- Just(200)
    $visitor(Just(Variant("somestr", "str", $vartype))),  -- Just(7)
    $visitor(Nothing(OptionalType($vartype))),            -- Nothing(Optional<Int32>)
    $visitor(NULL)                                        -- NULL
;
```

## VariantItem {#variantitem}

Returns the value of a homogeneous variant (i.e., a variant containing fields/elements of the same type).

### Signature

```yql
VariantItem(Variant<key1: K, key2: K, ...>{Flags:AutoMap})->K
VariantItem(Variant<K, K, ...>{Flags:AutoMap})->K
```

### Example

```yql
$vartype1 = Variant<num1: Int32, num2: Int32, num3: Int32>;
SELECT
    VariantItem(Variant(7, "num2", $vartype1)),          -- 7
    VariantItem(Just(Variant(5, "num1", $vartype1))),    -- Just(5)
    VariantItem(Nothing(OptionalType($vartype1))),       -- Nothing(Optional<Int32>)
    VariantItem(NULL)                                    -- NULL
;
```

## Way {#way}

Returns an active field (active index) of a variant over a struct (tuple).

### Signature

```yql
Way(Variant<key1: K1, key2: K2, ...>{Flags:AutoMap})->Utf8
Way(Variant<K1, K2, ...>{Flags:AutoMap})->Uint32
```

### Example

```yql
$vr = Variant(1, "0", Variant<Int32, String>);
$vrs = Variant(1, "a", Variant<a:Int32, b:String>);
SELECT Way($vr);  -- 0
SELECT Way($vrs); -- "a"
```

## DynamicVariant {#dynamic_variant}

Creates a homogeneous variant instance (i.e. containing fields/elements of the same type), where the variant index or field can be set dynamically. If the index or field name does not exist, `NULL` will be returned.
The inverse function is [VariantItem](#variantitem).

### Signature

```yql
DynamicVariant(item:T,index:Uint32?,Variant<T, T, ...>)->Optional<Variant<T, T, ...>>
DynamicVariant(item:T,index:Utf8?,Variant<key1: T, key2: T, ...>)->Optional<Variant<key1: T, key2: T, ...>>
```

### Example

```yql
$dt = Int32;
$tvt = Variant<$dt,$dt>;
SELECT ListMap([(10,0u),(20,2u),(30,NULL)],($x)->(DynamicVariant($x.0,$x.1,$tvt))); -- [0: 10,NULL,NULL]

$dt = Int32;
$svt = Variant<x:$dt,y:$dt>;
SELECT ListMap([(10,'x'u),(20,'z'u),(30,NULL)],($x)->(DynamicVariant($x.0,$x.1,$svt))); -- [x: 10,NULL,NULL]

```

## Enum {#enum}

`Enum()` creates an enumeration value.

Arguments:

* A string with the field name
* Enumeration type

### Example

```yql
$enum_type = Enum<Foo, Bar>;
SELECT
   Enum("Foo", $enum_type) as Enum1Value,
   Enum("Bar", $enum_type) as Enum2Value;
```

## AsEnum {#asenum}

`AsEnum()` creates a value of [enumeration](../types/containers.md) including one element. This value can be implicitly cast to any enumeration containing such a name.

Arguments:

* A string with the name of an enumeration item

### Example

```yql
SELECT
   AsEnum("Foo");
```



## AsTagged, Untag {#as-tagged}

Wraps the value in the [Tagged data type](../types/special.md) with the specified tag, preserving the physical data type. `Untag`: The reverse operation.

Required arguments:

1. Value of any type.
2. Tag name.

Returns a copy of the value from the first argument with the specified tag in the data type.

Examples of use cases:

* Returns to the client's web interface the media files from BASE64-encoded strings{% if feature_webui %}. Tag support in the YQL Web UI [is described here](../interfaces/web_tagged.md){% endif %}.

{% if feature_mapreduce %}* Prevent passing of invalid values at the boundaries of UDF calls.{% endif %}

* Additional refinements at the level of returned columns types.



{% if feature_bulk_tables %}

## TablePath {#tablepath}

Access to the current table name, which might be needed when you use [CONCAT](../syntax/select/concat.md#concat), [RANGE](../syntax/select/concat.md#range), and other related functions.

No arguments. Returns a string with the full path or an empty string and warning when used in an unsupported context (for example, when working with a subquery or a range of 1000+ tables).

{% note info %}

The [TablePath](#tablepath), [TableName](#tablename), and [TableRecordIndex](#tablerecordindex) functions don't support temporary and anonymous tables (they return an empty string or 0 for [TableRecordIndex](#tablerecordindex)).
These functions are calculated when [executing](../syntax/select/index.md#selectexec) projections in `SELECT`, and by that time the current table may already be temporary.
To avoid such a situation, create a subquery for calculating these functions, as shown in the second example below.

{% endnote %}

### Examples

```yql
SELECT TablePath() FROM CONCAT(table_a, table_b);
```

```yql
SELECT key, tpath_ AS path FROM (SELECT a.*, TablePath() AS tpath_ FROM RANGE(`my_folder`) AS a)
WHERE key IN $subquery;
```

## TableName {#tablename}

Get the table name based on the table path. You can obtain the path using the [TablePath](#tablepath) function or as the `Path` column when using the table function [FOLDER](../syntax/select/folder.md).

Optional arguments:

* Path to the table, `TablePath()` is used by default (see also its limitations).
* Specifying the system ("yt") whose rules are used to determine the table name. You need to specify the system only if [USE](../syntax/use.md) doesn't specify the current cluster.

### Examples

```yql
USE cluster;
SELECT TableName() FROM CONCAT(table_a, table_b);
```

```yql
SELECT TableName(Path, "yt") FROM cluster.FOLDER(folder_name);
```

## TableRecordIndex {#tablerecordindex}

Access to the current sequence number of a row in the physical source table, **starting from 1** (depends on the storage implementation).

No arguments. When used in combination with [CONCAT](../syntax/select/concat.md#concat), [RANGE](../syntax/select/concat.md#range) and other similar mechanisms, numbering restarts for each input table. If used in an incorrect context, it returns 0.

### Example

```yql
SELECT TableRecordIndex() FROM my_table;
```



{% endif %}

## TableRow{% if feature_join %}, JoinTableRow{% endif %} {#tablerow}

Getting the entire table row as a structure. No arguments{% if feature_join %}. `JoinTableRow` in case of `JOIN` always returns a structure with table prefixes{% endif %}.

### Example

```yql
SELECT TableRow() FROM my_table;
```



{% if feature_mapreduce %}

## FileContent and FilePath {#file-content-path}

Both the [console](../interfaces/cli.md) and [web](../interfaces/web.md) interfaces let you "attach" arbitrary named files to your query. With these functions, you can use the name of the attached file to get its contents or the path in the sandbox, and then use it as you like in the query.

The `FileContent` and `FilePath` argument is a string with an alias.

### Examples

```yql
SELECT "Content of "
  || FilePath("my_file.txt")
  || ":\n"
  || FileContent("my_file.txt");
```

## FolderPath {#folderpath}

Getting the path to the root of a directory with several "attached" files with the common prefix specified.

The argument is a string with a prefix among aliases.

See also [PRAGMA File](../syntax/pragma.md#file) and [PRAGMA Folder](../syntax/pragma.md#folder).

### Examples

```yql
PRAGMA File("foo/1.txt", "http://url/to/somewhere");
PRAGMA File("foo/2.txt", "http://url/to/somewhere/else");
PRAGMA File("bar/3.txt", "http://url/to/some/other/place");

SELECT FolderPath("foo"); -- The directory at the return path will
                          -- include the files 1.txt and 2.txt downloaded from the above links
```

## ParseFile

Get a list of values from the attached text file. It can be combined with [IN](../syntax/expressions.md#in), attaching the file by URL (see the instruction for attaching files in the {% if feature_webui %}[web interface](../interfaces/web.md#attach) and the {% endif %} [client](../interfaces/cli.md#attach)).

Only one file format is supported: one value per line.{% if feature_udf_noncpp %} For something more sophisticated, for now you have to write a small UDF in [Python](../udf/python.md) or [JavaScript](../udf/javascript.md). {% endif %}

Two required arguments:

1. List cell type: only strings and numeric types are supported.
2. The name of the attached file.

{% note info %}

The return value is a lazy list. For repeat use, wrap it in the function [ListCollect](list.md#listcollect)

{% endnote %}

### Examples

```yql
SELECT ListLength(ParseFile("String", "my_file.txt"));
```

```yql
SELECT * FROM my_table
WHERE int_column IN ParseFile("Int64", "my_file.txt");
```



## WeakField {#weakfield}

Fetches a table column from a strong schema, if it is in a strong schema, or from the `_other` and `_rest` fields. If the value is missing, it returns `NULL`.

Syntax: `WeakField([<table>.]<field>, <type>[, <default_value>])`.

The default value is used only if the column is missing in the data schema. To use the default value in any case, use [COALESCE](#coalesce).

### Examples

```yql
SELECT
    WeakField(my_column, String, "no value"),
    WeakField(my_table.other_column, Int64)
FROM my_table;
```



{% endif %}

## Ensure... {#ensure}

Checking for the user conditions:

* `Ensure()`: Checking whether the predicate is true at query execution.
* `EnsureType()`: Checking that the expression type exactly matches the specified type.
* `EnsureConvertibleTo()`: A soft check of the expression type (with the same rules as for implicit type conversion).

If the check fails, the entire query fails.

Arguments:

1. An expression that will result from a function call if the check is successful. It's also checked for the data type in the corresponding functions.
2. Ensure uses a Boolean predicate that is checked for being `true`. The other functions use the data type that can be obtained using the [relevant functions](types.md), or a string literal with a [text description of the type](../types/type_string.md).
3. An optional string with an error comment to be included in the overall error message when the query is complete. The data itself can't be used for type checks, since the data check is performed at query validation (or can be an arbitrary expression in the case of Ensure).

{% if backend_name != "YDB" %}

To check the conditions based on the final calculation result, it's convenient to combine Ensure with [DISCARD SELECT](../syntax/discard.md).

{% endif %}

Ensure is not guaranteed to evaluate, if the program's result does not depend on its return value. In particular, you should not use singular types as the first argument to Ensure such as `Null`,`Void`,`EmptyList`,`EmptyDict` or empty `Struct`/`Tuple`.

### Examples

```yql
SELECT Ensure(
    value,
    value < 100,
    "value out or range"
) AS value FROM my_table;
```

```yql
SELECT EnsureType(
    value,
    TypeOf(other_value),
    "expected value and other_value to be of same type"
) AS value FROM my_table;
```

```yql
SELECT EnsureConvertibleTo(
    value,
    Double?,
    "expected value to be numeric"
) AS value FROM my_table;
```

## WithSideEffects, WithSideEffectsMode {#side_effects}

### Signature

```yql
WithSideEffects(T)->T
WithSideEffectsMode(T, mode:string)->T
```

The functions are available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md).
The `WithSideEffects` or `WithSideEffectsMode` function returns its first argument. The function is a requirement for the optimizer and marks the inner expression (usually a UDF call) as containing side effects.

A side effect is:

* An effect of one function call on another other than through passing data in arguments – for example, through some global state;
* Observable behavior outside YQL during query execution – for example, reading/writing data in external systems.

A side effect is not:

* UDF counters and logs exposed by the ABI. In other words, optimizations are allowed that will change the values ​​of these counters or log entries at the expense of a different number of UDF calls;
* Query execution error.

For evaluations reached during query execution, the optimizer should not remove the evaluation of such an expression, and generally should not change the number of its evaluations, if it depends, for example, on each row of a table.

This annotation does not force an unused named expression to be evaluated: SQL translation may discard it. If the call must run, consume its result in an evaluated part of the query, for example with `SELECT WithSideEffects($write())`, where `$write` is your function with a side effect.

In Table Service, the `mode` argument must be a string literal. Query Service also accepts an expression evaluable during query compilation. A non-literal argument uses `EvaluateAtom`, which Table Service does not support even when the expression is constant.

Possible values ​​of mode:

* `General` - all kinds of side effects are allowed, common subexpression removal is not possible;
* `SemilatticeRT` - only idempotent and commutative side effects are allowed, and the expression result can be evaluated once and reused, which allows common subexpression removal;
* `None` - no side effects are allowed outside the expression.

The `WithSideEffects` function is a shorthand for calling the `WithSideEffectsMode` function with mode equal to `General`.

A typical example of a `General` side effect is to perform an `UPDATE` to another system, and return the number of records changed as the expression result.
A typical example of a `SemilatticeRT` side effect is to perform an `UPSERT` to a table with no non-key columns (which is an idempotent and commutative action), and return the number of records sent as the expression result.

### Example

```yql
SELECT WithSideEffects(MyModule::Func(...)) FROM table
```

## ToDynamicLinear

### Signature

```yql
ToDynamicLinear(Linear<T>)->DynamicLinear<T>
```

This function is available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md).
The `ToDynamicLinear` function converts a value from a static [linear](../types/linear.md) type to a dynamic type.

## FromDynamicLinear

### Signature

```yql
FromDynamicLinear(DynamicLinear<T>)->Linear<T>
```

This function is available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md).
The `FromDynamicLinear` function converts a value from a dynamic [linear](../types/linear.md) type to a static type.

## LinearDestroy

### Signature

```yql
LinearDestroy(T, [Linear<U1>...])->T
```

This function is available since version [YQL 2025.05](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.05.md).
The function returns its first argument, consuming zero or more values ​​of the [linear](../types/linear.md) types listed after the first argument.

## AsErased, PeekErased {#type_erasure}

### Signature

```yql
AsErased(T)->Resource<_Erased>
PeekErased(Resource<_Erased>, type U)->Optional<U>
```

Functions are available since version [YQL 2026.02](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2026.02.md).

The `AsErased` function erases the value type, converting any input type to a fixed type. Passing a [Linear](../types/linear.md) type to `AsErased` is prohibited (but `DynamicLinear` type can be used).
The `PeekErased` function checks whether the original type strictly matches the specified one. If the types do not match, an empty `Optional` is returned; otherwise, the filled-in value of the original type is returned.

A typical use for these functions is to construct recursive functions and/or data. For example, a tree node type and its creation function might look like this:

```yql
$erased = TypeOf(AsErased(NULL));
$nodeType = Struct<value: String, left: Optional<$erased>, right: Optional<$erased>>;

$makeNode = ($value, $left, $right) -> {
    RETURN CAST(
        <|
            value: $value,
            left: if($left IS NOT NULL, AsErased($left)),
            right: if($right IS NOT NULL, AsErased($right))
        |> AS $nodeType
    );
};
```

### Example

```yql
$e = AsErased(1);
SELECT PeekErased($e, Int32), -- 1
       PeekErased($e, String) -- NULL
```

## Block

To use linear values, check the [language version selected by the server](../types/linear.md). Use at least the version required by the function you call.

### Signature

```yql
Block(lambda((dependsOnArgument)->T))->T
```

This function was introduced upstream in [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2025.04.md).
In this {{ backend_name }} branch, `Block` also works with the default selected language version.

The `Block` function evaluates a lambda with one argument (whose type is unspecified, as it should only be used as a dependent node) and returns its output value.
Dependent nodes are those used to control the evaluation of nondeterministic functions such as [Random](#random) or functions that produce values ​​of [linear](../types/linear.md) types.

### Example

```yql
SELECT Block(($arg)->{
    $dict = ToMutDict({'key1':123}, $arg); -- use a dependent node when creating a linear value
    $dict = MutDictInsert($dict, 'key2', 456);
    return FromMutDict($dict);
}); -- {'key1':123, 'key2': 456}
```



{% if feature_codegen %}

## EvaluateExpr, EvaluateAtom {#evaluate_expr_atom}

{% if backend_name == "YDB" %}

`EvaluateExpr` evaluates an expression during query compilation and substitutes the result as a literal. Constant expressions are supported in both Query Service and Table Service. For example, you can precompute a value for a filter or a row limit.

The only argument must be evaluable during compilation: it cannot depend on column values of the current row or parameters declared with `DECLARE`. Supplying the parameter at execution time does not make its value available during compilation. This restriction applies to both APIs.

`EvaluateAtom` evaluates names, such as a table name in a [named expression](../syntax/expressions.md#named-nodes). The name must be computed during compilation and cannot depend on column values or parameters declared with `DECLARE`. Use Query Service for names computed from string expressions during compilation; Table Service does not support `EvaluateAtom`.

For a table name in Query Service, SQL adds `EvaluateAtom` implicitly: use `$t = "review" || "_table"; SELECT * FROM $t;` for an existing table `review_table`. Do not wrap `$t` in an explicit `EvaluateAtom` call in this position. Parameters declared with `DECLARE` are unavailable during this compilation step.

### Examples

```yql
SELECT EvaluateExpr(2 + 2) AS value; -- 4
```

In Query Service, the name of an existing table `my_table` can be computed from a string expression:

```yql
$table = "my_" || "table";
SELECT * FROM $table;
```

{% else %}

Evaluate an expression before the start of the main calculation and input its result to the query as a literal (constant). In many contexts, where only a constant would be expected in standard SQL (for example, in table names, in the number of rows in [LIMIT](../syntax/select/limit_offset.md), and so on), this functionality is implicitly enabled automatically.

EvaluateExpr can be used where the grammar already expects an expression. For example, you can use it to:

* Round the current time to days, weeks, or months and insert it into the query to ensure correct query caching, although usually when [functions are used to get the current time](#current-utc), query caching is completely disabled.
* Run a heavy calculation with a small result once per query instead of once per job.

{% if backend_name == "YT" %}

EvaluateAtom lets you dynamically create an [atom](../types/special.md), but since atoms are mainly controlled from a lower [s-expressions](/docs/s_expressions/functions) level, it's generally not recommended to use this function directly.

{% endif %}

The only argument for both functions is the expression for calculation and substitution.

Restrictions:

* The expression must not trigger MapReduce operations.

### Examples

```yql
$now = CurrentUtcDate();
SELECT EvaluateExpr(
    DateTime::MakeDate(DateTime::StartOfWeek($now)
    )
);
```



{% endif %}

{% endif %}

## Literals of primitive types {#data-type-literals}

For primitive types, you can create literals based on string literals.

### Syntax

`<Primitive type>( <string>[, <additional attributes>] )`

Unlike `CAST("myString" AS MyType)`:

* The check for literal's castability to the desired type occurs at validation.
* The result is non-optional.

The `<string>` argument must be a string literal. Expressions, including variables, columns, query parameters, and function results, are not supported. To convert a value at query execution time, use `CAST(expression AS <Primitive type>)`. For example, convert a computed `String` to `Uuid` using `CAST(expression AS Uuid)`, not `Uuid(expression)`.

```yql
$uuid = Uuid("550e8400-e29b-41d4-a716-446655440000");
$uuidAsString = CAST($uuid AS String);

SELECT CAST($uuidAsString AS Uuid) = $uuid; -- true
```

For the data types `Date`, `Datetime`, `Timestamp`, and `Interval`, literals are supported only in the format corresponding to [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601). `Interval` has the following differences from the standard:

* It supports the negative sign for shifts to the past.
* Microseconds can be expressed as fractional parts of seconds.
* You can't use units of measurement exceeding one week.
* The options with the beginning/end of the interval and with repetitions, are not supported.

For the data types `TzDate`, `TzDatetime`, `TzTimestamp`, literals are also set in the format meeting [ISO 8601](https://en.wikipedia.org/wiki/ISO_8601), but instead of the optional Z suffix, they specify the [IANA name of the time zone](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones), separated by comma (for example, GMT or Europe/Moscow).

{% include [decimal args](../_includes/decimal_args.md) %}

{% include [x](../_includes/type_literals_examples.md) %}



{% if feature_webui %}

## Access to the metadata of the current operation {#metadata}

When you run YQL operations via the web interface or HTTP API, you get access to the following data:

* `CurrentOperationId()`: The private ID of the operation.
* `CurrentOperationSharedId()`: The public ID of the operation.
* `CurrentAuthenticatedUser()`: The username of the current user.

No arguments.

If this data is missing, for example, when you run operations in the embedded mode, the functions return an empty string.

### Examples

```yql
SELECT
    CurrentOperationId(),
    CurrentOperationSharedId(),
    CurrentAuthenticatedUser();
```



{% endif %}

## ToBytes and FromBytes {#to-from-bytes}

Conversion of [primitive data types](../types/primitive.md) to a string with their binary representation and back. Numbers are represented in the [little endian](https://en.wikipedia.org/wiki/Endianness#Little-endian) format.

### Examples

```yql
SELECT
    ToBytes(123), -- "{\u0000\u0000\u0000"
    String::HexEncode(ToBytes(123)) -- "7B000000"
    FromBytes(
        "\xd2\x02\x96\x49\x00\x00\x00\x00",
        Uint64
    ); -- 1234567890ul
```



## ByteAt {#byteat}

Getting the byte value inside a string at an index counted from the beginning of the string. If an invalid index is specified, `NULL` is returned.

Arguments:

1. String: `String` or `Utf8`.
2. Index: `Uint32`.

### Examples

```yql
SELECT
    ByteAt("foo", 0), -- 102
    ByteAt("foo", 1), -- 111
    ByteAt("foo", 9); -- NULL
```



## ...Bit {#bitops}

`TestBit()`, `ClearBit()`, `SetBit()` and `FlipBit()`: Test, clear, set, or flip a bit in an unsigned number using the specified bit sequence number.

Arguments:

1. An unsigned number that's subject to the operation. `TestBit` is also implemented for strings (see the description below).
2. Number of the bit.

`TestBit` returns `true/false`. The other functions return a copy of their first argument with the corresponding conversion.

`TestBit` works the following way for the string argument:

1. For the second argument (the number of the bit) the corresponding byte **from the beginning of the string** is chosen.
2. Next, the bit within that byte is selected. Bytes and bits are numbered from 0; bits are counted from the least significant bit.

For string input, validate that the bit index is less than `2^35`: the byte offset `index >> 3` is converted to `Uint32`, so larger indexes wrap around instead of reliably identifying a bit outside the string.

### Examples

```yql
SELECT
    TestBit(1u, 0), -- true
    TestBit('a\x10', 12), -- true (second byte, bit index 4, counting from 0)
    SetBit(8u, 0); -- 9
```



## Abs {#abs}

The absolute value of the number.

### Examples

```yql
SELECT Abs(-123); -- 123
```



## Just {#optional-ops}

`Just()`: Change the value's data type to [optional](../types/optional.md) from the current data type (i.e.,`T` is converted to `T?`).

The reverse operation is [Unwrap](#optional-ops).

### Examples

```yql
SELECT
  Just("my_string"); --  String?
```

## AsOptional {#asoptional}

Available since version [YQL 2026.01](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/en/changelog/2026.01.md). Adds the ability to contain `NULL` to the passed value. If the value's type is already optional, PostgreSQL type or `NULL`, it returns the value unchanged. Otherwise, it wraps the value in [Just](#optional-ops). Unlike [Just](#optional-ops), it does not add an additional level of nesting for already optional values.

### Examples

```yql
SELECT
  AsOptional(42), -- Just(42)
  AsOptional(NULL), -- NULL
  AsOptional(Just(42)), -- Just(42)
  AsOptional(1p); -- 1p
```

## Unwrap {#unwrap}

`Unwrap()`: Converting the [optional](../types/optional.md) value of the data type to the relevant non-optional type, raising a runtime error if the data is `NULL`. This means that `T?` becomes `T`.

If the value isn't [optional](../types/optional.md), then the function returns its first argument unchanged.

Arguments:

1. Value to be converted.
2. An optional string with a comment for the error text.

Reverse operation is [Just](#optional-ops).

### Examples

```yql
$value = Just("value");

SELECT Unwrap($value, "Unexpected NULL for $value");
```

## Nothing {#nothing}

`Nothing()`: Create an empty value for the specified [Optional](../types/optional.md) data type.

### Examples

```yql
SELECT
  Nothing(String?); -- an empty (NULL) value with the String? type
```

[Learn more about ParseType and other functions for data types](types.md).



## Callable {#callable}

Create a callable value with the specified signature from a lambda function. It's usually used to put callable values into containers.

Arguments:

1. Type.
2. Lambda function.

### Examples

```yql
$lambda = ($x) -> {
    RETURN CAST($x as String)
};

$callables = AsTuple(
    Callable(Callable<(Int32)->String>, $lambda),
    Callable(Callable<(Bool)->String>, $lambda),
);

SELECT $callables.0(10), $callables.1(true);
```



## Pickle, Unpickle {#pickle}

`Pickle()` and `StablePickle()` serialize an arbitrary object into a sequence of bytes, if possible. Typical non-serializable objects are Callable and Resource. The serialization format is not versioned and can be used within a single query. For the Dict type, the StablePickle function pre-sorts the keys, and for Pickle, the order of dictionary elements in the serialized representation isn't defined.

`Unpickle()` is the inverse operation (deserialization), where with the first argument being the data type of the result and the second argument is the string with the result of `Pickle()` or `StablePickle()`.

### Examples

{% if feature_tablesample==true %}
```yql
SELECT *
FROM my_table
WHERE Digest::MurMurHash32(
        Pickle(TableRow())
    ) %10 ==0; -- actually, it is better to use TABLESAMPLE

$buf = Pickle(123);
SELECT Unpickle(Int32, $buf);
```
{% else %}
```yql
SELECT *
FROM my_table
WHERE Digest::MurMurHash32(
        Pickle(TableRow())
    ) % 10 == 0;

$buf = Pickle(123);
SELECT Unpickle(Int32, $buf);
```
{% endif %}


## StaticMap

Transforms a structure or tuple by applying a lambda function to each item.

Arguments:

* Structure or tuple.
* Lambda for processing items.

Result: a structure or tuple with the same number and naming of items as in the first argument, and with item data types determined by lambda results.

### Examples

```yql
SELECT *
FROM (
    SELECT
        StaticMap(TableRow(), ($item) -> {
            return CAST($item AS String);
        })
    FROM my_table
) FLATTEN COLUMNS; -- converting all columns to rows
```



## StaticZip

Merges structures or tuples element-by-element. All arguments (one or more) must be either structures with the same set of fields or tuples of the same length.
The result will be a structure or tuple, respectively.
Each item of the result is a tuple comprised of items taken from arguments.

### Examples

```yql
$one = <|k1:1, k2:2.0|>;
$two = <|k1:3.0, k2:4|>;

-- Adding two structures item-by-item
SELECT StaticMap(StaticZip($one, $two), ($tuple)->($tuple.0 + $tuple.1)) AS sum;
```



## StaticFold, StaticFold1 {#staticfold}

```yql
StaticFold(obj:Struct/Tuple, initVal, updateLambda)
StaticFold1(obj:Struct/Tuple, initLambda, updateLambda)
```

Left fold over struct/tuple elements.
The folding of tuples is done in order from the element with the lower index to the element with the larger one; for structures, the order is not guaranteed.

- `obj` - object to fold
- `initVal` - _(for StaticFold)_ initial fold state
- `initLambda` - _(for StaticFold1)_ lambda that produces initial fold state from the first element
- `updateLambda` - lambda that produces the new state (arguments are the next element and the previous state)


`StaticFold(<|key_1:$el_1, key_2:$el_2, ..., key_n:$el_n|>, $init, $f)` transforms into:

```yql
$f($el_n, ...$f($el_2, $f($init, el_1))...)
```

`StaticFold1(<|key_1:$el_1, key_2:$el_2, ..., key_n:$el_n|>, $f0, $f)`:

```yql
$f($el_n, ...$f($el_2, $f($f0($init), el_1))...)
```

`StaticFold1(<||>, $f0, $f)` returns `NULL`.

Works with tuples in the same way.


## AggregationFactory {#aggregationfactory}

Create a factory for [aggregation functions](aggregation.md) to separately describe the methods of aggregation and data types subject to aggregation.

Arguments:

1. A string in double quotes with the name of an aggregate function, for example ["MIN"](aggregation.md#min-max).
2. Optional parameters of the aggregate function that are data-independent. For example, the percentile value in [PERCENTILE](aggregation.md#percentile-median).

The resulting factory can be used as the second parameter of the function [AGGREGATE_BY](aggregation.md#aggregate-by).
If the aggregate function is applied to two columns instead of one, as, for example, [MIN_BY](aggregation.md#max-min-by), then in [AGGREGATE_BY](aggregation.md#aggregate-by), the first argument passes a `Tuple` of two values. See more details in the description of the applicable aggregate function.

### Examples

```yql
$factory = AggregationFactory("MIN");
SELECT
    AGGREGATE_BY (value, $factory) AS min_value -- apply the MIN aggregation to the "value" column
FROM my_table;
```

## AggregateTransformInput {#aggregatetransform}

`AggregateTransformInput()` converts an [aggregation factory](aggregation.md), for example, obtained using the [AggregationFactory](#aggregationfactory) function, to other factory, in which the specified transformation of input items is performed before starting aggregation.

Arguments:

1. Aggregation factory.
2. A lambda function with one argument that converts an input item.

### Examples

```yql
$f = AggregationFactory("sum");
$g = AggregateTransformInput($f, ($x) -> (cast($x as Int32)));
$h = AggregateTransformInput($f, ($x) -> ($x * 2));
SELECT ListAggregate([1,2,3], $f); -- 6
SELECT ListAggregate(["1","2","3"], $g); -- 6
SELECT ListAggregate([1,2,3], $h); -- 12
```

## AggregateTransformOutput {#aggregatetransformoutput}

`AggregateTransformOutput()` converts an [aggregation factory](aggregation.md), for example, obtained using the [AggregationFactory](#aggregationfactory) function, to other factory, in which the specified transformation of the result is performed after ending aggregation.

Arguments:

1. Aggregation factory.
2. A lambda function with one argument that converts the result.

### Examples

```yql
$f = AggregationFactory("sum");
$g = AggregateTransformOutput($f, ($x) -> ($x * 2));
SELECT ListAggregate([1,2,3], $f); -- 6
SELECT ListAggregate([1,2,3], $g); -- 12
```

## AggregateFlatten {#aggregateflatten}

Adapts a factory for [aggregation functions](aggregation.md), for example, obtained using the [AggregationFactory](#aggregationfactory) function in a way that allows aggregation of list input items. This operation is similar to [FLATTEN LIST BY](../syntax/select/flatten.md): Each list item is aggregated.

Arguments:

1. Aggregation factory.

### Examples

```yql
$i = AggregationFactory("AGGREGATE_LIST_DISTINCT");
$j = AggregateFlatten($i);
SELECT AggregateBy(x, $j) from (
   select [1,2] as x
   union all
   select [2,3] as x
); -- [1, 2, 3]
```



{% if tech %}

## YQL::, s-expressions {#s-expressions}

For the full list of internal YQL functions, see the [documentation for s-expressions](/docs/s_expressions/functions), an alternative low-level YQL syntax. Any of the functions listed there can also be called from the SQL syntax by adding the `YQL::` prefix to its name. However, we don't recommend doing this, because this mechanism is primarily intended to temporarily bypass possible issues and for internal testing purposes.

If the function is available in SQL syntax without the `YQL::` prefix, then its behavior may differ from the same-name function from the s-expressions documentation, if any.



{% endif %}
