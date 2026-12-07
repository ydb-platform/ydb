# Functions for JSON

<!-- markdownlint-disable no-trailing-punctuation -->

**JSON** is a loosely schematized [data format](https://www.json.org), represented in YQL by the `Json` type. Unlike relational tables, JSON can store data for which no schema is defined. Here is an example of a valid JSON:

```json
[
    {
        "name": "Jim Holden",
        "age": 30
    },
    {
        "name": "Naomi Nagata",
        "age": "twenty years old"
    }
]
```

Even though in the first object the `age` field has the `Number` type (`"age": 30`), and in the second one it has the `String` type (`"age": "twenty years old"`), this is a fully valid JSON.

To work with JSON, YQL implements a subset of the [SQL support for JavaScript Object Notation (JSON)](https://www.iso.org/standard/67367.html) standard, which is part of the common ANSI SQL standard.

## Cookbook

```yql
$json = CAST(@@{
    "friends": [
        {
            "name": "James Holden",
            "age": 35
        },
        {
            "name": "Naomi Nagata",
            "age": 30
        }
    ]
}@@ AS Json);

SELECT
    JSON_EXISTS($json, "$.friends[*].name"), -- True,
    JSON_VALUE($json, "$.friends[0].age"), -- "35" (type Utf8?)
    JSON_QUERY($json, "$.friends[0]"); -- {"name": "James Holden", "age": 35}

```

### Accessing a field in the database

In tables, data can be stored in JSON or in a string representation. The `JSON_*` functions expect JSON as input. To convert `String->JSON`, use the `CAST` function, for example `CAST (my_string AS JSON)`.

## JsonPath

Values inside JSON are accessed using a query language called JsonPath. All functions for working with JSON accept a JsonPath query as an argument.

Let's look at an example right away. Suppose we have a JSON:

```json
{
    "comments": [
        {
            "id": 123,
            "text": "A whisper will do, if it's all that you can manage."
        },
        {
            "id": 456,
            "text": "My life has become a single, ongoing revelation that I haven’t been cynical enough."
        }
    ]
}
```

Then, to get the text of the second comment, we can write the following JsonPath query:

```yql
$.comments[1].text
```

In this query:

1. `$` is a way to access the entire JSON
2. `$.comments` accesses the `comments` key of the JSON object
3. `$.comments[1]` accesses the second element of the JSON array (element numbering starts from 0)
4. `$.comments[1].text` accesses the `text` key of the JSON object
5. Execution result: `"My life has become a single, ongoing revelation that I haven’t been cynical enough."`

### Quick reference

| Operation                                | Example                                          |
|-----------------------------------------|-------------------------------------------------|
| Retrieving a JSON object key               | `$.key`                                         |
| Retrieving all JSON object keys          | `$.*`                                           |
| Accessing an array element            | `$[25]`                                         |
| Retrieving an array subsegment           | `$[2 to 5]`                                     |
| Accessing the last array element | `$[last]`                                       |
| Accessing all array elements     | `$[*]`                                          |
| Unary operations                        | `- 1`                                           |
| Binary operations                       | `(12 * 3) % 4 + 8`                              |
| Accessing a variable                  | `$variable`                                     |
| Logical operations                     | `(1 > 2) &#124;&#124; (3 <= 4) && ("string" == "another")` |
| Matching a regular expression      | `$.name like_regex "^[A-Za-z]+$"`               |
| Checking the string prefix                | `$.name starts with "Bobbie"`                   |
| Checking if a path exists             | `exists ($.profile.name)`                       |
| Checking a Boolean expression for null     | `($.age > 20) is unknown`                       |
| Filtering values                     | `$.friends ? (@.age >= 18 && @.gender == "male")` |
| Getting the value type                 | `$.name.type()`                                 |
| Getting the array size               | `$.friends.size()`                              |
| Converting a string to a number           | `$.number.double()`                             |
| Rounding a number up                  | `$.number.ceiling()`                            |
| Rounding a number down                   | `$.number.floor()`                              |
| Absolute value of a number               | `$.number.abs()`                                |
| Getting key-value pairs from an object  | `$.profile.keyvalue()`                          |

### Data model

The result of executing all JsonPath expressions is a sequence of JSON values. For example:

- The result of the `"Bobbie"` expression is a sequence of length 1 with the only element `"Bobbie"`.
- The result of the `$` expression (taking the entire JSON object) on JSON `[1, 2, 3]` is `[1, 2, 3]`. A sequence of 1 element, the array `[1, 2, 3]`
- The result of the `$[*]` expression (retrieving all array elements) on JSON `[1, 2, 3]` is `1, 2, 3`. A sequence of three elements `1`, `2`, and `3`

If the input sequence consists of multiple values, some operations are performed for each element (for example, accessing a JSON object key). However, other operations require a sequence of one element as input (for example, binary arithmetic operations).

The behavior of a specific operation is described in the corresponding section of the documentation.

### Execution mode

JsonPath supports two execution modes, `lax` and `strict`. Setting the mode is optional; by default, `lax` is used. The mode is specified at the beginning of a query, for example: `strict $.key`.

The behavior for each mode is described in the section on the corresponding JsonPath operations.

#### Automatic array unpacking

When accessing a JSON object key in `lax` mode, arrays are automatically unpacked.

##### Example

```json
[
    {
        "key": 123
    },
    {
        "key": 456
    }
]
```

The `lax $.key` query executes successfully with the result `123, 456`. Since `$` is an array, it's automatically unpacked, and accessing the `$.key` JSON object key is executed for each element of the array.

The `strict $.key` query fails. In `strict` mode, there is no automatic array unpacking. `$` is an array and not an object, so accessing the `$.key` object key cannot be performed. You can fix this by writing `strict $[*].key`.

Unpacking is only 1 level deep. In the case of nested arrays, only the outermost one is unpacked.

#### Wrapping in an array

When accessing an array element in `lax` mode, JSON values are automatically wrapped in an array.

##### Example

```json
{
    "name": "Avasarala"
}
```

The `lax $[0].name` query executes successfully with the result `"Avasarala"`. Since `$` isn't an array, it's automatically wrapped in an array of length one. Accessing the first element `$[0]` returns the source JSON object where the `name` key is taken.

The `strict $[0].name` query fails. In `strict` mode, there is no automatic wrapping in an array. `$` is an object and not an array, so accessing the `$[0]` element cannot be performed. You can fix this by writing `strict $.name`.

#### Handling errors

Some errors are converted to an empty result when executed in `lax` mode.

### Literals

Values of some types can be specified in a JsonPath query using literals:

| Type                | Example           |
| ------------------ | ---------------- |
| Numbers              | `42`, `-1.23e-5` |
| Boolean values   | `false`, `true`  |
| Null               | `null`           |
| Strings             | `"Belt"`         |

### Accessing a JSON object key

JsonPath supports accessing JSON object keys: `$.session.user.name`.

{% note info %}

Accessing without quotes can only be used for keys that start with an English letter or underscore and contain only English letters, underscores, numbers, and a dollar sign. For all other keys, quotes must be used. For example: `$.profile."this string has spaces"`, `$.user."42 is the answer"`

{% endnote %}

For each value from the input sequence:

1. If the value is an array, it's automatically unpacked in `lax` mode
2. If the value isn't a JSON object or the specified key is missing from this JSON object, a query executed in `strict` mode fails. In `lax` mode, an empty result is returned for this value

The expression execution result is the concatenation of the results for each value from the input sequence.

#### Example

```json
{
    "name": "Amos",
    "friends": [
        {
            "name": "Jim"
        },
        {
            "name": "Alex"
        }
    ]
}
```

|                  | `lax`            | `strict` |
|------------------|------------------|----------|
| `$.name`         | `"Amos"`         | `"Amos"` |
| `$.surname`      | Empty result | Error   |
| `$.friends.name` | `"Jim", "Alex"`  | Error   |

### Accessing all JSON object keys

JsonPath supports accessing all JSON object keys at once: `$.*`.

For each value from the input sequence:

1. If the value is an array, it's automatically unpacked in `lax` mode
2. If the value isn't a JSON object, a query executed in `strict` mode fails. In `lax` mode, an empty result is returned for this value

The expression execution result is the concatenation of the results for each value from the input sequence.

#### Example

```json
{
    "profile": {
        "id": 123,
        "name": "Amos"
    },
    "friends": [
        {
            "name": "Jim"
        },
        {
            "name": "Alex"
        }
    ]
}
```

|               | `lax`           | `strict`      |
| ------------- | --------------- | ------------- |
| `$.profile.*` | `123, "Amos"`   | `123, "Amos"` |
| `$.friends.*` | `"Jim", "Alex"` | Error        |

### Accessing an array element

JsonPath supports accessing array elements: `$.friends[1, 3 to last - 1]`.

For each value from the input sequence:

1. If the value isn't an array, a query executed in `strict` mode fails. In `lax` mode, values are automatically wrapped in an array
2. The `last` keyword is replaced with the array's last index. Using `last` outside of accessing the array is an error in both modes
3. The specified indexes are calculated. Each of them must be a single number, otherwise the query fails in both modes
4. If the index is a fractional number, it's rounded down
5. If the index goes beyond the array boundaries, the query executed in `strict` mode fails. In `lax` mode, this index is ignored
6. If a segment is specified and its start index is greater than the end index (for example, `$[20 to 1]`), the query fails in `strict` mode. In `lax` mode, this segment is ignored.
7. All elements by the specified indexes are added to the result. Segments include **both ends**

#### Examples

```json
[
    {
        "name": "Camina",
        "surname": "Drummer"
    },
    {
        "name": "Josephus",
        "surname": "Miller"
    },
    {
        "name": "Bobbie",
        "surname": "Draper"
    },
    {
        "name": "Julie",
        "surname": "Mao"
    }
]
```

|                               | `lax`                           | `strict`                        |
| ----------------------------- | ------------------------------- | ------------------------------- |
| `$[0].name`                   | `"Camina"`                      | `"Camina"`                      |
| `$[1, 2 to 3].name`           | `"Josephus", "Bobbie", "Julie"` | `"Josephus", "Bobbie", "Julie"` |
| `$[last - 2].name`            | `"Josephus"`                    | `"Josephus"`                    |
| `$[2, last + 200 to 50].name` | `"Bobbie"`                      | Error                          |
| `$[50].name`                  | Empty result                | Error                          |

### Accessing all array elements

JsonPath supports accessing all array elements at once: `$[*]`.

For each value from the input sequence:

1. If the value isn't an array, a query executed in `strict` mode fails. In `lax` mode, values are automatically wrapped in an array
2. All elements of the current array are added to the result

#### Examples

```json
[
    {
        "class": "Station",
        "title": "Medina"
    },
    {
        "class": "Corvette",
        "title": "Rocinante"
    }
]
```

|                     | `lax`                     | `strict`                |
| ------------------- | ------------------------- | ----------------------- |
| `$[*].title`        | `"Medina", "Rocinante"`   | `"Medina", "Rocinante"` |
| `lax $[0][*].class` | `"Station"`               | Error                  |

Let's analyze the last example step by step:

1. `$[0]` returns the first element of the array, that is `{"class": "Station", "title": "Medina"}`
2. `$[0][*]` expects an array as input, but an object was given. It's automatically wrapped in an array, resulting in `[ {"class": "Station", "title": "Medina"} ]`
3. Now `$[0][*]` can be executed and returns all elements of the array, that is `{"class": "Station", "title": "Medina"}`
4. `$[0][*].class` returns the `class` field, that is `"Station"`.

### Arithmetic operations

{% note info %}

All arithmetic operations work with numbers as with Double. [Loss of accuracy](https://docs.oracle.com/cd/E19957-01/806-3568/ncg_goldberg.html) is possible during calculations.

{% endnote %}

#### Unary operations

JsonPath supports unary `+` and `-`.

A unary operation applies to all values from the input sequence. If a unary operation's input is not a number, the query fails in both modes.

##### Example

```json
[1, 2, 3, 4]
```

The `strict -$[*]` query executes successfully with the result `-1, -2, -3, -4`.

The `lax -$` query fails because `$` is an array and not a number.

#### Binary operations

JsonPath supports binary arithmetic operations (in descending order of priority):

1. Multiplication `*`, dividing floating-point numbers `/`, and taking the remainder `%` (works as the `MOD` function in `SQL`)
2. Addition `+`, subtraction `-`

You can change the order of operations using parentheses.

If each argument of a binary operation is not a single number or a division by zero occurs, the query fails in both modes.

##### Examples

- `(1 + 2) * 3` gives `9`
- `1 / 2` gives `0.5`
- `5 % 2` gives `1`
- `1 / 0` fails
- With JSON `[-32.4, 5.2]`, the `$[0] % $[1]` query gives `-1.2`
- With JSON `[1, 2, 3, 4]`, the `lax $[*] + $[*]` query fails because the result of the `$[*]` expression is `1, 2, 3, 4`, multiple numbers. A binary operation requires only one number for each of its arguments.

<a id="bulevskie-znacheniya"></a>

### Boolean values

Unlike some programming languages, in JsonPath Boolean values are not only `true` and `false`, but also `null` (uncertainty).

JsonPath considers all values received from a JSON document to be non-Boolean. For example, a query like `! $.is_valid_user` (a logical negation applied to the `is_valid_user` field) is syntactically invalid because the `is_valid_user` field is not a Boolean value (even if it actually stores `true` or `false`). The correct way to write such a query is to explicitly use a comparison with a Boolean value, for example `$.is_valid_user == false`.

### Logical operations

JsonPath supports some logical operations for working with Boolean values.

The arguments of all logical operations must be a single Boolean value.
All logical operations return a Boolean value.

#### Logical negation !

Truth table:

|   `x`   |   `!x`  |
| ------- | ------- |
| `true`  | `false` |
| `false` | `true`  |
| `null`  | `null`  |

#### Logical AND &&

Truth table, the first column is the left argument, the first row is the right argument, and each cell is the result of applying logical AND to the left and right arguments:

| `&&`    | `true`  | `false` | `null`  |
| ------- | ------- | ------- | ------- |
| `true`  | `true`  | `false` | `null`  |
| `false` | `false` | `false` | `false` |
| `null`  | `null`  | `false` | `null`  |

#### Logical OR ||

Truth table, the first column is the left argument, the first row is the right argument, and each cell is the result of applying logical OR to the left and right arguments:

| `\|\|`    | `true`  | `false` | `null`  |
| ------- | ------- | ------- | ------- |
| `true`  | `true`  | `true`  | `true`  |
| `false` | `true`  | `false` | `null`  |
| `null`  | `true`  | `null`  | `null`  |

##### Examples

- `! (true == true)`, the result is `false`
- `(true == true) && (true == false)`, the result is `false`
- `(true == true) || (true == false)`, the result is `true`

### Comparison operators

JsonPath implements comparison operators for values:

- Equality, `==`
- Inequality, `!=` and `<>`
- Less than and less than or equal to, `<` and `<=`
- Greater than and greater than or equal to, `>` and `>=`

All comparison operators return a Boolean value. Both operator arguments support multiple values.

If an error occurs when calculating the operator arguments, the operator returns `null`. In this case, the JsonPath query execution continues.

For each of the arguments, arrays are automatically unpacked. After that, for each pair where the first element is taken from the sequence of the left argument and the second one from the sequence of the right argument:

1. The elements of the pair are compared
2. If an error occurs during the comparison, the `ERROR` flag is set
3. If the comparison result is true, the `FOUND` flag is set
4. If either the `ERROR` or `FOUND` flag is set and the query is executed in `lax` mode, no more pairs are analyzed

If, after analyzing the pairs:

1. The `ERROR` flag is set, the operator returns `null`
2. The `FOUND` flag is set, the operator returns `true`
3. Otherwise, the operator returns `false`

We can say that this algorithm considers all pairs from the Cartesian product of the left and right arguments, trying to find the pair whose comparison returns true.

Elements in a pair are compared according to the following rules:

1. If the left or right argument is an array or object, the comparison fails
2. `null == null` returns true
3. In all other cases, if one of the arguments is `null`, false is returned
4. If the left and right arguments are of different types, the comparison fails
5. Strings are compared byte by byte
6. `true` is considered greater than `false`
7. Numbers are compared with the accuracy of `1e-20`

#### Example

As an example, let's consider the JSON document

```json
{
    "left": [1, 2],
    "right": [4, "Inaros"]
}
```

and analyze the steps for executing the `lax $.left < $.right` query:

1. Automatic unpacking of arrays in the left and right arguments. As the left argument we get the sequence `1, 2`, as the right one `4, "Inaros"`
2. Consider the pair `(1, 4)`. The comparison is successful, `1 < 4` is true. Set the `FOUND` flag
3. Since execution is in `lax` mode and the `FOUND` flag is set, we don't consider any more pairs
4. Since the `FOUND` flag is set, the operator returns true

Let's analyze the same query in a different execution mode: `strict $.left < $.right`:

1. Automatic unpacking of arrays in the left and right arguments. As the left argument we get the sequence `1, 2`, as the right one `4, "Inaros"`
2. Consider the pair `(1, 4)`. The comparison is successful, `1 < 4` is true. Set the `FOUND` flag
3. Consider the pair `(2, 4)`. The comparison is successful, `2 < 4` is true. Set the `FOUND` flag
4. Consider the pair `(1, "Inaros")`. The comparison fails (a number can't be compared with a string). Set the `ERROR` flag
5. Consider the pair `(2, "Inaros")`. The comparison fails (a number can't be compared with a string). Set the `ERROR` flag
6. Since the `ERROR` flag is set, the operator returns `null`

### Predicates

JsonPath supports predicates — expressions that return a Boolean value and check a certain condition. You can use them, for example, in filters.

#### `like_regex`

The `like_regex` predicate lets you check if a string matches a regular expression. The syntax of regular expressions is the same as in [Hyperscan UDF](../udf/list/hyperscan.md) and [REGEXP](../syntax/expressions.md#check-match).

##### Syntax

```yql
<expression> like_regex <regexp string> [flag <flag string>]
```

Where:

1. `<expression>` is a JsonPath expression containing strings to be checked for matching the regular expression
2. `<regexp string>` is a string containing the regular expression
3. `flag <flag string>` is an optional section where `<flag string>` is a string with flags for executing the regular expression

Supported flags:

- `i` — disable case sensitivity

##### Execution

Before the check, arrays in the input sequence are automatically unpacked.

After that, for each element of the input sequence:

1. A check is made for whether the element matches the regular expression
2. If the element isn't a string, the `ERROR` flag is set
3. If the check result is true, the `FOUND` flag is set
4. If either the `ERROR` or `FOUND` flag is set and the query is executed in `lax` mode, no more pairs are analyzed

If, after analyzing the pairs:

1. The `ERROR` flag is set, the predicate returns `null`
2. The `FOUND` flag is set, the predicate returns `true`
3. Otherwise, the predicate returns `false`

#### Examples

1. `"123456" like_regex "^[0-9]+$"` returns `true`
2. `"123abcd456" like_regex "^[0-9]+$"` returns `false`
3. `"Naomi Nagata" like_regex "nag"` returns `false`
4. `"Naomi Nagata" like_regex "nag" flag "i"` returns `true`

#### `starts with`

The `starts with` predicate lets you check if one string is a prefix of another.

##### Syntax

```yql
<string expression> starts with <prefix expression>
```

Where:

1. `<string expression>` is a JsonPath expression containing the string to check
2. `<prefix expression>` is a JsonPath expression containing the prefix string

That is, the predicate will check that `<string expression>` starts with the `<prefix expression>` string.

##### Execution

The first argument of the predicate must be a single string.

The second argument of the predicate must be a sequence of (possibly, multiple) strings.

For each element from the sequence of prefix strings:

1. A check is made for whether "the element is a prefix of the input string"
2. If the element isn't a string, the `ERROR` flag is set
3. If the check result is true, the `FOUND` flag is set
4. If either the `ERROR` or `FOUND` flag is set and the query is executed in `lax` mode, no more pairs are analyzed

If, after analyzing the pairs:

1. The `ERROR` flag is set, the predicate returns `null`
2. The `FOUND` flag is set, the predicate returns `true`
3. Otherwise, the predicate returns `false`

##### Examples

1. `"James Holden" starts with "James"` returns `true`
2. `"James Holden" starts with "Amos"` returns `false`

#### `exists`

The `exists` predicate lets you check whether a JsonPath expression returns at least one element.

##### Syntax

```yql
exists (<expression>)
```

Where `<expression>` is the JsonPath expression to be checked. Parentheses around the expression are required.

##### Execution

1. The passed JsonPath expression is executed
2. If an error occurs as a result of execution, the predicate returns `null`
3. If an empty sequence is obtained as a result of execution, the predicate returns `false`
4. Otherwise, the predicate returns `true`

##### Examples

Let's consider the JSON document:

```json
{
    "profile": {
        "name": "Josephus",
        "surname": "Miller"
    }
}
```

1. `exists ($.profile.name)` returns `true`
2. `exists ($.friends.profile.name)` returns `false`
3. `strict exists ($.friends.profile.name)` returns `null`, because in `strict` mode accessing non-existent object keys is an error

#### `is unknown`

The `is unknown` predicate lets you check if a Boolean value is `null`.

##### Syntax

```yql
(<expression>) is unknown
```

Where `<expression>` is the JsonPath expression to be checked. Only expressions that return a Boolean value are allowed. Parentheses around the expression are required.

##### Execution

1. If the passed expression returns `null`, the predicate returns `true`
2. Otherwise, the predicate returns `false`

##### Examples

1. `(1 == 2) is unknown` returns `false`. The `1 == 2` expression returned `false`, which is not `null`
2. `(1 == "string") is unknown` returns `true`. The `1 == "string"` expression returned `null`, because in JsonPath strings and numbers can't be compared

### Filters

JsonPath lets you filter values obtained during query execution.

An expression in a filter must return a Boolean value.
Before filtering, arrays in the input sequence are automatically unpacked.

For each element of the input sequence:

1. The value of the current filtered `@` object becomes equal to the current element of the input sequence
2. The expression in the filter is executed
3. If an error occurs during the expression execution, the current element of the input sequence is skipped
4. If the expression execution result is the single value `true`, the current element is added to the filter result

#### Example

Suppose we have a JSON document describing the user's friends

```json
{
    "friends": [
        {
            "name": "James Holden",
            "age": 35,
            "money": 500
        },
        {
            "name": "Naomi Nagata",
            "age": 30,
            "money": 345
        }
    ]
}
```

and we want to get, using a JsonPath query, the friends who are over 32 years old. To do this, you can write the following query:

```yql
$.friends ? (@.age > 32)
```

Let's analyze the query in parts:

- `$.friends` accesses the `friends` array in the JSON document
- `? ( ... )` is the filter syntax. An expression inside the parentheses is called a predicate
- `@` accesses the currently filtered object. In our example, it's the object describing a friend of the user
- `@.age` accesses the `age` field of the currently filtered object
- `@.age > 32` compares the `age` field with the value 32. As a result of the query, only the values for which this predicate returned true remain

As a result of this query, only the first friend from the array of user's friends will be returned.

Like many other JsonPath operators, filters can be arranged in chains. Let's analyze a more complex query that selects the names of friends who are older than 20 and have less than 400 currency units:

```yql
$.friends ? (@.age > 20) ? (@.money < 400) . name
```

Let's analyze the query in parts:

- `$.friends` accesses the `friends` array in the JSON document
- `? (@.age > 20)` is the first filter. Since all friends are over 20, it just returns all the elements of the `friends` array
- `? (@.money < 400)` is the second filter. It returns only the second element of the `friends` array, since only its `money` field value is less than 400
- `.name` accesses the `name` field of the filtered objects

As a result of this query, a sequence of a single element will be obtained — `"Naomi Nagata"`.

In practice, it's recommended to combine multiple filters into one if possible. The query considered is equivalent to `$.friends ? (@.age > 20 && @.money < 400) . name`.

### Methods

JsonPath supports methods — functions that convert one sequence of values to another. The syntax for calling a method is similar to accessing an object key:

```yql
$.friends.size()
```

Just like in the case of accessing object keys, method calls can be arranged in chains:

```yql
$.numbers.double().floor()
```

#### `type`

The `type` method returns a string with the name of the type of the passed value.

For each element of the input sequence, the method adds a string to the output sequence according to the table:

| Value type       | String with type name  |
| ------------------ | ------------------------ |
| Null               | `"null"`                 |
| Boolean value   | `"boolean"`              |
| Number              | `"number"`               |
| String             | `"string"`               |
| Array             | `"array"`                |
| Object             | `"object"`               |

##### Examples

1. `"Naomi".type()` returns `"string"`
2. `false.type()` returns `"boolean"`

#### `size`

The `size` method returns the size of the array.

For each element of the input sequence, the method adds the following to the output sequence:

1. The size of the array if the element type is an array
2. For all other types (including objects), `1`

#### Examples

Let's consider the JSON document:

```json
{
    "array": [1, 2, 3],
    "object": {
        "a": 1,
        "b": 2
    },
    "scalar": "string"
}
```

And queries to it:

1. `$.array.size()` returns `3`
2. `$.object.size()` returns `1`
3. `$.scalar.size()` returns `1`

#### `double`

The `double` method converts strings to numbers.

Before execution, arrays in the input sequence are automatically unpacked.

All elements in the input sequence must be strings that contain numbers in decimal notation. Specifying the fractional part and exponent is allowed.

##### Examples

1. `"125".double()` returns `125`
2. `"125.456".double()` returns `125.456`
3. `"125.456e-3".double()` returns `0.125456`

#### `ceiling`

The `ceiling` method rounds numbers up.

Before execution, arrays in the input sequence are automatically unpacked.

All elements in the input sequence must be numbers.

##### Examples

1. `(1.3).ceiling()` returns `2`
2. `(1.8).ceiling()` returns `2`
3. `(1.5).ceiling()` returns `2`
4. `(1.0).ceiling()` returns `1`

#### `floor`

The `floor` method rounds numbers down.

Before execution, arrays in the input sequence are automatically unpacked.

All elements in the input sequence must be numbers.

##### Examples

1. `(1.3).floor()` returns `1`
2. `(1.8).floor()` returns `1`
3. `(1.5).floor()` returns `1`
4. `(1.0).floor()` returns `1`

#### `abs`

The `abs` method calculates the absolute value of a number (removes the sign).

Before execution, arrays in the input sequence are automatically unpacked.

All elements in the input sequence must be numbers.

##### Examples

1. `(0.0).abs()` returns `0`
2. `(1.0).abs()` returns `1`
3. `(-1.0).abs()` returns `1`

#### `keyvalue`

The `keyvalue` method converts an object to a sequence of key-value pairs.

Before execution, arrays in the input sequence are automatically unpacked.

All elements in the input sequence must be objects.

For each element of the input sequence:

1. Each key-value pair in the element is analyzed
2. For each such pair, an object is generated with the keys `name` and `value`
3. `name` stores a string with the name of the key from the pair
4. `value` stores the value from the pair
5. All objects for this element are added to the output sequence

##### Examples

Let's consider the JSON document:

```json
{
    "name": "Chrisjen",
    "surname": "Avasarala",
    "age": 70
}
```

For it, the `$.keyvalue()` query returns the sequence:

```json
{
    "name": "age",
    "value": 70
},
{
    "name": "name",
    "value": "Chrisjen"
},
{
    "name": "surname",
    "value": "Avasarala"
}
```

### Variables

Functions using JsonPath can pass values into a query; they are called variables. To access a variable, write the `$` character and the variable name: `$variable`.

#### Example

Let the `planet` variable be equal to

```json
{
    "name": "Mars",
    "gravity": 0.376
}
```

Then the `strict $planet.name` query gives `"Mars"`.

Unlike many programming languages, JsonPath doesn't support creating new variables or modifying existing ones.

## Common arguments

All functions for working with JSON accept:

1. A JSON value (can be an arbitrary expression of type `Json` or `Json?`)
2. A JsonPath query (must be explicitly specified with a string literal; a
   query parameter or another expression cannot be used here)
3. **(Optional)** `PASSING` section

{% note warning %}

The JsonPath query itself cannot be passed as a YQL query parameter, including
as a parameter set via the SDK. `JsonPath` is not a YQL data type. Therefore,
neither `$path` nor `CAST($path AS JsonPath)` can be used as the second argument
of a JSON function.

To pass dynamic values into a fixed JsonPath query, use the `PASSING` section.
If an application needs to choose between different paths, choose a query template
from an application-defined allowlist. Do not insert an untrusted path into YQL
query text.

{% endnote %}

### PASSING section

Lets you pass values to a JsonPath query as variables.
A YQL query parameter can be used as the expression in this section:

```yql
DECLARE $increment AS Int64;

$json = CAST(@@{"catalog":{"price":10}}@@ AS Json);

SELECT JSON_VALUE(
    $json,
    "$.catalog.price + $value"
    PASSING $increment AS value
    RETURNING Int64
);
-- With $increment = 5, the result is 15.
```

#### Syntax

```yql
PASSING
    <expression 1> AS <variable name 1>,
    <expression 2> AS <variable name 2>,
    ...
```

`<expression>` can have the following types:

- Numbers, `Date`, `DateTime`, and `Timestamp` (a `CAST` to the `Double` type will be made before passing to JsonPath)
- `Utf8`, `Bool`, and `Json`

The variable name `<variable name>` can be specified in several ways:

- As an SQL name, for example `variable`
- In quotes, for example `"variable"`

#### Example

```yql
JSON_VALUE(
    $json,
    "$.timestamp - $Now + $Hour"
    PASSING
        24 * 60 as Hour,
        CurrentUtcTimestamp() as "Now"
)
```

## JSON_EXISTS {#json_exists}

The `JSON_EXISTS` function lets you check whether a JSON value satisfies the specified JsonPath.

### Syntax

```yql
JSON_EXISTS(
    <JSON expression>,
    <JsonPath query>,
    [<PASSING clause>]
    [{TRUE | FALSE | UNKNOWN | ERROR} ON ERROR]
)
```

Return value: `Bool?`

Default values: if the `ON ERROR` section isn't specified, `FALSE ON ERROR` is used

Behavior:

1. If `<JSON expression>` is `NULL` or an empty `Json?`, an empty `Bool?` is returned
2. If an error occurs during JsonPath execution, the returned value depends on the `ON ERROR` section:

    - `TRUE` — return `True`
    - `FALSE` — return `False`
    - `UNKNOWN` — return an empty `Bool?`
    - `ERROR` — abort the entire query with an error

3. If the result of JsonPath execution is one or more values, `True` is returned
4. Otherwise, `False` is returned

#### Examples

```yql
$json = CAST(@@{
    "title": "Rocinante",
    "crew": [
        "James Holden",
        "Naomi Nagata",
        "Alex Kamai",
        "Amos Burton"
    ]
}@@ as Json);

SELECT
    JSON_EXISTS($json, "$.title"), -- True
    JSON_EXISTS($json, "$.crew[*]"), -- True
    JSON_EXISTS($json, "$.nonexistent"); -- False, since JsonPath returns an empty result

SELECT
    -- JsonPath error, returns False, since FALSE ON ERROR is used by default
    JSON_EXISTS($json, "strict $.nonexistent");

SELECT
    -- JsonPath error, the entire YQL query fails
    JSON_EXISTS($json, "strict $.nonexistent" ERROR ON ERROR);
```

## JSON_VALUE {#json_value}

The `JSON_VALUE` function lets you retrieve a scalar value from JSON (anything that isn't an array or object).

### Syntax

```yql
JSON_VALUE(
    <JSON expression>,
    <JsonPath query>,
    [<PASSING clause>]
    [RETURNING <type>]
    [{ERROR | NULL | DEFAULT <expr>} ON EMPTY]
    [{ERROR | NULL | DEFAULT <expr>} ON ERROR]
)
```

Return value: `<type>?`

Default values:

1. If the `ON EMPTY` section isn't specified, `NULL ON EMPTY` is used
2. If the `ON ERROR` section isn't specified, `NULL ON ERROR` is used
3. If the `RETURNING` section isn't specified, `Utf8` is used as `<type>`

Behavior:

1. If `<JSON expression>` is `NULL` or an empty `Json?`, an empty `<type>?` is returned
2. If an error occurs, the returned value depends on the `ON ERROR` section:

    - `NULL` — return an empty `<type>?`
    - `ERROR` — abort the entire query with an error
    - `DEFAULT <expr>` — return `<expr>`, having first made a `CAST` to the `<type>?` type. If the `CAST` fails, the entire query fails with an error

3. If the result of JsonPath execution is empty, the returned value depends on the `ON EMPTY` section:

    - `NULL` — return an empty `<type>?`
    - `ERROR` — abort the entire query with an error
    - `DEFAULT <expr>` — return `<expr>`, having first made a `CAST` to the `<type>?` type. If the `CAST` fails, the behavior matches the `ON ERROR` section

4. If the result of JsonPath execution is a single value, then:

    - If the `RETURNING` section wasn't specified, the value is converted to `Utf8`
    - Otherwise, a `CAST` of the value to `<type>` is made. If the `CAST` fails, the behavior matches the `ON ERROR` section. In this case, the value from JSON must "match" the `<type>` type.

5. Return the obtained result

Let's define the correspondence between JSON types and YQL types:

- JSON Number — numeric types, `Date`, `DateTime`, and `Timestamp`
- JSON Bool — `Bool`
- JSON String — `Utf8` and `String`

Errors during `JSON_VALUE` execution are considered to be:

- Errors during JsonPath evaluation
- The result of JsonPath execution is multiple values or a non-scalar value
- The type of the value obtained from JSON doesn't match the expected one

The `RETURNING` section supports numeric types, `Date`, `DateTime`, `Timestamp`, `Utf8`, `String`, and `Bool`.

#### Examples

```yql
$json = CAST(@@{
    "friends": [
        {
            "name": "James Holden",
            "age": 35
        },
        {
            "name": "Naomi Nagata",
            "age": 30
        }
    ]
}@@ as Json);

SELECT
    JSON_VALUE($json, "$.friends[0].age"), -- "35" (type Utf8?)
    JSON_VALUE($json, "$.friends[0].age" RETURNING Uint64), -- 35 (type Uint64?)
    JSON_VALUE($json, "$.friends[0].age" RETURNING Utf8); -- an empty Utf8?, since an error occurred. The JSON value type Number doesn't match the string type Utf8

SELECT
    -- "empty" (type String?)
    JSON_VALUE(
        $json,
        "$.friends[50].name"
        RETURNING String
        DEFAULT "empty" ON EMPTY
    );

SELECT
    -- 20 (type Uint64?). The result of JsonPath execution is empty, but the
    -- default value from the ON EMPTY section can't be cast to Uint64.
    -- Therefore, the value from ON ERROR is used
    JSON_VALUE(
        $json,
        "$.friends[50].age"
        RETURNING Uint64
        DEFAULT -1 ON EMPTY
        DEFAULT 20 ON ERROR
    );

```

## JSON_QUERY {#json_query}

The `JSON_QUERY` function lets you retrieve arrays and objects from JSON.

### Syntax

```yql
JSON_QUERY(
    <JSON expression>,
    <JsonPath query>,
    [<PASSING clause>]
    [WITHOUT [ARRAY] | WITH [CONDITIONAL | UNCONDITIONAL] [ARRAY] WRAPPER]
    [{ERROR | NULL | EMPTY ARRAY | EMPTY OBJECT} ON EMPTY]
    [{ERROR | NULL | EMPTY ARRAY | EMPTY OBJECT} ON ERROR]
)
```

Return value: `Json?`

Default values

1. If the `ON EMPTY` section isn't specified, `NULL ON EMPTY` is used
2. If the `ON ERROR` section isn't specified, `NULL ON ERROR` is used
3. If the `WRAPPER` section isn't specified, `WITHOUT WRAPPER` is used
4. If the `WITH WRAPPER` section is specified but `CONDITIONAL` or `UNCONDITIONAL` is not, `UNCONDITIONAL` is used

Behavior:

{% note info %}

You can't specify the `WITH ... WRAPPER` and `ON EMPTY` sections at the same time

{% endnote %}

1. If `<JSON expression>` is `NULL` or an empty `Json?`, an empty `Json?` is returned
2. If the `WRAPPER` section is specified, then:

    - `WITHOUT WRAPPER` or `WITHOUT ARRAY WRAPPER` — don't convert the result of JsonPath execution in any way
    - `WITH UNCONDITIONAL WRAPPER` or `WITH UNCONDITIONAL ARRAY WRAPPER` — wrap the result of JsonPath execution in an array
    - `WITH CONDITIONAL WRAPPER` or `WITH CONDITIONAL ARRAY WRAPPER` — wrap the result of JsonPath execution in an array if it isn't the only array or object

3. If the result of JsonPath execution is empty, the returned value depends on the `ON EMPTY` section:

    - `NULL` — return an empty `Json?`
    - `ERROR` — abort the entire query with an error
    - `EMPTY ARRAY` — return an empty JSON array, `[]`
    - `EMPTY OBJECT` — return an empty JSON object, `{}`

4. If an error occurs, the returned value depends on the `ON ERROR` section:

    - `NULL` — return an empty `Json?`
    - `ERROR` — abort the entire query with an error
    - `EMPTY ARRAY` — return an empty JSON array, `[]`
    - `EMPTY OBJECT` — return an empty JSON object, `{}`

5. Return the obtained result

Errors during `JSON_QUERY` execution are considered to be:

- Errors during JsonPath evaluation
- The result of JsonPath execution is multiple values (even after applying the `WRAPPER` section) or a scalar value

### Examples

```yql
$json = CAST(@@{
    "friends": [
        {
            "name": "James Holden",
            "age": 35
        },
        {
            "name": "Naomi Nagata",
            "age": 30
        }
    ]
}@@ as Json);

SELECT
    JSON_QUERY($json, "$.friends[0]"); -- {"name": "James Holden", "age": 35}

SELECT
    JSON_QUERY($json, "$.friends.name" WITH UNCONDITIONAL WRAPPER); -- ["James Holden", "Naomi Nagata"]

SELECT
    JSON_QUERY($json, "$.friends[0]" WITH CONDITIONAL WRAPPER), -- {"name": "James Holden", "age": 35}
    JSON_QUERY($json, "$.friends.name" WITH CONDITIONAL WRAPPER); -- ["James Holden", "Naomi Nagata"]
```

{% if oss and ya_make != true %}

## See also

* [{#T}](../recipes/accessing-json.md)
* [{#T}](../recipes/modifying-json.md)

{% endif %}
