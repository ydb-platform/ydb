# Functions for structures

## TryMember {#trymember}

Attempts to get a field value from a structure, and if it is absent among the fields or null in the structure value, uses the default value.
The type of `default_value` must match the type of the `key` field in the structure.

### Signature

```yql
TryMember(struct:Struct<...>, key:String, default_value:T) -> T
TryMember(struct:Struct<...>?, key:String, default_value:T) -> T?
```

Arguments:

1. struct - the source structure;
2. key - the field name;
3. default_value - the default value if the field is absent

{% note info %}

The field name (key) cannot depend on data or on lambda arguments. In this case, the TryMember function cannot be type-checked.

{% endnote %}

### Examples

```yql
$struct = <|a:1|>;
SELECT
  TryMember(
    $struct,
    "a",
    123
  ) AS a, -- 1
  TryMember(
    $struct,
    "b",
    123
  ) AS b; -- 123
```

## ExpandStruct {#expandstruct}

Adding one or more new fields to the structure. Returns a new expanded structure. If duplicate fields occur in the field set, an error is returned.

### Signature

```yql
ExpandStruct(struct:Struct<...>, value_1:T1 AS key_1:K, value_2:T2 AS key_2:K, ....) -> Struct<...>
```

Arguments:

* The first argument passes the source structure to be expanded.
* All the other arguments must be named, each argument adds a new field and the argument's name is used as the field's name (as in [AsStruct](basic.md#as-container)).

### Examples

```yql
$struct = <|a:1|>;
SELECT
  ExpandStruct(
    $struct,
    2 AS b,
    "3" AS c
  ) AS abc;  -- ("a": 1, "b": 2, "c": "3")
```

## AddMember {#addmember}

Adding one new field to the structure. If you need to add multiple fields, it is preferable to use [ExpandStruct](#expandstruct).

If duplicate fields occur in the field set, an error is returned.

### Signature

```yql
AddMember(struct:Struct<...>, new_key:String, new_value:T) -> Struct<...>
```

Arguments:

1. struct - the source structure;
2. new_key - the name of the new field;
3. new_value - the value of the new field.

### Examples

```yql
$struct = <|a:1|>;
SELECT
  AddMember(
    $struct,
    "b",
    2
  ) AS ab; -- ("a": 1, "b": 2)
```

## ReplaceMember {#replacemember}

Changing a field in the structure, including changing its type. If you need to change several fields, it is preferable to use [RemoveMembers](#removemembers) and [ExpandStruct](#expandstruct).

If the field does not exist, an error is returned.

### Signature

```yql
ReplaceMember(struct:Struct<...key:T..>, key:String, new_value:U) -> Struct<...key:U...>
```

Arguments:

1. struct - the source structure;
2. key - the field name;
3. new_value - the new value of the field.

### Examples

```yql
$struct = <|a:1, b:2|>;
SELECT
  ReplaceMember(
    $struct,
    "b",
    "foo"
  ) AS ab; -- ("a": 1, "b": "foo")
```

## RemoveMember {#removemember}

Removing a field from the structure. If the specified field did not exist, an error is returned.

### Signature

```yql
RemoveMember(struct:Struct<...>, key_to_delete:String) -> Struct<...>
```

Arguments:

1. The source structure;
2. The name of the field to delete

### Examples

```yql
$struct = <|a:1, b:2|>;
SELECT
  RemoveMember(
    $struct,
    "b"
  ) AS a; -- ("a": 1)
```

## ForceRemoveMember {#forceremovemember}

Removing a field from the structure.

If the specified field did not exist, unlike [RemoveMember](#removemember), no error is returned.

### Signature

```yql
ForceRemoveMember(struct:Struct<...>, key_to_delete:String) -> Struct<...>
```

Arguments:

1. The source structure;
2. The name of the field to delete.

### Examples

```yql
$struct = <|a:1, b:2|>;
SELECT
  ForceRemoveMember(
    $struct,
    "c"
  ) AS ab; -- ("a": 1, "b": 2)
```

## ChooseMembers {#choosemembers}

Selecting fields with the specified names from the structure. Returns a new structure containing only the specified fields.

If any of the fields did not exist, an error is returned.

### Signature

```yql
ChooseMembers(struct:Struct<...>, list_of_keys:List<String>) -> Struct<...>
```

Arguments:

1. The source structure;
2. List of field names.

### Examples

```yql
$struct = <|a:1, b:2, c:3|>;
SELECT
  ChooseMembers(
    $struct,
    ["a", "b"]
  ) AS ab; -- ("a": 1, "b": 2)
```

## RemoveMembers {#removemembers}

Excluding fields with the specified names from the structure.

If any of the fields did not exist, an error is returned.

### Signature

```yql
RemoveMembers(struct:Struct<...>, list_of_delete_keys:List<String>) -> Struct<...>
```

Arguments:

1. The source structure;
2. List of field names.

### Examples

```yql
$struct = <|a:1, b:2, c:3|>;
SELECT
  RemoveMembers(
    $struct,
    ["a", "b"]
  ) AS c; -- ("c": 3)
```

## ForceRemoveMembers {#forceremovemembers}

Excluding fields with the specified names from the structure.

If any of the fields did not exist, it is ignored.

### Signature

```yql
ForceRemoveMembers(struct:Struct<...>, list_of_delete_keys:List<String>) -> Struct<...>
```

Arguments:

1. The source structure;
2. List of field names.

### Examples

```yql
$struct = <|a:1, b:2, c:3|>;
SELECT
  ForceRemoveMembers(
    $struct,
    ["a", "b", "z"]
  ) AS c; -- ("c": 3)
```

## CombineMembers {#combinemembers}

Combining the fields of several structures into a new structure.

If duplicate fields occur in the resulting field set, an error is returned.

### Signature

```yql
CombineMembers(struct1:Struct<...>, struct2:Struct<...>, .....) -> Struct<...>
CombineMembers(struct1:Struct<...>?, struct2:Struct<...>?, .....) -> Struct<...>
```

Arguments: two or more structures.

### Examples

```yql
$struct1 = <|a:1, b:2|>;
$struct2 = <|c:3|>;
SELECT
  CombineMembers(
    $struct1,
    $struct2
  ) AS abc; -- ("a": 1, "b": 2, "c": 3)
```

## FlattenMembers {#flattenmembers}

Combining the fields of several new structures into a new structure with prefix support.

If duplicate fields occur in the resulting field set, an error is returned.

### Signature

```yql
FlattenMembers(prefix_struct1:Tuple<String, Struct<...>>, prefix_struct2:Tuple<String, Struct<...>>, ...) -> Struct<...>
```

Arguments: two or more tuples of two items: prefix and structure.

### Examples

```yql
$struct1 = <|a:1, b:2|>;
$struct2 = <|c:3|>;
SELECT
  FlattenMembers(
    AsTuple("foo", $struct1), -- fooa, foob
    AsTuple("bar", $struct2)  -- barc
  ) AS abc; -- ("barc": 3, "fooa": 1, "foob": 2)
```

## StructMembers {#structmembers}

Returns an unordered list of field names (possibly removing one Optional level) for a single argument that is a structure. For the `NULL` argument, an empty list of strings is returned.

### Signature

```yql
StructMembers(struct:Struct<...>) -> List<String>
StructMembers(struct:Struct<...>?) -> List<String>
StructMembers(NULL) -> []
```

Argument: structure

### Examples

```yql
$struct = <|a:1, b:2|>;
SELECT
  StructMembers($struct) AS a, -- ['a', 'b']
  StructMembers(NULL) AS b; -- []
```

## RenameMembers {#renamemembers}

Renames the fields in the structure passed. In this case, a source field can be renamed into multiple new fields. All fields not mentioned in the renaming as source names are moved to the result structure. If some source field is missing from the rename list, an error is returned. For an Optional structure or `NULL`, the result has the same type.

### Signature

```yql
RenameMembers(struct:Struct<...>, rename_rules:List<Tuple<String, String>>) -> Struct<...>
```

Arguments:

1. The source structure;
2. A list of field names in the form of a list of tuples: the original name, the new name.

### Examples

```yql
$struct = <|a:1, b:2|>;
SELECT
  RenameMembers($struct, [('a', 'c'), ('a', 'e')]); -- (b:2, c:1, e:1)
```

## ForceRenameMembers {#forecerenamemembers}

Renames the fields in the structure passed. In this case, a source field can be renamed into multiple new fields. All fields not mentioned in the renaming as source names are moved to the result structure. If some source field is missing from the rename list, it is ignored. For an Optional structure or `NULL`, the result has the same type.

### Signature

```yql
ForceRenameMembers(struct:Struct<...>, rename_rules:List<Tuple<String, String>>) -> Struct<...>
```

Arguments:

1. The source structure;
2. A list of field names in the form of a list of tuples: the original name, the new name.

### Examples

```yql
$struct = <|a:1, b:2|>;
SELECT
  ForceRenameMembers($struct, [('a', 'c'), ('d', 'e')]); -- (b:2, c:1)
```

## GatherMembers {#gathermembers}

Returns an unordered list of tuples consisting of the field name and value. For the `NULL` argument, `EmptyList` is returned. It can be used only in the cases when the types of items in the structure are the same or compatible. For an optional structure, returns an optional list.

### Signature

```yql
GatherMembers(struct:Struct<...>) -> List<Tuple<String,V>>
GatherMembers(struct:Struct<...>?) -> List<Tuple<String,V>>?
GatherMembers(NULL) -> []
```

Argument: structure

### Examples

```yql
$struct = <|a:1, b:2|>;
SELECT
  GatherMembers($struct), -- [('a', 1), ('b', 2)]
  GatherMembers(null); -- []
```

## SpreadMembers {#spreadmembers}

Creates a structure with a specified list of fields and applies a specified list of edits to it in the format (field name, value). All types of fields in the resulting structure are the same and equal to the type of values in the edit list with added Optional (unless they are optional already). If the field was not mentioned among the list of edited fields, it is returned as `NULL`. Among all edits for a single field, the latest one is kept. If the edit list includes a field that is not in the list of expected fields, an error is returned.

### Signature

```yql
SpreadMembers(list_of_tuples:List<Tuple<String, T>>, result_keys:List<String>) -> Struct<...>
```

Arguments:

1. List of tuples: field name, field value;
2. A list of all possible field names in the structure.

### Examples

```yql
SELECT
  SpreadMembers([('a',1),('a',2)],['a','b']); -- (a: 2, b: null)
```

## ForceSpreadMembers {#forcespreadmembers}

Creates a structure with a specified list of fields and applies a specified list of edits to it in the format (field name, value). All types of fields in the resulting structure are the same and equal to the type of values in the edit list with added Optional (unless they are optional already). If the field was not mentioned among the list of edited fields, it is returned as `NULL`. Among all edits for a single field, the latest one is kept. If the edit list includes a field that is not in the list of expected fields, this edit is ignored.

### Signature

```yql
ForceSpreadMembers(list_of_tuples:List<Tuple<String, T>>, result_keys:List<String>) -> Struct<...>
```

Arguments:

1. List of tuples: field name, field value;
2. A list of all possible field names in the structure.

### Examples

```yql
SELECT
  ForceSpreadMembers([('a',1),('a',2),('c',100)],['a','b']); -- (a: 2, b: null)
```

<a id="structunion,-structintersection,-structdifference,-structsymmetricdifference"></a>

## StructUnion, StructIntersection, StructDifference, StructSymmetricDifference {#struct-combining}

Combine two structures using one of the four methods, using the provided function to merge fields with the same names:

* `StructUnion` adds all fields of both structures to the result;
* `StructIntersection` — the fields that are present in both structures;
* `StructDifference` — the fields that are present in left but absent in right;
* `StructSymmetricDifference` — all fields that are present in only one of the structures.

### Signatures

```yql
StructUnion(left:Struct<...>, right:Struct<...>[, mergeLambda:(name:String, l:T1?, r:T2?)->T])->Struct<...>
StructIntersection(left:Struct<...>, right:Struct<...>[, mergeLambda:(name:String, l:T1?, r:T2?)->T])->Struct<...>
StructDifference(left:Struct<...>, right:Struct<...>)->Struct<...>
StructSymmetricDifference(left:Struct<...>, right:Struct<...>)->Struct<...>
```

Arguments:

1. `left` - the first structure;
2. `right` - the second structure;
3. `mergeLambda` - _(optional)_ allows you to specify a function for merging fields (arguments: field name, `Optional` field value in the first structure, `Optional` field value in the second structure - the arguments take the value `Nothing<T?>` if the corresponding field is absent); by default, the field value from the first structure is chosen, and if it is absent in the first, from the second.

### Examples

```yql
$merge = ($name, $l, $r) -> {
    return ($l ?? 0) + ($r ?? 0);
};
$left = <|a: 1, b: 2, c: 3|>;
$right = <|c: 1, d: 2, e: 3|>;

SELECT
    StructUnion($left, $right),                 -- <|a: 1, b: 2, c: 3, d: 2, e: 3|>
    StructUnion($left, $right, $merge),         -- <|a: 1, b: 2, c: 4, d: 2, e: 3|>
    StructIntersection($left, $right, $merge),  -- <|c: 4|>
    StructDifference($left, $right),            -- <|a: 1, b: 2|>
    StructSymmetricDifference($left, $right)    -- <|a: 1, b: 2, d: 2, e: 3|>
;
```
