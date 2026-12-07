# Functions for working with data types

In addition to regular functions that work with specific values (like FIND, COALESCE), YQL supports functions for working with [types](../types/index.md).
These functions let you find out the type of an arbitrary expression, analyze a container type, and create a new container type based on an existing one.

## Examples

```yql
$item = 1;
$foo = [1u, 2u];
$itemType = TypeOf($item);
$listType = ListType($itemType);
SELECT CAST($foo AS $listType); -- [1, 2], type List<Int32>
```

## FormatType {#formattype}

### Signature

```yql
FormatType(Type)->String
FormatType(TypeHandle)->String
```

Serializing a type {% if feature_codegen %} or a type handle{% endif %} to a human-readable string. This is useful for debugging and will also be used in the following examples of this section. [Documentation for the format](../types/type_string.md).

## FormatTypeDiff and FormatTypeDiffPretty {#formattypediff}

### Signature

```yql
FormatTypeDiff(Type, Type)->String
FormatTypeDiff(TypeHandle, TypeHandle)->String

FormatTypeDiffPretty(Type, Type)->String
FormatTypeDiffPretty(TypeHandle, TypeHandle)->String
```

Getting a string representation of the difference between two types or two type handles. The pretty version makes the resulting string more readable by adding line breaks and spaces.

## ParseType {#parsetype}

### Signature

```yql
ParseType(String)->Type
```

Building a type from a string with its description. [Documentation for its format](../types/type_string.md).

### Examples

```yql
SELECT FormatType(ParseType("List<Int32>"));  -- List<Int32>
```

## TypeOf {#typeof}

### Signature

```yql
TypeOf(<any expression>)->Type
```

Getting the type of the value passed to the argument.

### Examples

```yql
SELECT FormatType(TypeOf("foo"));  -- String
```

```yql
SELECT FormatType(TypeOf(AsTuple(1, 1u))); -- Tuple<Int32,Uint32>
```

## InstanceOf {#instanceof}

### Signature

```yql
InstanceOf(Type)->object of type Type
```

Returns an instance of an object of the specified type. The resulting object does not have any particular value.
InstanceOf can only be used if the result of the expression in which InstanceOf is used depends on the type of InstanceOf but not on its value.
Otherwise, the operation will fail with an error.

### Examples

```yql
SELECT InstanceOf(ParseType("Int32")) + 1.0; -- error (Can't execute InstanceOf): the result depends on the (undefined) value of InstanceOf
SELECT FormatType(TypeOf(
    InstanceOf(ParseType("Int32")) +
    InstanceOf(ParseType("Double"))
)); -- returns Double, because adding Int32 and Double returns Double (InstanceOf is used in a context where only its type matters, not its value)
```

## DataType {#datatype}

### Signature

```yql
DataType(String, [String, ...])->Type
```

Returns a type for [primitive data types](../types/primitive.md) based on its name.
For some types (for example, Decimal), the type parameters must be passed as additional arguments.

### Examples

```yql
SELECT FormatType(DataType("Bool")); -- Bool
SELECT FormatType(DataType("Decimal","5","1")); -- Decimal(5,1)
```

## OptionalType {#optionaltype}

### Signature

```yql
OptionalType(Type)->optional Type
```

Adds the ability to contain `NULL` to the passed type.

### Examples

```yql
SELECT FormatType(OptionalType(DataType("Bool"))); -- Bool?
SELECT FormatType(OptionalType(ParseType("List<String?>"))); -- List<String?>?
```

## AsOptionalType {#asoptionaltype}

### Signature

```yql
AsOptionalType(Type)->optional Type
```

Available since version [YQL 2026.01](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/ru/changelog/2026.01.md). Idempotently adds the ability to contain `NULL` to the passed type. If the type is already optional, a PostgreSQL type, or `NULL`, it returns it unchanged. Unlike [OptionalType](#optionaltype), it does not add an additional level of nesting for already optional types.

### Examples

```yql
SELECT FormatType(AsOptionalType(DataType("Bool"))); -- Bool?
SELECT FormatType(AsOptionalType(ParseType("Bool?"))); -- Bool?
```

## ListType and StreamType {#listtype}

### Signature

```yql
ListType(Type)->list type with elements of type Type
StreamType(Type)->stream type with elements of type Type
```

Builds a list type or stream type based on the passed element type.

### Examples

```yql
SELECT FormatType(ListType(DataType("Bool"))); -- List<Bool>
```

## DictType {#dicttype}

### Signature

```yql
DictType(Type, Type)->dictionary type
```

Builds a dictionary type based on the passed key type (first argument) and value type (second argument).

### Examples

```yql
SELECT FormatType(DictType(
    DataType("String"),
    DataType("Double")
)); -- Dict<String,Double>
```

## TupleType {#tupletype}

### Signature

```yql
TupleType(Type, ...)->tuple type
```

Builds a tuple type from the passed element types.

### Examples

```yql
SELECT FormatType(TupleType(
    DataType("String"),
    DataType("Double"),
    OptionalType(DataType("Bool"))
)); -- Tuple<String,Double,Bool?>
```

## StructType {#structtype}

### Signature

```yql
StructType(Type AS ElementName1, Type AS ElementName2, ...)->structure type
```

Builds a structure type based on the passed element types. The standard syntax of named arguments is used to specify the element names.

### Examples

```yql
SELECT FormatType(StructType(
    DataType("Bool") AS MyBool,
    ListType(DataType("String")) AS StringList
)); -- Struct<'MyBool':Bool,'StringList':List<String>>
```

## VariantType {#varianttype}

### Signature

```yql
VariantType(StructType)->variant type over a structure
VariantType(TupleType)->variant type over a tuple
```

Returns the variant type based on the underlying type (structure or tuple).

### Examples

```yql
SELECT FormatType(VariantType(
  ParseType("Struct<foo:Int32,bar:Double>")
)); -- Variant<'bar':Double,'foo':Int32>
```

## ResourceType {#resourcetype}

### Signature

```yql
ResourceType(String)->resource type
```

Returns the type of the [resource](../types/special.md) based on the passed string label.

### Examples

```yql
SELECT FormatType(ResourceType("Foo")); -- Resource<'Foo'>
```

## CallableType {#callabletype}

### Signature

```yql
CallableType(Uint32, Type, [Type, ...])->callable value type
```

Constructs the type of the callable value using the following arguments:

1. Number of optional arguments (if all arguments are required — 0).
2. Result type.
3. All the subsequent arguments of CallableType are treated as types of arguments of the callable value, with a shift of two required arguments (for example, the third argument of CallableType describes the type of the first argument of the callable value).

### Examples

```yql
SELECT FormatType(CallableType(
  1, -- optional args count
  DataType("Double"), -- result type
  DataType("String"), -- arg #1 type
  OptionalType(DataType("Int64")) -- arg #2 type
)); -- Callable<(String,[Int64?])->Double>
```

## GenericType, UnitType, VoidType, NullType, EmptyListType, EmptyDictType {#generictype}

### Signature

```yql
GenericType()->type
UnitType()->type
VoidType()->type
NullType()->type
EmptyListType()->type
EmptyDictType()->type
```

Return the same-name [special data types](../types/special.md). They have no arguments because they are not parameterized.

### Examples

```yql
SELECT FormatType(VoidType()); -- Void
```

## LinearType, DynamicLinearType {#lineartype}

To work with linear values, check the [language version selected by the server](../types/linear.md). Use at least the version required by the function you call.

### Signature

```yql
LinearType(Type)->linear type parameterized by the given type
```

Functions available since version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/ru/changelog/2025.04.md).
Returns the [linear](../types/linear.md) type.

### Examples

```yql
SELECT FormatType(LinearType(ResourceType("Foo"))); -- Linear<Resource<'Foo'>>
SELECT FormatType(DynamicLinearType(ResourceType("Foo"))); -- DynamicLinear<Resource<'Foo'>>
```


## OptionalItemType, ListItemType and StreamItemType {#optionalitemtype}

### Signature

```yql
OptionalItemType(OptionalType)->element type of an optional type
ListItemType(ListType)->element type of a list type
StreamItemType(StreamType)->element type of a stream type
```

{% if feature_codegen %} If a type is passed to these functions, then they perform {% else %}Perform{% endif %} the action reverse to [OptionalType](#optionaltype), [ListType](#listtype), and [StreamType](#listtype): return the element type based on the type of the corresponding container.

{% if feature_codegen %}

If a type handle is passed to these functions, then they perform the action reverse to [OptionalTypeHandle](#optionaltypehandle), [ListTypeHandle](#list-stream-typehandle), and [StreamTypeHandle](#list-stream-typehandle): they return the handle of the element type based on the type handle of the corresponding container.

{% endif %}

### Examples

```yql
SELECT FormatType(ListItemType(
  ParseType("List<Int32>")
)); -- Int32
```

{% if feature_codegen %}

```yql
SELECT FormatType(ListItemType(
  ParseTypeHandle("List<Int32>")
)); -- Int32
```

{% endif %}

## LinearItemType {#linearitemtype}

### Signature

```yql
LinearItemType(LinearType)->parameter type of a linear type
LinearItemType(DynamicLinearType)->parameter type of a linear type
```

These functions are available starting with version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/ru/changelog/2025.04.md).
If a type is passed to these functions, they perform the inverse of [LinearType](#lineartype) or [DynamicLinearType](#lineartype) — they return the parameter type of the linear type.

{% if feature_codegen %}

If a type handle is passed to these functions, they perform the inverse of [LinearTypeHandle](#lineartypehandle) or [DynamicLinearTypeHandle](#lineartypehandle) — they return the handle of the parameter type based on the linear type handle.

{% endif %}

### Examples

```yql
SELECT FormatType(LinearItemType(
  ParseType("Linear<Int32>")
)); -- Int32
```

{% if feature_codegen %}

```yql
SELECT FormatType(LinearItemType(
  ParseTypeHandle("Linear<Int32>")
)); -- Int32
```

{% endif %}

## DictKeyType and DictPayloadType {#dictkeytype}

### Signature

```yql
DictKeyType(DictType)->dictionary key type
DictPayloadType(DictType)->dictionary value type
```

Return the key type or value type based on the dictionary type.

### Examples

```yql
SELECT FormatType(DictKeyType(
  ParseType("Dict<Int32,String>")
)); -- Int32
```

## TupleElementType {#tupleelementtype}

### Signature

```yql
TupleElementType(TupleType, String)->tuple element type
```

Returns the tuple's element type based on the tuple type and the element index (index starts from zero).

### Examples

```yql
SELECT FormatType(TupleElementType(
  ParseType("Tuple<Int32,Double>"), "1"
)); -- Double
```

## StructMemberType {#structmembertype}

### Signature

```yql
StructMemberType(StructType, String)->structure element type
```

Returns the type of the structure element based on the structure type and element name.

### Examples

```yql
SELECT FormatType(StructMemberType(
  ParseType("Struct<foo:Int32,bar:Double>"), "foo"
)); -- Int32
```

## CallableResultType and CallableArgumentType {#callableresulttype}

### Signature

```yql
CallableResultType(CallableType)->result type of a callable value
CallableArgumentType(CallableType, Uint32)->argument type of a callable value
```

`CallableResultType` returns the result type based on the callable value type, and `CallableArgumentType` returns the argument type based on the callable value type and its index (index starts from zero).

### Examples

```yql
$callable_type = ParseType("(String,Bool)->Double");

SELECT FormatType(CallableResultType(
    $callable_type
)), -- Double
FormatType(CallableArgumentType(
    $callable_type, 1
)); -- Bool
```

## VariantUnderlyingType {#variantunderlyingtype}

### Signature

```yql
VariantUnderlyingType(VariantType)->underlying type of a variant
```

{% if feature_codegen %}If a type is passed to this function, then it performs{% else %}Performs{% endif %} the action reverse to [VariantType](#varianttype): it returns the underlying type based on the variant type.

{% if feature_codegen %}

If a type handle is passed to this function, it performs the action reverse to [VariantTypeHandle](#varianttypehandle): returns the handle of the underlying type based on the handle of the variant type.

{% endif %}

### Examples

```yql
SELECT FormatType(VariantUnderlyingType(
  ParseType("Variant<foo:Int32,bar:Double>")
)), -- Struct<'bar':Double,'foo':Int32>
FormatType(VariantUnderlyingType(
  ParseType("Variant<Int32,Double>")
)); -- Tuple<Int32,Double>
```

{% if feature_codegen %}

```yql
SELECT FormatType(VariantUnderlyingType(
  ParseTypeHandle("Variant<foo:Int32,bar:Double>")
)), -- Struct<'bar':Double,'foo':Int32>
FormatType(VariantUnderlyingType(
  ParseTypeHandle("Variant<Int32,Double>")
)); -- Tuple<Int32,Double>
```

{% endif %}

{% if feature_codegen %}

## Functions for working with data types during computation

To work with data types during computation, the type handle mechanism is used: a [resource](../types/special.md) containing an opaque type description. After constructing a type handle, you can revert to the regular type using the [EvaluateType](#evaluatetype) function. For debugging, you can convert a type handle to a string using the [FormatType](#formattype) function.

### TypeHandle

Getting a type handle from the type passed to the argument.

#### Signature

```yql
TypeHandle(Type)->type handle
```

#### Examples

```yql
SELECT FormatType(TypeHandle(TypeOf("foo")));  -- String
```

### EvaluateType

#### Signature

```yql
EvaluateType(TypeHandle)->type
```

Getting the type from the type handle passed to the argument. The function is evaluated before the start of the main computation, as well as [EvaluateExpr](basic.md#evaluate_expr_atom).

#### Examples

```yql
SELECT FormatType(EvaluateType(TypeHandle(TypeOf("foo"))));  -- String
```

### ParseTypeHandle

#### Signature

```yql
ParseTypeHandle(String)->type handle
```

Building a type handle from a string with its description. [Documentation for its format](../types/type_string.md).

#### Examples

```yql
SELECT FormatType(ParseTypeHandle("List<Int32>"));  -- List<Int32>
```

### TypeKind

#### Signature

```yql
TypeKind(TypeHandle)->String
```

Getting the top-level type name from the type handle passed to the argument.

#### Examples

```yql
SELECT TypeKind(TypeHandle(TypeOf("foo")));  -- Data
SELECT TypeKind(ParseTypeHandle("List<Int32>"));  -- List
```

### DataTypeComponents

#### Signature

```yql
DataTypeComponents(DataTypeHandle)->List<String>
```

Getting the name and parameters of a [primitive data type](../types/primitive.md) from the primitive type handle passed to the argument. Inverse function: [DataTypeHandle](#datatypehandle).

#### Examples

```yql
SELECT DataTypeComponents(TypeHandle(TypeOf("foo")));  -- ["String"]
SELECT DataTypeComponents(ParseTypeHandle("Decimal(4,1)"));  -- ["Decimal", "4", "1"]
```

### DataTypeHandle

#### Signature

```yql
DataTypeHandle(List<String>)->primitive data type handle
```

Constructing a handle for a [primitive data type](../types/primitive.md) from its name and parameters passed as a list to the argument. Inverse function: [DataTypeComponents](#datatypecomponents).

#### Examples

```yql
SELECT FormatType(DataTypeHandle(
    AsList("String")
)); -- String

SELECT FormatType(DataTypeHandle(
    AsList("Decimal", "4", "1")
)); -- Decimal(4,1)
```

### OptionalTypeHandle

#### Signature

```yql
OptionalTypeHandle(TypeHandle)->optional type handle
```

Adds the ability to contain `NULL` to the passed type handle.

#### Examples

```yql
SELECT FormatType(OptionalTypeHandle(
    TypeHandle(DataType("Bool"))
)); -- Bool?
```

### PgTypeName

#### Signature

```yql
PgTypeName(PgTypeHandle)->String
```

Getting the name of the PostgreSQL type from the type handle passed to the argument. Inverse function: [PgTypeHandle](#pgtypehandle).

#### Examples

```yql
SELECT PgTypeName(ParseTypeHandle("pgint4")); -- int4
```

### PgTypeHandle

#### Signature

```yql
PgTypeHandle(String)->type handle
```

Building a type handle from the name of the PostgreSQL type passed to the argument. Inverse function: [PgTypeName](#pgtypename).

#### Examples

```yql
SELECT FormatType(PgTypeHandle("int4")); -- pgint4
```

### ListTypeHandle and StreamTypeHandle {#list-stream-typehandle}

#### Signature

```yql
ListTypeHandle(TypeHandle)->list type handle
StreamTypeHandle(TypeHandle)->stream type handle
```

Builds a list type handle or stream type handle based on the passed element type handle.

#### Examples

```yql
SELECT FormatType(ListTypeHandle(
    TypeHandle(DataType("Bool"))
)); -- List<Bool>
```

<a id="emptylisttypehandle-i-emptydicttypehandle"></a>

### EmptyListTypeHandle and EmptyDictTypeHandle {#empty-list-dict-type-handle}

#### Signature

```yql
EmptyListTypeHandle()->empty list type handle
EmptyDictTypeHandle()->empty dictionary type handle
```

Constructs a handle for an empty list or dictionary type.

#### Examples

```yql
SELECT FormatType(EmptyListTypeHandle()); -- EmptyList
```

### TupleTypeComponents

#### Signature

```yql
TupleTypeComponents(TupleTypeHandle)->List<TypeHandle>
```

Getting a list of element type handles from the tuple type handle passed to the argument. Inverse function: [TupleTypeHandle](#tupletypehandle).

#### Examples

```yql
SELECT ListMap(
   TupleTypeComponents(
       ParseTypeHandle("Tuple<Int32, String>")
   ),
   ($x)->{
       return FormatType($x)
   }
); -- ["Int32", "String"]
```

### TupleTypeHandle

#### Signature

```yql
TupleTypeHandle(List<TypeHandle>)->tuple type handle
```

Building a tuple type handle from handles of element types passed as a list to the argument. Inverse function: [TupleTypeComponents](#tupletypecomponents).

#### Examples

```yql
SELECT FormatType(
    TupleTypeHandle(
        AsList(
            ParseTypeHandle("Int32"),
            ParseTypeHandle("String")
        )
    )
); -- Tuple<Int32,String>
```

### StructTypeComponents

#### Signature

```yql
StructTypeComponents(StructTypeHandle)->List<Struct<Name:String, Type:TypeHandle>>
```

Getting a list of element type handles and their names from the structure type handle passed to the argument. Inverse function: [StructTypeHandle](#structtypehandle).

#### Examples

```yql
SELECT ListMap(
    StructTypeComponents(
        ParseTypeHandle("Struct<a:Int32, b:String>")
    ),
    ($x) -> {
        return AsTuple(
            FormatType($x.Type),
            $x.Name
        )
    }
); -- [("Int32","a"), ("String","b")]
```

### StructTypeHandle

#### Signature

```yql
StructTypeHandle(List<Struct<Name:String, Type:TypeHandle>>)->structure type handle
```

Building a structure type handle from handles of element types and names passed as a list to the argument. Inverse function: [StructTypeComponents](#structtypecomponents).

#### Examples

```yql
SELECT FormatType(
    StructTypeHandle(
        AsList(
            AsStruct(ParseTypeHandle("Int32") as Type,"a" as Name),
            AsStruct(ParseTypeHandle("String") as Type, "b" as Name)
        )
    )
); -- Struct<'a':Int32,'b':String>
```

### DictTypeComponents

#### Signature

```yql
DictTypeComponents(DictTypeHandle)->Struct<Key:TypeHandle, Payload:TypeHandle>
```

Getting a key type handle and a value type handle from the dictionary type handle passed to the argument. Inverse function: [DictTypeHandle](#dicttypehandle).

#### Examples

```yql
$d = DictTypeComponents(ParseTypeHandle("Dict<Int32,String>"));

SELECT
    FormatType($d.Key),     -- Int32
    FormatType($d.Payload); -- String
```

### DictTypeHandle

#### Signature

```yql
DictTypeHandle(TypeHandle, TypeHandle)->dictionary type handle
```

Building a dictionary type handle from a key type handle and a value type handle passed to the arguments. Inverse function: [DictTypeComponents](#dicttypecomponents).

#### Examples

```yql
SELECT FormatType(
    DictTypeHandle(
        ParseTypeHandle("Int32"),
        ParseTypeHandle("String")
    )
); -- Dict<Int32, String>
```

### ResourceTypeTag

#### Signature

```yql
ResourceTypeTag(ResourceTypeHandle)->String
```

Getting the tag from the resource type handle passed to the argument. Inverse function: [ResourceTypeHandle](#resourcetypehandle).

#### Examples

```yql
SELECT ResourceTypeTag(ParseTypeHandle("Resource<foo>")); -- foo
```

### ResourceTypeHandle

#### Signature

```yql
ResourceTypeHandle(String)->resource type handle
```

Building a resource type handle from the tag value passed to the argument. Inverse function: [ResourceTypeTag](#resourcetypetag).

#### Examples

```yql
SELECT FormatType(ResourceTypeHandle("foo")); -- Resource<'foo'>
```

### TaggedTypeComponents

#### Signature

```yql
TaggedTypeComponents(TaggedTypeHandle)->Struct<Base:TypeHandle, Tag:String>
```

Getting the tag and the base type from the decorated type handle passed to the argument. Inverse function: [TaggedTypeHandle](#taggedtypehandle).

#### Examples

```yql
$t = TaggedTypeComponents(ParseTypeHandle("Tagged<Int32,foo>"));

SELECT FormatType($t.Base), $t.Tag; -- Int32, foo
```

### TaggedTypeHandle

#### Signature

```yql
TaggedTypeHandle(TypeHandle, String)->decorated type handle
```

Constructing a decorated type handle based on the base type handle and the tag name passed in the arguments. Inverse function: [TaggedTypeComponents](#taggedtypecomponents).

#### Examples

```yql
SELECT FormatType(TaggedTypeHandle(
    ParseTypeHandle("Int32"), "foo"
)); -- Tagged<Int32, 'foo'>
```

### VariantTypeHandle

#### Signature

```yql
VariantTypeHandle(StructTypeHandle)->variant type handle over a structure
VariantTypeHandle(TupleTypeHandle)->variant type handle over a tuple
```

Building a variant type handle from the handle of the underlying type passed to the argument. Inverse function: [VariantUnderlyingType](#variantunderlyingtype).

#### Examples

```yql
SELECT FormatType(VariantTypeHandle(
    ParseTypeHandle("Tuple<Int32, String>")
)); -- Variant<Int32, String>
```

<a id="voidtypehandle-i-nulltypehandle"></a>

### VoidTypeHandle and NullTypeHandle {#void-null-type-handle}

#### Signature

```yql
VoidTypeHandle()->Void type handle
NullTypeHandle()->Null type handle
```

Constructing a handle for the Void and Null types, respectively.

#### Examples

```yql
SELECT FormatType(VoidTypeHandle()); -- Void
SELECT FormatType(NullTypeHandle()); -- Null
```

### CallableTypeComponents

#### Signature

```yql
CallableTypeComponents(CallableTypeHandle)->
Struct<
    Arguments:List<Struct<
        Flags:List<String>,
        Name:String,
        Type:TypeHandle>>,
    OptionalArgumentsCount:Uint32,
    Payload:String,
    Result:TypeHandle
>
```

Getting the description of the callable value type handle passed to the argument. Inverse function: [CallableTypeHandle](#callabletypehandle).

#### Examples

```yql
$formatArgument = ($x) -> {
    return AsStruct(
        FormatType($x.Type) as Type,
        $x.Name as Name,
        $x.Flags as Flags
    )
};

$formatCallable = ($x) -> {
    return AsStruct(
        $x.OptionalArgumentsCount as OptionalArgumentsCount,
        $x.Payload as Payload,
        FormatType($x.Result) as Result,
        ListMap($x.Arguments, $formatArgument) as Arguments
    )
};

SELECT $formatCallable(
    CallableTypeComponents(
        ParseTypeHandle("(Int32,[bar:Double?{Flags:AutoMap}])->String")
    )
);  -- (OptionalArgumentsCount: 1, Payload: "", Result: "String", Arguments: [
    --   (Type: "Int32", Name: "", Flags: []),
    --   (Type: "Double?", Name: "bar", Flags: ["AutoMap"]),
    -- ])
```

### CallableArgument

#### Signature

```yql
CallableArgument(TypeHandle, [String, [List<String>]])->Struct<Flags:List<String>,Name:String,Type:TypeHandle>
```

Packing the description of the callable value argument into a structure to be passed to the [CallableTypeHandle](#callabletypehandle) function using the following arguments:

1. Argument type handle.
2. Optional argument name. The default value is an empty string.
3. Optional argument flags as a list of strings. The default value is an empty list. Supported flags are "AutoMap".

### CallableTypeHandle

#### Signature

```yql
CallableTypeHandle(TypeHandle, List<Struct<Flags:List<String>,Name:String,Type:TypeHandle>>, [Uint32, [String]])->callable value type handle
```

Constructing the callable value type handle using the following arguments:

1. Handle of the return value type.
2. List of argument descriptions obtained using the [CallableArgument](#callableargument) function.
3. Optional number of optional arguments in the callable value. The default value is 0.
4. An optional label for the callable value type. The default value is an empty string.

Inverse function: [CallableTypeComponents](#callabletypecomponents).

#### Examples

```yql
SELECT FormatType(
    CallableTypeHandle(
        ParseTypeHandle("String"),
        AsList(
            CallableArgument(ParseTypeHandle("Int32")),
            CallableArgument(ParseTypeHandle("Double?"), "bar", AsList("AutoMap"))
        ),
        1
    )
);  -- Callable<(Int32,['bar':Double?{Flags:AutoMap}])->String>
```

### LambdaArgumentsCount

#### Signature

```yql
LambdaArgumentsCount(LambdaFunction)->Uint32
```

Getting the number of arguments in a lambda function.

#### Examples

```yql
SELECT LambdaArgumentsCount(($x, $y)->($x+$y))
; -- 2
```

### LambdaOptionalArgumentsCount

#### Signature

```yql
LambdaOptionalArgumentsCount(LambdaFunction)->Uint32
```

Getting the number of optional arguments in a lambda function.

#### Examples

```yql
SELECT LambdaOptionalArgumentsCount(($x, $y, $z?)->(if($x,$y,$z)))
; -- 1
```

### LinearTypeHandle and DynamicLinearTypeHandle {#lineartypehandle}

#### Signature

```yql
LinearTypeHandle(TypeHandle)->static linear type handle
DynamicLinearTypeHandle(TypeHandle)->dynamic linear type handle
```

Functions available starting with version [YQL 2025.04](https://github.com/ydb-platform/ydb/blob/7402b1bc5fce2db81cb0d8a2248dfa0fdf7c6751/yql/essentials/docs/ru/changelog/2025.04.md).
These functions construct a handle of a static or dynamic linear type based on the passed handle of the parameter type.

#### Examples

```yql
SELECT FormatType(LinearTypeHandle(
    TypeHandle(DataType("Bool"))
)); -- Linear<Bool>
```

{% endif %}
