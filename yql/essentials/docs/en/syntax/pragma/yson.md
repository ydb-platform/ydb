# Yson

Yson pragmas set the defaults for explicit and implicit [Yson UDF calls](../../udf/list/yson.md). See [Yson::Options](../../udf/list/yson.md#ysonoptions) for details.

Yson pragmas apply to subsequent expressions until the end of the module.

## `yson.AutoConvert` {#autoconvert}

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

Enables automatic conversion to the required type in explicit and implicit Yson UDF calls. With [strict SQL pragma argument validation](global.md#strictsqlpragmaargsvalidation), omit the value or specify `"true"` to enable conversion and specify `"false"` to disable it. When strict validation is disabled, this pragma ignores its argument and always enables conversion.

## `yson.Strict` {#strict}

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | true | Yes |

Strict mode control in all Yson UDF calls, including implicit calls. If the value is omitted or is `"true"`, it enables the strict mode. If the value is `"false"`, it disables the strict mode.

## `yson.DisableStrict`

| Value type | Default | Allowed in project settings |
| --- | --- | --- |
| Flag | false | Yes |

An inverted version of `yson.Strict`. If the value is omitted or is `"true"`, it disables the strict mode. If the value is `"false"`, it enables the strict mode.

## `yson.CastToString` / `yson.DisableCastToString`

| Arguments | Allowed in project settings |
| --- | --- |
| Optional boolean | Yes |

With no value or with `"true"`, `yson.CastToString` allows `CAST` from `Yson` to `String`, and `yson.DisableCastToString` forbids it. Specifying `"false"` reverses the effect of either pragma.
