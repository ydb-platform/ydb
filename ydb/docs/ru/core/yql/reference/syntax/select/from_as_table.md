# FROM AS_TABLE

Обращение к именованным выражениям как к таблицам с помощью функции `AS_TABLE`.

`AS_TABLE($variable)` позволяет использовать значение `$variable` в качестве источника данных для запроса. Например, переменная `$variable` может иметь тип `List<Struct<...>>`, `Optional<Struct<...>>` или быть лямбдой без аргументов, возвращающей `Stream<Struct<...>>`.

При этом, если `$variable` имеет тип `Optional<List<Struct<...>>>`, то будет ошибка запроса: `Optional` в этом контексте преобразуется в список из нуля или одного элемента, а типом элемента остаётся `List<Struct<...>>` вместо требуемого `Struct<...>`. Привести тип `Optional<List<Struct<...>>>` к типу `List<Struct<...>>` можно, например, с помощью функции [Coalesce](../../builtins/basic.md#coalesce) или [Unwrap](../../builtins/basic.md#unwrap). Чтобы считать отсутствующий список пустой таблицей, используйте `AS_TABLE(Coalesce($variable, []))`. `Unwrap` подходит только для присутствующего optional-списка, иначе запрос завершается с ошибкой.

## Пример

```yql
$data = AsList(
    AsStruct(1u AS Key, "v1" AS Value),
    AsStruct(2u AS Key, "v2" AS Value),
    AsStruct(3u AS Key, "v3" AS Value));

SELECT Key, Value FROM AS_TABLE($data);
```

При совместном использовании с другими операторами изменения данных, такими как [UPSERT INTO](../upsert_into.md) или [INSERT INTO](../insert_into.md), необходимо или указывать модифицируемые колонки и в источнике, и в приемнике:

```yql
$data = AsList(
    AsStruct(1u AS Key, "v1" AS Value),
    AsStruct(2u AS Key, "v2" AS Value),
    AsStruct(3u AS Key, "v3" AS Value));

INSERT INTO `my_table` (Key, Value) SELECT Key, Value FROM AS_TABLE($data);
```

Или не указывать их вовсе:

```yql
$data = AsList(
    AsStruct(1u AS Key, "v1" AS Value),
    AsStruct(2u AS Key, "v2" AS Value),
    AsStruct(3u AS Key, "v3" AS Value));

INSERT INTO `my_table` SELECT * FROM AS_TABLE($data);
```
