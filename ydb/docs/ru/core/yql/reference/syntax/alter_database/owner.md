# Изменение владельца базы данных

{% include [alter-database-experimental-warning](../../../../_includes/alter-database-experimental-warning.md) %}

Изменяет владельца базы данных. Выполнить операцию может только администратор базы данных.

## Синтаксис

```yql
ALTER DATABASE path OWNER TO user_name;
```

### Параметры

* `path` — путь к базе данных;
* `user_name` — имя пользователя, который станет владельцем базы данных.

## Примеры

Владельцем базы данных `/Root/test` становится пользователь `user1`:

```yql
ALTER DATABASE `/Root/test` OWNER TO user1;
```
