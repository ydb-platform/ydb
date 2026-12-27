# ALTER DATABASE

{% include [alter-database-experimental-warning](../../../../_includes/alter-database-experimental-warning.md) %}

Изменяет настройки базы данных.

## Синтаксис

```yql
ALTER DATABASE path action;
```

### Параметры

* `path` — путь к базе данных;
* `action` — любое действие по изменению базы данных, из описанных ниже:
  * [Изменение владельца базы данных](owner.md).
  * [Изменение настроек базы данных](settings.md).
