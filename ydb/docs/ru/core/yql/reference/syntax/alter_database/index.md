# ALTER DATABASE

<<<<<<< HEAD
{% if feature_flags.enable_alter_database == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`enable_alter_database`](../../../../reference/configuration/feature_flags.md). Её поведение может измениться без сохранения обратной совместимости, а сама функциональность может так и не стать общедоступной. Включение флага может привести к ошибкам, нестабильной работе кластера или невозможности сменить версию YDB. Не включайте флаг в production-кластерах.

{% endnote %}
{% endif %}
=======
{% include [alter-database-experimental-warning](../../../../_includes/alter-database-experimental-warning.md) %}
>>>>>>> 7a81e42822b ([docs] add description about feature flag enable_alter_database (#64081))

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
