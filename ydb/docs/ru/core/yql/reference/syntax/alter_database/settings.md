# Изменение настроек базы данных

<<<<<<< HEAD
{% if feature_flags.enable_alter_database == false %}
{% note warning "Экспериментальная функциональность" %}

Функциональность находится в разработке и по умолчанию выключена флагом [`enable_alter_database`](../../../../reference/configuration/feature_flags.md). Её поведение может измениться без сохранения обратной совместимости, а сама функциональность может так и не стать общедоступной. Включение флага может привести к ошибкам, нестабильной работе кластера или невозможности сменить версию YDB. Не включайте флаг в production-кластерах.

{% endnote %}
{% endif %}
=======
{% include [alter-database-experimental-warning](../../../../_includes/alter-database-experimental-warning.md) %}
>>>>>>> 7a81e42822b ([docs] add description about feature flag enable_alter_database (#64081))

Изменяет настройки базы данных. Выполнить операцию может только администратор базы данных.

## Синтаксис

```yql
ALTER DATABASE path SET (key = value, ...)
```

### Параметры

* `path` — путь к базе данных.
* `key` — имя изменяемой настройки:
  * `MAX_PATHS` — [максимальное количество путей](../../../../concepts/limits-ydb.md#schema-object) (объектов в схеме) в базе данных.
  * `MAX_SHARDS` — [максимальное количество таблеток](../../../../concepts/limits-ydb.md#schema-object) в базе данных.
  * `MAX_CHILDREN_IN_DIR` — [максимальное количество объектов в директории](../../../../concepts/limits-ydb.md#schema-object).
  * `MAX_SHARDS_IN_PATH` — [максимальное количество таблеток, ассоциированных с одним объектом схемы](../../../../concepts/limits-ydb.md#schema-object). Например, максимальное количество партиций одной таблицы.
* `value` — значение изменяемой настройки.

## Примеры

Изменение ограничения на максимальное количество путей (объектов в схеме) в базе данных `/Root/test`:

```yql
ALTER DATABASE `/Root/test` SET (MAX_PATHS = 20000);
```
