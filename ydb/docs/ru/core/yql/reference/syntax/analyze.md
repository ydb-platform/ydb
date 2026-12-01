# ANALYZE

{% if feature_flags.enable_column_statistics == false %}
{% note info "Функциональность выключена по умолчанию" %}

В этой версии статистика столбцов выключена флагом [`enable_column_statistics`](../../../reference/configuration/feature_flags.md). `ANALYZE` и использование статистики оптимизатором становятся доступны после включения флага в конфигурации кластера. [Как проверить доступность](../../../reference/configuration/feature_flags.md#check-availability).

{% endnote %}
{% endif %}

`ANALYZE` принудительно запускает сбор статистики для [стоимостного оптимизатора {{ ydb-short-name }}](../../../concepts/query_execution/optimizer.md).

## Синтаксис

```yql
ANALYZE <path_to_table> [ (<column_name> [, ...]) ]
```

Эта команда принудительно запускает синхронный сбор статистики таблицы и статистики столбцов для указанных столбцов или для всех столбцов, если столбцы не указаны. `ANALYZE` возвращает результат после сбора и обновления всей запрашиваемой статистики.

* `path_to_table` — путь к таблице, для которой должна быть собрана статистика.
* `column_name` — сбор статистики столбцов только для указанных столбцов таблицы.

Текущий набор статистики описан в [{#T}](../../../concepts/query_execution/optimizer.md#statistics).
