# Детализированные метрики строковых таблиц

Детализированные метрики помогут узнать, в какую строковую таблицу записывают больше всего строк и как записи распределены по её [партициям](../../../concepts/datamodel/table.md#partitioning_row_table). Уровень детализации не влияет на сбор [общих метрик](index.md#datashards).

## Перед началом работы {#prerequisites}

Проверьте с администратором два условия.

1. У базы есть [SysViewProcessor](../../../concepts/glossary.md#sys-view-processor).
1. Все узлы, обслуживающие базу, запущены с включённым [фича-флагом](../../configuration/feature_flags.md#check-availability) `enable_data_shard_detailed_metrics`.

По умолчанию флаг выключен. Задать или сбросить параметр `METRICS_LEVEL` можно только при включённом флаге.

На уровне `PARTITION` число временных рядов растёт с числом партиций и реплик. Таблицы [вторичных индексов](../../../concepts/glossary.md#secondary-index) обычно наследуют настройку основной таблицы.

## Включите детализацию {#enable}

Выполните один из двух запросов [`ALTER TABLE`](../../../yql/reference/syntax/alter_table/index.md). Вместо `orders` укажите путь к существующей строковой таблице относительно базы.

Для **таблицы в целом** выберите `TABLE`.

```yql
ALTER TABLE `orders` SET (METRICS_LEVEL = "TABLE");
```

Для **таблицы и каждой её партиции** выберите `PARTITION`.

```yql
ALTER TABLE `orders` SET (METRICS_LEVEL = "PARTITION");
```

## Проверьте настройку {#check}

После изменения уровня детализации выполните [`SHOW CREATE TABLE`](../../../yql/reference/syntax/show_create.md).

```yql
SHOW CREATE TABLE `orders`;
```

Найдите `METRICS_LEVEL` в столбце `CreateQuery`. Например, `METRICS_LEVEL = 'PARTITION'` означает, что для таблицы включены метрики партиций. Если параметра нет, таблица наследует настройку базы.

## Сравните скорость записи по партициям {#compare}

На странице базы откройте [вкладку **Compute**](../../ydb-ui/ydb-monitoring.md#tenant_compute_page). В столбце **Tablets** найдите узел, где работает `SysViewProcessor`. В [интерфейсе мониторинга](../../../devops/observability/monitoring.md#web-metrics-subgroup) этого узла выберите группу `ydb_detailed` и найдите таблицу по [меткам](index.md#detailed-table-metrics).

На уровне `PARTITION` дождитесь, пока появятся счётчики всех партиций. Метрики обновляются периодически, поэтому снимите показания дважды с интервалом примерно в минуту. Если счётчик сбросился или состав партиций изменился, начните новый интервал.

1. Для каждого `tablet_id` вычислите прирост двух счётчиков строк. Используйте `table.datashard.partition.write.rows` для обычной записи и `table.datashard.partition.bulk_upsert.rows` для массовой загрузки.
1. Сложите оба прироста и разделите сумму на число секунд между замерами. Сравните, сколько строк в секунду приходится на каждую партицию.

Эти значения показывают нагрузку на запись. В них могут попасть записи из отменённых транзакций и строки, которые YDB пропустила при массовой загрузке.

Чтобы сохранять историю при переносе `SysViewProcessor`, настройте отдельный сбор метрик группы `ydb_detailed` на всех узлах, где он может работать. Для [Prometheus](../../../devops/observability/monitoring.md#web-metrics-prometheus) укажите путь `/counters/counters=ydb_detailed/name_label=name/prometheus`. При экспорте точки в именах метрик заменяются символами подчёркивания.

## Отключите детализацию или верните настройку базы {#disable}

Чтобы отключить детализацию для таблицы, задайте значение `DATABASE`.

```yql
ALTER TABLE `orders` SET (METRICS_LEVEL = "DATABASE");
```

Сбросьте параметр, чтобы таблица снова наследовала настройку базы. Если в базе включена детализация, она включится и для таблицы.

```yql
ALTER TABLE `orders` RESET (METRICS_LEVEL);
```

Ещё раз [проверьте настройку](#check). После `SET` в результате будет `METRICS_LEVEL = 'DATABASE'`. После `RESET` параметра `METRICS_LEVEL` в результате не будет.
