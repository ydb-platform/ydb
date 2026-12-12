# feature_flags

Секция `feature_flags` включает или отключает определённые функции {{ ydb-short-name }} с помощью булевых флагов. Для включения функции установите соответствующий функциональный флаг в значение `true` в конфигурации кластера. Например, для включения поддержки автопартиционирования топиков в CDC, нужно добавить следующие строки в конфигурацию:

```yaml
feature_flags:
  enable_topic_autopartitioning_for_cdc: true
```

{% note warning %}

Изменяйте параметры секции `feature_flags`, только если уверены в последствиях. Неверная настройка может нарушить работу кластера.

{% endnote %}

## Экспериментальная функциональность {#experimental}

Часть функций YDB попадает в релизы до того, как они готовы к использованию в production. Такие функции по умолчанию выключены флагами из этого раздела конфигурации, а на их страницах в документации есть предупреждение «Экспериментальная функциональность».

Не каждый флаг, выключенный по умолчанию, относится к экспериментальной функциональности. Некоторые флаги управляют стабильными возможностями, которые нужны не всем. Экспериментальной считается только функциональность, у которой в документации есть такое предупреждение.

### Почему экспериментальные функции есть в релизе

YDB разрабатывается открыто, и все изменения попадают в общую кодовую базу. Функция, над которой работает команда, включается в релиз вместе с остальным кодом, но остаётся выключенной и не влияет на работу кластера.

Наличие функции в релизе не означает, что она готова или что её выпуск запланирован. Экспериментальная функция может:

- существенно измениться: поменяются синтаксис, API или формат хранения данных;
- долго оставаться экспериментальной;
- быть удалена, так и не став общедоступной.

### Риски включения

Для экспериментальных функций не гарантируются стабильность, производительность и обратная совместимость. Включение флага может привести к:

- ошибкам и нестабильной работе кластера;
- снижению производительности;
- записи данных в формате, который не поддерживается другими версиями YDB. После этого откат на предыдущую версию или обновление может стать невозможным.

Включайте флаг экспериментальной функции, только если понимаете последствия и готовы к ним. Не включайте такие флаги в production-кластерах.

### Если вы хотите попробовать

- Используйте тестовый кластер с данными, которые не жалко потерять.
- Устанавливайте одинаковое значение флага на всех узлах кластера.
- Перед обновлением YDB читайте release notes: поведение функции могло измениться.
- Сообщайте об ошибках и оставляйте отзывы в [GitHub Issues](https://github.com/ydb-platform/ydb/issues), указывая имя флага.

### Как функция становится общедоступной

Когда функция готова, её флаг включается по умолчанию, предупреждение исчезает из документации этой версии, а в release notes появляется соответствующая запись. Позже флаг может быть удалён из конфигурации.

## Функциональные флаги

| Флаг          | Функция |
|---------------------------| ----------------------------------------------------|
| `enable_json_index`                                      | [JSON-индексы](../../dev/json-indexes.md) для ускорения поиска в полях JSON |
| `enable_json_index_auto_select`                          | Автоматический выбор [JSON-индексов](../../dev/json-indexes.md) при выполнении запросов |
| `enable_fulltext_index`                                  | [Полнотекстовый индекс](../../dev/fulltext-indexes.md) для полнотекстового поиска |
| `enable_fulltext_index_row_id`                           | [Полнотекстовые индексы](../../dev/fulltext-indexes.md#primary-key) на таблицах с нецелочисленным или составным первичным ключом через `__ydb_row_id` |
| `enable_local_bloom_filter_index`                        | [Локальный Блум-индекс](../../dev/bloom-skip-indexes.md#types) типа `bloom_filter` |
| `enable_local_bloom_ngram_filter_index`                  | [Локальный Блум-индекс](../../dev/bloom-skip-indexes.md#types) типа `bloom_ngram_filter` |
| `enable_local_min_max_index`                             | [Локальный min_max-индекс](../../dev/min_max-skip-index.md) |
| `enable_topic_autopartitioning_for_cdc`                  | [Автопартиционирование топиков](../../concepts/cdc.md#topic-partitions) в CDC для строковых таблиц |
| `enable_online_add_unique_index` | [Построение уникального вторичного индекса](../../concepts/query_execution/secondary_indexes.md#index-add) в существующей таблице без блокировки записи на время построения |
| `enable_access_to_index_impl_tables`                     | Возможность [указания числа реплик](../../yql/reference/syntax/alter_table/indexes.md) для вторичного индекса |
| `enable_backup_service` | [Коллекции резервных копий](../../concepts/datamodel/backup-collection.md): полные и инкрементальные резервные копии строковых таблиц |
| `enable_changefeeds_export`, `enable_changefeeds_import` | Поддержка потоков изменений (changefeed) в операциях резервного копирования и восстановления |
<<<<<<< HEAD
| `enable_background_analyze_change_ratio` | Запуск фонового `ANALYZE` до истечения интервала в 24 часа при достижении [порога изменений данных](statistics_config.md#background-analyze-change-ratio-threshold-percent) |
=======
| `enable_checksum_table` | Вычисление контрольных сумм с помощью [`CHECKSUM TABLE`](../../yql/reference/syntax/checksum-table.md) и [`DigestAggregate`](../../yql/reference/udf/list/digest-aggregate.md). |
>>>>>>> 5281e14c226 (Docs: add conditional warnings for the checksum feature flag (#60634))
| `enable_column_statistics` | Сбор [статистики столбцов](../../yql/reference/syntax/analyze.md) командой `ANALYZE` и её использование [стоимостным оптимизатором](../../concepts/query_execution/optimizer.md#statistics) при выборе плана запроса |
| `enable_view_export`                                     | Поддержка представлений (`VIEW`) в операциях резервного копирования и восстановления |
| `enable_export_auto_dropping`                            | Автоудаление временных директорий и таблиц при экспорте в S3 |
| `enable_followers_stats`                                 | Системные представления с информацией об [истории перегруженных партиций](../../dev/system-views#top-overload-partitions) |
| `enable_strict_acl_check`                                | Запрет на выдачу прав несуществующим пользователям и на удаление пользователей, которым выданы права |
| `enable_strict_user_management`                          | Строгие правила администрирования локальных пользователей (т.е. администрировать локальных пользователей может только администратор кластера или базы данных)|
| `enable_database_admin`                                  | Добавление роли администратора базы данных |
| `enable_kafka_native_balancing`                          | Клиентская балансировка партиций при чтении по [протоколу Kafka](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy) |
| `enable_topic_compactification_by_key`                   | Включение компактификации топиков в [YDB Topics Kafka API](../../reference/kafka-api/index.md)|
| `enable_kafka_transactions`                              | Включение транзакций в [YDB Topics Kafka API](../../reference/kafka-api/index.md)|
| `enable_external_data_sources`                           | Включение [внешних источников данных](../../concepts/datamodel/external_data_source.md)|
| `enable_grpc_audit`                                      | Включение [аудита](../../security/audit-log.md#grpc-connection) изменений состояния gRPC-соединения |
| `enable_fs_backups`                                      | Включение операций [резервного копирования и восстановления на сетевую файловую систему](../../concepts/backup.md#nfs) |
| `switch_to_config_v2`                                    | Переход с конфигурации V1 на [конфигурацию V2](../../devops/configuration-management/migration/migration-to-v2.md) |
| `enable_streaming_queries`                               | Включение [потоковых запросов](../../concepts/streaming-query/streaming-query.md) |
| `enable_user_attributes_in_topic_query`                  | [Пользовательские атрибуты сообщений](../../concepts/query_execution/topics.md#system-metadata) в запросах к топикам через `__ydb_user_attributes` |
| `enable_stable_node_names`                               | Включение [стабильных имен динамических узлов](node_broker_config.md) |
| `enable_alter_database`                                  | Оператор [`ALTER DATABASE`](../../yql/reference/syntax/alter_database/index.md): изменение владельца и настроек базы данных |
| `enable_alter_database_create_hive_first`                | Создание отдельного Hive для системных таблеток базы при создании базы данных |
