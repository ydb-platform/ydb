# feature_flags

Секция `feature_flags` включает или отключает определённые функции {{ ydb-short-name }} с помощью булевых флагов. Для включения функции установите соответствующий функциональный флаг в значение `true` в конфигурации кластера. Например, для включения поддержки автопартиционирования топиков в CDC, нужно добавить следующие строки в конфигурацию:

```yaml
feature_flags:
  enable_topic_autopartitioning_for_cdc: true
```

## Функциональные флаги

| Флаг          | Функция |
|---------------------------| ----------------------------------------------------|
| `enable_json_index`                                      | [JSON-индексы](../../dev/json-indexes.md) для ускорения поиска в полях JSON |
| `enable_json_index_auto_select`                          | Автоматический выбор [JSON-индексов](../../dev/json-indexes.md) при выполнении запросов |
| `enable_fulltext_index`                                  | [Полнотекстовый индекс](../../dev/fulltext-indexes.md) для полнотекстового поиска |
| `enable_local_bloom_filter_index`                        | [Локальный Блум-индекс](../../dev/bloom-skip-indexes.md#types) типа `bloom_filter` |
| `enable_local_bloom_ngram_filter_index`                  | [Локальный Блум-индекс](../../dev/bloom-skip-indexes.md#types) типа `bloom_ngram_filter` |
| `enable_topic_autopartitioning_for_cdc`                  | [Автопартиционирование топиков](../../concepts/cdc.md#topic-partitions) в CDC для строковых таблиц |
| `enable_access_to_index_impl_tables`                     | Возможность [указания числа реплик](../../yql/reference/syntax/alter_table/indexes.md) для вторичного индекса |
| `enable_changefeeds_export`, `enable_changefeeds_import` | Поддержка потоков изменений (changefeed) в операциях резервного копирования и восстановления |
<<<<<<< HEAD
=======
| `enable_checksum_table` | Вычисление контрольных сумм с помощью [`CHECKSUM TABLE`](../../yql/reference/syntax/checksum-table.md) и [`DigestAggregate`](../../yql/reference/udf/list/digest-aggregate.md). |
| `enable_column_statistics` | Сбор [статистики столбцов](../../yql/reference/syntax/analyze.md) командой `ANALYZE` и её использование [стоимостным оптимизатором](../../concepts/query_execution/optimizer.md#statistics) при выборе плана запроса |
| `enable_analyze_sampling` | [Сбор статистики по выборке](../../yql/reference/syntax/analyze.md#sampling) командой `ANALYZE ... SAMPLE` |
<<<<<<< HEAD
| `enable_backup_table_checksum` | [Контрольные суммы таблиц](../ydb-cli/export-import/file-structure.md#table-checksums) при серверном экспорте и импорте строковых таблиц через S3 и файловую систему. По умолчанию выключен. |
>>>>>>> 3d20b808ce0 (KIKIMR-27634 Document backup table checksums)
=======
| `enable_backup_table_checksum` | Вычисление контрольных сумм строковых таблиц на исходном кластере при серверном экспорте в S3 или файловую систему и проверка сумм на кластере назначения при импорте. Для операций через файловую систему также требуется `enable_fs_backups`. |
>>>>>>> 15845149276 (KIKIMR-27634 Align backup checksum docs with feature flag defaults)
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
