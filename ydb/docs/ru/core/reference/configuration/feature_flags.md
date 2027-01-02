# feature_flags

В рамках классического подхода [feature toggling](https://en.wikipedia.org/wiki/Feature_toggle) проект YDB реализует механизм фича-флагов.

Фича-флаги — настройки, которые включают или отключают отдельные возможности YDB. Они позволяют включать новую функциональность поэтапно: её код уже может присутствовать в установленной версии YDB, а сама функциональность ещё недоступна пользователям.

## Кто переключает фича-флаги {#management}

Переключать фича-флаги может владелец функциональности, знакомый с её внутренней реализацией. Переключение — сложный процесс: необходимо учитывать состояние кластера, зависимости между возможностями и совместимость версий и форматов данных.

Не переключайте флаги самостоятельно, если у вас недостаточно знаний о внутренней реализации функциональности и последствиях изменения её состояния. Перед переключением изучите документацию нужной версии YDB и при необходимости обсудите изменение с владельцем функциональности.

{% note warning %}

Включение флага может повлиять на совместимость данных и заблокировать откат YDB на предыдущую версию. Такой откат может понадобиться, если после обновления обнаружится критическая ошибка.

{% endnote %}

## Экспериментальная функциональность {#experimental}

### Почему флаг может быть выключен {#availability}

Часть функциональности попадает в релиз в экспериментальном состоянии. Она ещё находится в разработке, поэтому по умолчанию выключена. Её поведение, синтаксис, API или формат хранения данных могут измениться без сохранения обратной совместимости. Такая функциональность может долго оставаться экспериментальной или быть удалена, так и не став общедоступной.

При этом не каждый выключенный флаг означает экспериментальную функциональность. Некоторые флаги управляют стабильными возможностями, которые нужны не всем. Статус конкретной возможности проверяйте по её документации для нужной версии YDB.

Наличие описания возможности в документации или её кода в релизе ещё не означает, что она включена на кластере вашей базы.

### Чем опасно включение экспериментальной функциональности {#risks}

Для экспериментальной функциональности не гарантируются стабильность, производительность и обратная совместимость. Включение её флага может привести к:

* ошибкам при выполнении запросов или нестабильной работе кластера;
* снижению производительности;
* записи данных в формате, который не поддерживается предыдущей версией YDB.

В последнем случае отключение флага не обязательно возвращает данные в прежний формат. Поэтому возможность отката версии нужно оценивать до включения функциональности, а не после возникновения проблемы.

Не включайте экспериментальную функциональность в production-кластерах. Для проверки используйте отдельный тестовый кластер с данными, которые не жалко потерять.

## Как узнать, доступна ли функциональность {#check-availability}

При проверке доступности учитывайте установленную версию YDB и конфигурацию кластера.

1. Прочитайте документацию нужной версии и release notes. Проверьте ограничения функциональности и указания на её экспериментальный статус.
2. Проверьте значение флага в конфигурации каждого узла, на котором он используется. Для V1 проверьте [статическую конфигурацию](../../devops/configuration-management/configuration-v1/config-overview.md#static-config) на узлах хранения. Для узлов с динамической конфигурацией [сгенерируйте конечную конфигурацию](../../devops/configuration-management/configuration-v1/dynamic-config-selectors.md#selectors-resolve). Для V2 [получите конфигурацию кластера](../../devops/configuration-management/configuration-v2/update-config.md). Описания флагов приведены в [справочнике](#functional-flags).

Значение флага по умолчанию определяется кодом соответствующей версии YDB. В конфигурации кластера значение может отличаться от значения по умолчанию. Поэтому справочник флагов не заменяет проверку фактической доступности на вашем кластере.

## Как функциональность становится общедоступной {#general-availability}

Когда экспериментальная функциональность готова к общему использованию, её флаг включают по умолчанию в соответствующей версии YDB. Из документации этой версии убирают предупреждение об экспериментальном статусе, а в release notes появляется запись о доступности функциональности.

После обновления кластера проверьте его конфигурацию: явно заданное значение флага может отличаться от нового значения по умолчанию.

## Настройка флагов {#configuration}

Секция `feature_flags` включает или отключает отдельные возможности {{ ydb-short-name }} в основной конфигурации кластера. С помощью [селекторов динамической конфигурации](../../devops/configuration-management/configuration-v1/dynamic-config-selectors.md) можно переопределить флаги для отдельных баз данных или групп узлов. Чтобы включить возможность, установите соответствующий фича-флаг в значение `true`. Например, для включения поддержки автопартиционирования топиков в CDC добавьте следующие строки в конфигурацию:

```yaml
feature_flags:
  enable_topic_autopartitioning_for_cdc: true
```

## Функциональные флаги {#functional-flags}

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
| `database_yaml_config_allowed` | [Замена YAML-конфигурации отдельной базы данных](../ydb-cli/commands/configuration/database.md#replace) |
| `enable_get_node_labels` | [Получение меток узла для вычисления конфигурации](../ydb-cli/commands/configuration/database.md#resolve) |
| `enable_single_composite_action_group` | [Запрос разрешений на обслуживание нескольких целей одной группой](../ydb-cli/commands/maintenance.md#lock) |
| `enable_cms_smart_availability_mode` | [Режим проверки доступности `smart` при обслуживании](../ydb-cli/commands/maintenance.md#lock) |
| `enable_checksum_table` | Вычисление контрольных сумм с помощью [`CHECKSUM TABLE`](../../yql/reference/syntax/checksum-table.md) и [`DigestAggregate`](../../yql/reference/udf/list/digest-aggregate.md). |
| `enable_column_statistics` | Сбор [статистики столбцов](../../yql/reference/syntax/analyze.md) командой `ANALYZE` и её использование [стоимостным оптимизатором](../../concepts/query_execution/optimizer.md#statistics) при выборе плана запроса |
| `enable_analyze_sampling` | [Сбор статистики по выборке](../../yql/reference/syntax/analyze.md#sampling) командой `ANALYZE ... SAMPLE` |
| `enable_backup_table_checksum` | Вычисление контрольных сумм строковых таблиц на исходном кластере при серверном экспорте в S3 или файловую систему и проверка сумм на кластере назначения при импорте. Для операций через файловую систему также требуется `enable_fs_backups`. |
| `enable_view_export`                                     | Поддержка представлений (`VIEW`) в операциях резервного копирования и восстановления |
| `enable_export_auto_dropping`                            | Автоудаление временных директорий и таблиц при экспорте в S3 |
| `enable_followers_stats`                                 | Системные представления с информацией об [истории перегруженных партиций](../../dev/system-views.md#top-overload-partitions) |
| `enable_strict_acl_check`                                | Запрет на выдачу прав несуществующим пользователям и на удаление пользователей, которым выданы права |
| `enable_strict_user_management`                          | Строгие правила администрирования локальных пользователей (т.е. администрировать локальных пользователей может только администратор кластера или базы данных)|
| `enable_database_admin`                                  | Добавление роли администратора базы данных |
| `enable_kill_session`                                    | Принудительное завершение сессий через [KILL SESSION](../../yql/reference/syntax/kill-session.md) |
| `enable_kafka_native_balancing`                          | Клиентская балансировка партиций при чтении по [протоколу Kafka](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy) |
| `enable_topic_compactification_by_key`                   | Включение компактификации топиков в [YDB Topics Kafka API](../../reference/kafka-api/index.md)|
| `enable_kafka_transactions`                              | Включение транзакций в [YDB Topics Kafka API](../../reference/kafka-api/index.md)|
| `enable_external_data_sources`                           | Включение [внешних источников данных](../../concepts/datamodel/external_data_source.md)|
| `enable_resource_pools`                                  | Включение [пулов ресурсов](../../dev/resource-consumption-management.md) в Workload Manager |
| `enable_grpc_audit`                                      | Включение [аудита](../../security/audit-log.md#grpc-connection) изменений состояния gRPC-соединения |
| `enable_fs_backups`                                      | Включение операций [резервного копирования и восстановления на сетевую файловую систему](../../concepts/backup.md#nfs) |
| `collect_hour_metric`                                    | Сбор [часовых метрик запросов](../../dev/system-views.md#query-metrics) в представлении `query_metrics_one_hour` |
| `switch_to_config_v2`                                    | Переход с конфигурации V1 на [конфигурацию V2](../../devops/configuration-management/migration/migration-to-v2.md) |
| `enable_streaming_queries`                               | Включение [потоковых запросов](../../concepts/streaming-query/streaming-query.md) |
| `enable_user_attributes_in_topic_query`                  | [Пользовательские атрибуты сообщений](../../concepts/query_execution/topics.md#system-metadata) в запросах к топикам через `__ydb_user_attributes` |
| `enable_stable_node_names`                               | Включение [стабильных имен динамических узлов](node_broker_config.md) |
| `enable_alter_database`                                  | Оператор [`ALTER DATABASE`](../../yql/reference/syntax/alter_database/index.md): изменение владельца и настроек базы данных |
| `enable_alter_database_create_hive_first`                | Создание отдельного Hive для системных таблеток базы при создании базы данных |
| `enable_collect_by_complete_deletion_block` | Удаление устаревших метаданных после [полного удаления таблетки](../../devops/concepts/tablet-deletion.md) |
| `enable_vdisk_fresh_space_projection` | [Прогнозирование места для компакшна Fresh](../../devops/concepts/vdisk-fresh-space-projection.md) с упреждающим резервированием дискового пространства |
| `enable_vdisk_planned_compaction` | [Плановый компакшн VDisk](../../devops/concepts/vdisk-planned-compaction.md) с координацией задач при нехватке места |
| `enable_tight_pdisk_space_colors` | [Сниженные пороги цветовых состояний PDisk](../../devops/concepts/tight-pdisk-space-colors.md) для увеличения полезной ёмкости хранилища |
| `enable_vdisk_heap_allocator` | [Heap-аллокатор VDisk](../../devops/concepts/vdisk-heap-allocator.md) для более плотного размещения данных на выбранных VDisk |
