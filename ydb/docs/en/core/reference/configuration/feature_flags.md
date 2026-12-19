# feature_flags

The `feature_flags` section enables or disables specific {{ ydb-short-name }} features using boolean flags. To enable a feature, set the corresponding feature flag to `true` in the cluster configuration. For example, to enable support for auto-partitioning of topics in the CDC, you need to add the following lines to the configuration:

```yaml
feature_flags:
  enable_topic_autopartitioning_for_cdc: true
```

## Feature Flags

<<<<<<< HEAD
| Flag          | Feature |
|---------------------------| ----------------------------------------------------|
| `enable_fulltext_index`                                   | [Fulltext index](../../dev/fulltext-indexes.md) for fulltext search |
| `enable_local_bloom_filter_index`                         | [Local Bloom skip index](../../dev/bloom-skip-indexes.md#types) of type `bloom_filter` |
| `enable_local_bloom_ngram_filter_index`                   | [Local Bloom skip index](../../dev/bloom-skip-indexes.md#types) of type `bloom_ngram_filter` |
| `enable_topic_autopartitioning_for_cdc`                  | [Auto-partitioning topics](../../concepts/cdc.md#topic-partitions) for row-oriented tables in CDC |
| `enable_access_to_index_impl_tables`                     | Support for [followers (read replicas)](../../yql/reference/syntax/alter_table/indexes.md) for covered secondary indexes |
| `enable_changefeeds_export`, `enable_changefeeds_import` | Support for changefeeds in backup and restore operations |
| `enable_view_export`                                     | Support for views in backup and restore operations |
| `enable_export_auto_dropping`                            | Automatic cleanup of temporary tables and directories during export to S3 |
| `enable_followers_stats`                                 | System views with information about [history of overloaded partitions](../../dev/system-views.md#top-overload-partitions) |
| `enable_strict_acl_check`                                | Strict ACL checks — do not allow granting rights to non-existent users and delete users with permissions |
| `enable_strict_user_management`                          | Strict checks for local users — only the cluster or database administrator can administer local users |
| `enable_database_admin`                                  | The role of a database administrator |
| `enable_kafka_native_balancing`                          | Client balancing of partitions when reading using the [Kafka protocol](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy) |
| `enable_topic_compactification_by_key`                   | Enabling topic compactification in the [YDB Topics Kafka API](../../reference/kafka-api/index.md) |
| `enable_kafka_transactions`                              | Enabling transactions in the [YDB Topics Kafka API](../../reference/kafka-api/index.md) |
| `enable_grpc_audit`                                      | Enabling [audit](../../security/audit-log.md#grpc-connection) of gRPC connection state changes |
=======
| Flag | Function |
| --- | --- |
| `enable_json_index` | [JSON indexes](../../dev/json-indexes.md) to speed up search in JSON fields |
| `enable_json_index_auto_select` | Automatic selection of [JSON indexes](../../dev/json-indexes.md) when executing queries |
| `enable_fulltext_index` | [Full-text index](../../dev/fulltext-indexes.md) for full-text search |
| `enable_fulltext_index_row_id` | [Full-text indexes](../../dev/fulltext-indexes.md#primary-key) on tables with a non-integer or composite primary key via `__ydb_row_id` |
| `enable_local_bloom_filter_index` | [Local Bloom index](../../dev/bloom-skip-indexes.md#types) of type `bloom_filter` |
| `enable_local_bloom_ngram_filter_index` | [Local Bloom index](../../dev/bloom-skip-indexes.md#types) of type `bloom_ngram_filter` |
| `enable_local_min_max_index` | [Local min_max index](../../dev/min_max-skip-index.md) |
| `enable_topic_autopartitioning_for_cdc` | [Auto-partitioning of topics](../../concepts/cdc.md#topic-partitions) in CDC for row tables |
| `enable_online_add_unique_index` | [Building a unique secondary index](../../concepts/query_execution/secondary_indexes.md#index-add) on an existing table without blocking writes during the build |
| `enable_access_to_index_impl_tables` | Ability to [specify the number of replicas](../../yql/reference/syntax/alter_table/indexes.md) for a secondary index |
| `enable_backup_service` | [Backup collections](../../concepts/datamodel/backup-collection.md): full and incremental backups for row tables |
| `enable_changefeeds_export`, `enable_changefeeds_import` | Support for change feeds (changefeed) in backup and restore operations |
| `enable_checksum_table` | Checksum calculation with [`CHECKSUM TABLE`](../../yql/reference/syntax/checksum-table.md) and [`DigestAggregate`](../../yql/reference/udf/list/digest-aggregate.md). |
| `enable_column_statistics` | Collecting [column statistics](../../yql/reference/syntax/analyze.md) with `ANALYZE` and using them in the [cost-based optimizer](../../concepts/query_execution/optimizer.md#statistics) to choose query plans |
| `enable_analyze_sampling` | [Sampled statistics collection](../../yql/reference/syntax/analyze.md#sampling) with `ANALYZE ... SAMPLE` |
| `enable_backup_table_checksum` | Calculates row table checksums on the source cluster during server-side export to S3 or the filesystem and validates them on the destination cluster during import. Filesystem operations also require `enable_fs_backups`. |
| `enable_view_export` | Support for views (`VIEW`) in backup and restore operations |
| `enable_export_auto_dropping` | Automatic deletion of temporary directories and tables when exporting to S3 |
| `enable_followers_stats` | System views with information about the [history of overloaded partitions](../../dev/system-views.md#top-overload-partitions) |
| `enable_strict_acl_check` | Prohibition on granting rights to non-existent users and on deleting users who have been granted rights |
| `enable_strict_user_management` | Strict rules for administering local users (i.e., only a cluster or database administrator can administer local users) |
| `enable_database_admin` | Adding the database administrator role |
| `enable_kill_session` | Forced session termination with [KILL SESSION](../../yql/reference/syntax/kill-session.md) |
| `enable_kafka_native_balancing` | Client-side balancing of partitions when reading via the [Kafka protocol](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy) |
| `enable_topic_compactification_by_key` | Enabling topic compaction in the [YDB Topics Kafka API](../../reference/kafka-api/index.md) |
| `enable_kafka_transactions` | Enabling transactions in the [YDB Topics Kafka API](../../reference/kafka-api/index.md) |
| `enable_external_data_sources` | Enabling [external data sources](../../concepts/datamodel/external_data_source.md) |
| `enable_grpc_audit` | Enabling [audit](../../security/audit-log.md#grpc-connection) of gRPC connection state changes |
| `enable_fs_backups` | Enabling [backup and restore operations to a network file system](../../concepts/backup.md#nfs) |
| `switch_to_config_v2` | Switching from configuration V1 to [configuration V2](../../devops/configuration-management/migration/migration-to-v2.md) |
| `enable_streaming_queries` | Enabling [streaming queries](../../concepts/streaming-query/streaming-query.md) |
| `enable_user_attributes_in_topic_query` | [User-defined message attributes](../../concepts/query_execution/topics.md#system-metadata) in topic queries via `__ydb_user_attributes` |
| `enable_stable_node_names` | Enabling [stable names for dynamic nodes](node_broker_config.md) |
| `enable_alter_database_create_hive_first` | Creating a dedicated Hive for a database's system tablets when the database is created |
>>>>>>> 3d20b808ce0 (KIKIMR-27634 Document backup table checksums)
