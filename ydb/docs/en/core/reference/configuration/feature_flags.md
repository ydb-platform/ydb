# feature_flags

The `feature_flags` section enables or disables certain {{ ydb-short-name }} features using boolean flags. To enable a feature, set the corresponding feature flag to `true` in the cluster configuration. For example, to enable auto-partitioning of topics in CDC, add the following lines to the configuration:

```yaml
feature_flags:
  enable_topic_autopartitioning_for_cdc: true
```

{% note warning %}

Change the `feature_flags` settings only if you are sure of the consequences. Incorrect configuration may disrupt the cluster.

{% endnote %}

## Experimental features {#experimental}

Some YDB features are included in releases before they are ready for production use. Such features are disabled by default by the flags in this configuration section, and their documentation pages contain the "Experimental feature" warning.

Not every flag that is disabled by default relates to an experimental feature. Some flags control stable capabilities that not everyone needs. Only features whose documentation contains this warning are considered experimental.

### Why experimental features are included in releases

YDB is developed openly, and all changes go into a shared codebase. A feature the team is working on is included in the release along with the rest of the code but stays disabled and does not affect the cluster.

A feature being included in a release does not mean that it is ready or that its release is planned. An experimental feature may:

- change significantly: its syntax, API, or data storage format may change;
- remain experimental for a long time;
- be removed without ever becoming generally available.

### Risks of enabling

Stability, performance, and backward compatibility are not guaranteed for experimental features. Enabling the flag may cause:

- errors and cluster instability;
- performance degradation;
- data being written in a format that other YDB versions do not support. After that, rolling back to a previous version or upgrading may become impossible.

Enable an experimental feature flag only if you understand the consequences and are ready for them. Do not enable such flags in production clusters.

### If you want to try

- Use a test cluster with data you can afford to lose.
- Set the same flag value on all cluster nodes.
- Read the release notes before upgrading YDB: the feature's behavior may have changed.
- Report bugs and leave feedback in [GitHub Issues](https://github.com/ydb-platform/ydb/issues), specifying the flag name.

### How a feature becomes generally available

When a feature is ready, its flag is enabled by default, the warning disappears from the documentation for that version, and a corresponding entry appears in the release notes. Later, the flag may be removed from the configuration.

## Feature flags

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
<<<<<<< HEAD
| `enable_background_analyze_change_ratio` | Starting a background `ANALYZE` before the 24-hour interval expires when the [data change threshold](statistics_config.md#background-analyze-change-ratio-threshold-percent) is reached |
=======
| `enable_checksum_table` | Checksum calculation with [`CHECKSUM TABLE`](../../yql/reference/syntax/checksum-table.md) and [`DigestAggregate`](../../yql/reference/udf/list/digest-aggregate.md). |
>>>>>>> 5281e14c226 (Docs: add conditional warnings for the checksum feature flag (#60634))
| `enable_column_statistics` | Collecting [column statistics](../../yql/reference/syntax/analyze.md) with `ANALYZE` and using them in the [cost-based optimizer](../../concepts/query_execution/optimizer.md#statistics) to choose query plans |
| `enable_view_export` | Support for views (`VIEW`) in backup and restore operations |
| `enable_export_auto_dropping` | Automatic deletion of temporary directories and tables when exporting to S3 |
| `enable_followers_stats` | System views with information about the [history of overloaded partitions](../../dev/system-views#top-overload-partitions) |
| `enable_strict_acl_check` | Prohibition on granting rights to non-existent users and on deleting users who have been granted rights |
| `enable_strict_user_management` | Strict rules for administering local users (i.e., only a cluster or database administrator can administer local users) |
| `enable_database_admin` | Adding the database administrator role |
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
| `enable_alter_database` | [`ALTER DATABASE`](../../yql/reference/syntax/alter_database/index.md) statement: changing the owner and settings of a database |
| `enable_alter_database_create_hive_first` | Creating a dedicated Hive for a database's system tablets when the database is created |
