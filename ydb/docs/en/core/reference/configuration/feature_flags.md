# feature_flags

YDB implements feature flags following the established [feature toggling](https://en.wikipedia.org/wiki/Feature_toggle) approach.

Feature flags are settings that enable or disable individual YDB capabilities. They allow new functionality to be enabled gradually: its code may already be present in the installed YDB version while the functionality itself is still unavailable to users.

## Who Changes Feature Flags {#management}

Feature flags can be changed by the feature owner, who understands its internal implementation. Changing a flag is a complex process: it requires considering the cluster state, dependencies between capabilities, and compatibility between versions and data formats.

Do not change flags yourself if you do not have sufficient knowledge of the feature's internal implementation and the consequences of changing its state. Before changing a flag, read the documentation for your YDB version and, if necessary, discuss the change with the feature owner.

{% note warning %}

Enabling a flag may affect data compatibility and prevent rolling YDB back to a previous version. Such a rollback may be necessary if a critical error is discovered after an upgrade.

{% endnote %}

## Experimental Functionality {#experimental}

### Why a Flag May Be Disabled {#availability}

Some functionality is included in a release in an experimental state. It is still under development and is therefore disabled by default. Its behavior, syntax, API, or data storage format may change without backward compatibility. Such functionality may remain experimental for a long time or be removed without ever becoming generally available.

However, not every disabled flag indicates experimental functionality. Some flags control stable capabilities that not everyone needs. Check the status of a particular capability in the documentation for the relevant YDB version.

A capability being described in the documentation or its code being included in a release does not necessarily mean that it is enabled on your database's cluster.

### Risks of Enabling Experimental Functionality {#risks}

Stability, performance, and backward compatibility are not guaranteed for experimental functionality. Enabling its flag may lead to:

* errors when executing queries or cluster instability;
* reduced performance;
* data being written in a format that the previous YDB version does not support.

In the last case, disabling the flag does not necessarily restore the previous data format. You should therefore assess whether a version rollback is possible before enabling the functionality, rather than after a problem occurs.

Do not enable experimental functionality in production clusters. Use a separate test cluster with data you can afford to lose.

## How to Check Whether Functionality Is Available {#check-availability}

When checking availability, consider the installed YDB version and the cluster configuration.

1. Read the documentation and release notes for the relevant version. Check the functionality's limitations and any indication of its experimental status.
2. Check the flag in the configuration used by each affected node. For V1, check the [static configuration](../../devops/configuration-management/configuration-v1/config-overview.md#static-config) on storage nodes and [resolve the selectors](../../devops/configuration-management/configuration-v1/dynamic-config-selectors.md#selectors-resolve) for nodes that use dynamic configuration. For V2, [fetch the cluster configuration](../../devops/configuration-management/configuration-v2/update-config.md). See the [flag reference](#functional-flags) for descriptions.

The default flag value is determined by the code of the corresponding YDB version. The value in the cluster configuration may differ from the default. The flag reference therefore does not replace checking actual availability on your cluster.

## How Functionality Becomes Generally Available {#general-availability}

When experimental functionality is ready for general use, its flag is enabled by default in the corresponding YDB version. The experimental status warning is removed from that version's documentation, and the release notes announce the functionality's availability.

After upgrading the cluster, check its configuration: an explicitly set flag value may differ from the new default.

## Configuring Flags {#configuration}

The `feature_flags` section enables or disables certain {{ ydb-short-name }} features in the main cluster configuration. With [dynamic configuration selectors](../../devops/configuration-management/configuration-v1/dynamic-config-selectors.md), you can override flags for individual databases or node groups. To enable a feature, set the corresponding feature flag to `true`. For example, to enable auto-partitioning of topics in CDC, add the following lines to the configuration:

```yaml
feature_flags:
  enable_topic_autopartitioning_for_cdc: true
```

## Feature Flags {#functional-flags}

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
| `database_yaml_config_allowed` | [Replace the YAML configuration of an individual database](../ydb-cli/commands/configuration/database.md#replace) |
| `enable_get_node_labels` | [Fetch node labels to resolve a configuration](../ydb-cli/commands/configuration/database.md#resolve) |
| `enable_single_composite_action_group` | [Request maintenance permissions for multiple targets as a group](../ydb-cli/commands/maintenance.md#lock) |
| `enable_cms_smart_availability_mode` | [Use the `smart` availability mode for maintenance](../ydb-cli/commands/maintenance.md#lock) |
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
| `enable_resource_pools` | Enabling [resource pools](../../dev/resource-consumption-management.md) in Workload Manager |
| `enable_grpc_audit` | Enabling [audit](../../security/audit-log.md#grpc-connection) of gRPC connection state changes |
| `enable_fs_backups` | Enabling [backup and restore operations to a network file system](../../concepts/backup.md#nfs) |
| `collect_hour_metric` | Collecting [hourly query metrics](../../dev/system-views.md#query-metrics) in the `query_metrics_one_hour` view |
| `switch_to_config_v2` | Switching from configuration V1 to [configuration V2](../../devops/configuration-management/migration/migration-to-v2.md) |
| `enable_streaming_queries` | Enabling [streaming queries](../../concepts/streaming-query/streaming-query.md) |
| `enable_user_attributes_in_topic_query` | [User-defined message attributes](../../concepts/query_execution/topics.md#system-metadata) in topic queries via `__ydb_user_attributes` |
| `enable_stable_node_names` | Enabling [stable names for dynamic nodes](node_broker_config.md) |
| `enable_alter_database` | [`ALTER DATABASE`](../../yql/reference/syntax/alter_database/index.md) statement: changing the owner and settings of a database |
| `enable_alter_database_create_hive_first` | Creating a dedicated Hive for a database's system tablets when the database is created |
| `enable_collect_by_complete_deletion_block` | Removal of obsolete metadata after [complete tablet deletion](../../devops/concepts/tablet-deletion.md) |
| `enable_vdisk_fresh_space_projection` | [Fresh compaction space projection](../../devops/concepts/vdisk-fresh-space-projection.md) with advance disk-space reservation |
| `enable_vdisk_planned_compaction` | [VDisk planned compaction](../../devops/concepts/vdisk-planned-compaction.md) with coordinated jobs under space pressure |
| `enable_tight_pdisk_space_colors` | [Tight PDisk space colors](../../devops/concepts/tight-pdisk-space-colors.md) for increasing usable storage capacity |
| `enable_vdisk_heap_allocator` | [VDisk heap allocator](../../devops/concepts/vdisk-heap-allocator.md) for denser data placement on selected VDisks |
