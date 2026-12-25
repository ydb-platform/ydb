# feature_flags

The `feature_flags` section enables or disables specific {{ ydb-short-name }} features using boolean flags. To enable a feature, set the corresponding feature flag to `true` in the cluster configuration. For example, to enable support for auto-partitioning of topics in the CDC, you need to add the following lines to the configuration:

```yaml
feature_flags:
  enable_topic_autopartitioning_for_cdc: true
```

{% note warning %}

Change the `feature_flags` settings only if you are sure of the consequences. Incorrect configuration may disrupt the cluster.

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

## Feature Flags

| Flag          | Feature |
|---------------------------| ----------------------------------------------------|
| `enable_topic_autopartitioning_for_cdc`                  | [Auto-partitioning topics](../../concepts/cdc.md#topic-partitions) for row-oriented tables in CDC |
| `enable_access_to_index_impl_tables`                     | Support for [followers (read replicas)](../../yql/reference/syntax/alter_table/indexes.md) for covered secondary indexes |
| `enable_changefeeds_export`, `enable_changefeeds_import` | Support for changefeeds in backup and restore operations |
| `enable_column_statistics` | Collecting [column statistics](../../yql/reference/syntax/analyze.md) with `ANALYZE` and using them in the [cost-based optimizer](../../concepts/query_execution/optimizer.md#statistics) to choose query plans |
| `enable_view_export`                                     | Support for views in backup and restore operations |
| `enable_export_auto_dropping`                            | Automatic cleanup of temporary tables and directories during export to S3 |
| `enable_followers_stats`                                 | System views with information about [history of overloaded partitions](../../dev/system-views.md#top-overload-partitions) |
| `enable_strict_acl_check`                                | Strict ACL checks — do not allow granting rights to non-existent users and delete users with permissions |
| `enable_strict_user_management`                          | Strict checks for local users — only the cluster or database administrator can administer local users |
| `enable_database_admin`                                  | The role of a database administrator |
| `enable_kafka_native_balancing`                          | Client balancing of partitions when reading using the [Kafka protocol](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy) |
| `enable_topic_compactification_by_key`                   | Enabling topic compactification in the [YDB Topics Kafka API](../../reference/kafka-api/index.md) |
| `enable_kafka_transactions`                              | Enabling transactions in the [YDB Topics Kafka API](../../reference/kafka-api/index.md) |
