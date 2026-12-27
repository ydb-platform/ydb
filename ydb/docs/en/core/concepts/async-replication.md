# Asynchronous Replication

Asynchronous replication allows for synchronizing data between {{ ydb-short-name }} [databases](glossary.md#database) in near real time. It can also be used for data migration between databases with minimal downtime for applications interacting with these databases. Such databases can be located in the same {{ ydb-short-name }} [cluster](glossary.md#cluster) as well as in different clusters.

## Overview {#how-it-works}

Asynchronous replication is based on [Change Data Capture](cdc.md) and operates on logical data. The following diagram illustrates the replication process:

```mermaid
sequenceDiagram
  participant dst as Target
  participant src as Source
  participant s3 as S3-compatible storage

  Note over dst,src: Initialization
  dst->>dst: Creating an asynchronous replication instance
  dst->>src: Creating changefeeds

  Note over dst,src: Initial synchronization
  alt Initial scan
    dst->>dst: Creating replica objects
    loop Reading initial data
      dst->>src: Request to get data
      src->>dst: Data from changefeeds
    end
  else Backup and restore
    src->>s3: Creating a backup
    s3->>dst: Restoring tables and data
    dst->>dst: Attaching restored tables to replication
  end

  Note over dst,src: Change data replication
  loop
    dst->>src: Request to get data
    src->>dst: Data
  end
```

As shown in the diagram above, asynchronous replication involves two databases:

1. **Source**. A database with [replicated objects](glossary.md#replicated-object).
2. **Target**. A database where an [asynchronous replication instance](glossary.md#async-replication-instance) and [replica objects](glossary.md#replica-object) will be created.

Asynchronous replication consists of the following stages:

* [Initialization](#init)
* [Initial synchronization](#initial-sync)
* [Change data replication](#replication-of-changes)

### Initialization {#init}

Initialization of asynchronous replication includes the following steps:

* Creating an asynchronous replication instance on the target database using the [CREATE ASYNC REPLICATION](../yql/reference/syntax/create-async-replication.md) YQL expression.
* Establishing a connection with the source database. The target database connects to the source using the [connection parameters](../yql/reference/syntax/create-async-replication.md#params) specified during the creation of the asynchronous replication instance.

{% note info %}

The user account that is used to connect to the source database must have the following [permissions](../security/short-access-control-notation.md#access-rights):

* Read permissions for schema objects and directory objects
* Create, update, delete, and read permissions for changefeeds

{% endnote %}

* [Changefeeds](glossary.md#changefeed) are created automatically on the source for the specified set of source objects.
* If the initial scan is enabled, [replica objects](glossary.md#replica-object) are created automatically on the target. With synchronization using backup and restore, the target tables are restored from a backup first and then attached to replication.

{% note info %}

Replica objects are created or attached using the account that created the asynchronous replication instance.

When replica objects are created automatically (`INITIAL_SCAN = TRUE`), access rights are not copied from the source to the target. When initial synchronization uses backup and restore, access rights and table ownership may be restored from the backup, depending on its contents and the import settings. For more information about access rights, see the [reference](../security/short-access-control-notation.md#access-rights).

{% endnote %}

### Initial Synchronization {#initial-sync}

Initial synchronization transfers the existing source data to the target before proceeding to change data replication. The synchronization method is selected with the [INITIAL_SCAN](../yql/reference/syntax/create-async-replication.md#params) parameter when creating the replication instance.

#### Initial Scan {#initial-scan}

With `INITIAL_SCAN = TRUE`, replication automatically creates the target tables and transfers the source data through changefeeds. This is the standard synchronization method. If the parameter is omitted, the server setting is used; the initial scan is enabled by default.

During the [initial table scan](cdc.md#initial-scan) the source data is exported to changefeeds. The target runs [consumers](datamodel/topic.md#consumer) that read the source data from the changefeeds and write it to replicas.

You can get the progress of the initial table scan from the [description](../reference/ydb-cli/commands/scheme-describe.md) of the asynchronous replication instance.

#### Synchronization Using Backup and Restore {#export-import-sync}

With `INITIAL_SCAN = FALSE`, the initial data is transferred using server-side [backup to S3](../database-management/export-import/export-s3.md) and [restore from S3](../database-management/export-import/import-s3.md) operations. This method uses the backup mechanism to transfer large datasets.

Replication is created in the `PAUSED` state and prepares changefeeds without an initial scan. After all changefeeds are ready, the user creates a backup of the source tables and restores them on the target. Changes on the source accumulate in the changefeeds during the transfer. Replication creates empty target tables in the `WAITING_IMPORT` state for the import. The target starts applying changes only after the import and the switch to `STANDBY`.

After the restore is complete, the user switches replication to `STANDBY` using [ALTER ASYNC REPLICATION](../yql/reference/syntax/alter-async-replication.md). The target checks the restored table schemas, attaches the tables as replica objects, and starts applying accumulated changes. Attached tables remain read-only.

To ensure data completeness, changefeeds must be ready before the backup is created, and accumulated records must remain available until their processing is acknowledged. The availability period is set with the [AVAILABILITY_PERIOD](#availability-period) parameter. For the procedure and checks, see the [guide to initial synchronization using backup and restore](../database-management/async-replication/initial-sync.md).

#### Choosing an Initial Synchronization Method {#initial-sync-comparison}

Both methods require reading the source data and writing it to the target. Their additional costs differ:

| Cost | [Initial scan](#initial-scan) | [Backup and restore](#export-import-sync) |
| --- | --- | --- |
| Data processing | Each source row is serialized into a CDC message, written to a changefeed, read, and applied on the target | Data is exported and imported by server-side operations; only changes pass through CDC |
| Temporary storage | Initial data and changes are stored in changefeeds according to the [availability period](#availability-period) | A consistent copy of the tables in the source and a backup in S3 are required; changefeeds store changes according to the availability period |
| Network transfer | Initial data is transferred from the source changefeeds to the target | Data is transferred from the source to S3 and then from S3 to the target; export compression can reduce the transfer volume |
| Setup and operation | Synchronization starts automatically when replication is created | Requires S3 storage, separate backup and restore operations, checking their completion, and starting replication |

For recommendations based on data volume, see [Choosing an initial synchronization method](../recipes/async-replication/index.md#initial-sync).

### Change Data Replication {#replication-of-changes}

After initial synchronization, consumers continue reading changes from the source and writing them to replica objects.

Each change data block has its *creation time* ($created\_at$). Consumers track the *reception time* of the change data ($received\_at$). Thus, you can use the following formula to calculate the *replication lag*:

$$
replication\_lag = received\_at - created\_at
$$

You can also get the replication lag from the [description](../reference/ydb-cli/commands/scheme-describe.md) of the asynchronous replication instance with the `--stats` option. If a consumer stops, loses its session, or does not report fresh statistics for 60 seconds, the lag value becomes unavailable. A missing value means that the lag is unknown, not zero.

<!-- availability-period is linked from the CREATE reference and initial synchronization guide.
changefeed-storage preserves the previous section address and is linked from the migration recipe resource checklist. -->
## Storing Changes in the Source {#availability-period} {#changefeed-storage}

Changefeeds can significantly increase storage consumption on the source database, especially during an initial scan or replication lag.

The [AVAILABILITY_PERIOD](../yql/reference/syntax/create-async-replication.md#params) parameter determines how long changefeeds retain messages whose processing has not yet been acknowledged by replication. It is set when replication is created and cannot be changed using `ALTER ASYNC REPLICATION`.

The default value is `'UNLIMITED'`: unacknowledged messages are retained until their processing is acknowledged. To limit the availability period, specify a positive interval, for example, `Interval('PT48H')`.

Regardless of the selected availability period, messages in the topic are deleted almost immediately after the consumer acknowledges their processing, freeing up space in the source and reducing the cost of storing changes that have already been processed. The `AVAILABILITY_PERIOD` parameter protects only unacknowledged messages from deletion.

| Condition | Unlimited: `'UNLIMITED'` | Finite period: for example, `Interval('PT48H')` |
| --- | --- | --- |
| Extended downtime or lag | Unacknowledged messages are retained regardless of their age | Unacknowledged messages may be deleted after the specified period expires |
| Storage usage in the source | Accumulated messages can keep growing in volume as long as replication does not acknowledge processing | The age of messages retained for replication is limited by the specified period |
| Initial transfer using a backup | No age limit for accumulated changes; enough storage space must be provided | Export, import, and processing of accumulated changes must fit within the selected period |
| What to monitor | Free space in the source and replication lag | Replication lag and the time remaining before the availability period expires |

The availability period applies to the age of messages, not the duration of the current downtime. The `PAUSED` state does not suspend this period. If required messages have already been deleted, initial synchronization must be repeated to restore data completeness.

With `'UNLIMITED'`, replication uses an [important consumer](datamodel/topic.md#important-consumer). With a finite period, it uses a consumer with a specified [message availability period](datamodel/topic.md#availability-period-consumer). This allows unacknowledged messages to be retained longer than the [topic message retention period](datamodel/topic.md#retention-time).

<!-- restrictions is linked from the initial synchronization guide.
replication-scope preserves the original section address and is linked from the migration recipe prerequisites. -->
## Restrictions {#restrictions} {#replication-scope} {#scope}

The set of replicated objects is immutable and is generated when {{ ydb-short-name }} creates an asynchronous replication instance.

| Object | What is replicated |
| --- | --- |
| [Row-oriented table](datamodel/table.md#row-oriented-tables) | The rows and subsequent changes to them. Each source table has a corresponding replica table at the destination. |
| Indexes on a row-oriented table | Synchronous secondary indexes (including unique indexes), asynchronous secondary indexes, vector, full-text, and JSON indexes, and local Bloom filters on a primary key prefix. See [index replication details](#replicated-indexes). |
| [Directory](datamodel/dir.md) | Selecting a directory includes the row-oriented tables already present in it and its subdirectories when the replication instance is created. Tables added later are not included automatically. |
| [User topic](datamodel/topic.md) | Supported with [row-level consistency](#consistency-levels) (`ROW`). If replication creates the destination topic, all source partitions must be active, have consecutive IDs starting at zero, and have no parent or child partitions. |
| [Changefeed (CDC)](cdc.md) | A changefeed cannot be selected as an independent source. Changefeed definitions are not created automatically with the destination table. If changefeed definitions have been restored from a backup along with the destination tables, these tables can be connected to replication. Messages from the source changefeeds are not copied in this case. |
| Column-oriented tables and their stores, empty directories | Row-oriented table replication does not include these objects. Plan their migration separately. |
| Coordination nodes, secrets, views, external data sources and external tables, transfers, streaming queries, backup collections, resource pools and their classifiers | Row-oriented table replication does not include these objects either. Plan their migration separately. |

{% if feature_flags.enable_topic_replication == false %}
{% include [topic-replication-experimental-warning](../_includes/topic-replication-experimental-warning.md) %}
{% endif %}

Replicas are read-only while replication is running. You cannot change the set of columns in a source table. Changes to the schema, permissions, and ownership after replication starts do not propagate automatically. See [migration prerequisites](../recipes/async-replication/migration.md#prepare).

### Indexes on replicated tables {#replicated-indexes}

- [Synchronous secondary indexes](query_execution/secondary_indexes.md) (`GLOBAL SYNC`), including unique indexes (`GLOBAL UNIQUE`).
- [Asynchronous secondary indexes](query_execution/secondary_indexes.md) (`GLOBAL ASYNC`). By default, the destination creates the index and updates it from changes to the replica rows. If the destination omits the index, the replication instance description reports a warning for the table.
- [Vector indexes](../dev/vector-indexes.md) (`vector_kmeans_tree` and `hnsw`).
- [Full-text indexes](../dev/fulltext-indexes.md) (`fulltext_plain` and `fulltext_relevance`) and [JSON indexes](../dev/json-indexes.md) (`json`).
- [Local Bloom filters](../dev/bloom-skip-indexes.md) (`LOCAL USING bloom_filter`) on a primary key prefix.

For [initial synchronization through S3](../database-management/async-replication/initial-sync.md), transfer vector, full-text, and JSON indexes together with their data. Replication cannot attach an index of these types if it was rebuilt during import.

## Error Handling During Asynchronous Replication {#error-handling}

Possible errors during asynchronous replication can be grouped into the following classes:

* **Temporary failures**, such as transport errors, system overload, etc. Requests will be resent until they are processed successfully.
* **Critical errors**, such as access violation errors, schema errors, etc. Replication will be aborted, and the [description](../reference/ydb-cli/commands/scheme-describe.md) of the asynchronous replication instance will include the text of the error.

{% note warning %}

After fixing the cause of a critical error, [resume asynchronous replication](../database-management/async-replication/management.md#replication-overload).

{% endnote %}

For more information about error classes and how to address them, refer to [Error Handling](../reference/ydb-sdk/error_handling.md).

## Consistency Levels of Replicated Data {#consistency-levels}

### Row-Level Data Consistency {#consistency-level-row}

The Change Data Capture used for asynchronous replication [guarantees](cdc.md#guarantees) that changes to the same [primary key](datamodel/table.md) are delivered in the exact order in which they occurred at the source. This ensures row-level data consistency.

Data written to replica objects in this mode becomes available for reading immediately.

### Global Data Consistency {#consistency-level-global}

When [transactions](transactions.md) are performed at the source, several rows in a table or even rows in different table partitions may be atomically modified. Global data consistency at the target implies preserving atomicity: changes "appear" (become available for reading) in a consistent manner.

To ensure global data consistency, changefeeds must be created with [barriers](cdc.md#barriers) enabled. Data is buffered directly in the partitions of replica objects between barriers. When the next set of barriers from all topics is received, the changes are committed and become available for reading. As a result, the data at the target is consistent as of the timestamp specified in the barrier. If we assume that barriers are created every 10 seconds at the source (the default value), then under normal conditions the target also commits and publishes the set of changes from the source every 10 seconds.

#### Change Commit Interval {#commit-interval}

By default changes are committed no more than once every 10 seconds. You can override the change commit interval by specifying the [COMMIT_INTERVAL](../yql/reference/syntax/create-async-replication.md#params) option when creating an asynchronous replication instance.

{% note info %}

The change commit interval directly affects the barrier emission interval in the changefeed — the parameter values are synchronized. Thus, changes are usually committed at the same frequency as barriers appear in the changefeeds. However, in some cases, for example, if there is an uneven load across tables, barriers in changefeeds may appear at significantly different times, which can increase the change commit interval. You can find information about the lag in the [description](../reference/ydb-cli/commands/scheme-describe.md) of the asynchronous replication instance.

{% endnote %}

## Asynchronous Replication Completion {#done}

After the replication process is completed, replicas become available both for reading and writing.

Before completing replication, [verify readiness for cutover](../recipes/async-replication/migration.md#readiness).

{% note info %}

You cannot resume completed asynchronous replication.

{% endnote %}

{% note warning %}

{{ ydb-short-name }} currently supports only **forced** completion of asynchronous replication, when no additional checks are performed for data consistency, replication lag, etc.

{% endnote %}

To complete asynchronous replication, use the [ALTER ASYNC REPLICATION](../yql/reference/syntax/alter-async-replication.md) YQL expression.

## Dropping an Asynchronous Replication Instance {#drop}

When you drop an asynchronous replication instance:

* By default, the operation removes the changefeeds created for replication on the source tables. Once the changefeeds are removed, you can add and delete columns in the source tables again.
* If you specify `FORCE`, the operation skips source cleanup. Manually remove any remaining changefeeds.
* Optionally, all replicas are deleted.
* Asynchronous replication instance is deleted.

{% note warning %}

If asynchronous replication is dropped without prior [completion](#done) and replica objects are not deleted, they will remain available only for reading. Do not use dropping as a substitute for completing replication. `DROP ASYNC REPLICATION ... CASCADE` also deletes the replica objects.

{% endnote %}

{% note warning %}

Before running `DROP ASYNC REPLICATION` with `FORCE`, [describe the replication instance](../reference/ydb-cli/commands/scheme-describe.md) in the target database. For example, run the following command for an instance named `my_replication`.

```bash
{{ ydb-cli }} scheme describe my_replication
```

In the `Items` section, record the source object path from the `Source` column and the changefeed name from the `Changefeed` column for each changefeed. Use these values to remove the changefeeds manually when the source becomes available again. As long as a changefeed exists, restrictions on schema changes still apply to its source table.

{% endnote %}

To drop an asynchronous replication instance, use the [DROP ASYNC REPLICATION](../yql/reference/syntax/drop-async-replication.md) YQL expression.

## Practical Guides {#guides}

- [Choosing a migration method](../recipes/async-replication/index.md).
- [Migration using asynchronous replication](../recipes/async-replication/migration.md).
- [Start replication with an initial scan](../database-management/async-replication/initial-scan.md).
- [Initial synchronization using a backup](../database-management/async-replication/initial-sync.md).
- [Managing replication](../database-management/async-replication/management.md).
