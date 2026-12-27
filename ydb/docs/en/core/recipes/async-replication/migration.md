# Migration Using Asynchronous Replication

This recipe transfers a row-oriented table between {{ ydb-short-name }} databases using [asynchronous replication](../../database-management/async-replication/principles.md), then switches the application to the target. The application continues using the source during the initial transfer. Writes must stop for final verification and cutover.

## Example Objects {#input-data}

**Source** is the database used by the application before migration. **Target** is the database to which data is transferred. The examples use the following names:

| Object | Example name |
| --- | --- |
| Source database and CLI profile | `/Root/source`, `source` |
| Target database and CLI profile | `/Root/target`, `target` |
| Source table | `original_table` |
| Target table | `replica_table` |
| Replication instance on the target | `my_replication` |
| Secret on the target | `source_token` |

Use your own values consistently throughout the procedure. Replication management statements run on the target; changefeed checks run on the source.

## Prerequisites {#prepare}

Before following the recipe:

* Prepare the target database and the `source` and `target` [CLI profiles](../../reference/ydb-cli/profile/index.md). Check the endpoint, full database path, and authentication in the profiles.
* Record the tables to transfer: new tables are not added to an existing replication instance automatically. The future target table paths must be unused.
* When migrating, separately plan the transfer of objects outside row-table replication. These include column tables and their stores, user topics outside this replication, coordination nodes, secrets, views, external data sources and tables, transfers, streaming queries, backup collections, resource pools and their classifiers, and other schema objects, including empty directories. Check support for index types and sequences in the versions used by both databases.

  For replication capabilities, see [Restrictions](../../database-management/async-replication/principles.md#replication-scope).

* Assess the additional load on both databases and space for [changefeeds on the source](../../database-management/async-replication/principles.md#changefeed-storage). Before migration, choose data checks and agree on write downtime.

{% note warning "Source Resources for Backup-Based Transfer" %}

If a backup is selected for the initial transfer, prepare the source resources **before creating replication**:

1. Account for the source serving the application, writing changes to CDC, and creating a backup at the same time. Provision **twice** the IOPS and disk bandwidth of the source's peak load without CDC.
1. Keep **25–30% of CPU and memory free** at peak load. Check the load of individual nodes. If there is not enough headroom, increase resources before starting.

Calculate backup storage capacity separately from space for tables and changefeeds.

{% endnote %}

Choose **one** initial synchronization method:

| Method | When to use | Additional requirements |
| --- | --- | --- |
| Initial CDC scan | For small tables | None |
| S3 backup and restore | For tables larger than 1 TB | S3 storage is accessible to both databases |

### Permissions {#replication-permissions}

Configure [replication and application permissions](../../database-management/async-replication/management.md#replication-permissions).

## 1. Prepare the Connection and Secret {#setup}

### Check Connectivity {#check-connection}

Check access to the source table and the target database:

```bash
{{ ydb-cli }} -p source scheme describe original_table
{{ ydb-cli }} -p target scheme ls
```

The first command must describe the expected source table; the second must list target objects. Resolve connection or permission errors before proceeding.

### Source Database Authentication {#token}

The settings for the supported source database authentication methods are described in [`CREATE ASYNC REPLICATION` parameters](../../yql/reference/syntax/create-async-replication.md#params).

The example below uses the token stored in the `source_token` secret for authentication.

### Create a Secret {#secret}

Save a [CREATE SECRET](../../yql/reference/syntax/create-secret.md) statement in a protected `create-secret.sql` file:

```yql
CREATE SECRET source_token
WITH (value = '<source-token>');
```

Run it **on the target**:

```bash
{{ ydb-cli }} -p target sql -f create-secret.sql
```

Verify that the replication owner can read the secret. Remove the local file according to your team's credential handling rules.

## 2. Start Replication {#create} {#initial-sync}

Choose one of the following paths for the selected initial synchronization method. Each path creates the replication instance once.

### 2.1. Initial scan {#create-initial-scan} {#initial-scan}

For the selected tables, [create the instance and wait for the scan to finish](../../database-management/async-replication/initial-scan.md#start-scan). Use the names from [Example objects](#input-data). Once every table’s changefeed reaches `STATE_ENABLED`, continue with [lag assessment](#replication-lag).

### 2.2. Create an Instance and Restore a Backup {#create-backup} {#export-import-sync}

For this method, **do not create the instance from section 2.1**. First complete the [initial synchronization prerequisites](../../database-management/async-replication/initial-sync.md#prerequisites): prepare S3 storage, access credentials, an unused prefix, and the change availability period. The `source_token` secret was already created in section 1; reuse it instead of creating a second secret. Then complete steps 1–5 of the same guide: create replication with `INITIAL_SCAN = FALSE`, verify CDC readiness, export, import, and start change replication.

Use the same names: `my_replication`, `replica_table`, `source_token`, `original_table`, and the `source` and `target` profiles. After the instance enters `running`, continue with [lag assessment](#replication-lag).

<!-- Keep the s3-* direct step addresses from the original migration recipe when moving this section. -->
Individual steps in the guide:

- [Check changefeed readiness](../../database-management/async-replication/initial-sync.md#wait-for-changefeeds). {#s3-changefeeds}
- [Export the source data](../../database-management/async-replication/initial-sync.md#export). {#s3-export}
- [Import into the target](../../database-management/async-replication/initial-sync.md#import). {#s3-import}
- [Start applying changes](../../database-management/async-replication/initial-sync.md#start-replication). {#s3-start-replication}

## 3. Check replication lag {#replication-lag}

[Check the status and lag](../../database-management/async-replication/management.md#replication-lag). When the lag for all objects fits the agreed write downtime, proceed to step 4.

If replication stopped with an error, [resolve it and resume applying changes](../../database-management/async-replication/management.md#replication-overload). {#replication-overload}

## 4. Verify Readiness for Cutover {#readiness}

Before completing replication, stop writes on the source, wait for the remaining changes to be applied, and verify data on the target.

This procedure requires an available source. Otherwise, use the [source failure guidance](#source-unavailable).

### Stop Writes {#stop-writes}

Stop writes from the application, background jobs, loaders, and redeliveries to the source. Wait for active queries and transactions to finish and prevent old writers from restarting automatically. **This is the start of write downtime.**

### Check Applied Changes {#check-replication}

Before completing replication, get an up-to-date lag value using `scheme describe --stats`. If the value is unavailable, wait for reporting to resume: a missing value or a previously displayed zero does not confirm that all changes have been transferred.

Get the replication state and statistics for its streams.

For an ordinary synchronous secondary index, including a unique index, `source_path` points to the index. An example implementation table path is `source_path/indexImplTable`. Check the `changefeeds` array in that table description. This path example does not apply to other index types.

The changefeed path depends on the object:

| Object | Path |
| --- | --- |
| Table | `source_path/source_changefeed_name` |
| Index implementation table | `source_path/indexImplTable/source_changefeed_name` |

Use the field values from the replication description in these paths.

```bash
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64

CDC_TOPIC='original_table/<changefeed-name>'
{{ ydb-cli }} -p source scheme describe "$CDC_TOPIC" --stats --partition-stats
```

Find the replication consumer name in the topic description and use it in the following command:

```bash
REPL_CONSUMER='<replication-consumer-name>'
{{ ydb-cli }} -p source topic consumer describe "$CDC_TOPIC" --consumer "$REPL_CONSUMER" --partition-stats
```

Monitor the following values for every partition:

| Value | Meaning |
| --- | --- |
| `Start offset` | Start of the range of messages still available |
| `End offset` | End of the written message range, excluding the boundary itself |
| `Committed offset` | Boundary up to which the consumer has acknowledged processing |

After the last changes have entered the streams, record the `End offset` of every partition. Wait until its `Committed offset` reaches that boundary. For example, `115` has not reached a boundary of `120`, while `120` confirms processing up to it. Check all changefeeds and partitions.

This only checks messages already in the changefeeds. It does not prove that all changes have left internal source queues. Zero lag, completed scanning, or `running` alone cannot establish transfer completeness.

### Check Application Readiness {#check-data}

After applying the remaining changes, verify reads on the target database using application credentials. Run prepared queries for known keys and check that they return the expected results.

You can also compare row counts in the source and target tables:

```yql
-- On the source database:
SELECT COUNT(*) FROM original_table;

-- On the target database:
SELECT COUNT(*) FROM replica_table;
```

Choose checks according to acceptable write downtime: on large tables, `COUNT(*)` can take a long time. Equal row counts do not guarantee equal contents.

If changes have been applied, replication has no errors, and read checks succeed, proceed to [completing replication and switching the application](#cutover). On errors, resolve the cause and repeat the checks first.

## 5. Complete Replication and Switch the Application {#cutover}

After verifying the data, [complete replication and wait for the `done` state](../../database-management/async-replication/management.md#done).

Using application credentials, perform an agreed test write, read it, and remove the test data on the target. All required tables must be writable. A successful SQL query does not replace checking the state and table availability.

Switch application endpoints, database paths, TLS/CA settings, and authentication to the target. Check absolute SQL paths, `PRAGMA TablePathPrefix`, migration tools, and background jobs. Prepare missing objects and indexes before running dependent queries, then recreate connections using the application's deployment procedure. Also check relative SQL table names: in this example, replace the source query `SELECT * FROM original_table` with `SELECT * FROM replica_table` on the target.

Enable writes **only on the target** and verify real application scenarios. **This is the end of write downtime.** Keep source writes disabled. After new target writes, returning to the source requires reconciling new changes; changing the endpoint back is insufficient.

## 6. Drop the Replication Instance, If Needed {#cleanup}

Deletion is optional after cutover. Run it separately after verifying the target data and confirming that this replication's source changefeeds are no longer needed. [Drop the instance while preserving the target tables](../../database-management/async-replication/management.md#drop).

Keep source permissions until cleanup finishes. Verify removal of the instance and its changefeeds, preservation of target tables, and removal of source schema restrictions. Remove secrets and access only after checking that other users no longer need them.

If the source is unavailable or deletion stalls, contact your cluster administrator. If help from {{ ydb-short-name }} developers is needed, open an [issue on GitHub](https://github.com/ydb-platform/ydb/issues/new). Do not retry with `CASCADE`. Provide database paths, replication name, server and CLI versions, time and error text, instance state, and last known offsets. Do not include credentials.

## If the Source Is Unavailable {#source-unavailable}

For a temporary failure, preserve the ability to resume replication and monitor CDC history availability. Do not complete or recreate replication to fix a connection error.

If the source cannot be restored in time, the application owner must decide what data loss is acceptable for an emergency cutover. Record available tables, last known applied offsets, and checks that cannot be performed. Prevent source writers from resuming when it recovers.

The target state alone cannot prove that all latest source writes arrived. `DONE/FORCE` cannot recover undelivered changes. Before completion, agree with support on whether the transition is possible for the current version and state. Afterward, verify writes and application behavior as for a planned cutover.

## See Also {#see-also}

- [Asynchronous replication](../../database-management/async-replication/principles.md).
- [Choosing a migration method](index.md).
