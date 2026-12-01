# Migration Using Asynchronous Replication

This recipe transfers a row-oriented table between {{ ydb-short-name }} databases using [asynchronous replication](../../concepts/async-replication.md), then switches the application to the target. The application continues using the source during the initial transfer. Writes must stop for final verification and cutover.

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
* Separately prepare application permissions and objects not transferred by replication: column tables, user topics, coordination nodes, and external data sources. Check support for the required indexes.
* Assess the additional load on both databases and space for changefeeds on the source. Before migration, choose data checks and agree on write downtime.

{% note warning "Source Resources for Backup-Based Transfer" %}

If a backup is selected for the initial transfer, prepare the source resources **before creating replication**:

1. Account for the source serving the application, writing changes to CDC, and creating a backup at the same time. Allow **more than twice** the IOPS and disk bandwidth of the source's peak load without CDC.
1. Keep **25–30% of CPU and memory free** at peak load. Check the load of individual nodes. If there is not enough headroom, increase resources before starting.

Calculate backup storage capacity separately from space for tables and CDC streams.

{% endnote %}

Choose **one** initial synchronization method:

| Method | When to use | Additional requirements |
| --- | --- | --- |
| Initial CDC scan | For small tables | None |
| S3 backup and restore | For tables larger than 1 TB | S3 storage is accessible to both databases |

### Permissions {#replication-permissions}

{% note alert "Database Root and Directory Permissions Are Not Transferred" %}

**Access permissions on the source database root and its directories are not transferred to the target. Before migration, separately configure permissions on the target root and directories for users and applications.**

{% endnote %}

Identify the replication and secret owners. Grant them and the application the required permissions according to the table. Permission names use the [GRANT syntax](../../yql/reference/syntax/grant.md#permissions-list):

| Purpose | Access |
| --- | --- |
| Connect and inspect objects | `CONNECT` on each database; `DESCRIBE SCHEMA` on the directories and objects used |
| Replication access to the source | `ALTER SCHEMA` on source tables and changefeed topics, and `SELECT ROW` on topics, for the user account that is used to connect to the source database. The user of the `source` CLI profile also needs these permissions when configuring changefeeds manually |
| Create target objects | `CREATE TABLE` on the target directory; `CREATE DIRECTORY` on the parent when subdirectories are needed |
| Manage replication | `ALTER SCHEMA` on the replication instance; `REMOVE SCHEMA` to delete it; for restored tables, `ALTER SCHEMA` for the replication owner |
| Read the secret | `SELECT ROW` on `source_token` for the replication owner |
| Verify data | `SELECT ROW` on the source and target tables for the users performing verification |
| Application access to the target | `SELECT ROW`, `UPDATE ROW`, and `ERASE ROW` as required by the application |

For the backup method, also prepare the export and import permissions described in the [initial synchronization guide](../../devops/async-replication-initial-sync.md#prerequisites).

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

## 2. Create Replication with an Initial Scan {#create}

Run this section only for `INITIAL_SCAN = TRUE`. For backup-based synchronization, go directly to [section 3.2](#export-import-sync).

When choosing replication contents, follow the [table selection recommendations](index.md#replication-scope).

Save the following statement in `create-replication.sql`:

```yql
CREATE ASYNC REPLICATION my_replication
FOR original_table AS replica_table
WITH (
    CONNECTION_STRING = 'grpcs://<source-host>:<port>/?database=/Root/source',
    TOKEN_SECRET_PATH = 'source_token',
    CONSISTENCY_LEVEL = 'ROW',
    INITIAL_SCAN = TRUE
);
```

Where:

* `<source-host>:<port>` is the source database endpoint.
* `original_table AS replica_table` maps the source table to the target table.
* `CONSISTENCY_LEVEL = 'ROW'` is the recommended mode. It preserves the order of changes to one key, but does not provide atomic visibility of changes to multiple rows.
* `INITIAL_SCAN = TRUE` enables the initial CDC scan. For S3 transfer, follow the [separate option](#export-import-sync).

To transfer multiple tables, list all path pairs in `FOR`. Other parameters are described in [CREATE ASYNC REPLICATION](../../yql/reference/syntax/create-async-replication.md#params).

Run the statement **on the target** and get the replication description:

```bash
{{ ydb-cli }} -p target sql -f create-replication.sql
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64
```

Check the result:

| Field | Expected result |
| --- | --- |
| `items` | All selected objects with the expected `source_path` and `destination_path` |
| `items[].source_changefeed_name` | The generated changefeed name for every object; wait until populated |
| `running` | Present for an initial CDC scan |
| `paused` | Present with `INITIAL_SCAN = FALSE`; replication awaits restored data |
| `error` | Absent |

Resolve any reported error before proceeding. On `UNIMPLEMENTED`, agree with your installation's support team on an available way to inspect the object: an interface error does not prove that the object is absent. Do not repeat `CREATE` to diagnose it.

## 3. Transfer the Initial Data {#initial-sync}

Follow the section matching the selected `INITIAL_SCAN` value.

### 3.1. Initial CDC Scan {#initial-scan}

Choose this method for small tables. For tables larger than 1 TB, use [initial synchronization through backup and restore](#export-import-sync).

For `INITIAL_SCAN = TRUE`, the scan is already running. Check both databases:

```bash
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64
{{ ydb-cli }} -p source scheme describe original_table --format proto-json-base64
```

Replication must remain `running` without `error`. Check scanning progress for every object. In the source table description, the changefeed transitions from `STATE_INITIAL_SCAN` to `STATE_ENABLED` after scanning completes. Verify that target tables exist.

A completed scan does not prove that accumulated changes have been applied. Continue with [lag assessment](#replication-lag).

### 3.2. Synchronization Using a Backup {#export-import-sync}

For the backup method, **do not run section 2 above**. First complete the [initial synchronization prerequisites](../../devops/async-replication-initial-sync.md#prerequisites): prepare S3 storage, access credentials, an unused prefix, and the change availability period. The `source_token` secret was already created in section 1; reuse it instead of creating a second secret. Then complete steps 1–5 of the same guide: create replication with `INITIAL_SCAN = FALSE`, verify CDC readiness, export, import, and start change replication.

Use the same names: `my_replication`, `replica_table`, `source_token`, `original_table`, and the `source` and `target` profiles. After the instance enters `running`, return to [lag assessment](#replication-lag) below.

Individual steps in the guide:

- [Check changefeed readiness](../../devops/async-replication-initial-sync.md#wait-for-changefeeds). {#s3-changefeeds}
- [Export the source data](../../devops/async-replication-initial-sync.md#export). {#s3-export}
- [Import into the target](../../devops/async-replication-initial-sync.md#import). {#s3-import}
- [Start applying changes](../../devops/async-replication-initial-sync.md#start-replication). {#s3-start-replication}

### 3.3. Assess Replication Lag {#replication-lag}

After completing the selected initial synchronization method, get statistics on the target:

```bash
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64
```

Check the following fields:

| Field | What to check |
| --- | --- |
| `running.stats.lag` | Overall replication lag |
| `items[].stats.lag` | Lag for each transferred object |
| `error` | Must be absent |

Lag values use a duration format; for example, `5s` means five seconds. Repeat the command several times: after the initial transfer, lag should decrease and then remain small. Choose acceptable lag according to how long the application can stop writes. If lag grows or the description reports an error, resolve the cause before cutover.

A missing lag value does not mean zero lag. Even `0s` does not replace [final verification of applied changes and data](#readiness).

### 3.4. Errors and Stopped Replication {#replication-overload}

Possible errors during asynchronous replication can be grouped into the following classes:

* **Temporary failures**, such as transport errors, system overload, etc. Requests will be resent until they are processed successfully.
* **Critical errors**, such as access violation errors, schema errors, etc. Replication will be aborted, and the [description](../../reference/ydb-cli/commands/scheme-describe.md) of the asynchronous replication instance will include the text of the error.

After fixing the cause of a critical error, you can resume asynchronous replication without dropping the instance. First pause it, then set its state to `STANDBY`:

```yql
ALTER ASYNC REPLICATION my_replication SET (STATE = 'PAUSED');
ALTER ASYNC REPLICATION my_replication SET (STATE = 'STANDBY');
```

Make sure the pause and processing of accumulated changes fit within the [record retention period](../../concepts/cdc.md#retention-period). For details, see [ALTER ASYNC REPLICATION](../../yql/reference/syntax/alter-async-replication.md).

## 4. Verify Readiness for Cutover {#readiness}

Completion of asynchronous replication might be an end goal of data migration from one database to another. In this case the client stops writing data to the source, waits for the zero replication lag, and completes replication. After the replication process is completed, replicas become available both for reading and writing. Then you can switch the load from the source database to the target database and complete data migration.

This procedure requires an available source. Otherwise, use the [source failure guidance](#source-unavailable).

### Stop Writes {#stop-writes}

Stop writes from the application, background jobs, loaders, and redeliveries to the source. Wait for active queries and transactions to finish and prevent old writers from restarting automatically. **This is the start of write downtime.**

### Check Applied Changes {#check-replication}

Before completing replication, get an up-to-date lag value using `scheme describe --stats`. If the value is unavailable, wait for reporting to resume: a missing value or a previously displayed zero does not confirm that all changes have been transferred.

Get the replication state and statistics for its streams.

For an item corresponding to a synchronous or unique index, `source_path` points to the index. Its implementation table is located at `source_path/indexImplTable`. Check the `changefeeds` array in the description of that table.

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

Check the following values for every partition:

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

{% note warning %}

`DONE/FORCE` does not check completeness or lag. A completed replication instance cannot resume. Run it only after [readiness verification](#readiness).

{% endnote %}

Run [ALTER ASYNC REPLICATION](../../yql/reference/syntax/alter-async-replication.md) **on the target**:

```yql
ALTER ASYNC REPLICATION my_replication
SET (STATE = 'DONE', FAILOVER_MODE = 'FORCE');
```

```bash
{{ ydb-cli }} -p target scheme describe my_replication --format proto-json-base64
```

Wait until `done` replaces `running`. Using application credentials, perform an agreed test write, read it, and remove the test data on the target. All required tables must be writable. A successful SQL query does not replace checking the state and table availability.

Switch application endpoints, database paths, TLS/CA settings, and authentication to the target. Check absolute SQL paths, `PRAGMA TablePathPrefix`, migration tools, and background jobs. Prepare missing objects and indexes before running dependent queries, then recreate connections using the application's deployment procedure.

Enable writes **only on the target** and verify real application scenarios. **This is the end of write downtime.** Keep source writes disabled. After new target writes, returning to the source requires reconciling new changes; changing the endpoint back is insufficient.

## 6. Drop the Replication Instance, If Needed {#cleanup}

Deletion is optional after cutover. Run it separately after verifying the target data and confirming that this replication's source changefeeds are no longer needed.

| Goal | Action |
| --- | --- |
| Keep target tables writable | First complete replication through `DONE` and test writes |
| Remove replication but preserve target tables | Run ordinary `DROP ASYNC REPLICATION` after completion; source changefeeds are also removed |
| Remove replication and target tables | Use `CASCADE` only when intentionally deleting target data |

Run [DROP ASYNC REPLICATION](../../yql/reference/syntax/drop-async-replication.md) **on the target**:

```yql
DROP ASYNC REPLICATION my_replication;
```

Keep source permissions until cleanup finishes. Verify removal of the instance and its changefeeds, preservation of target tables, and removal of source schema restrictions. Remove secrets and access only after checking that other users no longer need them.

If the source is unavailable or deletion stalls, contact your installation's support team. Do not retry with `CASCADE`. Provide database paths, replication name, server and CLI versions, time and error text, instance state, and last known positions. Do not include credentials.

## If the Source Is Unavailable {#source-unavailable}

For a temporary failure, preserve the ability to resume replication and monitor CDC history availability. Do not complete or recreate replication to fix a connection error.

If the source cannot be restored in time, the application owner must decide what data loss is acceptable for an emergency cutover. Record available tables, last known applied positions, and checks that cannot be performed. Prevent source writers from resuming when it recovers.

The target state alone cannot prove that all latest source writes arrived. `DONE/FORCE` cannot recover undelivered changes. Before completion, agree with support on whether the transition is possible for the current version and state. Afterward, verify writes and application behavior as for a planned cutover.

## See Also {#see-also}

- [Asynchronous replication](../../concepts/async-replication.md).
- [Choosing a migration method](index.md).
