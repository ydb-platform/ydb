# Initial Synchronization for Asynchronous Replication Using Backup and Restore

With this initial synchronization method, the source data is transferred to the target from a backup in S3-compatible storage. [Asynchronous replication](../concepts/async-replication.md) then applies accumulated changes and continues synchronizing the databases. Applications can keep writing to the source during the transfer.

This method uses server-side [backup](../reference/ydb-cli/export-import/export-s3.md) and [restore](../reference/ydb-cli/export-import/import-s3.md) operations to transfer large datasets. With an [initial CDC scan](../concepts/async-replication.md#initial-scan), all source data passes through changefeeds, and a separate backup is not required. For differences in resource and operational costs, see the [comparison of initial synchronization methods](../concepts/async-replication.md#initial-sync-comparison).

## Prerequisites {#prerequisites}

In this example, the `original_table` table in the `/Root/source` database is transferred to the `replica_table` table in the `/Root/target` database. The `my_replication` replication instance is created on the target. The commands use the `source` and `target` [{{ ydb-short-name }} CLI profiles](../reference/ydb-cli/profile/index.md) to connect to the respective databases.

Before you begin:

- Configure the profiles and check connectivity to both databases using the [`scheme ls` command](../reference/ydb-cli/commands/scheme-ls.md).
- Set up [permissions for asynchronous replication](../concepts/async-replication.md#init), export on the source, and import on the target. The user creating the replication instance must be able to alter the restored tables to attach them as replicas.
- On the target, [create a secret](../yql/reference/syntax/create-secret.md) named `source_token` containing the token that replication will use to connect to the source.
- Prepare the `mybucket` bucket and [S3 authentication](../reference/ydb-cli/export-import/auth-s3.md). The examples use the `storage.yandexcloud.net` endpoint and read access keys from environment variables or the `~/.aws/credentials` file. The endpoint must be accessible from the servers of both databases: the source writes the backup, and the target reads it.
- Choose an unused prefix, `replication-bootstrap`, in the bucket. Do not modify the exported files until the import is complete.
- Before creating replication, make sure that the `replica_table` target path is unused. Check it using `scheme ls`. After creation, replication may prepare a table at this path in the `WAITING_IMPORT` state; before import, such a table is not a name conflict.

Keep the set of replicated tables, their columns, and their indexes unchanged during initial synchronization. The table schemas in the backup must match the source schemas when replication starts.

{% note warning %}

Before creating replication, choose the [availability period for unacknowledged changes](../concepts/async-replication.md#availability-period). With `AVAILABILITY_PERIOD = 'UNLIMITED'`, changes are retained until their processing is acknowledged; provide enough space for them to accumulate in the source. With a finite period, plan the export, import, and processing of accumulated changes so that replication can acknowledge their processing before this period expires. The `PAUSED` state does not stop messages from aging.

{% endnote %}

## 1. Create Replication Without an Initial Scan {#create-replication}

On the target, run a [CREATE ASYNC REPLICATION](../yql/reference/syntax/create-async-replication.md) statement with `INITIAL_SCAN = FALSE`. You can run the YQL statements in this guide using the [`sql` command](../reference/ydb-cli/sql.md) with the `target` profile.

```yql
CREATE ASYNC REPLICATION my_replication
FOR original_table AS replica_table
WITH (
    CONNECTION_STRING = 'grpcs://source.example.com:2135/?database=/Root/source',
    TOKEN_SECRET_PATH = 'source_token',
    INITIAL_SCAN = FALSE,
    AVAILABILITY_PERIOD = 'UNLIMITED'
);
```

The `source.example.com:2135` address in the example is the source endpoint. The `CONNECTION_STRING` and `TOKEN_SECRET_PATH` parameters specify the connection that the target will use to create and read changefeeds.

The example explicitly selects the `'UNLIMITED'` availability period, which is also the default. For a finite period, specify a positive value of type `Interval`, for example, `AVAILABILITY_PERIOD = Interval('PT48H')`. This parameter cannot be changed using `ALTER ASYNC REPLICATION` after creation.

Replication is created in the `PAUSED` state and prepares changefeeds on the source without exporting initial data. With the parameters shown in the example (`INITIAL_SCAN = FALSE`, replication state `PAUSED`), it creates the destination table `replica_table` in the `WAITING_IMPORT` state for the subsequent import. Import loads data into the prepared table; do not drop or recreate it manually.

## 2. Wait for the Changefeeds to Be Ready {#wait-for-changefeeds}

Changefeeds are created asynchronously. Before starting the export, check that they are ready for all replicated tables, including index implementation tables if they are part of the replication.

Get the [replication description](../reference/ydb-cli/commands/scheme-describe.md) in JSON format:

```bash
{{ ydb-cli }} -p target scheme describe my_replication --format proto-json-base64
```

Check the following fields:

- `paused`: replication is waiting to be started after the import. This field alone does not confirm that the changefeeds are ready.
- `items`: the list of objects with their `source_path` and `destination_path` paths. Wait until all expected objects appear.
- `source_changefeed_name` for each object: the changefeed name. Names are assigned automatically; do not set them manually.

For `original_table`, check the changefeed state on the source:

```bash
{{ ydb-cli }} -p source scheme describe original_table --format proto-json-base64
```

In the `changefeeds` array, find the changefeed with the name from `source_changefeed_name`. Its `state` field must be `STATE_ENABLED`.

For an ordinary synchronous secondary index, including a unique index, `source_path` points to the index. An example implementation table path is `source_path/indexImplTable`. Check the `changefeeds` array in that table description. This path example does not apply to other index types.

Also use [`scheme describe`](../reference/ydb-cli/commands/scheme-describe.md) to check the changefeed topic settings: the presence of the `replicationConsumer` consumer, its availability policy, and the `RetentionPeriod` value. The changefeed path depends on the object:

| Object | Changefeed path |
| --- | --- |
| Table | `source_path/source_changefeed_name` |
| Implementation table of a synchronous secondary index, including a unique index | `source_path/indexImplTable/source_changefeed_name` |
| Implementation table of a vector, full-text, or JSON index | `source_path/source_changefeed_name` |

Use the field values from the replication description in these paths. To check the settings, run:

```bash
{{ ydb-cli }} -p source scheme describe <changefeed-path>
```

Where:

- `<changefeed-path>`: the changefeed path, for example, `/Root/source/original_table/stream-name`. Replace `stream-name` with the name from the replication description.

In the consumer table, check the following for `replicationConsumer`:

- With `AVAILABILITY_PERIOD = 'UNLIMITED'`, the `Important` field must be `Yes`.
- With a finite period, the `Important` field must be `No`, and `Availability period` must match the selected interval.

Repeat the checks for every object in `items`. Unacknowledged messages are protected by the consumer policy, so `RetentionPeriod` alone does not determine the availability of accumulated changes. For more information, see [Storing Changes in the Source](../concepts/async-replication.md#availability-period).

{% note warning %}

Start the export only after all changefeeds are ready. If the backup is created earlier, replication may miss changes made between the backup and the creation of the changefeeds. You cannot use an arbitrary pre-existing backup for this procedure.

{% endnote %}

## 3. Export the Source Data {#export}

Start an [export to S3](../reference/ydb-cli/export-import/export-s3.md) using the source profile:

```bash
{{ ydb-cli }} -p source export s3 \
  --s3-endpoint storage.yandexcloud.net \
  --bucket mybucket \
  --destination-prefix replication-bootstrap \
  --include original_table \
  --include-index-data true
```

The table export is stored under the `replication-bootstrap/original_table` prefix. The `--include-index-data true` option also saves index table data if the source table has indexes. This data will be loaded from the backup during the import.

For multiple tables, specify `--include` for each table in a single export operation: the server creates a consistent copy of the tables. The exported objects must match the set of replication objects.

The command returns a server-side operation ID. Wait for the operation to complete successfully using [`operation get`](../reference/ydb-cli/export-import/export-s3.md#status):

```bash
{{ ydb-cli }} -p source operation get <export-operation-id>
```

Where:

- `<export-operation-id>`: the ID returned when you started the export.

Proceed to the import only when the table output shows `ready = true`, `status = SUCCESS`, and `progress = Done`. Successfully starting the export command does not mean that the export has finished.

Applications can continue changing the source data. Changefeeds retain these changes according to the selected `AVAILABILITY_PERIOD`, including while replication is in the `PAUSED` state.

## 4. Import the Data into the Target {#import}

Before import, check the `replica_table` path: a table prepared by this replication instance in `WAITING_IMPORT` is expected. Do not substitute an unrelated table with the same name.

After the export succeeds, start an [import from S3](../reference/ydb-cli/export-import/import-s3.md) using the target profile:

```bash
{{ ydb-cli }} -p target import s3 \
  --s3-endpoint storage.yandexcloud.net \
  --bucket mybucket \
  --item src=replication-bootstrap/original_table,dst=replica_table \
  --index-population-mode import
```

The `--item` option maps the table prefix in the backup to the `replica_table` target path specified in `CREATE ASYNC REPLICATION`. The `--index-population-mode import` mode loads the index data saved in the previous step. For multiple tables, specify a separate `--item` for each pair of paths.

Wait for the operation to complete successfully using [`operation get`](../reference/ydb-cli/export-import/import-s3.md#status):

```bash
{{ ydb-cli }} -p target operation get <import-operation-id>
```

Where:

- `<import-operation-id>`: the ID returned when you started the import.

Make sure that `ready = true`, `status = SUCCESS`, and `progress = Done`. Check the created table:

```bash
{{ ydb-cli }} -p target scheme describe replica_table
```

The restored table remains read-only. While replication is `PAUSED`, it does not apply changes from the source to the table.

## 5. Start Change Data Replication {#start-replication}

After all table imports are complete, run [ALTER ASYNC REPLICATION](../yql/reference/syntax/alter-async-replication.md) on the target:

```yql
ALTER ASYNC REPLICATION my_replication SET (STATE = 'STANDBY');
```

The target checks that the restored table schemas match the source schemas and attaches the tables as replica objects. The check covers the primary key, columns, their types, column families, and indexes. Attached tables remain read-only, and replication starts applying accumulated changes.

The target attaches vector, full-text, and JSON indexes if their data was restored from the backup. If the import rebuilt one of these indexes from the table rows, attachment fails. See [asynchronous replication restrictions](../concepts/async-replication.md#restrictions) for the list of supported indexes.

Records are read from the changefeeds created before the export. They may include changes already reflected in the backup. Until the accumulated records have been processed, the target data may change and does not yet match the current source state.

Check the state and lag:

```bash
{{ ydb-cli }} -p target scheme describe my_replication --stats
```

After replication starts, the `paused` field in the description is replaced by `running`. Statistics include lag for replication and individual objects. Wait until the accumulated changes have been processed; a missing lag value does not mean zero lag. The value may be unavailable if a consumer stops, loses its session, or does not report fresh statistics. For more information, see [Change Data Replication](../concepts/async-replication.md#replication-of-changes).

Replication then continues transferring new changes. If the transfer is part of an application migration, follow the separate procedure for [completing asynchronous replication](../concepts/async-replication.md#done) before switching writes to the target.

## Errors and Retries {#errors}

- If an export or import fails, check its status and error description using `operation get`. Keep replication in the `PAUSED` state until all table imports succeed. Before retrying, check the operation and target table states: a failed operation does not confirm that no objects were created. A table prepared by this replication instance in `WAITING_IMPORT` is valid; do not drop it as a name conflict. Do not retry an import into an already populated table.
- If starting replication fails, get its JSON description and check the `error` field. In particular, check that all target tables exist, their schemas match, and permissions are sufficient. Do not import over tables already attached as replicas.
- If required CDC records have been deleted because their retention period expired, continuing to read cannot ensure data completeness. Repeat initial synchronization with new changefeeds and a new backup.
- Restarting the replication controller preserves the `PAUSED` state; it does not replace an explicit transition to `STANDBY`. If a CLI session is interrupted, check previously started server-side operations by their IDs before starting new ones.

For more information about temporary and critical errors, see [Error Handling During Asynchronous Replication](../concepts/async-replication.md#error-handling).
