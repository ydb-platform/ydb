# Start replication with an initial scan

In this example, you create a row-oriented table in the source database, copy its first row to the target, and verify that the replica also receives subsequent changes.

For an existing table, prepare the connection and secret, then [start replication](#start-scan). Creating a table and writing test data are tutorial steps.

## Prepare two databases

Check that [asynchronous replication](../../concepts/async-replication.md#init) is available in your databases. Configure [CLI profiles](../../reference/ydb-cli/profile/index.md) named `source` and `target` for two test databases. In the target, prepare a [secret](../../yql/reference/syntax/create-secret.md) named `source_token` that contains the source account's token. Check the [permissions for the source account, the secret owner, and the replication owner](management.md#replication-permissions). This example also requires permission to create and write to a table in the source and read the replica in the target. Use the object names below in databases where those names are available.

## Create the source table and write the first row

```bash
{{ ydb-cli }} -p source sql -s 'CREATE TABLE original_table (id Uint64 NOT NULL, counter Uint64, PRIMARY KEY (id));'
{{ ydb-cli }} -p source sql -s 'UPSERT INTO original_table (id, counter) VALUES (1u, 1u);'
```

## Start replication of an existing table {#start-scan}

For migration, use your existing source table and unused target and instance names. The example uses the tables `original_table` and `replica_table`, the instance `my_replication`, and the prepared secret `source_token`.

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
* `CONSISTENCY_LEVEL = 'ROW'` preserves the order of changes to one key but does not provide atomic visibility of changes to multiple rows. If the application requires atomic visibility, choose `GLOBAL` and include related tables in one instance; see [table selection](../../recipes/async-replication/index.md#replication-scope).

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
| `error` | Absent |

Resolve any reported error before proceeding. On `UNIMPLEMENTED`, agree with your installation's support team on an available way to inspect the object: an interface error does not prove that the object is absent. Do not repeat `CREATE` to diagnose it.

## Wait for the scan to finish {#check-scan}

For `INITIAL_SCAN = TRUE`, the scan is already running. Check both databases:

```bash
{{ ydb-cli }} -p target scheme describe my_replication --stats --format proto-json-base64
{{ ydb-cli }} -p source scheme describe original_table --format proto-json-base64
```

Replication must remain `running` without `error`. Check scanning progress for every object. In the source table description, the changefeed transitions from `STATE_INITIAL_SCAN` to `STATE_ENABLED` after scanning completes. Verify that target tables exist.

The following test write is part of the tutorial. For a migration, continue by [checking replication lag](../../recipes/async-replication/migration.md#replication-lag).

## Verify the initial data and a subsequent change

```bash
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM replica_table WHERE id = 1u;'
```

Wait for the row with the value `1`. If the table is still being created or the row has not appeared yet, repeat the query. To check the replication status and lag, run `{{ ydb-cli }} -p target scheme describe my_replication --stats`.

Now update the row in the source and read it again in the target:

```bash
{{ ydb-cli }} -p source sql -s 'UPDATE original_table SET counter = 2u WHERE id = 1u;'
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM replica_table WHERE id = 1u;'
```

If the target still returns `1`, repeat just the `SELECT`. When it returns `2`, the replica has received a change written after the initial copy. To maintain a read-only copy, leave replication running. For further operations, see [Managing replication](management.md).
