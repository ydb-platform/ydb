# Start replication with an initial scan

In this example, you create a row-oriented table in the source database, copy its first row to the target, and verify that the replica also receives subsequent changes.

## Prepare two databases

Check that [asynchronous replication](principles.md#init) is available in your databases. Configure [CLI profiles](../../reference/ydb-cli/profile/index.md) named `source` and `target` for two test databases. In the target, prepare a [secret](../../yql/reference/syntax/create-secret.md) named `source_token` that contains the source account's token. Check the [permissions for the source account, the secret owner, and the replication owner](../../recipes/async-replication/migration.md#replication-permissions). This example also requires permission to create and write to a table in the source and read the replica in the target. Use the object names below in databases where those names are available.

## Create the source table and write the first row

```bash
{{ ydb-cli }} -p source sql -s 'CREATE TABLE sample_source (id Uint64 NOT NULL, counter Uint64, PRIMARY KEY (id));'
{{ ydb-cli }} -p source sql -s 'UPSERT INTO sample_source (id, counter) VALUES (1u, 1u);'
```

## Create the replication instance in the target

Replace the endpoint and database path in `CONNECTION_STRING` with the [connection string](../../concepts/connect.md#connection_string) for your source database. With `INITIAL_SCAN = TRUE`, replication creates the `sample_replica` table and copies existing rows from the source. For connection and consistency options, see the [CREATE ASYNC REPLICATION reference](../../yql/reference/syntax/create-async-replication.md#params).

```bash
{{ ydb-cli }} -p target sql -s "CREATE ASYNC REPLICATION sample_replication
FOR sample_source AS sample_replica
WITH (
    CONNECTION_STRING = 'grpcs://source.example.com:2135/?database=/Root/source',
    TOKEN_SECRET_PATH = 'source_token',
    INITIAL_SCAN = TRUE
);"
```

## Verify the initial data and a subsequent change

```bash
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM sample_replica WHERE id = 1u;'
```

Wait for the row with the value `1`. If the table is still being created or the row has not appeared yet, repeat the query. To check the replication status and lag, run `{{ ydb-cli }} -p target scheme describe sample_replication --stats`.

Now update the row in the source and read it again in the target:

```bash
{{ ydb-cli }} -p source sql -s 'UPDATE sample_source SET counter = 2u WHERE id = 1u;'
{{ ydb-cli }} -p target sql -s 'SELECT counter FROM sample_replica WHERE id = 1u;'
```

If the target still returns `1`, repeat just the `SELECT`. When it returns `2`, the replica has received a change written after the initial copy. To maintain a read-only copy, leave replication running. For further operations, see [Managing replication](management.md).
