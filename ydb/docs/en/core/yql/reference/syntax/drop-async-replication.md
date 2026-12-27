# DROP ASYNC REPLICATION

The `DROP ASYNC REPLICATION` statement deletes an [asynchronous replication](../../../database-management/async-replication/principles.md) instance. When an asynchronous replication instance is [deleted](../../../database-management/async-replication/principles.md#drop), the following objects may also be deleted:

* automatically created [changefeeds](../../../concepts/glossary.md#changefeed) (by default)
* [replicas](../../../concepts/glossary.md#replica-object) (optionally)

## Syntax {#syntax}

```yql
DROP ASYNC REPLICATION <name> [CASCADE] [FORCE];
```

### Parameters

* `name` — the name of the asynchronous replication instance.
* `CASCADE` — cascaded deletion of the replicas that were created for a given asynchronous replication instance.
* `FORCE` — skips the removal of changefeeds on the source. Use `FORCE` if the source is unavailable. When you regain access, manually remove any remaining changefeeds created for this replication instance.

If a `DROP ASYNC REPLICATION` statement is already waiting for the source to respond, run the same statement again with `FORCE` appended. If the original statement included `CASCADE`, keep it before `FORCE`.

## Examples {#examples}

This section contains examples of YQL statements that drop the asynchronous replication instance created with the following expression:

```yql
CREATE ASYNC REPLICATION my_replication
FOR original_table AS replica_table
WITH (
    CONNECTION_STRING = 'grpcs://example.com:2135/?database=/Root/another_database',
    TOKEN_SECRET_PATH = 'my_secret'
);
```

The following statement drops an asynchronous replication instance and the automatically created stream of changes for the `original_table` table, but the `replica_table` table is not deleted:

```yql
DROP ASYNC REPLICATION my_replication;
```

The following statement drops an asynchronous replication instance, the automatically created stream of changes for the `original_table` table, and the `replica_table` table:

```yql
DROP ASYNC REPLICATION my_replication CASCADE;
```

The following statement drops `my_replication` when the source is unavailable and preserves the `replica_table` table.

```yql
DROP ASYNC REPLICATION my_replication FORCE;
```

The following statement drops both `my_replication` and the `replica_table` table when the source is unavailable.

```yql
DROP ASYNC REPLICATION my_replication CASCADE FORCE;
```

## See also

* [CREATE ASYNC REPLICATION](create-async-replication.md)
* [ALTER ASYNC REPLICATION](alter-async-replication.md)
