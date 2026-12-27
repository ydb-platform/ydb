# Asynchronous replication

With asynchronous replication, one {{ ydb-short-name }} database sends changes to another. The source and destination can be in the same cluster or in different clusters. Applications write to the source and can read the replica objects at the destination. A source write completes independently of the destination, so reads from the replica can lag behind the source.

This lets an application read from a separate copy or migrate data to another database while writes continue at the source.

## Which data is replicated {#scope}

The set of source objects is fixed when the replication instance is created.

| Object | What is replicated |
| --- | --- |
| [Row-oriented table](datamodel/table.md#row-oriented-tables) | The rows and subsequent changes to them. Each source table has a corresponding replica table at the destination. |
| Indexes on a row-oriented table | Supported types include synchronous secondary indexes (including unique indexes), asynchronous secondary indexes, vector, full-text, and JSON indexes, and local Bloom filters on a primary key prefix. When transferring data through S3, transfer vector, full-text, and JSON indexes together with their index data. |
| [Directory](datamodel/dir.md) | Selecting a directory includes the row-oriented tables already present in it and its subdirectories when the replication instance is created. Tables added later are not included automatically. |
| [User topic](datamodel/topic.md) | [Topic replication](../database-management/async-replication/principles.md#restrictions) is supported with [row-level consistency](#consistency-levels) (`ROW`). If replication creates the destination topic, all source partitions must be active, have consecutive IDs starting at zero, and have no parent or child partitions. |
| [Changefeed (CDC)](cdc.md) | A changefeed cannot be selected as an independent source. Changefeed definitions are not created automatically with the destination table. Restoring the definitions from a backup does not copy messages from the source changefeeds. |
| Column-oriented tables and their stores, empty directories | Row-oriented table replication does not include these objects. Plan their migration separately. |
| Coordination nodes, secrets, views, external data sources and external tables, transfers, streaming queries, backup collections, resource pools and their classifiers | Row-oriented table replication does not include these objects either. Plan their migration separately. |

Replicas are read-only while replication is running. You cannot change the set of columns in a source table. Changes to the schema, permissions, and ownership after replication starts do not propagate automatically. See [replication restrictions](../database-management/async-replication/principles.md#restrictions) and [migration prerequisites](../recipes/async-replication/migration.md#prepare).

## How data reaches the destination {#initial-sync}

The destination first needs the rows already present in the source tables. There are two ways to perform initial synchronization:

- **Initial scan.** Replication creates the destination tables. Existing rows enter the [changefeeds](cdc.md#initial-scan), and consumers at the destination write them to the replicas. Subsequent changes travel through the same streams.
- **Restore from a backup.** For large tables, you can transfer the initial data [through S3](../database-management/async-replication/initial-sync.md). The changefeeds must be ready before the backup is taken. They accumulate new records during export and import. After the restore, the destination checks the table schemas and starts applying the accumulated changes.

After initial synchronization, the destination reads new changes as they arrive and acknowledges processing them. Replication lag is the difference between the time a change occurs at the source and the time the destination receives it.

If the connection is interrupted, unacknowledged records accumulate at the source. With no time limit, those records occupy storage at the source until the destination acknowledges them. With a finite [availability period](../database-management/async-replication/principles.md#availability-period), a record can be removed once its age exceeds that period. Pausing replication does not stop the clock. If records needed by the destination have been removed, restoring a complete replica requires another initial synchronization.

## What readers see on the replica {#consistency-levels}

**Row-level consistency.** Changes to the same primary key are applied in source order. Each updated row is visible as soon as its change is applied. If a transaction updates several rows, a reader can see the new value of one row while another still has its previous value.

**Global consistency.** The destination buffers changes until it receives a [barrier](cdc.md#barriers) from every participating stream, then publishes them together. Readers see a consistent state as of the barrier, even when a transaction affects rows in different partitions. Until the next batch is published, reads return the previous consistent state.

The Database management section covers [use cases](../database-management/async-replication/index.md), [guarantees and restrictions](../database-management/async-replication/principles.md), and [managing replication](../database-management/async-replication/management.md).
