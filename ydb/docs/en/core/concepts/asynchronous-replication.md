# Asynchronous replication

With asynchronous replication, one {{ ydb-short-name }} database sends changes to another. The source and destination can be in the same cluster or in different clusters. Applications write to the source and can read the replica objects at the destination. A source write completes independently of the destination, so reads from the replica can lag behind the source.

This lets an application read from a separate copy or migrate data to another database while writes continue at the source.

## Which data is replicated {#scope}

The set of source objects is fixed when replication is created. You can select individual [row-oriented tables](datamodel/table.md#row-oriented-tables) or a directory. Selecting a directory includes the row-oriented tables that already exist in it and its subdirectories. A table created there later does not join the set automatically. Separate [replication requirements](../database-management/async-replication/principles.md#restrictions) apply to [user topics](datamodel/topic.md).

Each selected table has a corresponding replica table at the destination. While replication is active, the set of columns in a source table cannot change. Changes to object permissions and ownership do not propagate automatically.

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
