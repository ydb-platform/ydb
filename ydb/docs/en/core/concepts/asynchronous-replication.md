# Asynchronous replication

With asynchronous replication, one {{ ydb-short-name }} database sends changes to another. The source and destination can be in the same cluster or in different clusters. Applications write to the source and can read the replica objects at the destination. A source write completes independently of the destination, so reads from the replica can lag behind the source.

After initial synchronization, the destination applies changes from [CDC streams](cdc.md). Changes to the same primary key retain their order. With global consistency, changes to multiple rows become visible at the destination together.

See [replication use cases](../database-management/async-replication/index.md) and [consistency guarantees](../database-management/async-replication/principles.md#consistency-levels).
