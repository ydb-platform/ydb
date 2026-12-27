# Purpose and use cases

Asynchronous replication allows for synchronizing data between {{ ydb-short-name }} [databases](../../concepts/glossary.md#database) in near real time. It can also be used for data migration between databases with minimal downtime for applications interacting with these databases. Such databases can be located in the same {{ ydb-short-name }} [cluster](../../concepts/glossary.md#cluster) as well as in different clusters.

## Use cases

- **Maintain a hot standby or a read-only copy of your data.** The application continues to write to the source database. The target applies changes with a delay, and replica objects are read-only. To keep the copy up to date, leave replication running after initial synchronization. You do not need to complete or drop it. See the [replication prerequisites](../../recipes/async-replication/migration.md#prepare) and [how to start replication with an initial scan](../../recipes/async-replication/migration.md#create-initial-scan).
- **Migrate data and switch the application to a different database.** Most data is transferred while the application is running. During cutover, stop writes to the source, verify that the remaining changes have been applied, and switch the application. See the [migration recipe](../../recipes/async-replication/migration.md) and [when to choose backup and restore instead](../../recipes/async-replication/index.md#approach-to-downtime).

For details on how replication works and what it guarantees, see [How it works, consistency, and restrictions](principles.md).
