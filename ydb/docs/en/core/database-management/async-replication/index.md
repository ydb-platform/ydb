# Purpose and use cases

## Use cases

- **Maintain a hot standby or a read-only copy of your data.** The application continues to write to the source database. The target applies changes with a delay, and replica objects are read-only. To keep the copy up to date, leave replication running after initial synchronization. You do not need to complete or drop it. Choose an initial synchronization method: [initial scan](initial-scan.md) or [backup and restore](initial-sync.md).
- **Migrate data and switch the application to a different database.** Most data is transferred while the application is running. During cutover, stop writes to the source, verify that the remaining changes have been applied, and switch the application. See the [migration recipe](../../recipes/async-replication/migration.md) and [when to choose backup and restore instead](../../recipes/async-replication/index.md#approach-to-downtime).

For details on how replication works and what it guarantees, see [How it works, consistency, and restrictions](../../concepts/async-replication.md).
