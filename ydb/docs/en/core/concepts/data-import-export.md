# Data import and export

Export saves data and schema object definitions outside a {{ ydb-short-name }} database. Import loads them into the same database or a different one. You can use export and import to move data between databases or create a [backup](backup.md).

See [Data import and export](../database-management/export-import/index.md) for the export directory structure and instructions for working with a file system, S3, or NFS.

## Database migration {#migration}

Migrating between {{ ydb-short-name }} clusters involves transferring the data to another database and switching the application to it. When migrating with a [backup](backup.md), writes to the source stop before copying begins and resume on the destination after the data is restored and the application switches over.

{% if feature_async_replication %}

With [asynchronous replication](asynchronous-replication.md), the application can keep writing to the source during the initial transfer. If the initial data is transferred through S3, the changefeeds must be ready before export begins. Writes stop while the remaining changes are applied, the data is verified, and the application switches over.

{% endif %}

See [migration methods for {{ ydb-short-name }} clusters](../recipes/async-replication/index.md#approach-to-downtime) and [guides for migrating data from other database systems](../database-management/data-migration/index.md).
