# Data import and export

Export saves data and schema object definitions outside a {{ ydb-short-name }} database. Import loads them into the same database or a different one. You can use export and import to move data between databases or create a [backup](backup.md).

{% if feature_async_replication %}

[Asynchronous replication](asynchronous-replication.md) can propagate changes made after the export.

{% endif %}

See [Data import and export](../database-management/export-import/index.md) for the export directory structure and instructions for working with a file system, S3, or NFS.
