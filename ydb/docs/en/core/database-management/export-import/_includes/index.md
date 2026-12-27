# Data import and export

Export saves table data and schema object definitions to files. You can use these files to restore objects in the original {{ ydb-short-name }} database or move them to another database.

## Use cases

- **Create a backup.** Keep an export for later recovery. Check which object types the export method supports and what it saves for each type. For example, an S3 export saves only the schema of a topic.
- **Move data to another database.** For a one-time transfer, export the objects you need and import them into the target database. Changes written after the export require a separate transfer. If the application continues to write and you need to minimize downtime during cutover, see the [comparison of migration methods](../../../recipes/async-replication/index.md#approach-to-downtime).
- **Load rows into an existing table.** If the data is already in CSV, TSV, JSON, or Parquet files, use [file import](../import-file.md). When a primary key matches an existing row, the import updates that row.
- **Export rows to a file.** To share a selection of rows and columns with another application, [save the query results to a file](../export-file.md) in a format such as Parquet.

## Choosing where to store and restore an export

**Client file system.** To keep the files on the machine running the {{ ydb-short-name }} CLI, choose the commands that match what you want to copy.

| What to copy | Export | Restore |
| --- | --- | --- |
| Individual schema objects | [`tools dump`](../tools-dump.md#schema-objects) | [`tools restore`](../tools-restore.md#schema-objects) |
| Database data and metadata | [`admin database dump`](../tools-dump.md#db) | [`admin database restore`](../tools-restore.md#db) |
| Cluster metadata | [`admin cluster dump`](../tools-dump.md#cluster) | [`admin cluster restore`](../tools-restore.md#cluster) |

**S3-compatible object storage.** To keep the copy in a bucket, [configure access to S3](../auth-s3.md). The {{ ydb-short-name }} server [exports objects to the bucket](../export-s3.md) and [imports them from the bucket](../import-s3.md).

**Network File System (NFS).** If the cluster has access to a shared file system, [configure NFS for backups](../../../recipes/backup/nfs-backup/nfs-backup.md). The server can then [export objects to NFS](../export-nfs.md) and [restore them from NFS](../import-nfs.md).

For the layout of schema and data files, see [Export file structure](../file-structure.md).

{% include [_includes/options_overlay.md](options_overlay.md) %}
