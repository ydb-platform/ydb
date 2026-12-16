# Loading from a filesystem

## Cluster {#cluster}

The `admin cluster restore` command restores cluster metadata from a backup in the filesystem that was previously dumped there by the `admin cluster dump` command, or prepared manually in accordance with the rules described in the [{#T}](../file-structure.md) article:

```bash
{{ ydb-cli }} [connection options] admin cluster restore -i <PATH> [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

Before restoring, the target cluster must be [started and initialized](../../../../devops/index.md).

When restoring cluster metadata, databases and their administrators are created. Further restoration of databases is described in the [Database](#db) section.

{% include [restore-database-nodes.md](./restore-database-nodes.md) %}

The [cluster configuration](../../../../devops/configuration-management/configuration-v2/config-overview.md) is restored separately using the following steps:

1) Load the saved configuration using the `{{ ydb-cli }} admin cluster config replace` command.
2) Restart the cluster nodes.

### Mandatory parameters {#mandatory}

`-i <PATH>` or `--input <PATH>`: Path to the directory in the client filesystem from which the load will be performed.

### Optional parameters {#optional}

`[options]` – optional command parameters:

`--wait-nodes-duration <DURATION>`: The duration to wait for available nodes of the databases being restored. Example: `10s`, `5m`, `1h`, `1.5d`, `30`. The duration can be expressed in weeks, days, hours, minutes, seconds, microseconds, nanoseconds. If no suffix is specified, the duration is in seconds. The duration can be fractional. A combined duration such as `1h30m` is not supported. If the duration is `0`, there is no waiting.

## Database {#db}

The `admin database restore` command restores a database from a backup in the filesystem that was previously dumped there by the `admin database dump` command, or prepared manually in accordance with the rules described in the [{#T}](../file-structure.md) article:

{% include [limitation](./limitation-restore-secrets.md) %}

```bash
{{ ydb-cli }} [connection options] admin database restore -i <PATH> [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

{% include [restore-database-nodes.md](./restore-database-nodes.md) %}

Restoration of the database's schema objects is performed in the same way as described in the [Schema objects](#schema-objects) section.

The [database configuration](../../../../devops/configuration-management/configuration-v2/config-overview.md) is restored separately using the following steps:

1) Load the saved configuration using the `{{ ydb-cli }} admin database config replace` command.
2) Restart the database nodes.

### Mandatory parameters {#mandatory}

`-i <PATH>` or `--input <PATH>`: Path to the directory in the client filesystem from which the load will be performed.

### Optional parameters {#optional}

`[options]` – optional command parameters:

`--wait-nodes-duration <DURATION>`: The duration to wait for available nodes of the database being restored. Example: `10s`, `5m`, `1h`, `1.5d`, `30`. The duration can be expressed in weeks, days, hours, minutes, seconds, microseconds, nanoseconds. If no suffix is specified, the duration is in seconds. The duration can be fractional. A combined duration such as `1h30m` is not supported. If the duration is `0`, there is no waiting.

## Schema objects {#schema-objects}

The `tools restore` command creates schema objects in the database and loads data into them from the filesystem that was previously dumped there by the `tools dump` command, or prepared manually in accordance with the rules described in the [File structure](../file-structure.md) article:

{% include [limitation](./limitation-restore-secrets.md) %}

```bash
{{ ydb-cli }} [connection options] tools restore -p <PATH> -i <PATH> [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

If a table or directory already exists in the database, no changes will be made to its schema or ACL. This may make the data load operation impossible if not all columns from the loaded files are present in the table or if there are data type mismatches.

The [YQL `REPLACE` command](../../../../yql/reference/syntax/replace_into.md) is used to load data into a table. If records existed in the table before the load, those whose keys exist in the loaded files will be replaced with data from the files; records with keys that do not exist in the loaded files will remain unchanged.

### Mandatory parameters {#mandatory}

- `-p <PATH>` or `--path <PATH>`: Path to the directory in the database into which the load will be performed. To load into the root directory, specify `.`. All missing directories in the path will be created.

- `-i <PATH>` or `--input <PATH>`: Path to the directory in the client filesystem from which the load will be performed.

### Optional parameters {#optional}

`[options]` – optional command parameters:

- `--restore-data <VAL>`: Data load flag, 1 (yes) or 0 (no), default 1. If the flag is set to 0, only schema objects will be created during the load, and no data will be loaded into them. If there is no data in the filesystem (only the schema was dumped), changing the flag has no effect.

- `--restore-indexes <VAL>`: Index load flag, 1 (yes) or 0 (no), default 1. If the flag is set to 0, indexes will neither be registered in the data schema nor populated with data during the load.

- `--restore-acl <VAL>`: ACL load flag, 1 (yes) or 0 (no), default 1. If the flag is set to 0, objects will be created in the schema with an empty ACL, and their owner will be the user who started the load.

- `--replace-sys-acl <VAL>`: Flag to replace the ACL for system objects, 1 (yes) or 0 (no), default 1.

- `--dry-run`: Mode for checking that the data schema in the database matches the filesystem without making changes to the database, 1 (yes) or 0 (no), default 0. When this mode is enabled, it checks that:

    - All tables in the filesystem are present in the database
    - The data schema of objects in the filesystem and the database is the same

- `--save-partial-result`: Save the result of an incomplete load. Without this option enabled, an error during the load will roll the database state back to what it was before the load started.

- `--import-data`: Use ImportData – a more efficient way to load data than the default. This method sends data to the server, partitioned as needed, and in a more lightweight format. However, ImportData will return an error when attempting to import a table that has indexes or is in the process of building them into an existing table. Therefore, before importing a table with indexes, you must make sure they are absent from the schema (for example, using the [`ydb scheme ls`](../../../../reference/ydb-cli/commands/scheme-ls.md) command). By default, ImportData is not used.

- `--replace`: Delete existing objects from the database that match objects in the backup before restoring. Objects present in the backup but absent in the database are restored as usual; deletion is skipped. If both `--replace` and `--verify-existence` are specified, restoration stops with an error upon encountering the first such object.

- `--verify-existence`: Used with the `--replace` option to output an error if an object from the backup is absent in the database, instead of silently skipping its deletion.

- `--retries`: The number of retries for each data load request. Default value: `10`.


### Load throttling parameters {#limiters}

The parameters below allow you to limit the load on the database created during the data load process.

{% note warning %}

Some of the parameters listed below have effective default values. This means that even if none of them is specified in the `tools restore` command invocation, the load will still be limited.

{% endnote %}

- `--rps <VAL>`: Limit on the number of requests to load data batches into the database per second, default 30.
- `--bandwidth <VAL>`: Limit on the load volume per second, default 0 (not set). `<VAL>` defines the volume, specified as a number with a prefix, for example 2MiB. If a `--bandwidth` value is defined, the `--rps` limit (see above) is not applied.
- `--in-flight <VAL>`: Limit on the number of requests simultaneously in the executing state, default 10. To achieve maximum parallelism, use a value equal to the number of CPU cores allocated to the restore operation.
- `--upload-batch-rows <VAL>`: Limit on the number of records in a loaded data batch, default 0 (unlimited). `<VAL>` defines the number of records, specified as a number with an optional decimal prefix, for example 1K.
- `--upload-batch-bytes <VAL>`: Limit on the volume of a loaded data batch, default 512KB. `<VAL>` defines the volume, specified as a number with a prefix, for example 1MiB. The maximum value is 16MiB.
- `--upload-batch-rus <VAL>`: Applicable only to Serverless databases, limits the consumption of Request Units (RU) for loading a single batch, default 30 RU. The batch size is selected to fit the specified value. `<VAL>` defines the number of RU, specified as a number with an optional decimal prefix, for example 100 or 1K.

## Examples {#examples}

{% include [ydb-cli-profile.md](../../../../_includes/ydb-cli-profile.md) %}

### Loading a cluster

From the current filesystem directory:

```bash
{{ ydb-cli }} -e <endpoint> admin cluster restore -i .
```

From a specified filesystem directory:

```bash
{{ ydb-cli }} -e <endpoint> admin cluster restore -i ~/backup_cluster
```

### Loading a database

From the current filesystem directory:

```bash
{{ ydb-cli }} -e <endpoint> -d <database> admin database restore -i .
```

From a specified filesystem directory:

```bash
{{ ydb-cli }} -e <endpoint> -d <database> admin database restore -i ~/backup_db
```

### Loading schema objects into the database root

From the current filesystem directory:

```bash
{{ ydb-cli }} -p quickstart tools restore -p . -i .
```

From a specified filesystem directory:

```bash
{{ ydb-cli }} -p quickstart tools restore -p . -i ~/backup_quickstart
```

### Loading schema objects into a specified directory in the database

From the current filesystem directory:

```bash
{{ ydb-cli }} -p quickstart tools restore -p dir1/dir2 -i .
```

From a specified filesystem directory:

```bash
{{ ydb-cli }} -p quickstart tools restore -p dir1/dir2 -i ~/backup_quickstart
```

Checking that the data schema in the database matches the filesystem:

```bash
{{ ydb-cli }} -p quickstart tools restore -p dir1/dir2 -i ~/backup_quickstart --dry-run
```

### Example of a command invocation to optimize load speed

```bash
{{ ydb-cli }} -p quickstart tools restore -p . -i . --import-data --bandwidth=10GiB --in-flight=16 --upload-batch-bytes=16MiB
```
