# Dumping to the file system

## Cluster {#cluster}

The `admin cluster dump` command dumps the cluster metadata to the client file system in the format described in the [{#T}](../file-structure.md) article:

```bash
{{ ydb-cli }} [connection options] admin cluster dump [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

{% include [dump-options.md](./dump-options.md) %}

The [cluster configuration](../../../../devops/configuration-management/configuration-v2/config-overview.md) is dumped separately using the `{{ ydb-cli }} admin cluster config fetch` command.

## Database {#db}

The `admin database dump` command dumps the database data and metadata to the client file system in the format described in the [{#T}](../file-structure.md) article:

{% include [limitation](./limitation-dump-secrets.md) %}

```bash
{{ ydb-cli }} [connection options] admin database dump [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

{% include [dump-options.md](./dump-options.md) %}

The [database configuration](../../../../devops/configuration-management/configuration-v2/config-overview.md) is dumped separately using the `{{ ydb-cli }} admin database config fetch` command.

## Schema objects {#schema-objects}

The `tools dump` command dumps the data and information about schema objects to the client file system in the format described in the [{#T}](../file-structure.md) article:

{% include [limitation](./limitation-dump-secrets.md) %}

```bash
{{ ydb-cli }} [connection options] tools dump [options]
```

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

{% include [dump-options.md](./dump-options.md) %}

- `-p <PATH>` or `--path <PATH>`: The path to a directory in the database whose objects should be dumped, or the path to a table. By default, it is the root directory of the database. The dump will include all subdirectories whose names do not start with a dot, and the tables inside them whose names do not start with a dot. To dump such tables or the contents of such directories, you can explicitly specify their names in this parameter.

- `--exclude <STRING>`: A pattern ([PCRE](https://www.pcre.org/original/doc/html/pcrepattern.html)) for excluding paths from the dump. This parameter can be specified multiple times, for different patterns.

- `--scheme-only`: Dump only information about schema objects, without dumping data.

- `--consistency-level <VAL>`: The consistency level. Possible values:

    - `database` - A fully consistent dump, taking a single snapshot before the dump starts. This is the default.
    - `table` - Consistency within each dumped table, taking separate independent snapshots for each dumped table. It may run faster and have less impact on the current database workload.

- `--avoid-copy`: Do not use snapshot creation for the dump. The snapshot used by default to ensure consistency may not be applicable in some cases (for example, for tables with external blobs).{% if feature_serial %} To correctly dump tables with [serial](../../../../yql/reference/types/serial.md) types, this parameter must not be set. Otherwise, the current sequence generator value will not be copied, and new values will be issued starting from the initial value, which may lead to primary key conflicts.{% endif %}

- `--save-partial-result`: Do not delete the result of a partially completed dump. Without this option enabled, the dump result will be deleted if an error occurs during its execution.

- `--preserve-pool-kinds`: If this option is active, the names of storage device types specified for table column groups (see the `DATA` parameter in the [{#T}](../../../../yql/reference/syntax/create_table/family.md) article) will be saved in the dump. If, when restoring data to the database, there are no [storage pools](../../../../concepts/glossary.md#storage-pool) with the specified names, the restore will fail. By default, this option is disabled, and the storage pool specified for the database when it was created is used during restore (see [{#T}](../../../../devops/deployment-options/manual/initial-deployment/deployment-configuration-v1.md#create-db)).

- `--ordered`: Rows in the dumped tables will be sorted by primary key.

## Examples

{% include [ydb-cli-profile.md](../../../../_includes/ydb-cli-profile.md) %}

### Dumping a cluster

With automatic creation of a `backup_...` directory in the current directory:

```bash
{{ ydb-cli }} -e <endpoint> admin cluster dump
```

To a specified directory:

```bash
{{ ydb-cli }} -e <endpoint> admin cluster dump -o ~/backup_cluster
```

### Dumping a database

With automatic creation of a `backup_...` directory in the current directory:

```bash
{{ ydb-cli }} -e <endpoint> -d <database> admin database dump
```

To a specified directory:

```bash
{{ ydb-cli }} -e <endpoint> -d <database> admin database dump -o ~/backup_db
```

### Dumping database schema objects

With automatic creation of a `backup_...` directory in the current directory:

```bash
{{ ydb-cli }} --profile quickstart tools dump
```

To a specified directory:

```bash
{{ ydb-cli }} --profile quickstart tools dump -o ~/backup_quickstart
```

### Dumping the table structure in a specified database directory and its subdirectories

```bash
{{ ydb-cli }} --profile quickstart tools dump -p dir1 --scheme-only
```
