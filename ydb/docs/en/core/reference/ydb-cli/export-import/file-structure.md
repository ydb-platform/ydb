# File structure of an export

The file structure outlined below is used to export data both to the file system and an S3-compatible object storage. When working with S3, the file path is added to the object key, and the key's prefix specifies the export directory. If a file is encrypted, additional `.enc` extension is added.

## Cluster {#cluster}

{% note info %}

A cluster can be exported only to the file system.

{% endnote %}

A cluster corresponds to a directory in the file structure, which contains:

- Directories describing [databases](#db) in the cluster, except:
  - Database schema objects
  - Database users and groups that are not administrators
- The `permissions.pb` file, which describes the cluster root ACL and its owner in [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `create_user.sql` file, which describes the cluster users in YQL format
- The `create_group.sql` file, which describes the cluster groups in YQL format
- The `alter_group.sql` file, which describes user membership in the cluster groups in YQL format

## Database {#db}

{% note info %}

You can export only database schema objects to an S3-compatible object storage.

{% endnote %}

A database corresponds to a directory in the file structure, which contains:

- Directories describing the database schema objects, for example, [tables](#tables)
- The `database.pb` file, which describes the database settings in [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `permissions.pb` file, which describes the cluster root ACL and its owner in [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `create_user.sql` file, which describes the cluster users in YQL format
- The `create_group.sql` file, which describes the cluster groups in YQL format
- The `alter_group.sql` file, which describes user membership in the cluster groups in YQL format

## Schema mapping {#schema-mapping}

When exporting data to S3-compatible object storage with a common prefix, a `SchemaMapping/mapping.json` file is generated. This file contains a list of schema objects in the export, mapped to the paths in the S3 storage.

For encrypted exports, this mapping serves two purposes: it anonymizes the original object names and stores additional metadata required for decryption.

The example of `SchemaMapping/mapping.json` file content:

```json
{
    "exportedObjects": {
        "dir/table1": {
            "exportPrefix": "dir/table1"
        },
        "table2": {
            "exportPrefix": "table2"
        }
    }
}
```

## Directories {#dir}

Each database directory has a corresponding directory in the file structure. Each of them includes a `permissions.pb` file, which describes the directory ACL and owner in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format. The directory hierarchy in the file structure mirrors the hierarchy in the database. If a database directory contains no items (neither tables nor subdirectories), directory in the file structure includes an empty file named `empty_dir`.

## Tables {#tables}

For each table in the database, there's a same-name directory in the file structure's directory hierarchy that includes:

- The `scheme.pb` file describing the table structure and parameters in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- The `permissions.pb` file describes the table ACL and owner in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
- One or more `data_XX.csv` files with the table data in `csv` format, where `XX` is the file's sequence number. The export starts with the `data_00.csv` file, with a next file created whenever the current file exceeds 100 MB
- The `table_checksum.json` file when server-side export includes a [backup table checksum](#backup-table-checksums)
- Directories describing the [changefeeds](https://ydb.tech/docs/en/concepts/cdc). Directory names match the names of the changefeeds. Each directory contains the following files:
  - The `changefeed_description.pb` file describing the changefeed in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format
  - The `topic_description.pb` file describing the underlying topic in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format

## Topics {#topics}

For each topic in the database, there's a same-name directory in the file structure's directory hierarchy that includes the `create_topic.pb` file. This file provides information about the topic parameters, partitioning settings, and consumers in the [text protobuf](https://developers.google.com/protocol-buffers/docs/reference/cpp/google.protobuf.text_format) format.

## Files with data {#datafiles}

The format of data files is `.csv`, where each row corresponds to a record in the table (except the row with column headings). The urlencoded format is used for rows. For example, the file row for the table with the uint64 and utf8 columns that includes the number 1 and the Russian string "Привет" (translates to English as "Hi"), would look like this:

```text
1,"%D0%9F%D1%80%D0%B8%D0%B2%D0%B5%D1%82"
```

## Checksums {#checksums}

### File checksums {#file-checksums}

With `enable_checksums_export` enabled, server-side exports to S3 or the filesystem write file checksums to accompanying `.sha256` files. The flag is enabled by default.

{{ ydb-short-name }} calculates file checksums before compression and encryption. To verify a file manually, decrypt it if needed, then decompress it if needed. The following example verifies a table's `scheme.pb` with `sha256sum`.

```sh
$ sha256sum -c scheme.pb.sha256
scheme.pb: OK
```

### Backup table checksums {#backup-table-checksums}

Table checksums help detect differences between the data exported to S3 or the filesystem and the data restored during import.

{% include [backup-table-checksum-experimental-warning](../../../_includes/backup-table-checksum-experimental-warning.md) %}

Check the `enable_backup_table_checksum` value in the [final configuration](../../configuration/feature_flags.md#check-availability) of the source and destination clusters.

When the [`enable_backup_table_checksum`](../../configuration/feature_flags.md#functional-flags) flag is enabled on the source cluster, server-side export calculates one checksum per row table, including index tables exported with `--include-index-data true`. Each checksum includes the row count and a combined hash of the same column values as [`CHECKSUM TABLE`](../../../yql/reference/syntax/checksum-table.md), including `NULL` values. It is independent of row order and partitioning. A checksum calculation error fails the export.

The hash excludes columns whose names start with `_yql_` or `__ydb_`. The backup includes their values.

Server-side export writes the table metadata to `metadata.json` even when the flag is off. When export calculates a checksum for a main table or an index table, {{ ydb-short-name }} sets `"table_checksum_enabled": true` in that table's `metadata.json` and writes the checksum to `table_checksum.json`. For example, a server-side [`ydb export s3`](export-s3.md) export of `series` in CSV format with table checksums enabled and with compression and encryption disabled produces the following files, among others, in the table directory:

```text
series/
├── data_00.csv
├── metadata.json
├── scheme.pb
└── table_checksum.json
```

For encrypted exports, the files are named `metadata.json.enc` and `table_checksum.json.enc`. The checksum file contains the format version, hash algorithm, row count as a decimal string, and hash as a hexadecimal string.

```json
{"version":1,"algorithm":"CityHash64","count":"123","hash":"35AA8C37C0CAF564"}
```

Import validates the checksum of a restored row table if the [`enable_backup_table_checksum`](../../configuration/feature_flags.md#functional-flags) flag is enabled on the destination cluster, `skip_checksum_validation = false`, and the table's `metadata.json` contains `"table_checksum_enabled": true`. The same conditions apply to index backing tables whose data is restored from the backup. Import reads the checksum file, calculates the checksum as it writes the rows, and compares the two values when the table restore finishes. A mismatch or a missing, invalid, or unsupported advertised checksum fails the import. Restored tables and their data remain in the database, including the table with the checksum mismatch. To retry the import, use an unused destination path.

After the first table checksum error, {{ ydb-short-name }} stops starting restores for the remaining tables and requests cancellation of table restores still in progress. The operation also reports checksum mismatches found in other table restores that completed by the time cancellation began. Use [`ydb operation get`](../operation-get.md) to see the issues.

Use `--skip-checksum-validation` in the CLI or `skip_checksum_validation` in the API to skip validation of table checksums and file checksums for individual objects. When the root `metadata.json` advertises checksums, an import that uses a shared object mapping still validates that file and the metadata and mapping files in `SchemaMapping`. The option is off by default.

{{ ydb-short-name }} calculates table checksums as it reads rows during export and writes them during import. If the backup includes `table_checksum.json`, you can verify the restored data manually after import. Run [`CHECKSUM TABLE`](../../../yql/reference/syntax/checksum-table.md) with the algorithm recorded in that file and compare the result with the stored checksum. This SQL command requires the separate `enable_checksum_table` flag. For the result to reflect the restored data, the table must remain unchanged from the end of import until the query finishes.

## Examples {#example}

The examples below show [client-side dumps to the local file system](tools-dump.md). The cluster example uses `ydb admin cluster dump`, and the database example uses `ydb admin database dump`. The table and directory examples use `ydb tools dump`. These commands do not create the `metadata.json` and `table_checksum.json` files in the table directory shown in the [server-side export example](#backup-table-checksums).

### Cluster {#example-cluster}

For a cluster with databases `/Root/db1` and `/Root/db2`, `ydb admin cluster dump -o backup` writes the cluster metadata to the `backup` directory:

```text
backup
├─ Root
│  ├─ db1
│  │  ├─ alter_group.sql
│  │  ├─ create_group.sql
│  │  ├─ create_user.sql
│  │  ├─ permissions.pb
│  │  └─ database.pb
│  └─ db2
│    ├─ alter_group.sql
│    ├─ create_group.sql
│    ├─ create_user.sql
│    ├─ permissions.pb
│    └─ database.pb
├─ alter_group.sql
├─ create_group.sql
├─ create_user.sql
└─ permissions.pb
```

### Database {#example-db}

For a database with one small table named `episodes`, the output directory of `ydb admin database dump` contains the following files:

```text
├─ episodes
│    ├─ data_00.csv
│    ├─ scheme.pb
│    └─ permissions.pb
├─ alter_group.sql
├─ create_group.sql
├─ create_user.sql
├─ permissions.pb
└─ database.pb
```

### Tables {#example-table}

This dump uses the [row tables from the YQL tutorial](../../../dev/yql-tutorial/create_demo_tables.md). In this example, the `series` table also has a changefeed named `update_feed` with a consumer named `my_consumer`. The tree shows the files for these tables:

```text
├── episodes
│   ├── data_00.csv
│   ├── permissions.pb
│   └── scheme.pb
├── seasons
│   ├── data_00.csv
│   ├── permissions.pb
│   └── scheme.pb
└── series
    ├── data_00.csv
    ├── permissions.pb
    ├── scheme.pb
    └── update_feed
        ├── changefeed_description.pb
        └── topic_description.pb
```

Contents of the `series/scheme.pb` file:

```proto
columns {
  name: "series_id"
  type {
    optional_type {
      item {
        type_id: UINT64
      }
    }
  }
}
columns {
  name: "title"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
}
columns {
  name: "series_info"
  type {
    optional_type {
      item {
        type_id: UTF8
      }
    }
  }
}
columns {
  name: "release_date"
  type {
    optional_type {
      item {
        type_id: UINT64
      }
    }
  }
}
primary_key: "series_id"
storage_settings {
  store_external_blobs: DISABLED
}
column_families {
  name: "default"
  compression: COMPRESSION_NONE
}
```

Contents of the `series/update_feed/topic_description.pb` file:

```proto
retention_period {
  seconds: 86400
}
consumers {
  name: "my_consumer"
  read_from {
  }
  attributes {
    key: "_service_type"
    value: "data-streams"
  }
}
```

### Directories {#example-directory}

Suppose the `shows` directory contains only an empty subdirectory named `series`. Running `ydb tools dump -p shows` produces the following entries in the output directory:

```markdown
└── series
    ├── permissions.pb
    └── empty_dir
```

If you create a small `episodes` table in `shows/series` and dump `shows` again to a new directory, the output directory contains:

```markdown
└── series
    ├── permissions.pb
    └── episodes
        ├── data_00.csv
        ├── permissions.pb
        └── scheme.pb
```
