# Getting a list of background operations

Using the `ydb operation list` subcommand, you can get a list of background operations of the specified type.

General command format:

```bash
{{ ydb-cli }} [global options...] operation list [options...] <kind>
```

* `global options`: [Global parameters](commands/global-options.md).
* `options`: [Parameters of the subcommand](#options).
* `kind`: The type of operation. Possible values:
  * `analyze`: The [ANALYZE](../../yql/reference/syntax/analyze.md) statistics collection operations.
  * `buildindex`: The build index operations.
  * `compaction`: The table [compaction](../../concepts/glossary.md#compaction) operations.
  * `export/s3`: The [export operations to S3](../../database-management/export-import/export-s3.md).
  * `export/nfs`: The [export operations to NFS](../../database-management/export-import/export-nfs.md).
  * `import/s3`: The [import operations from S3](../../database-management/export-import/import-s3.md).
  * `import/nfs`: The [import operations from NFS](../../database-management/export-import/import-nfs.md).
  * `scriptexec`: The script execution operations.
  * `fullbackup`: The [full backup](../../concepts/backup.md#full-backup) operations.
  * `incbackup`: The [incremental backup](../../concepts/backup.md#incremental-backup) operations.
  * `restore`: The [backup collection](../../concepts/datamodel/backup-collection.md) restore operations.
  * `setnotnull`: The operations to set the `NOT NULL` constraint.

View the description of the command for getting a list of background operations:

```bash
{{ ydb-cli }} operation list --help
```

## Subcommand parameters {#options}

Name | Default value | Description
---|---|---
`-s`, `--page-size` | `10` (it is set on the server side and may vary depending on the kind of operation) | Number of operations on one page. If the list of operations contains more strings than specified in the `--page-size` parameter, the result will be split into several pages. To get the next page, specify the `--page-token` parameter.
`-t`, `--page-token` | `0` | Page token.
`--format` | `pretty` | Acceptable values:<ul><li>`pretty`: A human-readable format.</li><li>`proto-json-base64`: Protobuf result in [JSON](https://en.wikipedia.org/wiki/JSON) format, binary strings are encoded in [Base64](https://en.wikipedia.org/wiki/Base64).</li></ul>

## Examples {#examples}

{% include [ydb-cli-profile](../../_includes/ydb-cli-profile.md) %}

Get a list of background index building operations for the `series` table:

```bash
{{ ydb-cli }} -p quickstart operation list \
  buildindex
```

Result:

```text
┌───────────────────────────────────────┬───────┬─────────┬───────┬──────────┬─────────────────────┬─────────────┐
│ id                                    │ ready │ status  │ state │ progress │ table               │ index       │
├───────────────────────────────────────┼───────┼─────────┼───────┼──────────┼─────────────────────┼─────────────┤
│ ydb://buildindex/7?id=281489389055514 │ true  │ SUCCESS │ Done  │ 100.00%  │ /my-database/series │ release_idx │
├╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴╴╴╴╴┤
│ Create time: 2023-04-20T11:04:29Z                                                                              │
│ End time: 2023-04-20T11:04:29Z                                                                                 │
├───────────────────────────────────────┬───────┬─────────┬───────┬──────────┬─────────────────────┬─────────────┤
│ ydb://buildindex/7?id=281489389055513 │ true  │ SUCCESS │ Done  │ 100.00%  │ /my-database/series │ title_idx   │
├╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴╴╴╴╴╴╴┤
│ Create time: 2023-04-20T10:58:29Z                                                                              │
│ End time: 2023-04-20T10:59:29Z                                                                                 │
└────────────────────────────────────────────────────────────────────────────────────────────────────────────────┘

Next page token: 0
```

By default, `buildindex` displays only the first 10 operations, sorted by `id` in descending order. New operations are typically assigned a larger identifier, but this is not guaranteed. If a new operation is assigned an `id` smaller than existing ones, it may appear on a different page.