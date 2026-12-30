# Export to S3-compatible storage

The `export s3` command starts a server-side process of exporting data and schema object information to an S3-compatible storage in the format described in the article [File structure](../file-structure.md):


```bash
{{ ydb-cli }} [connection options] export s3 [options]
```


{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

{% note warning %}

{% include [export-supported-object-types-s3.md](export-supported-object-types-s3.md) %}

{% endnote %}

{% note info %}

As an alternative, you can export individual tables to an S3-compatible data storage using [external data sources](../../../../concepts/datamodel/external_data_source.md). For more details, see the article [{#T}](../../../../concepts/query_execution/federated_query/s3/write_data.md#export-to-s3).

{% endnote %}

## Command line parameters {#pars}

`[options]` — command parameters:

### S3 parameters {#s3-params}

The export to S3 command requires specifying [S3 connection parameters](../auth-s3.md). Since the export is performed asynchronously by the {{ ydb-short-name }} server, the specified endpoint must be accessible for establishing a connection from the server side.

`--destination-prefix PREFIX`: Key prefix in the S3 bucket.

### List of exported objects {#items}

{% include [export-root-include-exclude-params.md](export-root-include-exclude-params.md) %}

{% cut "Alternative method" %}

An alternative way to specify the list of objects is supported:

`--item STRING`: Description of the export object. The `--item` parameter can be specified multiple times if you need to export several objects. `STRING` is specified in the `<property>=<value>,...` format, with the following required properties:

- `source`, `src`, or `s` — path to the exported directory or table; `.` points to the root directory of the database. When specifying a directory, all non-system objects in it are exported, as well as all non-system subdirectories recursively.
- `destination`, `dst`, or `d` — path (key prefix) in S3 for placing the exported objects.

`--exclude STRING`: Pattern ( [PCRE](https://www.pcre.org/original/doc/html/pcrepattern.html)) to exclude paths from export. This parameter can be specified multiple times for different patterns.

{% include [export-alternative-syntax-warning.md](export-alternative-syntax-warning.md) %}

{% endcut %}

### Table data format {#file-format}

`--file-format FORMAT` selects the format of the [table data files](../file-structure.md#datafiles). The supported values are `csv` (default) and `parquet`. The `--format` parameter controls only the command output.

#### Apache Parquet {#parquet}

{% include [parquet-export-experimental-warning](../../../../_includes/parquet-export-experimental-warning.md) %}

To export table data in [Apache Parquet format](../file-structure.md#parquet), specify `--file-format parquet`. This option requires [{{ ydb-short-name }} CLI 2.36.0](../../../../changelog-cli.md#2-36-0) or later and {{ ydb-short-name }} server 26.3 or later. [Check that the `enable_export_in_parquet` flag is enabled](../../../configuration/feature_flags.md#check-availability) on the source cluster.

`--parquet-row-group-size ROWS` sets the maximum number of rows in a Parquet row group. This option is available only with `--file-format parquet` and accepts integers from `1` to `10000000` (default `10000`). The server starts a new group earlier if adding another row would exceed the size limit (32 MiB by default).

{{ ydb-short-name }} backup encryption is currently unavailable for Parquet. To encrypt the backup, use CSV.

### Additional parameters {#aux}

| Parameter | Description |
| --- | --- |
| `--description STRING` | Text description of the operation, saved in the operation history. |
| `--retries NUM` | Number of retry attempts for export that the server will make.<br/>Default value: `10`. |
| `--compression STRING` | Compress exported data.<br/>With the default compression level for the [Zstandard](https://en.wikipedia.org/wiki/Zstd) algorithm, data can be compressed by 5-10 times. Data compression uses CPU resources and may affect the speed of other database operations.<br/>Allowed values:<br/><ul><li>`zstd` — compression using the Zstandard algorithm with the default compression level (`3`);</li><li>`zstd-N` — compression using the Zstandard algorithm, `N` — compression level (`1` — `22`).</li></ul> |
| `--encryption-algorithm ALGORITHM` | Encrypt exported data using the specified algorithm. Supported values: `AES-128-GCM`, `AES-256-GCM`, `ChaCha20-Poly1305`. |
| `--encryption-key-file PATH` | Path to the file containing the encryption key (only for encrypted exports). This file is binary and must contain the exact number of bytes corresponding to the key length in the selected encryption algorithm (16 bytes for `AES-128-GCM`, 32 bytes for `AES-256-GCM` and `ChaCha20-Poly1305`). The key can also be passed via the `YDB_ENCRYPTION_KEY` environment variable, in hexadecimal string representation. |
| `--format STRING` | Output format.<br/>Allowed values:<br/><ul><li>`pretty` — human-readable format (default);</li><li>`proto-json-base64` — [Protocol Buffers](https://en.wikipedia.org/wiki/Protocol_Buffers) in [JSON](https://en.wikipedia.org/wiki/JSON) format, binary strings encoded in [Base64](https://en.wikipedia.org/wiki/Base64).</li></ul> |

## Running the export {#exec}

{% include [server-export-workflow.md](server-export-workflow.md) %}

### Launch result {#result}

Upon successful execution, the `export s3` command outputs summary information about the queued export operation to S3, in the format specified by the `--format` option. The actual export is performed asynchronously by the server. The summary information includes the operation ID, which can be used later to check the status and perform actions on the operation:

{% include [export-operation-result-pretty-intro.md](export-operation-result-pretty-intro.md) %}


```text
┌───────────────────────────────────────────┬───────┬─────...
| id                                        | ready | stat...
├───────────────────────────────────────────┼───────┼─────...
| ydb://export/6?id=281474976788395&kind=s3 | true  | SUCC...
├╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴...
| StorageClass: NOT_SET
| Items:
...
```


{% include [export-operation-result-json-intro.md](export-operation-result-json-intro.md) %}


```json
{"id":"ydb://export/6?id=281474976788395&kind=s3","ready":true, ... }
```


### Export status {#status}

{% include [export-operation-status-intro.md](export-operation-status-intro.md) %}


```bash
{{ ydb-cli }} -p quickstart operation get "ydb://export/6?id=281474976788395&kind=s3"
```


{% include [export-operation-status-after-get.md](export-operation-status-after-get.md) %}

### Completing the export operation {#forget}

{% include [export-operation-forget-intro.md](export-operation-forget-intro.md) %}


```bash
{{ ydb-cli }} -p quickstart operation forget "ydb://export/6?id=281474976788395&kind=s3"
```


### List of export operations {#list}

To get the list of export operations, use the `operation list export/s3` command:


```bash
{{ ydb-cli }} -p quickstart operation list export/s3
```


{% include [export-operation-list-tail.md](export-operation-list-tail.md) %}

## Examples {#examples}

To initialize asynchronous replication, follow the [step-by-step guide to initial synchronization using backup and restore](../../../../devops/async-replication-initial-sync.md). In this scenario, changefeeds must be ready before the export starts.

{% include [ydb-cli-profile.md](../../../../_includes/ydb-cli-profile.md) %}

### Exporting a database {#example-full-db}

Export all non-system database objects to the `export1` directory in the `mybucket` bucket using S3 authentication parameters from environment variables or the `~/.aws/credentials` file:


```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --destination-prefix export1
```


### Exporting multiple directories {#example-specific-dirs}

Export objects from the `dir1` and `dir2` directories of the database to the `export1` directory in the `mybucket` bucket, using explicitly specified S3 authentication parameters:


```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --destination-prefix export1 --include dir1 --include dir2
```


Or using an alternative method:


```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --item src=dir1,dst=export1/dir1 --item src=dir2,dst=export1/dir2
```


### Exporting a table in Parquet format {#example-parquet}

Export the `series` table to the `export1/series` prefix in the `mybucket` bucket. This example uses [Parquet](#parquet) with Zstandard compression and up to 50,000 rows per group.

```bash
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --item src=series,dst=export1/series \
  --file-format parquet --parquet-row-group-size 50000 --compression zstd
```

Once the [export completes](#status), you can [restore the table with `import s3`](../import-s3.md#example-parquet).

### Export with encryption {#example-encryption}

Export the entire database with encryption:

- Using the `AES-128-GCM` encryption algorithm
- With generation of a random key by the `openssl` utility into the `~/my_secret_key` file
- With reading the generated key from the `~/my_secret_key` file
- To the path prefix `export1` in the S3 bucket `mybucket`
- Using S3 authentication parameters from environment variables or the `~/.aws/credentials` file


```bash
openssl rand -out ~/my_secret_key 16
{{ ydb-cli }} -p quickstart export s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket --destination-prefix export1 \
  --encryption-algorithm AES-128-GCM --encryption-key-file ~/my_secret_key
```


Exporting the `dir1` directory of the database with encryption:

- Using the `AES-256-GCM` encryption algorithm
- By generating a random key with the `openssl` utility into the `YDB_ENCRYPTION_KEY` environment variable
- By reading the generated key from the `YDB_ENCRYPTION_KEY` environment variable
- Into the path prefix `export1` in the S3 bucket `mybucket`
- Using S3 authentication parameters from environment variables or the `~/.aws/credentials` file


```bash
export YDB_ENCRYPTION_KEY=$(openssl rand -hex 32)
{{ ydb-cli }} -p quickstart export s3 \
  --root-path dir1 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket --destination-prefix export1 \
  --encryption-algorithm AES-256-GCM
```


### Getting operation IDs {#example-list-oneline}

To get a list of export operation IDs in a format convenient for processing in bash scripts, you can use the [jq](https://stedolan.github.io/jq/download/) utility:


```bash
{{ ydb-cli }} -p quickstart operation list export/s3 --format proto-json-base64 | jq -r ".operations[].id"
```


You will get output where each new line contains an operation ID, for example:


```text
ydb://export/6?id=281474976789577&kind=s3
ydb://export/6?id=281474976789526&kind=s3
ydb://export/6?id=281474976788779&kind=s3
```


Using these IDs, you can, for example, run a loop to terminate all current operations:


```bash
{{ ydb-cli }} -p quickstart operation list export/s3 --format proto-json-base64 | jq -r ".operations[].id" | while read line; do {{ ydb-cli }} -p quickstart operation forget $line;done
```
