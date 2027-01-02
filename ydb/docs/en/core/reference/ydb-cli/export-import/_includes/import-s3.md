# Importing from S3-compatible storage

The `import s3` command starts a server-side process of importing data and schema object information from an S3-compatible storage in the format described in the article [File structure](../file-structure.md):


```bash
{{ ydb-cli }} [connection options] import s3 [options]
```


{% note info %}

Importing tables from an S3-compatible storage in other formats is possible using [external tables](../../../../concepts/query_execution/federated_query/s3/external_table.md); for more details, see the article [{#T}](../../../../concepts/query_execution/federated_query/import_and_export.md#import).

{% endnote %}

{% include [conn_options_ref.md](../../commands/_includes/conn_options_ref.md) %}

The `import s3` command creates each table from scratch, so the destination path for each table must be available. When directory import is enabled on the server (`EnableDirectoryImport`), the command creates missing directories, including empty ones. If the destination directory already exists, the command reuses it and preserves its current owner, permissions, and user attributes.

If you need to load additional data into existing tables from S3, you can copy the S3 contents to a file system (for example, using [S3cmd](https://s3tools.org/s3cmd)) and use the [`tools restore` command](../tools-restore.md).

## Command line parameters {#pars}

`[options]` — command parameters:

### S3 parameters {#s3-params}

The S3 import command requires specifying [S3 connection parameters](../auth-s3.md). Since the import is performed asynchronously by the {{ ydb-short-name }} server, the specified endpoint must be accessible for establishing a connection from the server side.

`--source-prefix PREFIX`: Import prefix in the S3 bucket.

### Imported database schema objects {#objects}

{% include [import-objects-params.md](./import-objects-params.md) %}

{% cut "Alternative method" %}

{% include [import-alternative-syntax.md](./import-alternative-syntax.md) %}

- Use `source`, `src`, or `s` to specify the S3 key prefix of the directory or table to import.
- Use `destination`, `dst`, or `d` to specify the destination path in the database.

On Linux and macOS, adding `--item src=app,dst=/Root/shop` to the `import s3` command imports the contents of the `app` prefix into `/Root/shop`. The table `app/orders` is created at `/Root/shop/orders`. This table path must be available.

On Linux and macOS, `--item src=/,dst=/Root/shop` selects the entire bucket. Directory metadata stored at the bucket root applies to `/Root/shop`.

On Windows, `--item` selects only the specified object. Selecting a directory imports the directory alone. To restore a directory and its contents from a backup with a schema mapping, use `--source-prefix` with the backup prefix and `--include` with the directory path in the source database.

{% include [import-alternative-syntax-warning.md](./import-alternative-syntax-warning.md) %}

{% endcut %}

### Additional parameters {#aux}

| Parameter | Description |
| --- | --- |
| `--description STRING` | Text description of the operation, saved in the operation history. |
| `--retries NUM` | Number of retry attempts the server will make.<br/>Default value: `10`. |
| `--skip-checksum-validation` | Skip validation of {% if feature_flags.enable_backup_table_checksum == true %}[table checksums](../file-structure.md#backup-table-checksums) and {% endif %}[file checksums](../file-structure.md#file-checksums) for individual objects. When importing from a common prefix, YDB verifies the checksums of [`SchemaMapping/mapping.json`](../file-structure.md#schema-mapping) and `SchemaMapping/metadata.json` if the root `metadata.json` contains `"checksum": "sha256"`. |
| `--encryption-key-file PATH` | Path to the file containing the encryption key (only for encrypted exports). This file is binary and must contain the exact number of bytes corresponding to the key length in the selected encryption algorithm (16 bytes for `AES-128-GCM`, 32 bytes for `AES-256-GCM` and `ChaCha20-Poly1305`). The key can also be passed via the `YDB_ENCRYPTION_KEY` environment variable, in hexadecimal string representation. |
| `--list` | List objects in an existing export. |
| `--format STRING` | Output format.<br/>Allowed values:<br/><ul><li>`pretty` — human-readable format (default);</li><li>`proto-json-base64` — [Protocol Buffers](https://en.wikipedia.org/wiki/Protocol_Buffers) in [JSON](https://en.wikipedia.org/wiki/JSON) format, binary strings encoded in [Base64](https://en.wikipedia.org/wiki/Base64).</li></ul> |

Without a schema mapping, `--list` shows objects below the specified prefix. To see the empty directory `backup/archive`, use `--source-prefix backup --list`. Listing `backup/archive` returns an empty list. To restore the directory itself, use `--item src=backup/archive,dst=/Root/restored`.

## Running the import {#exec}

{% include [server-import-workflow.md](server-import-workflow.md) %}

### Launch result {#result}

Upon successful execution, the `import s3` command outputs summary information about the queued S3 import operation, in the format specified by the `--format` option. The actual import is performed asynchronously by the server. The summary information includes the operation ID, which can be used later to check the status and perform actions on the operation:

{% include [import-operation-result-pretty-intro.md](import-operation-result-pretty-intro.md) %}


```text
┌───────────────────────────────────────────┬───────┬─────...
| id                                        | ready | stat...
├───────────────────────────────────────────┼───────┼─────...
| ydb://import/8?id=281474976788395&kind=s3 | true  | SUCC...
├╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴╴┴╴╴╴╴╴╴╴┴╴╴╴╴╴...
| Items:
...
```


{% include [import-operation-result-json-intro.md](import-operation-result-json-intro.md) %}


```json
{"id":"ydb://import/8?id=281474976788395&kind=s3","ready":true, ... }
```


### Import status {#status}

{% include [import-operation-status-intro.md](import-operation-status-intro.md) %}


```bash
{{ ydb-cli }} -p quickstart operation get "ydb://import/8?id=281474976788395&kind=s3"
```


{% include [import-operation-status-after-get.md](import-operation-status-after-get.md) %}

### Completing an import operation {#forget}

{% include [import-operation-forget-intro.md](import-operation-forget-intro.md) %}


```bash
{{ ydb-cli }} -p quickstart operation forget "ydb://import/8?id=281474976788395&kind=s3"
```


### List of import operations {#list}

To get a list of import operations, use the `operation list import/s3` command:


```bash
{{ ydb-cli }} -p quickstart operation list import/s3
```


{% include [import-operation-list-tail.md](import-operation-list-tail.md) %}

## Examples {#examples}

To restore the initial data before starting asynchronous replication, follow the [step-by-step guide to initial synchronization using backup and restore](../../../../devops/async-replication-initial-sync.md). Start replication after all target tables have been imported successfully.

{% include [ydb-cli-profile.md](../../../../_includes/ydb-cli-profile.md) %}

### Importing to the database root {#example-full-db}

Importing the contents of the `export1` directory in the `mybucket` bucket to the database root using S3 authentication parameters from environment variables or the `~/.aws/credentials` file:


```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --source-prefix export1
```


### Importing multiple directories {#example-specific-dirs}

Importing objects from the `dir1` and `dir2` directories of the export located in the `export1` directory in the `mybucket` bucket, into the identically named database directories using explicitly specified S3 authentication parameters:


```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --source-prefix export1
  --include dir1 --include dir2
```


### Listing objects in an existing encrypted export {#example-list}

Listing the paths of all objects in an existing encrypted export located in the `export1` directory in the `mybucket` bucket, using the secret key from the `~/my_secret_key` file.


```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --source-prefix export1
  --encryption-key-file ~/my_secret_key
  --list
```


### Importing an encrypted export {#example-encryption}

Importing a single table that was exported at path `dir/my_table`, to path `dir1/dir/my_table` from an encrypted export located at prefix `export1` in bucket `mybucket`, using the secret key from file `~/my_secret_key`.


```bash
{{ ydb-cli }} -p quickstart import s3 \
  --s3-endpoint storage.yandexcloud.net --bucket mybucket \
  --access-key <access-key> --secret-key <secret-key> \
  --source-prefix export1 --destination-path dir1 \
  --include dir/my_table \
  --encryption-key-file ~/my_secret_key
```


### Getting operation IDs {#example-list-oneline}

To get a list of import operation IDs in a format convenient for processing in bash scripts, you can use the [jq](https://stedolan.github.io/jq/download/) utility:


```bash
{{ ydb-cli }} -p quickstart operation list import/s3 --format proto-json-base64 | jq -r ".operations[].id"
```


You will get output where each new line contains an operation ID, for example:


```text
ydb://import/8?id=281474976789577&kind=s3
ydb://import/8?id=281474976789526&kind=s3
ydb://import/8?id=281474976788779&kind=s3
```


Using these IDs, you can, for example, run a loop to terminate all current operations:


```bash
{{ ydb-cli }} -p quickstart operation list import/s3 --format proto-json-base64 | jq -r ".operations[].id" | while read line; do {{ ydb-cli }} -p quickstart operation forget $line;done
```
