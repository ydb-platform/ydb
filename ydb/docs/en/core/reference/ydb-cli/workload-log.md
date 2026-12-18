# Log workload

The `workload log` commands create a table for log records, generate test data, and measure write, delete, and read performance. They do not read server logs.

The `-p`, `--path` option specifies the **table** path relative to the database root. It defaults to `log_writer_test`. If you change the path when creating the table, use the same path in subsequent commands.

## Creating the table {#init}

The command creates an empty table with the primary key `(timestamp, log_id)`. If the table already exists, the command fails unless you specify `--clear`.

```bash
{{ ydb-cli }} workload log init [options...]
```

| Option | Description | Default |
|---|---|---|
| `--store` | Table type: row-oriented (`row`) or column-oriented (`column`). | `row` |
| `--min-partitions` | Minimum number of partitions. | 40 |
| `--max-partitions` | Maximum number of partitions. The CLI uses at least the value of `--min-partitions`. | 1000 |
| `--partition-size` | Partition size threshold for automatic splitting, in MiB. | 2000 |
| `--auto-partition` | Enable (`1`) or disable (`0`) automatic partitioning by load. | 1 |
| `--ttl` | Record lifetime in minutes based on the `timestamp` column. | 0 |
| `--clear` | [Remove the specified object and its data](#cleanup) before creating the table. | Off |
| `--dry-run` | Print the table creation statement and, with `--clear`, the path to remove. Do not modify the database. | Off |

### Additional columns {#columns}

Use the same column options when creating the table, generating data, and running write and delete workloads.

| Option | Description | Default |
|---|---|---|
| `--int-cols` | Number of additional `Uint64` columns. | 0 |
| `--str-cols` | Number of additional `Utf8` columns after the integer columns. | 0 |
| `--key-cols` | Number of leading additional columns to append to the primary key. | 0 |

## Loading data {#load-generator}

The `import generator` command generates records and loads them into the [existing table](#init). Specify the import options **before** `generator` and the [generation options](#generation) and `--path` **after** it.

```bash
{{ ydb-cli }} workload log import [import options...] generator [generation options...]
```

{% note warning %}

With `--file-output-path`, the CLI deletes the specified directory and its contents, then recreates it. Specify a new path. The `--dry-run` option on `generator` does not prevent file writes and is not an import preview.

{% endnote %}

{% include [load_options](./_includes/workload/load_options.md) %}

### Data generation options {#generation}

The `import generator`, `run insert`, `run upsert`, `run bulk-upsert`, and `run delete` commands accept the [column options](#columns) and the following options:

| Option | Description | Default |
|---|---|---|
| `--rows` | Total rows for an import, or rows per request for a workload. | 1 |
| `--len` | Maximum length of a random word in characters. | 8 |
| `--null-percent` | Probability of omitting an optional field value, as a percentage. | 10 |
| `--timestamp_subtract` | Seconds to subtract from the current time when generating a timestamp. | 0 |
| `--timestamp_deviation` | Standard deviation of the random time offset, in minutes. | 0 |
| `--date-from`, `--date-to` | Bounds for generating `timestamp` values uniformly, in seconds since the Unix epoch. | Not set |

The generator uses the current time by default. For a uniform distribution, specify both bounds. The lower bound is inclusive. The upper bound is exclusive and must be greater than the lower bound. Do not combine the interval with `--timestamp_deviation`.

The `init` command also accepts `--len` and `--null-percent`, but it does not generate rows. Specify these options when generating data.

## Running a workload {#run}

The `run` commands print statistics for each time window and a summary for the whole test. They accept the [common workload options](commands/workload/index.md#global_workload_options) except for `--rate`. All modes except `select` also accept the [generation options](#generation).

The `--executer` option selects how to run YQL queries: `generic` (Query Service, the default) or `data` (Table Service). For YQL queries, `--client-timeout` defaults to 1000 ms. The `--operation-timeout` and `--cancel-after` options only apply to `data` and both default to 800 ms.

### Bulk writes {#run-bulk-upsert}

The command sends generated rows using `BulkUpsert` without executing YQL. The `--executer` option has no effect on this operation.

```bash
{{ ydb-cli }} workload log run bulk-upsert [options...]
```

### Inserting rows {#run-insert}

The command runs `INSERT` queries. If a key already exists, the query fails.

```bash
{{ ydb-cli }} workload log run insert [options...]
```

### Inserting or updating rows {#run-upsert}

The command runs `UPSERT` queries to insert new rows or update existing rows by primary key.

```bash
{{ ydb-cli }} workload log run upsert [options...]
```

### Deleting rows {#run-delete}

The command builds `DELETE` queries using generated column values without first selecting rows from the table. Check the counts of successful operations (`Txs`) and errors (`Errors`) in the final statistics. Exit code `0` does not guarantee that the queries succeeded.

```bash
{{ ydb-cli }} workload log run delete [options...]
```

### Reading data {#run-select}

The command runs a built-in set of `SELECT` queries in random order. The queries include counting records and grouping them by service and log level.

```bash
{{ ydb-cli }} workload log run select [options...]
```

## Dropping the table {#cleanup}

The command deletes the table and its data, then removes empty parent directories. If you specify a directory path, the CLI removes it recursively. To preview the path without deleting anything, specify `--dry-run`.

```bash
{{ ydb-cli }} workload log clean [--path <path>] [--dry-run]
```

## Example {#example}

Create the `sample_logs` table in the empty test database `/Root/test` and [list the root directory](commands/scheme-ls.md):

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test workload log init --path sample_logs --min-partitions 2
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme ls -1
```

```text
Init tables ...
Init tables ...Ok
.sys
sample_logs
```

Drop the table you created. Only the `.sys` system directory remains:

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test workload log clean --path sample_logs
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test scheme ls -1
```

```text
Remove path sample_logs...
Remove path sample_logs...Ok
.sys
```
