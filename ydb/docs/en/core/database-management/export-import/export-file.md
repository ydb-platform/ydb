# Exporting query results to a file

To save table data on the machine running the {{ ydb-short-name }} CLI, run a `SELECT` query, specify the output format with `--format`, and redirect standard output to a file. The query determines which rows and columns the file contains.

For example, given an `orders` table with an `order_id` column of type `Uint64` and a `quantity` column of type `Int64`, the following command writes those two columns to `orders.parquet` in the current directory:

```bash
{{ ydb-cli }} sql -s 'SELECT order_id, quantity FROM orders' --format parquet > orders.parquet
```

For a text file, use `--format csv` or `--format tsv` and the corresponding file extension. For the full list of formats, see the [`sql` command reference](../../reference/ydb-cli/sql.md#options).

To load data from a file into {{ ydb-short-name }}, see [Importing data from a file to an existing table](import-file.md).
