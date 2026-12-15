# Query execution

You can use the `{{ ydb-cli }} sql` subcommand to execute an SQL query. The query can be of any type (DDL, DML, etc.) and can consist of several subqueries. The `{{ ydb-cli }} sql` subcommand establishes a streaming connection and retrieves data through it. With in-stream query execution, no limit is imposed on the amount of data read. Data can also be written using this command, which is more efficient when executing repeated queries with data passed through parameters.

General format of the command:


```bash
{{ ydb-cli }} [global options...] sql [options...]
```


* `global options`: [Global parameters](commands/global-options.md).
* `options`: [Subcommand parameters](#options).

View the description of the query execution command:


```bash
{{ ydb-cli }} sql --help
```


## Parameters of the subcommand {#options}

#|
|| Name | Description ||
|| `-h`, `--help` | Print general usage help. ||
|| `-hh` | Print complete usage help, including specific commands not shown with `--help`. ||
|| `-s`, `--script` | Script (query) text to execute. ||
|| `-f`, `--file` | Path to a file with query text to execute. Path `-` means reading query text from `stdin` which disables passing parameters via `stdin`. ||
|| `--stats` | Statistics mode.<br/>Available options:<br/><ul><li>`none` (default): Do not collect statistics.</li><li>`basic`: Collect aggregated statistics for updates and deletes per table.</li><li>`full`: Include execution statistics and plan in addition to `basic`.</li><li>`profile`: Collect detailed execution statistics, including statistics for individual tasks and channels.</li></ul> ||
|| `--explain` | Execute an explain request for the query. Displays the query's logical plan. The query is not actually executed and does not affect database data. ||
|| `--explain-ast` | Same as `--explain`, but in addition to the query's logical plan, an [abstract syntax tree (AST)](https://en.wikipedia.org/wiki/Abstract_syntax_tree) is printed. The AST section contains a representation in the internal [miniKQL](../../concepts/glossary.md#minikql) language. ||
|| `--explain-analyze` | Execute the query in `EXPLAIN ANALYZE` mode. Displays the query execution plan. Query results are ignored.<br/>**Important note: The query is actually executed, so any changes will be applied to the database**. ||
|| `--format` | Output format.<br/>Available options:

{% include notitle [format](./_includes/result_format_common.md) %}

{% include notitle [format](./_includes/result_format_csv_tsv.md) %}

||
|#

### Working with parameterized queries {#parameterized-query}

For a detailed description with examples on how to use parameterized queries, see [{#T}](parameterized-query-execution.md).

## Running a DDL script from a file {#schema-scripts}

A file containing DDL statements can fail before script execution starts. In {{ ydb-short-name }} 26.3.1.31 with YDB CLI 2.33.0, `{{ ydb-cli }} sql -f` with default settings rejects the entire file with a `Table name conflict` error if it contains a `CREATE TABLE` statement for an existing table with a different schema. Statements before and after the conflict do not create any tables. The existing table keeps its schema and data.

Before rerunning the script, inspect affected tables with [`scheme describe`](commands/scheme-describe.md). Remove the creation statement for any table you need to preserve. To create the required tables, use [`CREATE TABLE IF NOT EXISTS`](../../yql/reference/syntax/create_table/index.md). If a name is already in use, verify the existing table's schema. `IF NOT EXISTS` skips creation without changing the schema.

## Examples {#examples}

{% include [ydb-cli-profile](../../_includes/ydb-cli-profile.md) %}

Running DDL and DML together in a single query is not supported.


```bash
# Creating a table
{{ ydb-cli }} -p quickstart sql -s '
  CREATE TABLE series (
    series_id Uint64,
    title Utf8,
    series_info Utf8,
    release_date Date,
    PRIMARY KEY (series_id)
  );
'

# Populating with data and retrieving a sample
{{ ydb-cli }} -p quickstart sql -s '
    UPSERT INTO series (series_id, title, series_info, release_date) 
    VALUES (1, "Title1", "Info1", Cast("2023-04-20" as Date));
    SELECT * FROM series;
'

# Adding an index
{{ ydb-cli }} -p quickstart sql -s '
    ALTER TABLE series 
    ADD INDEX title_idx GLOBAL ON (title);
'
```


Command output:


```text
┌──────────────┬───────────┬─────────────┬──────────┐
| release_date | series_id | series_info | title    |
├──────────────┼───────────┼─────────────┼──────────┤
| "2023-04-20" | 1         | "Info1"     | "Title1" |
└──────────────┴───────────┴─────────────┴──────────┘
```


To run a query from a file (for example, script1.yql) with JSON output


```bash
{{ ydb-cli }} -p quickstart sql -f script1.yql --format json-unicode
```


Command output:


```text
{"release_date":"2023-04-20","series_id":1,"series_info":"Info1","title":"Title1"}
```


Examples of passing parameters to scripts are given in the [article on passing parameters to query execution commands](parameterized-query-execution.md).
