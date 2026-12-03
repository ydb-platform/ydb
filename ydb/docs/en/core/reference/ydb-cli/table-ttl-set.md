# Setting TTL parameters

Use the `table ttl set` subcommand to set [TTL](../../concepts/ttl.md) for the specified table.

General format of the command:

```bash
{{ ydb-cli }} [global options...] table ttl set [options...] <table path>
```

* `global options`: [Global parameters](commands/global-options.md).
* `options`: [Parameters of the subcommand](#options).
* `table path`: The table path.

View a description of the TTL set command:

```bash
{{ ydb-cli }} table ttl set --help
```

## Parameters of the subcommand {#options}

| Name             | Description                                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
|------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `--column`       | Name of the column used to calculate when rows expire. See [supported TTL column types](../../concepts/ttl.md#restrictions). |
| `--expire-after` | Additional time before deleting that must elapse after the lifetime of the row has expired. Specified in seconds.<br/>The default value is `0`.                                                                                                                                                                                                                                                                                                                                  |
| `--unit`         | Unit for a numeric TTL column storing time since the [Unix epoch](https://en.wikipedia.org/wiki/Unix_time). Required for numeric types. Omit for date and time types.<br/>Possible values:<ul><li>`seconds (s, sec)`: Seconds.</li><li>`milliseconds (ms, msec)`: Milliseconds.</li><li>`microseconds (us, usec)`: Microseconds.</li><li>`nanoseconds (ns, nsec)`: Nanoseconds.</li></ul> |
| `--run-interval` | The interval for running the operation to delete rows with expired TTL. Specified in seconds. The minimum allowed interval is 15 minutes (900 seconds). The default value (`3600`) is a good starting point for working with a TTL-enabled table.<br/><br/>When choosing `--run-interval`, balance the delay before expired data is physically removed against the extra load on the cluster. Too small an interval triggers deletion background tasks frequently and can noticeably increase CPU and I/O load, especially with large data volumes. Too large an interval, conversely, delays physical deletion of rows: expired data occupies disk space longer and may continue to participate in scans.<br/><br/>Regardless of the `--run-interval` value, queries to the table may return rows with expired TTL.                                                                                                                                                                                                                                                     |

## Examples {examples}

{% include [ydb-cli-profile](../../_includes/ydb-cli-profile.md) %}

Set TTL for the `series` table

```bash
{{ ydb-cli }} -p quickstart table ttl set \
  --column createtime \
  --expire-after 3600 \
  --run-interval 1200 \
  series
```
