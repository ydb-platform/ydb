# Starting position in a topic

The `READ_FROM` parameter specifies where a [streaming query](../../concepts/streaming-query/streaming-query.md) starts reading from a [topic](../../concepts/datamodel/topic.md). By default, a new query starts reading from the end of the topic and processes only new messages.

{% note info %}

To use `READ_FROM`, the `enable_streaming_query_read_from` [feature flag](../../reference/configuration/feature_flags.md#check-availability) must be enabled.{% if feature_flags.enable_streaming_query_read_from == false %} The flag is disabled by default.{% endif %}

{% endnote %}

## Choosing a starting position {#read-from}

Specify `READ_FROM` in the `WITH` block of [CREATE STREAMING QUERY](../../yql/reference/syntax/create-streaming-query.md) or the `SET` block of [ALTER STREAMING QUERY](../../yql/reference/syntax/alter-streaming-query.md). The setting applies to all input topics of the query.

- `READ_FROM = EARLIEST` — start reading from the first available message in each topic partition.
- `READ_FROM = LATEST` — read only new messages written to the topic from the time the query starts.
- `READ_FROM = Timestamp("2026-04-14T15:14:47.295226Z")` — read messages written to the topic at or after the specified time.

You can specify the start time using an expression of type [`Timestamp`](../../yql/reference/types/primitive.md#datetime). The expression is evaluated once when you run `CREATE STREAMING QUERY` or `ALTER STREAMING QUERY`. It must not depend on query parameters or data from tables.

The starting position is determined by the time the message was written to the topic ([`__ydb_write_time`](../../concepts/query_execution/topics.md#system-metadata)). Fractions of a millisecond in `READ_FROM` are discarded. In the example above, reading starts at `2026-04-14T15:14:47.295Z`.

If messages from the specified period have already been deleted because their [retention period](../../concepts/datamodel/topic.md#retention-time) has expired, reading starts from the first available message.

## Examples {#examples}

### Reading from the first available message {#earliest}

The query reads all available messages from `input_topic` and writes them to `output_topic`. It then continues to process new messages as they arrive. The [`Data`](../../concepts/query_execution/topics.md#raw-read) column contains the message body.

```yql
CREATE STREAMING QUERY my_streaming_query WITH (
    READ_FROM = EARLIEST
) AS
DO BEGIN

    INSERT INTO output_topic
    SELECT
        Data
    FROM
        input_topic;

END DO
```

### Reading messages from the last hour {#last-hour}

The query reads messages from the last hour and continues reading new messages. The [`CurrentUtcTimestamp()`](../../yql/reference/builtins/basic.md#current-utc) function returns the current time in UTC, and [`Interval("PT1H")`](../../yql/reference/types/primitive.md#datetime) specifies a one-hour interval.

```yql
ALTER STREAMING QUERY my_streaming_query SET (
    RUN = TRUE,
    READ_FROM = CurrentUtcTimestamp() - Interval("PT1H")
)
```

If the query is stopped, specify `READ_FROM` in the same statement as `RUN = TRUE`. If the query is already running, specifying `READ_FROM` alone restarts it.

## Rereading messages {#restart}

When you specify `READ_FROM` in `ALTER STREAMING QUERY` or `CREATE OR REPLACE STREAMING QUERY`, reading starts from the specified position. Read offsets and aggregation state from the previous [checkpoint](checkpoints.md) are not restored. On the next start without `READ_FROM` or after a failure, the query resumes reading from the positions saved in the new checkpoint.

If the query uses a [consumer](../../yql/reference/syntax/create-streaming-query.md#consumer-usage), specifying `EARLIEST` or a time in the past can reset the consumer offset to the start of the available data in each partition. This allows the query to read previously processed messages again.

{% note warning %}

Reprocessing messages can result in [duplicates](guarantees.md#at-least-once) in the output topic. With `READ_FROM = LATEST`, the query skips messages written to the topic while the query was stopped.

{% endnote %}

## Changing the query text {#change-query-text}

To change the text of a streaming query and set the starting position in the topic, run [CREATE OR REPLACE STREAMING QUERY](../../yql/reference/syntax/create-streaming-query.md) with the name of the existing query. Specify `READ_FROM` in the `WITH` block and the new query text in the `AS DO BEGIN ... END DO` block.

### Recomputing windows when changing the query text {#recompute-windows}

When a query stops, it may have already read some events in a window without writing the aggregation result. If you restore only the read offsets after changing the query text, the result will omit these events.

To avoid [losing events](guarantees.md#incomplete-windows-restart), set `READ_FROM` to the start of the first window whose result has yet to be written. Identify this window using the results written before the query stopped. The query may lag behind the topic, and the [watermark](watermarks.md#usage) determines when the window closes. The topic must still contain all messages written since the start of that window.

For example, the `event_counts` streaming query counts messages in `input_topic` over 10-minute windows with a 5-minute hop. [HoppingWindow](../../yql/reference/syntax/select/group-by.md#group-by-hopping_window) uses the time each message was written to the topic.

```yql
CREATE STREAMING QUERY event_counts AS
DO BEGIN

    $windows = (
        SELECT
            Unwrap(HOP_END()) AS WindowEnd,
            COUNT(*) AS EventCount
        FROM
            input_topic
        WITH (
            WATERMARK = __ydb_write_time - Interval("PT5S")
        )
        GROUP BY
            HoppingWindow(__ydb_write_time, "PT5M", "PT10M")
    );

    UPSERT INTO output_table
    SELECT
        WindowEnd,
        EventCount
    FROM
        $windows;

END DO
```

The query writes the window end time `WindowEnd` (`Timestamp NOT NULL`, primary key) and the message count `EventCount` (`Uint64`) to `output_table`. The [Unwrap](../../yql/reference/builtins/basic.md#unwrap) function converts the result of `HOP_END()` to a non-optional type.

You want to change the query to count only messages with `Data = "success"`.

Suppose you [stopped the query](../../yql/reference/syntax/alter-streaming-query.md#parameters-changing-examples) at 12:03 UTC on April 14, 2026. The last result written to the table is for the window from 11:50 to 12:00. The next window starts at 11:55 and ends at 12:05. If you start reading at 12:00, the count will exclude messages from the first 5 minutes of this window.

Set the start time to 11:55 UTC in `CREATE OR REPLACE STREAMING QUERY`. To preserve the previous query's results, filter the windows by their end time after aggregation.

```yql
CREATE OR REPLACE STREAMING QUERY event_counts WITH (
    READ_FROM = Timestamp("2026-04-14T11:55:00Z")
) AS
DO BEGIN

    $windows = (
        SELECT
            Unwrap(HOP_END()) AS WindowEnd,
            COUNT(*) AS EventCount
        FROM
            input_topic
        WITH (
            WATERMARK = __ydb_write_time - Interval("PT5S")
        )
        WHERE Data = "success"
        GROUP BY
            HoppingWindow(__ydb_write_time, "PT5M", "PT10M")
    );

    UPSERT INTO output_table
    SELECT
        WindowEnd,
        EventCount
    FROM
        $windows
    WHERE WindowEnd > Timestamp("2026-04-14T12:00:00Z");

END DO
```

When the query rereads the messages, the window from 11:50 to 12:00 includes only messages from the last 5 minutes. The `WHERE WindowEnd > Timestamp("2026-04-14T12:00:00Z")` condition excludes this window from the output. Otherwise, [UPSERT](table-writing.md) could overwrite the previous result with a [partial result](guarantees.md#partial-first-window).

The window from 11:55 to 12:05 includes messages written both before the query stopped and while it was stopped. For example, if messages with `Data = "success"` arrived at 11:58, 12:02, and 12:04, the query writes `EventCount = 3` to the table when the window closes.
