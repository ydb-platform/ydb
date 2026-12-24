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
