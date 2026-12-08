# Diagnosing Topic Clients Using SDK Metrics

This article describes typical scenarios for finding the causes of delays in reading, writing, and acknowledging messages using the [topic metrics](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-metrics) of the {{ ydb-short-name }} SDK. Metric names in the scenarios are given without the `ydb.topic.reader.` and `ydb.topic.writer.` prefixes. How to aggregate metrics over time and across application instances is described in the section [{#T}](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-aggregation).

{% note info %}

The `message.processing.duration` and `compression.duration` histograms are published only for compressed messages (`codec` is not `RAW`). Before performing the relevant steps, check whether your SDK supports these metrics in the [reference](../reference/ydb-sdk/observability/metrics/opentelemetry.md#topic-metrics). If the SDK does not publish these histograms or `RAW` is used, skip the checks that involve them and perform the remaining steps of the scenario.

{% endnote %}

## Reader Is Reading Slowly {#reader-slow}

1. Check the server-side lag using the [`topic.partition.lag_messages_max`](../reference/observability/metrics/index.md#topics_partitions) metric. If the value is `0`, there are no unread messages on the server. If it is growing, the Reader is lagging behind — proceed to the SDK metrics.
1. Check `rate(delivered.messages)` — the rate at which the SDK delivers messages to the application.
1. Check `local_buffer.messages` and `local_buffer.message_age.max`. If there are messages in the buffer and their age is growing, the SDK has already received the data, but the application is not keeping up with consuming it. If the age is not growing, the buffer is moving.
1. Compare `rate(received.messages)`, summed across topics, with `rate(received.bytes)`:

    - both decreased — the incoming stream from the server has decreased;
    - there are fewer messages but the same number of bytes — the messages have become larger;
    - both are stable, but `rate(delivered.messages)` decreased — there is a delay inside the SDK after receiving the data.

1. Compare `message.processing.duration` and `compression.duration`. If both are growing, check the data volume and the decompression operation. If only the processing time is growing, check the SDK queues.

The SDK does not measure the time it takes to process a message in the application code: it starts after the message is delivered and is not included in `message.processing.duration`.

## Messages Stopped Arriving at the Application {#reader-stopped}

1. `rate(delivered.messages)` is `0` — the SDK is not delivering messages to the application.
1. Check `partition_session.count`: does the application instance have open partition sessions.
1. Check `local_buffer.messages`. If there are messages in the buffer and `local_buffer.message_age.max` is growing, the data is already in the SDK — check whether the application is calling read. If the buffer is empty, the SDK is waiting for data from the server.
1. Check `session.errors`. Errors with `retry_decision="stop"` mean that the Reader has been finally stopped. Constantly recurring errors with `retry_decision="retry"` indicate a reconnection loop.
1. Check `credit_balance_bytes`. If it is greater than zero, but `rate(received.messages)` and `rate(received.bytes)` are `0`, the SDK is ready to receive data, but the server is not sending it — check the server and the network. If it is near zero with an empty buffer, the SDK has not requested new data.

## Commit Is Not Advancing {#reader-commit}

Compare the growth rate of the counters in the chain `delivered.messages` → `commit.queued` → `commit.acknowledged`:

- `delivered.messages` is growing, but `commit.queued` is not — the application is not calling commit or is calling it less often than expected;
- `commit.queued` is growing faster than `commit.acknowledged` — the commit may be waiting to be sent or acknowledged by the server. The gap alone does not prove a delay: in the Java SDK, a repeated commit of an already acknowledged range increases `commit.queued` but not `commit.acknowledged`. If `commit_offset.lag.max` is `0` at the same time, the requested offsets are already acknowledged and there is no delay;
- `commit_offset.lag.max` is growing — the requested partition offset has not yet been acknowledged by the server.

On the server side, the number of uncommitted messages is shown by the [`topic.partition.committed_lag_messages_max`](../reference/observability/metrics/index.md#topics_partitions) metric.

## Partitions Are Distributed Unevenly {#reader-partitions}

Compare `partition_session.count` for the same `topic` across application instances: this shows which instances are reading many partitions and which are idle.

## Writing Has Stopped {#writer-stopped}

1. The application is writing, but `rate(written.messages)` is `0` — acknowledgments from the server are not arriving.
1. Check `session.errors`: `retry_decision="stop"` means the Writer has stopped, recurring errors with `retry_decision="retry"` indicate attempts to restore the session.
1. Compare `rate(sending.messages)` and `sending.oldest_age`. If there is an incoming stream and the age is growing, the SDK is accepting messages, but the oldest one has not been acknowledged. If there is no incoming stream, check the write calls and [buffer filling](#writer-buffer).

## Messages Take a Long Time to Prepare or Wait for Acknowledgment {#writer-slow}

1. Compare `message.processing.duration` and `compression.duration`. If both are growing, check the message size and the compression operation. If only the processing time is growing, check the SDK queues.
1. If preparation is fast, but `sending.oldest_age` is growing, the message is waiting for the write stream to become ready or for the server to acknowledge it.
1. If `message.ack.duration` is growing, check `session.errors`, the network, and the [server-side topic metrics](../reference/observability/metrics/index.md#topics).

## One Writer Is Stuck, the Others Are Writing {#writer-stuck}

1. Find the application instance and `writer.name` with the maximum `sending.oldest_age`.
1. For it, compare `rate(sending.messages)` and `rate(written.messages)` over the same interval and check `session.errors`.

The overall stream can hide the stoppage of a single Writer, so for diagnostics do not aggregate metrics by `writer.name`.

## Writer Buffer Is Filling Up {#writer-buffer}

1. Compare `buffer.used.bytes` with `buffer.limit.bytes`. If there is not enough space for the next message, the write waits for the buffer to be freed or fails — depending on the SDK and the write method.
1. Check `buffer.wait.duration` — the time spent waiting for space in the buffer. The metric records the wait after which the message was accepted. If a write does not wait but fails immediately, there is no measurement. This is how asynchronous writing in the Java SDK (`AsyncWriter.send`) works: when there is no space, the method immediately throws `QueueOverflowException`, so a short overflow between metric collections is reliably visible only from that exception in the application.
1. Look for the cause of the filling in `message.ack.duration`, `message.processing.duration`, and `session.errors`.
1. Compare `rate(sending.messages)` and `rate(sending.bytes)`: growth of both means a load increase, growth of bytes only means an increase in the average message size.
