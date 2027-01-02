# Checkpoints

A **checkpoint** is persisted state of a running [streaming query](../../concepts/streaming-query/streaming-query.md), used to recover processing after failures. {{ ydb-short-name }} periodically checkpoints all running streaming queries.

## Checkpoint contents {#contents}

A checkpoint contains:

- [Offsets](../../concepts/datamodel/topic.md#consumer-offset) in input topics — positions up to which events were read and processed;
- Aggregation state — intermediate results such as accumulators for [GROUP BY HOP](../../yql/reference/syntax/select/group-by.md#group-by-hop).

{{ ydb-short-name }} stores read offsets in its own checkpoints and does not rely on external [consumer](../../concepts/datamodel/topic.md#consumer) offsets. When a query is removed ([DROP STREAMING QUERY](../../yql/reference/syntax/drop-streaming-query.md)), offsets are removed with the checkpoint — external systems are not aware how far the query read in the topic.

## Checkpoint interval {#checkpoint-interval}

By default, {{ ydb-short-name }} saves checkpoints every 30 seconds. You can set the checkpoint interval for each streaming query using the `CHECKPOINT_INTERVAL` parameter in the `WITH` block of [CREATE STREAMING QUERY](../../yql/reference/syntax/create-streaming-query.md#example-checkpoint-interval) or the `SET` block of [ALTER STREAMING QUERY](../../yql/reference/syntax/alter-streaming-query.md#parameters-changing-examples).

Specify the interval as a non-negative ISO 8601 duration, for example, `"PT0.5S"` (half a second) or `"PT1M"` (one minute).

The interval is measured from the start of a checkpoint. If saving a checkpoint takes longer than the specified interval, {{ ydb-short-name }} starts the next checkpoint as soon as the previous one completes. With `"PT0S"`, there is no pause between checkpoints.

A shorter interval reduces the number of events reprocessed during [recovery after a failure](#recovery) but increases checkpointing overhead.

## Recovery after failure {#recovery}

When processing fails (compute node restart, network interruption, timeout), the query restarts automatically and restores state from the latest checkpoint: it resumes reading from saved offsets and restores aggregation state.


```mermaid
sequenceDiagram
    participant Топик
    participant Запрос as Запрос<br/>GROUP BY HOP (1 мин)
    participant Приемник

    Note over Запрос: Чекпоинт сохранён<br/>смещение = 2, sum = 10
    Топик->>Запрос: value = 3 (смещение 3)
    Note over Запрос: sum = 13
    Топик->>Запрос: value = 7 (смещение 4)
    Note over Запрос: sum = 20
    Запрос-xЗапрос: Сбой обработки
    Note over Запрос: Восстановление из чекпоинта<br/>смещение = 2, sum = 10
    Топик->>Запрос: value = 3 (повторно)
    Note over Запрос: sum = 13
    Топик->>Запрос: value = 7 (повторно)
    Note over Запрос: sum = 20
    Note over Запрос: Окно закрыто
    Запрос->>Приемник: sum = 20
```


Events that arrived between the last checkpoint and the failure are processed again. That provides [at-least-once](../../dev/streaming-query/guarantees.md#at-least-once) delivery — each event is processed at least once.

Saving and selecting checkpoints for recovery is automatic. Old checkpoints are removed after a new one is saved successfully.

## Checkpoint deleted when recreating a query {#drop-checkpoint}

When you delete a query ([DROP STREAMING QUERY](../../yql/reference/syntax/drop-streaming-query.md)), its checkpoint is deleted with it. Because offsets live only in the checkpoint, a new query ([CREATE STREAMING QUERY](../../yql/reference/syntax/create-streaming-query.md)) has no saved position and starts reading from the end of the topic. Events that arrived between deleting the old query and starting the new one are not read.


```mermaid
sequenceDiagram
    participant Топик
    participant Запрос v1
    participant Запрос v2

    Топик->>Запрос v1: События A..D
    Note over Запрос v1: Чекпоинт: смещение = 4
    Note over Запрос v1: DROP STREAMING QUERY<br/>(чекпоинт удалён)
    Note over Топик: События E, F поступают в топик
    Note over Запрос v2: CREATE STREAMING QUERY<br/>(старт с конца топика)
    Топик--xЗапрос v2: E, F (не прочитаны)
    Топик->>Запрос v2: G (новое)
```


The same happens if data referenced by an offset in the checkpoint has already been removed from the topic due to [TTL](../../concepts/datamodel/topic.md#retention-time).

For how this affects delivery guarantees, see [{#T}](guarantees.md#incomplete-windows-restart).

## Disabling checkpoints {#disable}

To reduce overhead, you can disable checkpointing with pragma `ydb.DisableCheckpoints`.

{% note warning %}

With checkpoints disabled there are no consistency guarantees across user or internal restarts. Use only for debugging.

{% endnote %}


```sql
CREATE STREAMING QUERY query_without_checkpoints AS
DO BEGIN

PRAGMA ydb.DisableCheckpoints = "TRUE";

INSERT INTO
    output_topic
SELECT
    *
FROM
    input_topic;

END DO
```


## See also

- [{#T}](guarantees.md) — delivery guarantees and anomalies.
- [{#T}](../../concepts/streaming-query/streaming-query.md) — streaming queries overview.
