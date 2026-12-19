# Describing a topic consumer

The `topic consumer describe` command displays [topic consumer](../../concepts/datamodel/topic.md#consumer) settings and partition information. To retrieve the [reading position](../../concepts/datamodel/topic.md#consumer-offset) in each partition, add `--partition-stats`.

```bash
{{ ydb-cli }} [global options] topic consumer describe --consumer <name> [options] <topic-path>
```

Specify [global options](commands/global-options.md) before `topic`. The required `<topic-path>` argument specifies the path to the topic.

## Options {#options}

| Option | Description |
| --- | --- |
| `-c`, `--consumer <name>` | Name of a [previously added consumer](topic-consumer-add.md). Required. |
| `--partition-stats` | Request partition and read statistics. |
| `--format FORMAT` | Output format: `pretty` (default) or `proto-json-base64` (JSON response with Base64-encoded binary strings). |

## Result {#result}

In `pretty` format, the command displays the consumer name, importance flag, read start time, and supported codecs. It also shows the data availability period and consumer attributes if configured. The partition table lists partition IDs, active status, and parent and child partition IDs.

The `--partition-stats` option adds the offset range, data size, write statistics, and available read statistics to the table:

- `Committed offset`: The committed reading position.
- `Last read offset`: The next offset to read. After reading the message at offset `2`, this value is `3`.
- `Reader name`: The name of the reader instance.
- `Read session id`: The read session identifier.

## Example {#example}

In the `/Root/test` database, [create a topic](topic-create.md) named `orders` with two partitions, [add a consumer](topic-consumer-add.md) named `analytics`, and request its description. The first two commands produce no output on success.

```bash
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic create orders --partitions-count 2
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic consumer add --consumer analytics orders
{{ ydb-cli }} -e grpc://localhost:2136 -d /Root/test topic consumer describe --consumer analytics orders
```

```text
Consumer analytics:
Important: No
Read from: 0
Supported codecs:
Attributes:
┌───────────────┬──────────────┐
│ Attribute     │ Value        │
├───────────────┼──────────────┤
│ _service_type │ data-streams │
└───────────────┴──────────────┘
Partitions:
┌───┬────────┬──────────┬───────────┐
│ # │ Active │ ChildIds │ ParentIds │
├───┼────────┼──────────┼───────────┤
│ 0 │ 1      │          │           │
│ 1 │ 1      │          │           │
└───┴────────┴──────────┴───────────┘
```
