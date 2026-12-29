# Resetting consumer offsets

The `topic consumer offset reset` command changes the [consumer offset](../../concepts/datamodel/topic.md#consumer-offset) in every partition of a topic and closes the consumer's active read sessions. To save an offset for just one partition, use [`topic consumer offset commit`](topic-consumer-offset-commit.md).

```bash
{{ ydb-cli }} [global options...] topic consumer offset reset --consumer NAME --position POSITION TOPIC
```

Specify the [global options](commands/global-options.md), the topic path `TOPIC`, and both required options:

Option | Description
--- | ---
`-c`, `--consumer NAME` | Consumer name.
`--position POSITION` | Use `earliest` for the first retained message, `latest` for the end of each partition, or a write timestamp in ISO 8601 format (for example, `2026-01-15T12:00:00Z`) or Unix seconds. By default, the server rounds timestamps down to whole seconds.

If the command fails, offsets in some partitions may already have changed. Check them with [`topic consumer describe --partition-stats`](topic-consumer-describe.md).

## Example

To let `my-consumer` reread the retained messages in `my-topic`, run the following command using the `quickstart` [profile](profile/index.md):

```bash
{{ ydb-cli }} -p quickstart topic consumer offset reset --consumer my-consumer --position earliest my-topic
```

```text
OK
```
