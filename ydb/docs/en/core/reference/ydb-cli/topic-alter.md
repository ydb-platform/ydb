# Updating a topic

You can use the `topic alter` subcommand to update a [previously created](topic-create.md) topic.

General format of the command:

```bash
{{ ydb-cli }} [global options...] topic alter [options...] <topic-path>
```

* `global options`: [Global parameters](commands/global-options.md).
* `options`: [Parameters of the subcommand](#options).
* `topic-path`: Topic path.

View the description of the update topic command:

```bash
{{ ydb-cli }} topic alter --help
```

## Parameters of the subcommand {#options}

The command changes the values of parameters specified in the command line. The other parameter values remain unchanged.

| Name                           | Description                                                                                                                                                                                                                                                                                                                   |
|--------------------------------|-------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `--partitions-count`           | The number of topic [partitions](../../concepts/datamodel/topic.md#partitioning). You can only increase the number of partitions.                                                                                                                                                                                                       |
| `--retention-period`           | Data retention time in a topic. A positive number followed by a unit of time.<br/>The following units are supported:<ul><li>`s` – seconds;</li><li>`m` – minutes;</li><li>`h` – hours;</li><li>`d` – days.</li></ul>                                                                                                          |
| `--partition-write-speed-kbps` | The maximum write speed to a [partition](../../concepts/datamodel/topic.md#partitioning), specified in KiB/s.<br/>If omitted, the current write speed limit is preserved.                                                                                                                                                                                           |
| `--retention-storage-mb`       | Retention size per partition in MiB. Size-based cleanup can delete the oldest block only if at least this much data will remain. Block sizes and unacknowledged messages for important readers can cause actual usage to exceed this value. Size-based retention is incompatible with autopartitioning and shared readers.<br/>If omitted, the current setting is preserved. Set to `0` to remove the size limit. |
| `--auto-partitioning-strategy` | [Auto-partitioning modes](../../concepts/datamodel/topic.md#autopartitioning_modes). Possible values:<ul><li>`up` — the number of partitions can increase under high load, but cannot decrease;</li><li>`paused` — automatic scaling of the number of partitions is paused.</li></ul> |
| `--supported-codecs`           | Supported data compression methods.<br/>Possible values:<ul><li>`RAW`: No compression.</li><li>`ZSTD`: [zstd](https://en.wikipedia.org/wiki/Zstandard) compression.</li><li>`GZIP`: [gzip](https://en.wikipedia.org/wiki/Gzip) compression.</li><li>`LZOP`: [lzop](https://en.wikipedia.org/wiki/Lzop) compression.</li></ul> |
| `--metering-mode`              | The topic pricing method for a serverless database.<br/>Possible values:<ul><li>`request-units`: Based on actual usage.</li><li>`reserved-capacity`: Based on dedicated resources.</li></ul>                                                                                                                                  |

## Examples {#examples}

{% include [ydb-cli-profile](../../_includes/ydb-cli-profile.md) %}

Add a partition and the `lzop` compression method to the [previously created](topic-create.md) topic:

```bash
{{ ydb-cli }} -p quickstart topic alter \
  --partitions-count 3 \
  --supported-codecs raw,gzip,lzop \
  my-topic
```

Make sure that the topic parameters have been updated:

```bash
{{ ydb-cli }} -p quickstart scheme describe my-topic
```

Result:

```text
RetentionPeriod: 2h
PartitionsCount: 3
SupportedCodecs: RAW, GZIP, LZOP
```
