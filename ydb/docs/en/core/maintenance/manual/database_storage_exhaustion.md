# Database storage exhaustion

Database storage exhaustion is a protection mechanism in {{ ydb-short-name }} that rejects operations adding data when every [storage group](../../concepts/glossary.md#storage-group) in a database [storage pool](../../concepts/glossary.md#storage-pool) reaches a configured disk space threshold. It helps prevent physical disks from becoming completely full while keeping reads and data deletion available.

This article describes how the condition is raised and cleared, how to configure it, which operations it affects, and how to diagnose and resolve it.

## How the condition works {#how-it-works}

The [BlobStorage Controller](../../concepts/glossary.md#ds-controller) (BSC) calculates the condition from [VDisk](../../concepts/glossary.md#vdisk) space colors. A space color represents disk space consumption, from `GREEN` for the lowest consumption to `BLACK` for the highest. The complete order is `GREEN`, `CYAN`, `LIGHT_YELLOW`, `YELLOW`, `LIGHT_ORANGE`, `PRE_ORANGE`, `ORANGE`, `RED`, `BLACK`. A group's color is the worst reported color among its VDisks that take writes.

BSC tracks each storage pool associated with a database independently:

- The pool becomes exhausted when every group has reached the configured block color or a worse color. At least one reported VDisk color is required for each group.
- The pool remains exhausted while no group is confirmed to have a color strictly better than the configured unblock color.
- The pool stops being exhausted when at least one group has a fully reported color strictly better than the unblock color.

A database is considered exhausted when at least one of its associated pools is exhausted. A pool with no groups taking writes does not raise the condition. Pools that are not associated with a database do not affect that database's write availability.

The default settings use hysteresis to prevent frequent state changes when group colors fluctuate around one threshold:

| Setting | Default for a new cluster | Meaning |
| --- | --- | --- |
| Block color | `YELLOW` | Raise the condition when every group is `YELLOW` or worse. |
| Unblock color | `LIGHT_YELLOW` | Clear the condition when at least one group is strictly better than `LIGHT_YELLOW`, that is, `CYAN` or `GREEN`. |

With these defaults, changing a group from `YELLOW` to `LIGHT_YELLOW` does not clear an active condition.

This condition is independent of a database disk quota. A quota limits the amount of data attributed to a database, while storage exhaustion reflects the physical space state of its storage pools. Either condition can block writes independently.

## Configuring storage exhaustion protection {#configuration}

The thresholds are cluster-wide BSC settings. On a new cluster, protection is enabled with the `YELLOW` and `LIGHT_YELLOW` defaults. On a cluster upgraded from a version without this feature, both settings retain the `GREEN` value and protection remains disabled until it is enabled explicitly.

Keep protection disabled throughout a rolling upgrade or any other mixed-version interval. Enable it only after the upgrade is complete. Before rolling back to a version without this feature, disable protection and verify that both settings are `GREEN`. This prevents an older version from interpreting the persisted storage state as a disk quota state.

Use [{{ ydb-short-name }} DSTool](../../reference/ydb-dstool/index.md) to set the thresholds. The following command template enables the recommended default hysteresis:

```bash
ydb-dstool -e <bs_endpoint> cluster set --database-space-block-color <block_color> --database-space-unblock-color <unblock_color>
```

Where:

- `<bs_endpoint>` is the endpoint of a cluster storage node, for example `grpc://localhost:2135`. See [Connecting to a cluster](../../reference/ydb-dstool/connect.md) for connection and authentication settings.
- `<block_color>` is `YELLOW` for the default configuration.
- `<unblock_color>` is `LIGHT_YELLOW` for the default configuration.

The `--database-space-block-color` option accepts any space color. `GREEN` disables protection. The unblock color must not be worse than the block color. If `--database-space-unblock-color` is omitted or set to `GREEN`, BSC uses the block color as the unblock color, which disables hysteresis.

To disable protection, use the following command template:

```bash
ydb-dstool -e <bs_endpoint> cluster set --database-space-block-color <block_color>
```

Use the same `<bs_endpoint>` as above and set `<block_color>` to `GREEN`. Disabling protection clears active storage exhaustion conditions without freeing disk space.

Check the effective settings with:

```bash
ydb-dstool -e <bs_endpoint> cluster get
```

Use the same `<bs_endpoint>` as above. The command output contains `DatabaseSpaceBlockColor` and `DatabaseSpaceUnblockColor`. Values are applied immediately and persist across BSC restarts.

## Effect on operations and client errors {#operations}

While a database is exhausted, operations that add data to row-oriented and column-oriented tables are rejected. These include YQL statements that insert or update rows and data upload operations such as `BulkUpsert`. Topic writes subject to database disk quota enforcement can also be rejected when they would consume additional database storage.

Reads and erase operations remain available. For example, `SELECT` and `DELETE` can still be used to inspect data and free space. Schema operations that remove data, such as dropping a table, remain available as well.

Rejected YQL and `BulkUpsert` requests return `UNAVAILABLE`. The issue details depend on the operation and the server's reporting mode:

- In combined reporting mode, an ambiguous quota or storage condition retains generic messages such as `Disk space exhausted` or `Cannot perform writes: database is out of disk space`. It can use the disk quota issue code `2033` (`KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED`). During a mixed-version rollout, storage exhaustion uses this combined representation.
- When the server explicitly distinguishes storage exhaustion, the issue code is `2037` (`KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED`) with the message `Database storage space exhausted`.

Topic writes can return `OVERLOAD` with a reason such as `database size exceeded` in combined reporting mode or `database storage space exhausted` in separate reporting mode. Use pool diagnostics to identify the physical storage condition instead of relying only on error text.

## Diagnostics and observability {#observability}

The `ds_storage_pools` system view exposes the state calculated by BSC. The following query lists the space colors and exhaustion state of storage pools visible in the current database:

```yql
SELECT
    Name,
    BestSpaceColor,
    WorstSpaceColor,
    SpaceExhausted
FROM `.sys/ds_storage_pools`;
```

`SpaceExhausted` shows whether a pool currently contributes to blocking its associated database. `BestSpaceColor` and `WorstSpaceColor` show the range of reported group colors. Use them to assess the pool state, then inspect individual storage groups in {{ ydb-ui-name }}.

The `SchemeShard/StorageSpaceExhausted` metric reports the number of databases with an active storage exhaustion condition on a [SchemeShard](../../concepts/glossary.md#scheme-shard). SchemeShard also writes a `Storage space state of the database has changed` notice to the server log whenever the persisted database state changes.

In [{{ ydb-ui-name }}](../../reference/ydb-ui/index.md), use the **Storage** tab to inspect storage groups, VDisk usage, and capacity alerts. For general disk space diagnostics, see [Disk space](../../troubleshooting/performance/hardware/disk-space.md).

## State persistence and incomplete metrics {#lifecycle}

BSC persists each pool's exhaustion latch, and SchemeShard persists the database condition. Both survive restarts. After a restart, BSC recalculates pool states from the persisted latches and newly reported VDisk metrics.

A group with no reported color prevents a new condition from being raised because BSC cannot confirm that every group reached the block color. Once a pool is exhausted, missing or incomplete VDisk reports cannot clear it. Clearing requires a complete report for at least one group showing a color strictly better than the unblock color. This prevents a restart or group reconfiguration from clearing protection based on incomplete information.

Adding a healthy group can clear the condition when its complete color report is better than the unblock color. Removing groups or dissociating a pool from a database also causes BSC to recalculate the affected states.

## Resolving storage exhaustion {#recovery}

Free physical space or add capacity so that at least one group in every exhausted pool becomes strictly better than the unblock color:

- Delete unused data or drop unused tables. Reads and erase operations remain available for this purpose.
- [Add storage groups](adding_storage_groups.md) to increase pool capacity.
- If necessary, [free space on physical devices](disk_end_space.md) or expand the cluster with additional block devices.

After VDisk metrics reflect the recovered space, BSC clears the pool condition and SchemeShard publishes the updated database state. Write availability is then restored automatically. Disabling protection with the `GREEN` block color also clears the condition, but it does not resolve physical space exhaustion and removes the write safeguard.
