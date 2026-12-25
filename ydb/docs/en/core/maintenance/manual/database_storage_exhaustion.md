# Database storage exhaustion

Database storage exhaustion is a protection mechanism in {{ ydb-short-name }} that temporarily rejects new data when a database [storage pool](../../concepts/glossary.md#storage-pool) runs low on physical disk space. It helps prevent completely full disks and a wider database outage while keeping reads and data deletion available for recovery.

This article explains which operations are affected, how to configure the safeguard, what clients see, and how to restore writes.

## How the safeguard works {#how-it-works}

The [BlobStorage Controller](../../concepts/glossary.md#ds-controller) monitors [VDisk](../../concepts/glossary.md#vdisk) space colors, which represent disk space consumption. A [storage group](../../concepts/glossary.md#storage-group) takes the worst reported color of its VDisks. When every group in at least one pool associated with a database reaches the configured block color or worse, the safeguard blocks new data for that database.

The default thresholds use hysteresis, meaning that the threshold for restoring writes is lower than the threshold for blocking them. This prevents repeated blocking and unblocking when disk usage fluctuates around one threshold.

| Setting | Default for a new cluster | Meaning |
| --- | --- | --- |
| Block color | `YELLOW` | Block new data when every group in a pool is `YELLOW` or worse. |
| Unblock color | `LIGHT_YELLOW` | Restore writes when at least one group is strictly better than `LIGHT_YELLOW`, that is, `CYAN` or `GREEN`. |

With these defaults, changing a group from `YELLOW` to `LIGHT_YELLOW` is not enough to restore writes. Pools without groups taking writes do not trigger the safeguard, and pools not associated with a database do not affect that database.

Storage exhaustion is independent of a database disk quota. A quota limits data attributed to a database, while this safeguard responds to the physical condition of its storage. Either condition can block writes independently.

## Configuring the safeguard {#configuration}

The thresholds are cluster-wide settings. New clusters use `YELLOW` and `LIGHT_YELLOW` by default. On a cluster upgraded from a version without this feature, both settings remain `GREEN` and the safeguard is disabled until you enable it explicitly.

Keep the safeguard disabled throughout a rolling upgrade or any other mixed-version interval. Enable it only after the upgrade is complete. Before rolling back to a version without this feature, disable the safeguard and verify that both settings are `GREEN`. This prevents an older version from interpreting the saved storage state as a disk quota state.

Use [{{ ydb-short-name }} DSTool](../../reference/ydb-dstool/index.md) to enable the recommended defaults:

```bash
ydb-dstool -e <bs_endpoint> cluster set --database-space-block-color <block_color> --database-space-unblock-color <unblock_color>
```

Where:

- `<bs_endpoint>` is the endpoint of a cluster storage node, for example `grpc://localhost:2135`. See [Connecting to a cluster](../../reference/ydb-dstool/connect.md) for connection and authentication settings.
- `<block_color>` is `YELLOW` for the default configuration.
- `<unblock_color>` is `LIGHT_YELLOW` for the default configuration.

The unblock color must not be worse than the block color. If `--database-space-unblock-color` is omitted or set to `GREEN`, it uses the block color and no hysteresis is applied. To disable the safeguard, set `--database-space-block-color GREEN` without `--database-space-unblock-color`.

Check the effective settings with:

```bash
ydb-dstool -e <bs_endpoint> cluster get
```

Use the same `<bs_endpoint>` as above. Check `DatabaseSpaceBlockColor` and `DatabaseSpaceUnblockColor` in the output. Changes apply immediately and survive restarts.

## Affected operations and client errors {#operations}

While the safeguard is active for a database:

- **Blocked:** YQL statements and upload operations that add or update data in row-oriented and column-oriented tables, including `BulkUpsert`. Topic writes subject to database disk quota enforcement can also be rejected when they would consume additional storage.
- **Available:** Reads and erase operations, including `SELECT` and `DELETE`. Operations that remove data, such as dropping a table, also remain available so you can free space.

Rejected YQL and `BulkUpsert` requests return `UNAVAILABLE`. Error details depend on the operation and server reporting mode:

- In combined reporting mode, expect generic messages such as `Disk space exhausted` or `Cannot perform writes: database is out of disk space`. The response can use disk quota issue code `2033` (`KIKIMR_DATABASE_DISK_SPACE_QUOTA_EXCEEDED`). Storage exhaustion uses this combined representation during a mixed-version rollout.
- When the server explicitly distinguishes storage exhaustion, the response uses issue code `2037` (`KIKIMR_DATABASE_STORAGE_SPACE_EXHAUSTED`) with the message `Database storage space exhausted`.

Topic writes can return `OVERLOAD` with `database size exceeded` in combined reporting mode or `database storage space exhausted` in separate reporting mode. Since combined errors can also indicate a quota violation, use pool diagnostics to confirm the cause.

## Diagnostics {#observability}

Start with the **Storage** tab in [{{ ydb-ui-name }}](../../reference/ydb-ui/index.md) to inspect storage groups, VDisk usage, and capacity alerts. For general disk space diagnostics, see [Disk space](../../troubleshooting/performance/hardware/disk-space.md).

To find pools that are blocking writes, query the `ds_storage_pools` system view:

```yql
SELECT
    Name,
    BestSpaceColor,
    WorstSpaceColor,
    SpaceExhausted
FROM `.sys/ds_storage_pools`;
```

`SpaceExhausted` shows whether a pool currently contributes to the database write block. `BestSpaceColor` and `WorstSpaceColor` show the range of reported group colors. Use these fields to assess the pool, then inspect its individual groups in {{ ydb-ui-name }}.

The `SchemeShard/StorageSpaceExhausted` metric reports the number of databases with an active condition on a [SchemeShard](../../concepts/glossary.md#scheme-shard).

## Restoring writes {#recovery}

Free physical space or add capacity so that at least one group in every exhausted pool becomes strictly better than the unblock color:

- Delete unused data or drop unused tables. Reads and erase operations remain available for this purpose.
- [Add storage groups](adding_storage_groups.md) to increase pool capacity.
- If necessary, [free space on physical devices](disk_end_space.md) or expand the cluster with additional block devices.

Writes resume automatically after fresh VDisk metrics confirm recovery. If writes remain blocked after you free space, check that the affected VDisks have reported updated metrics. The condition and thresholds survive restarts, and incomplete VDisk reports cannot clear the condition. This prevents writes from being reenabled based on incomplete information after a restart or group reconfiguration.

Setting the block color to `GREEN` also removes the write block, but it does not free disk space and disables the safeguard. Use this option for a version rollback or an emergency, then reenable protection after resolving the underlying issue.
