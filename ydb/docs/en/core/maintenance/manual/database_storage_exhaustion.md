# Database Storage Exhaustion

When physical space in a database [storage pool](../../concepts/glossary.md#storage-pool) runs low, {{ ydb-short-name }} enables a safeguard that temporarily rejects new data. This helps prevent completely full disks and a wider database outage. The safeguard permits reads and data deletion for recovery.

This article explains the affected operations, threshold configuration, diagnostics, and write recovery.

## How the Safeguard Works {#how-it-works}

The [BlobStorage Controller](../../concepts/glossary.md#ds-controller) monitors [VDisk](../../concepts/glossary.md#vdisk) space color flags. They represent increasing disk-space pressure, from `GREEN` with sufficient headroom to `BLACK` with minimal space remaining. A [storage group](../../concepts/glossary.md#storage-group) takes the worst color of the VDisks participating in the current write calculation.

When every group in at least one pool associated with a database reaches the block color or worse, new data is blocked for that database. Pools without groups taking writes and pools not associated with the database do not trigger blocking.

By default, restoring writes requires more free space than initial blocking. This hysteresis prevents repeated blocking when disk usage fluctuates around a threshold.

| Setting | Default for a new cluster | Meaning |
| --- | --- | --- |
| Block color | `YELLOW` | Block new data when every group in a pool is `YELLOW` or worse. |
| Unblock color | `LIGHT_YELLOW` | Restore writes when at least one group in every exhausted pool is strictly better than `LIGHT_YELLOW`, that is, `CYAN` or `GREEN`. |

When a group changes from `YELLOW` to `LIGHT_YELLOW`, writes remain blocked until it reaches `CYAN` or `GREEN`.

The safeguard is independent of a database disk quota. A quota limits data attributed to a database, while this safeguard responds to the physical condition of its storage. Either condition can block writes independently.

## Valid Threshold Values {#colors}

Both settings accept the following values. Each lower row in the table corresponds to less free space and a later block as disks fill. For the system reactions to each color, see [Storage space colors](../../devops/concepts/storage-space-colors.md#thresholds).

| Value | Appearance threshold: standard mode | Appearance threshold: tight thresholds |
| --- | --- | --- |
| `GREEN` | Above 13% free space | Above 3% free space |
| `CYAN` | 13% or less | 3% or less |
| `LIGHT_YELLOW` | 10% or less | 2.3% or less |
| `YELLOW` | 8% or less | 1.8% or less |
| `LIGHT_ORANGE` | 6.5% or less | 1.5% or less |
| `PRE_ORANGE` | 5% or less | 1.1% or less |
| `ORANGE` | 3% or less | 0.6% or less |
| `RED` | 1% or less | 0.2% or less |
| `BLACK` | 0.1% or less | 0.1% or less |

The percentages are approximate and apply to the main data area of a PDisk. Minimum system reserves and insufficient space in the system log can raise the actual threshold. As free space decreases further, the color changes to the next, more critical one.

As the block color, `GREEN` disables the safeguard. As the unblock color, it disables hysteresis. The defaults are `YELLOW` for blocking and `LIGHT_YELLOW` for unblocking. The other values select earlier or later blocking.

The unblock color must not be worse than the block color.

## Configuration and Upgrades {#configuration}

### Write Protection Thresholds {#thresholds}

The thresholds apply to the entire cluster. New clusters use `YELLOW` and `LIGHT_YELLOW` by default starting with YDB 26.4. On the first upgrade from YDB 26.3 or earlier to a version that supports this safeguard, both thresholds remain `GREEN`. Keep the safeguard disabled until all nodes have been updated.

For later upgrades between versions that support the safeguard, leave the thresholds in place. Before rolling back to YDB 26.3 or earlier, disable the safeguard and verify that both thresholds are `GREEN`. An older version can interpret a saved low-space restriction as a disk quota violation.

Use [{{ ydb-short-name }} DSTool](../../reference/ydb-dstool/index.md) to check the settings. In the following examples, replace `grpc://localhost:2135` with the [storage node endpoint](../../reference/ydb-dstool/connect.md) for your cluster.

```bash
ydb-dstool -e grpc://localhost:2135 cluster get
```

Check `DatabaseSpaceBlockColor` and `DatabaseSpaceUnblockColor`. To enable protection with the recommended thresholds, run the following command.

```bash
ydb-dstool -e grpc://localhost:2135 cluster set --database-space-block-color YELLOW --database-space-unblock-color LIGHT_YELLOW
```

If you omit `--database-space-unblock-color` or set it to `GREEN`, the controller uses the block color for both thresholds and disables hysteresis. To disable protection, set `--database-space-block-color GREEN` without `--database-space-unblock-color`.

### Separate Error Reporting {#separate-errors}

Check `EnableSeparateDatabaseSpaceErrors` in the output of `cluster get`. When it is `true`, clients can distinguish low storage space from a disk quota violation. Changing it leaves the write protection thresholds in place. The controller saves the setting across restarts.

On versions that support separate reporting, it is enabled by default for new clusters. Upgrades preserve the existing setting. If the previous version had no such setting, reporting stays combined.

YDB 26.4.1.1 supports write protection thresholds but lacks separate reporting. [Check the version of every storage and dynamic node](../../devops/deployment-options/manual/update-executable.md#upgrade_check) on the **Nodes** page in Monitoring. Use the matching version of DSTool. Keep separate reporting disabled unless you can confirm support for every node version, for example in the [release notes](../../changelog-server.md). The controller does not check node versions, and older nodes may accept writes when storage is exhausted.

If you deploy a new cluster with older nodes, set `blob_storage_config.bsc_settings.enable_separate_database_space_errors` to `false` in the cluster configuration before the first startup.

Once all nodes support separate reporting, use the following command to enable it. Run it separately from any threshold changes.

```bash
ydb-dstool -e grpc://localhost:2135 cluster set --enable-separate-database-space-errors
```

Before downgrading to a version that lacks separate reporting, switch back to combined reporting.

```bash
ydb-dstool -e grpc://localhost:2135 cluster set --disable-separate-database-space-errors
```

If you manage this setting in the cluster configuration, explicitly set it to `false` there as well. Otherwise, reapplying the configuration can enable it again. Verify that `cluster get` shows `EnableSeparateDatabaseSpaceErrors` set to `false` and wait for the change to propagate to all nodes before downgrading.

## Affected Operations and Client Errors {#operations}

The safeguard blocks YQL statements and uploads that add or update data in row-oriented and column-oriented tables, including `BulkUpsert`. It can also delay or reject topic writes that require additional space. The safeguard allows reads, row deletion and table deletion. Other low-space checks can still cause `DELETE` to fail.

When a YQL write or `BulkUpsert` returns `UNAVAILABLE` because of a space restriction, check the issue codes in the response, including nested issues. With [separate reporting](#separate-errors) enabled, the codes identify the cause.

| Issue code | Cause | How to restore writes |
| --- | --- | --- |
| `2033` | The database exceeded its disk quota. | Reduce the amount of data charged to the database or increase its quota. |
| `2037` | A storage pool ran low on physical space. | [Check the affected pools](#observability) and [free space or add capacity](#recovery). |

If both conditions apply, the response lists `2033` first and includes `2037`. Resolve both conditions to restore writes.

A topic write that times out waiting for space returns `OVERLOADED`. The message can include `database disk space quota exceeded`, `database storage space exhausted`, or both.

With combined reporting, low storage space can produce the quota code `2033` or a generic message such as `Disk space exhausted` or `database size exceeded`. [Check the storage pools](#observability) before increasing the quota.

## Diagnostics {#observability}

Start with the **Storage** tab in [{{ ydb-ui-name }}](../../reference/ydb-ui/index.md) to inspect storage groups, VDisk usage, and capacity alerts. For general disk-space diagnostics, see [Disk space](../../troubleshooting/performance/hardware/disk-space.md).

Connect to the root domain and run:

```yql
SELECT
    SchemeshardId,
    PathId,
    Name,
    BestSpaceColor,
    WorstSpaceColor,
    SpaceExhausted
FROM `.sys/ds_storage_pools`;
```

The `ds_storage_pools` system view is available only in the root domain. `SpaceExhausted` shows whether a pool is exhausted. Only pools bound to the database's storage scope block writes to it. `SchemeshardId` and `PathId` identify that scope. For a serverless database, use its shared database's storage scope. `BestSpaceColor` and `WorstSpaceColor` help assess the states of the pool's groups.

The `SchemeShard/StorageSpaceExhausted` metric reports the number of databases with active blocking.

## Restoring Writes {#recovery}

Free physical space or add capacity so that at least one group in every exhausted pool becomes strictly better than the unblock color:

- Delete unused data or tables. If `DELETE` is rejected by another storage check, use `DROP TABLE` for an unused table or add capacity.
- [Add storage groups](adding_storage_groups.md) to increase pool capacity.
- If necessary, [free space on physical devices](disk_end_space.md) or expand the cluster with additional block devices.

Writes normally resume automatically after updated VDisk metrics confirm that space has been freed. Blocking state and thresholds survive restarts.

Setting the block color to `GREEN` also removes the restriction, but it does not free space and disables the safeguard. Use this option when rolling back to YDB 26.3 or earlier or in an emergency, then re-enable protection after resolving the underlying issue.
