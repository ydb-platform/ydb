# Tight PDisk Space Colors

Tight PDisk space colors increase usable storage capacity by reducing the free-space reserve on a [PDisk](../../concepts/glossary.md#pdisk). On large disks, the `enable_tight_pdisk_space_colors` flag lowers the first low-space threshold from 13% to 3%. This makes roughly 10 additional percentage points of capacity available before PDisk changes from `GREEN` to `CYAN`. On smaller disks, minimum reserves for internal operations can reduce this benefit.

The additional capacity leaves a smaller reserve for [compaction](../../concepts/glossary.md#compaction) and less time to react before writes are restricted. Enable this mode only together with the [`enable_vdisk_fresh_space_projection`](vdisk-fresh-space-projection.md) and [`enable_vdisk_planned_compaction`](vdisk-planned-compaction.md) safeguards. For all color thresholds and system reactions, see [Storage space colors](storage-space-colors.md#thresholds).

## Checks Before Activation {#prerequisites}

Both safeguards are enabled by default, while tight thresholds are disabled by default. Settings can be overridden for individual nodes, so check the [resolved configuration](../../reference/configuration/feature_flags.md#check-availability) of every storage node before activation.

Custom PDisk free-space thresholds can change the expected capacity benefit. Check the effective thresholds and ensure that enough space remains for background processing after activation.

## Activation {#enabling}

1. Set all three flags explicitly:

   ```yaml
   feature_flags:
     enable_vdisk_fresh_space_projection: true
     enable_vdisk_planned_compaction: true
     enable_tight_pdisk_space_colors: true
   ```

1. For configuration V1, update the [static configuration file](../configuration-management/configuration-v1/config-overview.md#static-config) used at startup on each storage node. For V2, [update the cluster configuration](../configuration-management/configuration-v2/update-config.md). Verify that all three flags are `true` for every storage node.
1. Perform a [rolling restart](../../reference/ydbops/rolling-restart-scenario.md) of the storage nodes and wait for it to finish. Do not rely on the additional cluster-wide capacity until every node has restarted.

Monitor PDisk free space and colors. If a state changes earlier than expected, check the effective configuration and custom PDisk thresholds.

## Disabling {#disabling}

Disabling reduces usable capacity and restores the default reserves. If the additional capacity already contains data, the restart can immediately trigger tablet-channel reassignment or write restrictions.

1. Free enough space for the default thresholds. On large disks, the first `CYAN` threshold after disabling returns to 13% free space. Account for the other thresholds in your configuration as well.
1. Set `enable_tight_pdisk_space_colors: false`, apply the configuration, and check the value on every storage node. Keep both safeguards enabled.
1. Perform another storage-node rolling restart and check PDisk states after it finishes.

If you also need to disable either safeguard, do so only after the default thresholds have been restored on every PDisk. No data migration is required.
