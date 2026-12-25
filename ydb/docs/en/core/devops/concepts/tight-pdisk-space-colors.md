# Tight PDisk space colors

Tight PDisk space colors are a mode with lower free-space thresholds for reporting storage pressure on a [PDisk](../../concepts/glossary.md#pdisk). The `enable_tight_pdisk_space_colors` feature flag lowers the default `CYAN` threshold from 13% to 3% of free chunks on large disks. This lets storage groups use more capacity before {{ ydb-short-name }} starts moving tablets or restricting writes.

This article describes the thresholds, required feature flags, activation, restart, and rollback procedures.

## Threshold behavior {#thresholds}

PDisk allocates data space in chunks and uses colors from `GREEN` through `BLACK` to report decreasing free space. `CYAN` is the first non-green state. At `LIGHT_YELLOW`, {{ ydb-short-name }} asks tablets to move to another storage group. At `YELLOW`, it stops serving user writes.

With the built-in default configuration, chunk-color reserves have the following values. A color becomes active when the number of free chunks reaches its reserve.

| Color | Default reserve | Reserve with tight space colors |
| --- | --- | --- |
| `CYAN` | 13% + 8 chunks | `max(3%, 24 chunks)` |
| `LIGHT_YELLOW` | 10% + 7 chunks | `max(2.3%, 20 chunks)` |
| `YELLOW` | 8% + 6 chunks | `max(1.8%, 16 chunks)` |
| `LIGHT_ORANGE` | 6.5% + 5 chunks | `max(1.5%, 14 chunks)` |
| `PRE_ORANGE` | 5% + 4 chunks | `max(1.1%, 12 chunks)` |
| `ORANGE` | 3% + 4 chunks | `max(0.6%, 8 chunks)` |
| `RED` | 1% + 3 chunks | `max(0.2%, 4 chunks)` |
| `BLACK` | 0.1% + 2 chunks | `max(0.1%, 2 chunks)` |

The percentage is calculated from the total chunk count and rounded down to a whole chunk. With tight space colors enabled, PDisk uses the larger of this percentage and the minimum chunk reserve. Percentages dominate on large disks. On small disks, the minimum reserves preserve enough space for [compaction](../../concepts/glossary.md#compaction).

The flag changes chunk-space colors only. PDisk log-space color thresholds remain unchanged.

## Required feature flags {#prerequisites}

{% note warning %}

Enable `enable_tight_pdisk_space_colors` only together with `enable_vdisk_fresh_space_projection` and `enable_vdisk_planned_compaction`. Lower thresholds leave less free space for compaction, and these two mechanisms reserve and manage that space.

{% endnote %}

The dependencies provide the following behavior:

- `enable_vdisk_fresh_space_projection`: estimates the chunks needed to compact recently written [VDisk](../../concepts/glossary.md#vdisk) data and reserves them when admitting writes.
- `enable_vdisk_planned_compaction`: under space pressure, selects one compaction per PDisk at a time and reserves its output chunks before it starts writing.

Both dependency flags default to `true`. `enable_tight_pdisk_space_colors` defaults to `false`. All three flags require a restart. Explicit configuration or dynamic configuration selectors can override the defaults, so verify the effective values on every storage node.

### Verifying the effective configuration {#verify-configuration}

For nodes managed by dynamic configuration, generate the final configuration as described in [Generating final configurations](../configuration-management/configuration-v1/dynamic-config-selectors.md#selectors-resolve). For example, for node `1001`:

```bash
ydb admin config resolve --from-cluster --node_id 1001
```

Add the global CLI options required to connect to your cluster. In the command output, inspect `config.feature_flags` and confirm that both dependency flags are `true`. Repeat this check for every storage node.

For statically configured nodes, inspect the effective YAML configuration passed in `--yaml-config` on every storage node. When enabling the feature, set all three flags explicitly as shown below so that defaults and selector inheritance do not produce different configurations.

## Enabling tight space colors {#enabling}

To safely enable the mode:

1. Add the following fragment to the main cluster configuration. In a dynamic configuration document, place it under the top-level `config` section.

   ```yaml
   feature_flags:
     enable_vdisk_fresh_space_projection: true
     enable_vdisk_planned_compaction: true
     enable_tight_pdisk_space_colors: true
   ```

1. Apply the updated configuration using the procedure for [configuration V1](../configuration-management/configuration-v1/dynamic-config.md) or [configuration V2](../configuration-management/configuration-v2/update-config.md). For statically configured nodes, update the configuration file on every storage node.

1. Verify the final configuration of every storage node again. All three flags must be explicitly set to `true` before you restart any node.

1. Perform a [rolling restart](../../reference/ydbops/rolling-restart-scenario.md) of the storage nodes:

   ```bash
   ydbops restart --storage
   ```

   Add the connection options required for your cluster. Updating the configuration alone does not change a running PDisk. Each PDisk reads the flags and calculates its thresholds during startup.

1. Wait for the rolling restart to complete. During the restart, PDisks that have already restarted use the new thresholds while the remaining PDisks use their previous thresholds. The mode is active throughout the cluster only after every storage node has restarted.

## Disabling and rollback {#disabling}

Before disabling tight space colors, check free space against the default reserves in the [threshold table](#thresholds). If a PDisk has used part of the capacity that the default mode reserves, it can immediately enter `CYAN` or a more severe state after restart. This can trigger tablet moves or stop user writes until enough space is freed.

To roll back the feature:

1. Set `enable_tight_pdisk_space_colors: false` and apply the configuration. Keep both dependency flags enabled.

1. Verify that the effective value is `false` on every storage node, then perform another storage-node rolling restart. Each PDisk restores the default thresholds during startup, subject to any immediate-control override.

This rollback changes runtime thresholds only. It does not convert the persisted data format or rewrite stored data.

## Immediate-control override {#immediate-control-override}

The PDisk immediate control `PDisk_<id>_ChunkBaseLimitPerMille` can override the `CYAN` percentage. Its default value `0` means no override. A nonzero value is interpreted in permille and clamped to the range from `13` through `130`, or from 1.3% through 13%. Other color percentages are derived from the overridden `CYAN` value, while the minimum chunk reserves remain active.

PDisk reads this control during startup. Check it on every PDisk if you expect the default 3% threshold, and restart the PDisk after changing the control.
