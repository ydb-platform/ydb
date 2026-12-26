# Tight PDisk space colors

Tight PDisk space colors increase usable storage capacity by lowering the free-space thresholds used by [PDisk](../../concepts/glossary.md#pdisk). On large disks, the `enable_tight_pdisk_space_colors` feature flag lowers the first chunk-space threshold, `CYAN`, from 13% to 3% free space. This makes roughly 10 additional percentage points of disk capacity available before chunk-space pressure moves PDisk from `GREEN` to `CYAN`. Common-log pressure has separate thresholds and can independently change the PDisk color.

The tradeoff is a smaller free-space reserve for [compaction](../../concepts/glossary.md#compaction) and less time to react before {{ ydb-short-name }} reassigns tablet channels or restricts writes. Safe operation therefore requires two additional feature flags. This guide explains the capacity thresholds, dependency checks, activation, and rollback.

## Capacity thresholds {#thresholds}

PDisk colors show how much free capacity remains. `CYAN` is the first state after `GREEN`. At `LIGHT_YELLOW`, {{ ydb-short-name }} requests reassignment of the affected tablet channels to another storage group. At `YELLOW`, PDisk signals `USER` writers to stop. VDisk write admission is a separate layer: ordinary `USER` writes are still accepted through `LIGHT_ORANGE` and refused at `PRE_ORANGE`.

Use the following table to plan capacity and keep enough headroom for rollback. The tight threshold uses the percentage or the minimum chunk reserve, whichever keeps more free space.

| Color | Default reserve | Tight percentage | Minimum free chunks |
| --- | --- | --- | --- |
| `CYAN` | 13% + 8 chunks | 3% | 24 |
| `LIGHT_YELLOW` | 10% + 7 chunks | 2.3% | 20 |
| `YELLOW` | 8% + 6 chunks | 1.8% | 16 |
| `LIGHT_ORANGE` | 6.5% + 5 chunks | 1.5% | 14 |
| `PRE_ORANGE` | 5% + 4 chunks | 1.1% | 12 |
| `ORANGE` | 3% + 4 chunks | 0.6% | 8 |
| `RED` | 1% + 3 chunks | 0.2% | 4 |
| `BLACK` | 0.1% + 2 chunks | 0.1% | 2 |

On large disks, use the percentage for capacity planning. On small disks, the minimum chunk reserves take precedence to preserve space for compaction.

An existing nonzero `PDisk_<id>_ChunkBaseLimitPerMille` override takes precedence over the percentages in this table. Check that it is `0` before activation if your capacity plan assumes a 3% `CYAN` threshold. Changes to this override require a restart.

## Required feature flags {#prerequisites}

{% note warning %}

Enable `enable_tight_pdisk_space_colors` only together with `enable_vdisk_fresh_space_projection` and `enable_vdisk_planned_compaction`. Without these safeguards, the smaller free-space reserve can prevent compaction from completing.

{% endnote %}

The dependencies keep compaction possible when free space is low:

- `enable_vdisk_fresh_space_projection`: reserves capacity needed to process recently written [VDisk](../../concepts/glossary.md#vdisk) data.
- `enable_vdisk_planned_compaction`: coordinates compaction under space pressure and reserves the capacity it needs to finish.

Both dependency flags default to `true`. `enable_tight_pdisk_space_colors` defaults to `false`. All three flags require a restart. Configuration overrides can produce different values on different storage nodes, so verify every node instead of relying on the defaults.

### Verifying the effective configuration {#verify-configuration}

For nodes managed by dynamic configuration, generate the final configuration as described in [Generating final configurations](../configuration-management/configuration-v1/dynamic-config-selectors.md#selectors-resolve). To audit every selector combination without fetching node labels, run:

```bash
ydb admin config resolve --from-cluster --all
```

Use `--all` for a cluster-wide check. For a targeted check when you know the node's labels, replace `--all` with explicit labels. Repeat `--label` for every label used by selectors, for example:

```bash
ydb admin config resolve --from-cluster --label node_id=1001
```

Alternatively, `--node-id 1001` fetches labels from the node, but this requires `enable_get_node_labels: true`. This flag defaults to `false`.

Add the global CLI options required to connect to your cluster. In the command output, inspect `config.feature_flags` and confirm that both dependency flags are `true`. With `--all`, use `label_sets` to match each output document to its nodes. Check every configuration that applies to a storage node.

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

   Add the connection options required for your cluster. Configuration changes do not take effect until the storage nodes restart.

1. Wait for the rolling restart to complete. During the rollout, restarted nodes use the new thresholds while the remaining nodes use the previous thresholds. Complete the rollout before relying on the additional capacity throughout the cluster.

## Disabling and rollback {#disabling}

Treat rollback as a reduction in usable capacity. Before disabling tight space colors, check free space against the default reserves in the [threshold table](#thresholds). If a PDisk has used capacity that the default mode reserves, restoring those reserves can immediately trigger tablet-channel reassignment or write restrictions until enough space is freed.

To roll back the feature:

1. Set `enable_tight_pdisk_space_colors: false` and apply the configuration. Keep both dependency flags enabled.

1. Verify that the effective value is `false` on every storage node, then perform another storage-node rolling restart. The default thresholds take effect as the nodes restart, subject to any capacity override.

If you also need to disable either dependency flag, do so only after this restart has restored the default thresholds on every PDisk. Disabling Fresh space projection or planned compaction does not restore normal PDisk space thresholds automatically.

Free sufficient capacity before the restart. No data migration is required to disable the feature.
