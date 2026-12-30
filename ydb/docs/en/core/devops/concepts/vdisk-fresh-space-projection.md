# Fresh Compaction Space Projection

Fresh compaction space projection reserves disk space needed to process recent writes on a [VDisk](../../concepts/glossary.md#vdisk). Fresh is the part of a VDisk where such writes temporarily accumulate. The mechanism helps avoid accepting new data when its subsequent [compaction](../../concepts/glossary.md#compaction) could run out of space.

The feature is enabled by default and requires no configuration for normal operation.

## Effects on Writes and Disk Usage {#effects}

- A VDisk can reject its part of a write earlier with an `OUT_OF_SPACE` response. The overall write can still succeed through quorum or return an error.
- Disk usage can increase before compaction because space is reserved in advance. Unused reservations are released after compaction.
- The mechanism controls new client write admission but does not replace regular free-space monitoring.

For unexpected `OUT_OF_SPACE` responses, check PDisk free space and the **Fresh Admission** panel on the VDisk monitoring page. The panel shows currently waiting operations and reservation refusals. Search storage-node logs for `BSVSFA02` to investigate past refusals.

## Disabling and Re-enabling {#configuration}

Keep `enable_vdisk_fresh_space_projection` enabled. Disable it only to diagnose write-admission problems or perform a controlled rollback. After disabling, writes can again accumulate space requirements for future compaction.

```yaml
feature_flags:
  enable_vdisk_fresh_space_projection: false
```

Apply the configuration and restart the affected storage nodes. Check the effective value in the [resolved configuration](../../reference/configuration/feature_flags.md#check-availability). Re-enabling the flag and restarting restores advance reservation for new writes. Existing data requires no conversion.

{% note warning %}

If `enable_tight_pdisk_space_colors` is enabled, do not disable `enable_vdisk_fresh_space_projection` or `enable_vdisk_planned_compaction`. First ensure that free space is sufficient for the default thresholds, then disable tight thresholds, apply the configuration, and restart the storage nodes. Only then disable the selected safeguard and perform another restart.

{% endnote %}

The internal estimation and reservation design is described in the [developer article](../../contributor/distributed-storage/vdisk-fresh-space-projection.md).
