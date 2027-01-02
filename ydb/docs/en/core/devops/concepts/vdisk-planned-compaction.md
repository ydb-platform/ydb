# VDisk Planned Compaction

VDisk planned compaction coordinates space reclamation when a [PDisk](../../concepts/glossary.md#pdisk) is running low on free space. It selects the most useful [compaction](../../concepts/glossary.md#compaction), reserves space for its output, and prevents concurrent jobs from exhausting the remaining space.

The mechanism is enabled by default and starts automatically under space pressure. Normal cluster operation requires no configuration.

## Observable Effects {#effects}

- In planned mode, a PDisk starts one new level compaction at a time. Jobs already in progress can finish. [Fresh compaction](vdisk-fresh-space-projection.md) runs independently.
- After sufficient free space is restored, VDisks return to independent compaction scheduling.
- Space is reclaimed gradually as jobs complete.

Monitor PDisk free-space colors and compaction progress on VDisk monitoring pages.

The `PDiskControls.CompactionAdmissionColor` immediate control sets the threshold that starts planned mode. Its default is `YELLOW`. Change this threshold only when planned mode needs to start earlier or later. Control changes apply without a restart.

## Disabling and Re-enabling {#configuration}

Keep `enable_vdisk_planned_compaction` enabled. Disabling it restores independent scheduling and increases the risk that concurrent compactions cannot finish under space pressure.

{% note warning %}

If `enable_tight_pdisk_space_colors` is enabled, [restore the standard thresholds](tight-pdisk-space-colors.md#disabling) and restart all storage nodes before disabling this safeguard. With tight thresholds, there may be too little free space to complete compaction without it.

{% endnote %}

```yaml
feature_flags:
  enable_vdisk_planned_compaction: false
```

Keep the flag value consistent for a PDisk and all VDisks it serves. Apply the configuration, restart the affected storage nodes, and check the [resolved configuration](../../reference/configuration/feature_flags.md#check-availability). Existing data requires no conversion.

The task-selection algorithm and internal thresholds are described in the [developer article](../../contributor/distributed-storage/vdisk-planned-compaction.md).
