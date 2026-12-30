# Storage Space Colors

A storage space color indicates the free-space headroom on a [PDisk](../../concepts/glossary.md#pdisk) and helps {{ ydb-short-name }} respond before storage is exhausted. These colors show when to add capacity or move workload, and when the system starts restricting writes.

A [VDisk](../../concepts/glossary.md#vdisk) reports a color based on the free space on its PDisk. A [storage group](../../concepts/glossary.md#storage-group) takes the worst color among its VDisks.

## Thresholds and Reactions {#thresholds}

As free space decreases, the state changes from `GREEN` to `BLACK`. The table shows thresholds for the standard mode and for tight thresholds enabled by the `enable_tight_pdisk_space_colors` flag.

| Color | Free space: standard mode | Free space: tight thresholds | Reaction and recommendations |
| --- | --- | --- | --- |
| `GREEN` | Above 13% | Above 3% | Normal state with no color-based restrictions. |
| `CYAN` | 10–13% | 2.3–3% | Early warning. Plan to free space or add capacity. |
| `LIGHT_YELLOW` | 8–10% | 1.8–2.3% | {{ ydb-short-name }} requests tablet channel reassignment when automatic reassignment is enabled. Start moving workload away from the group. |
| `YELLOW` | 6.5–8% | 1.5–1.8% | Ordinary user writes to the affected groups stop. Move the workload away and free space. |
| `LIGHT_ORANGE` | 5–6.5% | 1.1–1.5% | User writes are already stopped. System and unavoidable completion writes are still allowed. |
| `PRE_ORANGE` | 3–5% | 0.6–1.1% | VDisk rejects new ordinary user writes. System writes and data deletion are still possible. |
| `ORANGE` | 1–3% | 0.2–0.6% | Ordinary system writes start to be restricted. Operations required for recovery and data deletion remain available. |
| `RED` | 0.1–1% | 0.1–0.2% | VDisk rejects ordinary writes, including system writes. Data deletion and certain unavoidable system operations are still possible. |
| `BLACK` | 0.1% or less | 0.1% or less | Writes are rejected. Immediate administrator intervention is required. |

The percentages are approximate and apply to the main data area of a PDisk. Minimum reserves for system operations, especially on small disks, and insufficient space in the system log can cause a transition at a higher free-space percentage. At an exact boundary, the more critical color applies. For example, the standard mode with 10% free space produces `LIGHT_YELLOW`.

Tight thresholds increase usable storage capacity but leave less time to react and less space for background processing. For their configuration, see [Tight PDisk space colors](tight-pdisk-space-colors.md). Use this mode only together with [Fresh compaction space projection](vdisk-fresh-space-projection.md) and [VDisk planned compaction](vdisk-planned-compaction.md).

## Diagnostics and Recovery {#diagnostics}

Check storage group states and space usage on the **Storage** tab in [{{ ydb-ui-name }}](../../reference/ydb-ui/index.md). For general recommendations, see [Disk space](../../troubleshooting/performance/hardware/disk-space.md).

To free space, delete unused data or add capacity. For procedures, see [Freeing up space on physical devices](../../maintenance/manual/disk_end_space.md) and [Database storage exhaustion](../../maintenance/manual/database_storage_exhaustion.md).
