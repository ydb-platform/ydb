# Storage Space Colors

A storage space color indicates the free-space headroom on a [PDisk](../../concepts/glossary.md#pdisk). Based on this color, {{ ydb-short-name }} reassigns tablet channels and progressively restricts writes while preserving data deletion and recovery operations.

A [VDisk](../../concepts/glossary.md#vdisk) reports a color based on the free space on its PDisk. A [storage group](../../concepts/glossary.md#storage-group) takes the worst color among the VDisks participating in the current write calculation.

## Thresholds and Reactions {#thresholds}

As free space decreases, the state changes from `GREEN` to `BLACK`. The table shows thresholds for the standard mode and for tight thresholds enabled by the `enable_tight_pdisk_space_colors` flag.

| Color | Free space: standard mode | Free space: tight thresholds | System reaction |
| --- | --- | --- | --- |
| `GREEN` | Above 13% | Above 3% | Normal state with no color-based restrictions. |
| `CYAN` | 10–13% | 2.3–3% | The first low-space level. No color-based restrictions yet. |
| `LIGHT_YELLOW` | 8–10% | 1.8–2.3% | {{ ydb-short-name }} requests tablet channel reassignment from the group when automatic reassignment is enabled. User writes continue. |
| `YELLOW` | 6.5–8% | 1.5–1.8% | {{ ydb-short-name }} stops ordinary user writes to the affected groups. Tablet channel reassignment continues. |
| `LIGHT_ORANGE` | 5–6.5% | 1.1–1.5% | System and unavoidable completion writes continue, while ordinary user writes are already stopped. |
| `PRE_ORANGE` | 3–5% | 0.6–1.1% | VDisk starts rejecting new ordinary user writes. System writes and data deletion continue. |
| `ORANGE` | 1–3% | 0.2–0.6% | The system starts restricting ordinary system writes. Recovery and data deletion operations continue. |
| `RED` | 0.1–1% | 0.1–0.2% | VDisk rejects ordinary writes, including system writes. Data deletion and certain unavoidable system operations are still possible. |
| `BLACK` | 0.1% or less | 0.1% or less | The system rejects writes when only minimal free space remains. |

The percentages are approximate and apply to the main data area of a PDisk. Minimum reserves for system operations, especially on small disks, and insufficient space in the system log can cause a transition at a higher free-space percentage. At an exact boundary, the more critical color applies. For example, the standard mode with 10% free space produces `LIGHT_YELLOW`.

Tight thresholds increase usable storage capacity but leave less time to react and less space for background processing. For their configuration, see [Tight PDisk space colors](tight-pdisk-space-colors.md). This mode is designed to work together with [Fresh compaction space projection](vdisk-fresh-space-projection.md) and [VDisk planned compaction](vdisk-planned-compaction.md).

## Diagnostics and Recovery {#diagnostics}

Storage group states and space usage are available on the **Storage** tab in [{{ ydb-ui-name }}](../../reference/ydb-ui/index.md). For general recommendations, see [Disk space](../../troubleshooting/performance/hardware/disk-space.md).

When freeing space or adding capacity restores sufficient headroom, the system automatically returns to less critical colors and removes the corresponding restrictions. For ways to free space, see [Freeing up space on physical devices](../../maintenance/manual/disk_end_space.md) and [Database storage exhaustion](../../maintenance/manual/database_storage_exhaustion.md).
