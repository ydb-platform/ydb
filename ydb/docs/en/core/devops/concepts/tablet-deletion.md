# Storage Reclamation After Tablet Deletion

After a tablet is permanently deleted, {{ ydb-short-name }} automatically removes its data and obsolete internal records from distributed storage. This reclaims occupied space and prevents metadata accumulation. No application changes or manual storage cleanup are required.

Cleanup runs in the background. Completing tablet deletion does not mean that disk usage decreases immediately.

## Configuration {#configuration}

The [`enable_collect_by_complete_deletion_block`](../../reference/configuration/feature_flags.md#functional-flags) flag is enabled by default. Keep it enabled for normal cluster operation.

You can disable the flag for a controlled rollback of this functionality:

```yaml
feature_flags:
  enable_collect_by_complete_deletion_block: false
```

Apply the configuration and restart the affected storage nodes. After the restart, check the effective value in the [resolved configuration](../../reference/configuration/feature_flags.md#check-availability).

Disabling the flag does not cancel tablet deletion or restore its data. Data removal continues, but some obsolete metadata can remain. After you re-enable the flag, subsequent background cleanup can remove that metadata.

## Monitoring Space Reclamation {#monitoring}

Use the [VDisk space usage report](../../contributor/vdisk-space-report.md) for the selected VDisk. The `Barriers` component shows the total space occupied by garbage collection metadata, while the other components show data and metadata that still occupy space.

Compare refreshed reports from before tablet deletion and after background processing. A decrease in `Barriers.AllocatedBytes` confirms an overall metadata reduction on the VDisk, but cannot attribute it to a specific tablet. A `NOTREADY` response means that no report has been collected yet. Occupied space can remain unchanged until background compaction finishes, so repeat the check after compaction.

Restarting a VDisk or BlobDepot does not restore deleted data. Cleanup continues after the restart.

An exact check of barriers for a specific tablet uses an internal API and is described in the [developer article](../../contributor/distributed-storage/tablet-deletion.md#verification).
