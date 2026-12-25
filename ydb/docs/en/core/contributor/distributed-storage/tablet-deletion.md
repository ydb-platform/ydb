# Tablet Deletion Garbage Collection

Tablet deletion garbage collection is a storage cleanup process that reclaims storage occupied by a YDB tablet's data and metadata after the tablet is permanently deleted. This page describes the deletion markers, cleanup in VDisk and BlobDepot, configuration, recovery, and feature flag rollback.

The mechanism applies to [VDisk](../../concepts/glossary.md#vdisk), which stores blob parts and indexes for a physical storage group, and [BlobDepot](../../concepts/glossary.md#blob-depot), a system tablet that serves virtual storage groups.

## Deletion Markers

When [Hive](../hive.md) permanently deletes a tablet, it writes a block with the maximum 32-bit generation, `Max<ui32>()`, to the tablet's storage groups. A VDisk block is a persistent record that rejects writes at or below its blocked generation. The maximum-generation block is therefore a permanent tombstone: it covers every channel and prevents any later ordinary write for that tablet.

Hive then issues a complete-deletion garbage collection command with maximum generation and step. This command creates the final hard barrier for a tablet channel. Garbage collection barriers are per-channel metadata that define which blobs can be discarded. Soft barriers discard blobs without a `Keep` flag, while hard barriers discard all covered blobs regardless of that flag.

The permanent block alone is sufficient to identify every blob of the deleted tablet as garbage. Cleanup can therefore start without waiting for the final hard barrier.

## VDisk Cleanup

VDisk updates its deleted-tablet state whenever it applies a maximum-generation block, including during log replay, synchronization, and startup recovery. Compaction uses this state as follows:

- LogoBlobs compaction can discard every data and index record for the tablet on every channel. A `Keep` flag cannot preserve a blob after complete tablet deletion.
- With `enable_collect_by_complete_deletion_block` enabled, Barriers compaction discards all soft and hard barrier records for the tablet. Barriers that arrive after deletion are omitted from the active barrier view and can be discarded by a later compaction.
- Blocks compaction merges block records but never discards them. The maximum-generation block remains as the persistent deletion tombstone.

The block makes blob records eligible for collection, but does not synchronously release their disk space. Physical space is reclaimed by subsequent LogoBlobs and Barriers compactions and by huge blob cleanup. Garbage collection starts only after VDisk recovery has completed.

## BlobDepot Cleanup

BlobDepot schedules the same block-driven cleanup when it commits, loads, or assimilates a maximum-generation block. After its data is loaded, BlobDepot scans the tablet's complete key range across all channels in a single logical operation. The scan processes up to 10,000 keys per LocalDB transaction and continues in follow-up transactions. It ignores `Keep` flags because complete deletion has hard-barrier semantics.

Deleted keys enter the regular BlobDepot trash pipeline, which removes the corresponding blobs from underlying storage groups or S3-compatible storage. If BlobDepot restarts before the scan finishes, loading the retained block schedules the purge again and processing continues from the persisted state.

With `enable_collect_by_complete_deletion_block` enabled, the final cleanup transaction also deletes all per-channel barrier records for the tablet. Retried garbage collection commands and barriers received during decommissioning cannot recreate these records. With the flag disabled, block-driven data cleanup still runs, while barrier records follow the regular barrier processing rules, including the final hard barrier from Hive.

## Feature Flag and Restart Behavior

The [`enable_collect_by_complete_deletion_block`](../../reference/configuration/feature_flags.md#functional-flags) flag controls barrier removal. It is enabled by default and declared with `(RequireRestart) = true` in `feature_flags.proto`:

```yaml
feature_flags:
  enable_collect_by_complete_deletion_block: true
```

Changing the flag requires a cluster restart. VDisk reads the flag while initializing local recovery. BlobDepot reads it when the BlobDepot tablet is activated. After the restart, [generate the final configuration](../../devops/configuration-management/configuration-v1/dynamic-config-selectors.md#selectors-resolve) to check the effective value on the relevant nodes.

Block-driven data deletion remains active with either flag value. Disabling the flag after barriers have been removed does not recreate them. The retained block preserves the deletion tombstone across restarts, and recovery rebuilds the deleted-tablet state from it, so collected data cannot reappear. If the flag is enabled again, later compactions can remove any barriers that remain.

Only a `Max<ui32>()` generation block triggers this cleanup. An ordinary generation block does not authorize bulk deletion because the tablet can continue operating in a later generation.

## Source and Test Map

- [blobstorage.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/base/blobstorage.h): definition of the complete tablet deletion block.
- [hulldb_recovery.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/recovery/hulldb_recovery.cpp): deleted-tablet state during block replay and startup recovery.
- [barriers_essence.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_essence.cpp) and [barriers_tree.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_tree.cpp): VDisk blob and barrier retention decisions.
- [blocks.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/blocks.cpp), [data.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/data.cpp), and [garbage_collection.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/garbage_collection.cpp): BlobDepot data purge and barrier cleanup.
- [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto): flag declaration, default, and restart requirement.

Unit tests in `barriers_tree_ut.cpp` cover deletion across channels, block retention, bulk recovery marking, and late barriers with both flag values. Integration-style unit tests in `ut_blobstorage/gc.cpp` cover VDisk restart, replication, compaction, and rollback after barrier removal. Tests in `ut_blobstorage/blob_depot.cpp` cover BlobDepot purge, retried final barriers, tablet restart, and behavior with barrier removal disabled.

## See Also

- [{#T}](../distributed-storage.md)
- [{#T}](../vdisk-space-report.md)
- [{#T}](../../reference/configuration/feature_flags.md)
