# Tablet Deletion Garbage Collection

This page describes the internal contract for data and barrier cleanup after permanent tablet deletion. For flag configuration and operational monitoring, see [Storage reclamation after tablet deletion](../../devops/concepts/tablet-deletion.md).

## Permanent Deletion Marker {#deletion-marker}

Each new tablet leader starts in a new generation. A generation block prevents writes on behalf of older generations. An ordinary block does not mean tablet deletion because the tablet can continue operating in a later generation.

When [Hive](../hive.md) permanently deletes a tablet, it records a block with the maximum possible generation number, `Max<ui32>()`. This permanent marker means that no later generation will exist. VDisk and [BlobDepot](../../concepts/glossary.md#blob-depot) use it to remove the tablet's data. The permanent block is retained even when obsolete barriers are discarded.

## Data and Barrier Cleanup {#cleanup}

Hive sends final garbage collection requests and waits for their completion. Once the permanent marker is recorded, VDisk and BlobDepot can begin data removal. If `enable_collect_by_complete_deletion_block` is enabled, background processing also removes the deleted tablet's obsolete barriers. Without this flag, data is removed but the corresponding barriers are retained.

Removed data and barriers are not restored by a restart or by disabling the flag. Re-enabling the flag lets subsequent cleanup remove remaining barriers. Physical space reclamation depends on subsequent compaction.

## Checking Barriers for a Specific Tablet {#verification}

This diagnostic procedure uses the internal VDisk actor API and is intended for development and debugging.

1. Wait for the successful final garbage collection request for the selected tablet and channel. If no final barrier existed, its absence during the later check does not prove cleanup.
2. Distinguish two results. An index query checks logical barrier removal, while the space it occupied is reclaimed only after compaction of the `Blocks` and `Barriers` indexes.
3. Send `TEvVGetBarrier` to the selected VDisk for the tablet's hard barrier with the maximum generation number. An `OK` response with an empty `Keys` list means that this barrier has been logically removed. If the barrier remains while the flag is enabled, check whether background processing has finished and repeat the query.
4. To check physical space reclamation, wait for compaction and force a refresh of the [VDisk space usage report](../vdisk-space-report.md). `NOTREADY` means that no report has been collected yet. `Barriers` values are aggregated across all tablets, so they cannot verify removal of a specific tablet's barrier.

The `CompleteDeletionBlockSurvivesBarrierRemovalRollback` scenario in `ydb/core/blobstorage/ut_blobstorage/gc.cpp` shows a `TEvVGetBarrier` request and checks both flag values, compaction, and restart.

## Source and Test Map {#sources}

- [blobstorage.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/base/blobstorage.h): definition of the complete tablet deletion block.
- [hulldb_recovery.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/recovery/hulldb_recovery.cpp): deleted-tablet state during block replay and startup recovery.
- [barriers_essence.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_essence.cpp) and [barriers_tree.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_tree.cpp): VDisk blob and barrier retention decisions.
- [blocks.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/blocks.cpp), [data.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/data.cpp), and [garbage_collection.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/garbage_collection.cpp): BlobDepot data purge and barrier cleanup.
- [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto): flag declaration, default, and restart requirement.

Unit tests in `barriers_tree_ut.cpp`, `ut_blobstorage/gc.cpp`, and `ut_blobstorage/blob_depot.cpp` cover cleanup across channels, restarts, replication, compaction, both flag values, and rollback after barrier removal.
