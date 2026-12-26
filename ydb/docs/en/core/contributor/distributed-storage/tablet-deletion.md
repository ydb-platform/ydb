# Tablet Deletion Garbage Collection

Tablet deletion garbage collection is a background process in YDB [distributed storage](../distributed-storage.md) that removes data and obsolete metadata after a tablet is permanently deleted. It allows data reclamation to start earlier, reduces storage occupied by obsolete metadata, and requires no application changes or manual storage cleanup.

Previously, deleting a tablet could leave numerous garbage collection barriers on [VDisk](../../concepts/glossary.md#vdisk). A barrier is an internal metadata record that tells storage which old blobs can be removed. These barriers were no longer useful after complete tablet deletion, but could remain and occupy space. The new mechanism removes obsolete barriers belonging to the deleted tablet while preserving the permanent block that marks the deletion.

This page describes what users and operators observe, the default configuration, and restart and rollback behavior.

## What Users and Operators Observe

- **Earlier data reclamation.** Hive still sends and waits for the final garbage collection requests, but VDisk and [BlobDepot](../../concepts/glossary.md#blob-depot) can begin data cleanup as soon as permanent deletion is recorded.
- **Less obsolete metadata.** Background cleanup removes obsolete garbage collection barriers for the deleted tablet, reducing metadata that would otherwise accumulate.
- **Asynchronous space reclamation.** Completing tablet deletion does not guarantee an immediate reduction in disk usage. Space occupied by data and metadata is returned as background cleanup and compaction progress.

Operators can use the [VDisk space usage report](../vdisk-space-report.md) to inspect space held by barrier indexes and data eligible for garbage collection. Disk usage can remain elevated until background processing finishes.

## Configuration

The [`enable_collect_by_complete_deletion_block`](../../reference/configuration/feature_flags.md#functional-flags) flag is enabled by default, so most clusters require no additional configuration. An explicitly configured value overrides the default. Configuration is needed only to change the default behavior or to re-enable barrier cleanup after it was explicitly disabled.

To enable barrier cleanup explicitly:

```yaml
feature_flags:
  enable_collect_by_complete_deletion_block: true
```

Changing the flag requires a cluster restart. After the restart, [generate the final configuration](../../devops/configuration-management/configuration-v1/dynamic-config-selectors.md#selectors-resolve) to check the effective value on the relevant nodes.

Data deletion continues even with the flag disabled, but dedicated barrier cleanup is disabled and obsolete metadata can remain.

## Restart, Rollback, and Data Safety

- **Service restarts.** The permanent deletion marker is persisted. Data cleanup continues after a VDisk or BlobDepot restart, and deleted data does not become visible again.
- **Disabling the flag.** Previously removed barriers and data are not restored. Remaining barriers can stay, but the retained deletion block continues to prevent deleted data from reappearing.
- **Re-enabling the flag.** Later background cleanup can remove remaining barriers. No additional action is required for tablets whose cleanup has already finished.

Only permanent deletion initiated by [Hive](../hive.md) triggers this process. Hive records a `Max<ui32>()` generation block as the durable deletion marker. Ordinary generation blocks do not trigger bulk deletion because the tablet can continue operating in a later generation. Changing the flag cannot undelete a tablet or restore its data.

## Source and Test Map

- [blobstorage.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/base/blobstorage.h): definition of the complete tablet deletion block.
- [hulldb_recovery.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/recovery/hulldb_recovery.cpp): deleted-tablet state during block replay and startup recovery.
- [barriers_essence.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_essence.cpp) and [barriers_tree.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/barriers/barriers_tree.cpp): VDisk blob and barrier retention decisions.
- [blocks.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/blocks.cpp), [data.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/data.cpp), and [garbage_collection.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blob_depot/garbage_collection.cpp): BlobDepot data purge and barrier cleanup.
- [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto): flag declaration, default, and restart requirement.

Unit tests in `barriers_tree_ut.cpp`, `ut_blobstorage/gc.cpp`, and `ut_blobstorage/blob_depot.cpp` cover cleanup across channels, restarts, replication, compaction, both flag values, and rollback after barrier removal.
