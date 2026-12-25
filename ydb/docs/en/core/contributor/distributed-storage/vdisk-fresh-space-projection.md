# VDisk Fresh space projection

VDisk Fresh space projection is a low-space protection mechanism that reserves disk space for future compaction when a [VDisk](../../concepts/glossary.md#vdisk) accepts a write. It lets an individual VDisk reject its part of the write earlier with an `OUT_OF_SPACE` response if the space needed later would exceed that operation's free-space limit.

This matters because small blobs initially reside in the VDisk recovery log and the in-memory Fresh structure without owning data chunks. Fresh [compaction](../../concepts/glossary.md#compaction) later writes them to level 0 [SSTs](../../concepts/glossary.md#sst), which require chunks allocated by [PDisk](../../concepts/glossary.md#pdisk). Without projection, writes can accumulate this future demand while current free space still permits them. Projection checks the demand before admission, making low-space behavior more reliable and write outcomes clearer.

## Default behavior and write outcomes

The feature is enabled by default. On writable VDisks with Fresh compaction enabled, {{ ydb-short-name }} estimates the chunks needed to compact the accumulated Fresh data and reserves the missing chunks before accepting new client writes. A write can wait while PDisk processes the reservation.

The main outcomes are:

| Situation | Effect |
|---|---|
| The reservation fits the operation's limits | The VDisk continues normal write processing. |
| The reservation would cross the operation's free-space color limit | The VDisk responds to its part of the write with `OUT_OF_SPACE` before logging its Fresh record. |
| Compaction uses less space than the conservative estimate | Unused reserved chunks return to PDisk. |

`OUT_OF_SPACE` is the individual VDisk response, not necessarily the final result of the write to the storage group. DSProxy records it as an error from that VDisk. The write may still succeed through quorum or ultimately return `ERROR`.

PDisk space colors represent free-space thresholds. Projection preserves the existing policy for each operation, but applies it to current usage plus future Fresh output. Ordinary `USER` writes stop before the orange zone because PDisk refuses their new reservations at `PRE_ORANGE`. Ordinary `SYSTEM` writes retain their higher limit and stop before `RED`. Garbage collection can continue through `RED` because it frees space. Unavoidable writes and block updates also retain their existing, more permissive limits.

Reserved chunks count as allocated immediately. Operators can therefore see disk usage grow before compaction writes the final SSTs. This is expected: the space is already reserved for admitted writes, and unused reservations are released after compaction.

## Configuration: when to change it

Leave `enable_vdisk_fresh_space_projection` enabled for normal operation. Disable it only when you deliberately need the previous admission behavior, for example during diagnosis of an admission regression or a controlled rollback. Disabling removes early rejection and allows future compaction demand to accumulate again, so it is not a routine performance-tuning switch.

The protobuf flag is `EnableVDiskFreshSpaceProjection`, with configuration name `enable_vdisk_fresh_space_projection` and default value `true`. To disable the feature:

```yaml
feature_flags:
  enable_vdisk_fresh_space_projection: false
```

Check the resolved cluster configuration as described in the [feature-flag reference](../../reference/configuration/feature_flags.md#check-availability). The flag is marked `RequireRestart`: restart the affected storage-node processes to apply a changed value. Restarting only a VDisk retains the process-level flag value. During a rolling change, different storage nodes can temporarily use different admission behavior.

## Restart and rollback

The feature does not add a recovery-log or SST format, so disabling it requires no data conversion. Existing data remains readable after restart. Advance reservations are runtime admission state; Fresh data rebuilt during recovery has no reservation attached, and its compaction obtains the required chunks on demand.

With the flag disabled, new writes use the existing current-color checks and Fresh compaction reserves output chunks when it runs. Re-enabling the flag and restarting restores advance reservation for newly admitted writes. Neither transition requires deleting or rewriting existing data.

While `enable_tight_pdisk_space_colors` is enabled, keep both `enable_vdisk_fresh_space_projection` and `enable_vdisk_planned_compaction` enabled. Before disabling either protection, check the effective configured PDisk chunk-space thresholds, including any `ChunkBaseLimitPerMille` capacity override, and ensure sufficient free-space headroom. A nonzero override replaces the base percentage for tight and default thresholds, but while tight mode is enabled, its minimum chunk reserves still apply independently of the override. After leaving tight mode, the configured free-space reserve can therefore be smaller than in tight mode. To disable either protection, first set `enable_tight_pdisk_space_colors: false`, apply the configuration, and restart the storage-node processes. Only then disable the protection and restart the affected storage-node processes again. Disabling either protection alone does not change the PDisk thresholds.

## Operational interactions

- **Huge blobs:** the feature reserves space for the Fresh index record before payload allocation. If this reservation is rejected, huge-payload allocation does not start.
- **VDisk heap allocator:** `EnableVDiskHeapAllocator` is independent and can be enabled or disabled with projection. When metadata SST output uses a heap stripe instead of dedicated chunks, unused reserved chunks return to PDisk.
- **Replication and recovery:** some internal writes intentionally bypass client-write admission so replication and recovery can continue. Projection improves client-write control but is not an absolute cap on all future space use, so normal free-space monitoring remains necessary.
- **Read-only VDisks and disabled Fresh compaction:** projection is not constructed because these VDisks do not produce new Fresh compaction output through this path.

## Diagnostics

For unexpected `OUT_OF_SPACE` responses from a VDisk, inspect the VDisk monitoring page together with its PDisk space color. A rejection can occur before current payload usage alone reaches the usual threshold because future Fresh compaction output is already included.

The **Fresh Admission** panel shows waiting operations, an active chunk reservation with its color bound, and current reservation refusals while its queue is nonempty. Fresh Admission has no persistent refusal history: this refusal information is cleared when the queue drains. To investigate past refusals, search the storage-node logs for `BSVSFA02`. Relevant log markers are:

- `BSVSFA01`: a Fresh admission reservation is requested.
- `BSVSFA02`: PDisk declines a Fresh admission reservation.
- `BSHC50`: compaction needs more chunks than were reserved in advance, which can happen after internal writes that bypass admission.

The [VDisk space usage report](../vdisk-space-report.md) can help inspect allocated space. Its independently sampled statistics are not a consistent admission-control snapshot.

## Source and Test Map

| Area | Source |
|---|---|
| Flag and startup | [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto), [localrecovery_public.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/localrecovery/localrecovery_public.cpp) |
| Admission and color limits | [skeleton_fresh_admission.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.h), [skeleton_fresh_admission.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.cpp), [blobstorage_skeleton.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeleton.cpp), [skeleton_oos_logic.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_oos_logic.cpp) |
| Estimates and reservations | [fresh_output_estimate.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_output_estimate.h), [fresh_data.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_data.h), [fresh_segment.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_segment.h) |
| Compaction lifecycle | [blobstorage_hullactor.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.cpp), [blobstorage_hullcompactworker.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h) |

Unit tests cover estimation and reservation accounting in `fresh_output_estimate_ut.cpp` and `fresh_data_reservation_ut.cpp`; compaction, rejection, abort, and restart in `fresh_space_projection.cpp`; and huge-blob and heap-allocator interactions in `huge_space_admission.cpp` and `heap_allocator.cpp`. Test targets are `ydb/core/blobstorage/vdisk/hulldb/fresh/ut` and `ydb/core/blobstorage/ut_blobstorage`.
