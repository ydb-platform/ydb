# VDisk Fresh Space Projection

This page describes the internal implementation of advance reservation for Fresh compaction. For operator configuration and observable effects, see [Fresh compaction space projection](../../devops/concepts/vdisk-fresh-space-projection.md).

## Estimation and Reservation {#reservation}

Small blobs initially reside in the VDisk recovery log and the in-memory Fresh structure without owning data chunks. Fresh [compaction](../../concepts/glossary.md#compaction) later writes them to level 0 [SSTs](../../concepts/glossary.md#sst), which require chunks allocated by [PDisk](../../concepts/glossary.md#pdisk).

On writable VDisks with Fresh compaction enabled, the mechanism estimates the chunks needed to compact accumulated Fresh data and reserves the missing chunks before accepting new client writes. A write can wait while PDisk processes the reservation.

| Situation | Result |
| --- | --- |
| The reservation fits the operation's limits | The VDisk continues normal write processing. |
| The reservation would cross the operation's free-space color limit | The VDisk returns `OUT_OF_SPACE` before logging its Fresh record. |
| Compaction uses less space than the conservative estimate | Unused chunks return to PDisk. |

`OUT_OF_SPACE` is the response of an individual VDisk. DSProxy records it as an error from that VDisk, while the final write result depends on the storage-group quorum.

Reserved chunks count as allocated immediately. Projection applies existing operation limits to current usage plus future Fresh output. Ordinary `USER` writes stop at `PRE_ORANGE`, while ordinary `SYSTEM` writes retain their higher limit up to `RED`. Garbage collection, unavoidable writes, and block updates use their own existing limits.

## Recovery and Subsystem Interactions {#lifecycle}

Advance reservations are runtime admission state and add no recovery-log or SST format. Fresh data rebuilt during recovery has no reservation attached. Its compaction obtains the required chunks on demand.

- **Huge blobs:** space for the Fresh index record is reserved before payload allocation. If this reservation is rejected, payload allocation does not start.
- **VDisk heap allocator:** the flags are independent. When metadata SST output uses a heap stripe instead of dedicated chunks, unused reservations return to PDisk.
- **Replication and recovery:** some internal writes intentionally bypass client-write admission so replication and recovery can continue.
- **Read-only VDisks and disabled Fresh compaction:** projection is not constructed because these VDisks do not produce new Fresh compaction output through this path.

## Internal Diagnostics {#diagnostics}

The **Fresh Admission** panel shows waiting operations, an active reservation with its color bound, and current refusals while its queue is nonempty. Refusal information is cleared when the queue drains.

- `BSVSFA01`: a Fresh admission reservation is requested.
- `BSVSFA02`: PDisk declines a Fresh admission reservation.
- `BSHC50`: compaction needs more chunks than were reserved in advance, which can happen after internal writes that bypass admission.

The [VDisk space usage report](../vdisk-space-report.md) helps inspect allocated space. Its independently sampled statistics are not a consistent admission-control snapshot.

## Source and Test Map {#sources}

| Area | Source |
| --- | --- |
| Flag and startup | [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto), [localrecovery_public.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/localrecovery/localrecovery_public.cpp) |
| Admission and color limits | [skeleton_fresh_admission.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.h), [skeleton_fresh_admission.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.cpp), [blobstorage_skeleton.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeleton.cpp), [skeleton_oos_logic.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_oos_logic.cpp) |
| Estimates and reservations | [fresh_output_estimate.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_output_estimate.h), [fresh_data.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_data.h), [fresh_segment.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_segment.h) |
| Compaction lifecycle | [blobstorage_hullactor.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.cpp), [blobstorage_hullcompactworker.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h) |

Unit tests cover estimation and reservation accounting in `fresh_output_estimate_ut.cpp` and `fresh_data_reservation_ut.cpp`; compaction, rejection, abort, and restart in `fresh_space_projection.cpp`; and huge-blob and heap-allocator interactions in `huge_space_admission.cpp` and `heap_allocator.cpp`. Test targets are `ydb/core/blobstorage/vdisk/hulldb/fresh/ut` and `ydb/core/blobstorage/ut_blobstorage`.
