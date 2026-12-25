# VDisk Fresh space projection

VDisk Fresh space projection is a write-admission mechanism that accounts for future disk usage when a [VDisk](../../concepts/glossary.md#vdisk) accepts data. It reserves [PDisk](../../concepts/glossary.md#pdisk) chunks for the [SSTs](../../concepts/glossary.md#sst) that Fresh compaction will later write, and rejects a write with `OUT_OF_SPACE` if the reservation would violate that operation's free-space color limit.

Fresh is the in-memory part of the VDisk Hull [LSM tree](../../concepts/glossary.md#lsm-tree). Small blobs are initially written to the VDisk recovery log and stored in Fresh without owning data chunks. Fresh-segment [compaction](../../concepts/glossary.md#compaction) later writes their current representation to level 0 SSTs. Without projection, substantial future chunk usage can accumulate while the current PDisk space color still permits writes. Projection moves this space check to write admission.

## Admission and reservation

The VDisk Skeleton admits an operation only after the target Fresh segment holds enough reserved chunks for its existing records, all admitted records still in flight, and the new operation. This applies independently to the `LogoBlobs`, `Blocks`, and `Barriers` databases.

For each operation, Skeleton calculates an upper bound on Fresh compaction output. The estimate includes index entries, inline blob data, huge-blob references, alignment, SST metadata, and possible unused space at chunk boundaries. Its geometry comes from the PDisk chunk size, PDisk append block size, `HullSstSizeInChunksFresh`, and the storage group's part count.

Admission proceeds as follows:

1. Skeleton compares the estimated output with chunks already reserved for the current Fresh segment.
2. If chunks are missing, Skeleton asks PDisk to reserve exactly the shortfall. The request carries the operation's color bound and allocation purpose.
3. The operation waits for the PDisk result. Waiting operations and operations behind them are processed in arrival order, with one reservation request in flight per VDisk.
4. If PDisk grants the request, Skeleton associates the chunks with the segment and continues the operation's recovery-log path. If PDisk returns `OUT_OF_SPACE`, Skeleton refuses the operation before that path writes its Fresh record.

An admitted operation remains charged against the reservation until each of its log records reaches Fresh or is abandoned. A write that would make a segment exceed one SST rotates the segment first when the previous compaction allows it. Rotation waits for records in flight with assigned log sequence numbers (LSNs), so every record lands in the segment against which it was admitted.

## Space-color limits

The reservation bound mirrors the existing out-of-space check for the same operation. Consequently, the decision includes the chunks needed for future Fresh compaction instead of considering only current physical usage.

| Operation | PDisk color at which reservation is refused |
|---|---|
| Ordinary `USER` put | `PRE_ORANGE` |
| Ordinary `SYSTEM` put | `RED` |
| Unavoidable `USER` put with `IgnoreBlock` or a garbage-collection zero entry | `RED` |
| Unavoidable `SYSTEM` put with `IgnoreBlock` or a garbage-collection zero entry | `BLACK` |
| New tablet-generation block record | `RED` |
| Update of an existing block record | `BLACK` |
| Garbage-collection command | `BLACK` |

Ordinary user writes therefore stop before the orange zone, while ordinary system writes can continue through `ORANGE` but stop before `RED`. Garbage collection can continue through `RED` because it reclaims space. Its reservation is marked as housekeeping and is not held back by the static group reserve.

Reservations preserve the `User`, `System`, or `Maintenance` allocation purpose of the operation. For example, a defragmentation rewrite uses the maintenance reserve. In a `VMultiPut`, items can have different color bounds. Skeleton tries the strictest applicable bound, marks only the bound items as refused after a PDisk refusal, and retries the remaining items at their next bound.

Local color checks include the projected allocation. Checks based on other VDisks in the group still use their current reported colors because no remote Fresh reservation is made by the local VDisk.

## Chunk lifecycle

Reserved chunks immediately count as allocated in PDisk free-space accounting. They remain associated with the Fresh segment when it rotates out of the current position. The old segment keeps the chunks required by its output estimate, and the new current segment receives the surplus.

Fresh compaction takes the segment's reserved chunks before writing. It commits chunks used by SST output and returns unused chunks to PDisk. If compaction aborts, it returns the chunks allocated to that attempt. The same Fresh segment remains available for retry, and a later attempt reserves the chunks it needs. Original recovery-log records remain intact until a successful compaction commits its result.

The association between a Fresh segment and its advance reservations is runtime state. After a VDisk restart, local recovery rebuilds Fresh from persisted recovery-log and SST state, and Skeleton creates a new admission gate. A recovered segment has no admission-era reservation attached, so its compaction reserves missing chunks on demand as housekeeping. Data that was already committed remains readable after restart.

## Interactions and limits

### Huge blobs

Projection reserves space for a huge blob's Fresh index record before Skeleton sends the blob data to the huge allocator. Payload allocation remains the responsibility of the huge allocator, which applies the same data-kind color bound and allocation purpose. If the index reservation is refused, payload allocation does not start.

A huge-blob index can be admitted before its data write completes and before it receives a log sequence number. Rotation can carry such unsequenced admissions and sufficient reserved chunks into the new current segment. Once an index receives its sequence number, rotation waits for it like any other record in flight.

### VDisk heap allocator

Fresh space projection and `EnableVDiskHeapAllocator` are independent. Projection can operate with the heap allocator enabled or disabled.

When the heap allocator writes a small `Blocks` or `Barriers` Fresh SST into a heap stripe, the whole chunks reserved during admission are not used for that SST. Compaction returns them to PDisk after finishing. Huge blob payload allocation also remains separate from the Fresh index reservation.

### Writers that bypass admission

Local synchronization data, Anubis/Osiris records, recovered huge blobs, and detected phantom blobs enter Fresh without waiting at the client-write admission gate. This preserves replication and recovery progress. Their records still contribute to the segment's output estimate and consume its reservation. If these records make the estimate exceed the reserved chunks, Fresh compaction requests the shortfall as housekeeping.

Advance reservation therefore bounds admitted client writes rather than imposing a single hard reservation limit on every internal writer. The output estimate is deliberately conservative because compaction can merge blob parts, remove garbage, and pack records differently. Rounding SST output to whole chunks can also reserve more space than the final SST uses. Compaction releases the unused balance.

Projection is constructed only for writable VDisks with Fresh compaction enabled. A read-only VDisk or a configuration with Fresh compaction disabled has no future Fresh output to reserve through this gate.

## Configuration

The protobuf feature flag is `EnableVDiskFreshSpaceProjection`. Its configuration name is `enable_vdisk_fresh_space_projection`, and its default value in this version is `true`:

```yaml
feature_flags:
  enable_vdisk_fresh_space_projection: true
```

The flag is marked `RequireRestart`. Restart the affected VDisks, normally through their storage-node restart, so local recovery reconstructs Hull with the selected setting. Check the resolved cluster configuration as described in the [feature-flag reference](../../reference/configuration/feature_flags.md#check-availability).

Setting the flag to `false` disables advance admission reservations after restart. New writes use the existing current-color admission checks, and Fresh compaction reserves output chunks when it runs. Existing data requires no conversion because the mechanism does not add a recovery-log or SST format. After the flag is enabled again, advance reservation applies to writes admitted after the restart. Fresh segments rebuilt by recovery without attached reservations use on-demand compaction reservation.

During a rolling configuration change or restart, different VDisks can temporarily use different admission behavior. Each running VDisk applies the flag value selected when its Hull context was constructed.

## Diagnostics

The VDisk monitoring page includes a **Fresh Admission** panel when the gate is active. It shows the number of waiting operations, an in-flight chunk reservation with its color bound, and recently refused reservation bounds. Fresh segment details expose reserved chunk counts, records in flight, unsequenced records, and pending rotation.

Relevant log markers are:

- `BSVSFA01`: Skeleton requests chunks for Fresh admission.
- `BSVSFA02`: PDisk declines a Fresh admission reservation.
- `BSHC50`: Fresh compaction needs more chunks than were reserved in advance, which can occur after writes that bypass admission.

The [VDisk space usage report](../vdisk-space-report.md) can help inspect allocated space, but its independently sampled statistics are not an admission-control snapshot.

## Source and test map

| Area | Source |
|---|---|
| Feature flag and default | [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto) |
| Startup condition | [localrecovery_public.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/localrecovery/localrecovery_public.cpp) |
| Client-write admission and queues | [skeleton_fresh_admission.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.h), [skeleton_fresh_admission.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_fresh_admission.cpp), [blobstorage_skeleton.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/blobstorage_skeleton.cpp) |
| Operation color bounds | [skeleton_oos_logic.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/skeleton/skeleton_oos_logic.cpp) |
| Output upper bound | [fresh_output_estimate.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_output_estimate.h) |
| Segment reservation and rotation | [fresh_data.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_data.h), [fresh_segment.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hulldb/fresh/fresh_segment.h) |
| Compaction ownership, commit, and abort | [blobstorage_hullactor.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.cpp), [blobstorage_hullcompactworker.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h) |

Focused unit tests cover output geometry and reservation accounting in `fresh_output_estimate_ut.cpp` and `fresh_data_reservation_ut.cpp`. VDisk-level unit tests in `fresh_space_projection.cpp` cover reserved-chunk compaction, batches, abort and restart, and user-write rejection before the orange zone. `huge_space_admission.cpp` covers huge-blob index admission and allocation purposes, while `heap_allocator.cpp` covers interaction with heap-stripe metadata SSTs. The Fresh test target is `ydb/core/blobstorage/vdisk/hulldb/fresh/ut`; the VDisk-level tests are in `ydb/core/blobstorage/ut_blobstorage`.

## See also

- [{#T}](../distributed-storage.md)
- [{#T}](../vdisk-space-report.md)
- [Feature flags](../../reference/configuration/feature_flags.md)
