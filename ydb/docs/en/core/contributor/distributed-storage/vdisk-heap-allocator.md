# VDisk heap allocator

The VDisk heap allocator is an optional space-allocation mechanism that stores large binary records and small metadata segments in variable-size contiguous extents inside [PDisk](../../concepts/glossary.md#pdisk) chunks. It reduces the unused space left by fixed-size allocation slots. This page describes allocation and defragmentation, configuration, restart and rollback behavior, monitoring, and implementation tests.

## Allocation {#allocation}

By default, the Huge allocator divides each chunk into slots of a fixed size selected from a size class. A [LogoBlob](../../concepts/glossary.md#logoblob) large enough for the Huge allocator occupies a whole slot even when its payload is smaller than that slot. The unused suffix of the slot is internal fragmentation.

On a selected [VDisk](../../concepts/glossary.md#vdisk), the heap allocator adds a stripe heap alongside the existing size-class heap. A *stripe* is a contiguous extent whose offset and length are aligned to the PDisk `AppendBlockSize`. Multiple stripes belonging to different data types can share one chunk.

Hull, the VDisk indexed storage layer, compacts recently accumulated fresh records and existing SST levels into new SSTs. Planned compaction reserves its output chunks in advance.

The heap allocator places data as follows:

| Data | Placement on a selected VDisk |
| --- | --- |
| Huge blobs | Variable-size stripes. |
| Blocks SSTs containing tablet-generation locks | Stripe output from fresh and non-planned level compaction. |
| Barriers SSTs containing garbage-collection barriers | Stripe output from fresh and non-planned level compaction. |
| LogoBlob [SSTs](../../concepts/glossary.md#sst) | Dedicated chunks, as before. |
| Planned Blocks and Barriers compaction output | Dedicated chunks, because planned metadata compaction reserves whole chunks rather than stripe extents. |

For Blocks and Barriers, an SST writer reserves a stripe using `HeapAllocatorMaxSstInBytes`, which is 1 MiB by default. After the SST is written, the allocator releases the unused tail of the reservation and records the actual extent in the Hull commit.

Stripe allocation follows these steps:

1. Round the requested size up to `AppendBlockSize`.
2. Select the smallest free extent size that can hold the request. Among extents of that size, prefer the chunk with the least free space.
3. If no existing extent fits, take a free chunk from the size-class heap and allocate the stripe at its beginning. If no free chunk is available, the write follows the regular VDisk chunk-allocation and out-of-space path.

Freeing adjacent stripes coalesces their extents into one free interval. When the last occupied stripe in a chunk is freed, the empty chunk returns to the size-class heap. Variable-size allocation removes size-class rounding apart from append-block alignment, but free intervals can still become too small or too scattered for later requests. Defragmentation addresses this external fragmentation.

Enabling the allocator does not migrate existing data. Size-class and stripe extents can coexist on one VDisk, and different VDisks in the same storage group can use different allocation modes. The blob protocol and group layout do not change.

## Defragmentation {#defragmentation}

The existing VDisk defragmentation scheduler handles stripe chunks as well as size-class chunks. It uses Hull snapshots and garbage-collection barriers to distinguish live data from obsolete records, then works in bounded quanta:

1. Scan huge-blob records and include Blocks and Barriers SST extents in stripe-chunk occupancy. This prevents metadata bytes from being treated as reclaimable huge-blob space.
2. Estimate the minimum chunk count needed for live stripe bytes and select sparsely occupied chunks whose contents can fit into fewer chunks.
3. Lock selected chunks against new allocations and rewrite useful huge blobs through VDisk write requests, which publish the new addresses in Hull. Compact affected LogoBlob indexes when required to release old references.
4. Return a chunk to the size-class heap after its last stripe is freed.

Blocks and Barriers SSTs have their own index lifecycle. Defragmentation accounts for their extents, while their normal compaction rewrites the SSTs and releases old stripes. A manual `VDefrag` request uses the same scan and rewrite mechanism as scheduled defragmentation.

Defragmentation adds disk reads and writes because it moves live data. The scheduler applies its fragmentation thresholds and limits the number of chunks processed concurrently.

## Configuration {#configuration}

The allocation mode is selected independently for each VDisk when that VDisk starts. Stripe allocation requires both the feature flag and a leading-disk count greater than the VDisk's order number in its group.

| Setting | Default | Purpose |
| --- | --- | --- |
| `feature_flags.enable_vdisk_heap_allocator` | `false` | Permits stripe allocation. Its protobuf name is `EnableVDiskHeapAllocator`, and it is marked `RequireRestart`. |
| `blob_storage_config.vdisk_heap_allocator_num_leading_disks` | `0` | Selects VDisks with order numbers from 0 through N-1 in every group. |
| Per-pool `VDiskHeapAllocatorNumLeadingDisks` | Inherits the global count | Replaces the global count for one storage pool, including an explicit value of 0. |

The following configuration fragment enables the allocator only for order number 0 in each group:

```yaml
feature_flags:
  enable_vdisk_heap_allocator: true
blob_storage_config:
  vdisk_heap_allocator_num_leading_disks: 1
```

A count of 0 selects no VDisks. A count greater than or equal to the group size selects all VDisks in the group. The count alone cannot enable stripe allocation while the feature flag is false.

Follow the [feature-flag configuration procedure](../../reference/configuration/feature_flags.md#configuration) and perform the required storage-node restart. Later changes to a global or per-pool count take effect at each VDisk's next start. Updating these settings does not restart a running VDisk or change the mode it has already latched.

To override the count for a storage pool, use [YDB DSTool](../../reference/ydb-dstool/index.md) with its [connection and authentication](../../reference/ydb-dstool/connect.md) configured. For example, this command selects the first VDisk in every group of `/Root/testdb:ssd`:

```bash
ydb-dstool pool set --pool-name /Root/testdb:ssd --vdisk-heap-allocator-num-leading-disks 1
```

To remove the override and inherit the global count again:

```bash
ydb-dstool pool set --pool-name /Root/testdb:ssd --reset-vdisk-heap-allocator-num-leading-disks
```

Run `ydb-dstool pool list` to inspect the per-pool `VDiskHeapAllocatorNumLeadingDisks` value. Generate the [final node configuration](../../reference/configuration/feature_flags.md#check-availability) to check the effective feature flag, then restart the affected VDisks and verify their mode through monitoring.

## Restart and rollback {#restart-and-rollback}

Reading stripe data does not depend on the current allocation mode. A VDisk started with the feature flag disabled or excluded by the leading-disk count continues to read existing stripes, but directs new huge-blob and metadata allocations to the size-class heap or dedicated chunks.

During local recovery, VDisk restores both allocators. It reconstructs stripe-chunk ownership from the HugeKeeper entry point and recovery log, derives occupied stripe extents from recovered Hull references, and returns unreferenced chunks to the size-class heap. This recovery also runs when new stripe allocation is disabled.

Disabling the feature does not synchronously convert existing stripe data to size-class slots. Normal compaction and defragmentation can rewrite it over time. A binary rollback target must support reading every on-disk format still present on the VDisk, including stripe extents. Turning off the feature flag alone does not make existing data compatible with a YDB version that lacks stripe-format read support.

## Monitoring {#monitoring}

Each initialized VDisk publishes a mutually exclusive pair of dynamic counters:

- `HeapAllocatorStripe = 1` and `HeapAllocatorSizeClass = 0` indicate stripe allocation.
- `HeapAllocatorSizeClass = 1` and `HeapAllocatorStripe = 0` indicate size-class allocation.

The [VDisk space usage report](../vdisk-space-report.md#stripe-heap) exposes `StripeHeap` capacity, used, free, and locked-free bytes. Its component breakdown attributes huge-blob and metadata extents in shared stripe chunks to their owning Hull components. Use this report to inspect retained stripe data after changing the allocation mode.

## Source and tests {#source-and-tests}

| Area | Source |
| --- | --- |
| Stripe allocation and free-extent coalescing | [blobstorage_hullhugestripe.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugestripe.cpp) |
| HugeKeeper routing and recovery | [blobstorage_hullhugerecovery.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugerecovery.cpp) |
| Stripe-aware defragmentation | [defrag_search.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_search.h), [defrag_quantum.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_quantum.cpp) |
| Startup selection and per-pool propagation | [node_warden_vdisk.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/nodewarden/node_warden_vdisk.cpp), [blobstorage_config.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/blobstorage_config.proto) |
| Flag declaration | [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto) |

Unit tests in `vdisk/huge` and `vdisk/defrag` cover alignment, best-fit selection, coalescing, locking, recovery serialization, and stripe-chunk selection. Development-cluster scenarios in [heap_allocator.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/ut_blobstorage/heap_allocator.cpp) cover random workloads, repeated restarts, stale recovery entry points, metadata compaction in both directions, mixed-group allocation, flag and count dependencies, and per-pool overrides.

## See also

- [{#T}](../distributed-storage.md)
- [{#T}](../vdisk-space-report.md)
- [{#T}](../../reference/configuration/feature_flags.md)
