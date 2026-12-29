# VDisk heap allocator

{% if feature_flags.enable_vdisk_heap_allocator == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_vdisk_heap_allocator`](../../reference/configuration/feature_flags.md) flag. Its behavior may change without backward compatibility, and the feature may never become generally available. Enabling the flag may cause errors, cluster instability, or make it impossible to change the YDB version. Do not enable this flag in production clusters. [Learn more](../../reference/configuration/feature_flags.md#experimental).

{% endnote %}
{% endif %}

The VDisk heap allocator is an optional storage mechanism that can increase usable capacity by reducing space lost to fixed-size allocation slots. It packs huge blobs and small metadata segments more densely into [PDisk](../../concepts/glossary.md#pdisk) chunks, allowing more data to occupy the same allocated disk space. Operators can enable it globally or roll it out to selected storage pools and VDisks. This page explains the capacity benefit, defragmentation tradeoff, configuration, verification, mixed-mode operation, and rollback compatibility.

## When to enable it {#when-to-enable}

Consider the heap allocator when disk capacity is constrained and the [VDisk space usage report](../vdisk-space-report.md) shows substantial `Huge.Total.Breakdown.SlotInternalFragmentationBytes`. This value represents unused tails of fixed-size Huge slots. Workloads with many huge blobs whose sizes do not match the existing size classes are most likely to benefit.

The benefit depends on blob sizes and workload composition. If most data is stored inline rather than in huge blobs, or slot fragmentation is already low, the allocator may provide little additional capacity.

The tradeoff is background I/O. Freed variable-size extents can leave fragmented free space. Defragmentation then reads and rewrites live huge blobs, while compaction rewrites metadata, so that sparsely occupied chunks can be released. Enable the allocator gradually and monitor device I/O and latency alongside capacity savings.

## How it improves utilization {#utilization-model}

By default, a huge [LogoBlob](../../concepts/glossary.md#logoblob) occupies a fixed-size slot selected from a size class. The unused tail of that slot cannot hold another blob. The heap allocator instead uses contiguous variable-size extents aligned to PDisk write blocks. This removes most size-class rounding, apart from required alignment padding.

The same shared chunks can hold huge blobs and small metadata [SSTs](../../concepts/glossary.md#sst): Blocks SSTs contain tablet-generation locks, and Barriers SSTs contain garbage-collection barriers. Existing data is not migrated when the allocator is enabled. Old fixed-size slots and new variable-size extents remain readable in either allocation mode.

## Configuration {#configuration}

Heap allocation requires both the feature flag and a leading-disk count greater than the VDisk's order number in its group. The mode is selected independently when each VDisk starts.

| Setting | Default | Purpose |
| --- | --- | --- |
| `feature_flags.enable_vdisk_heap_allocator` | `false` | Permits the heap allocator. Its protobuf name is `EnableVDiskHeapAllocator`, and it is marked `RequireRestart`. |
| `blob_storage_config.vdisk_heap_allocator_num_leading_disks` | `0` | Selects VDisks with order numbers from 0 through N-1 in every group. |
| Per-pool `VDiskHeapAllocatorNumLeadingDisks` | Inherits the global count | Replaces the global count for one storage pool, including an explicit value of 0. |

This global configuration enables the allocator for order number 0 in every group:

```yaml
feature_flags:
  enable_vdisk_heap_allocator: true
blob_storage_config:
  vdisk_heap_allocator_num_leading_disks: 1
```

A count of 0 selects no VDisks. A count greater than or equal to the group size selects all VDisks in the group. The count cannot enable the allocator while the feature flag is false.

For a per-pool override, use [YDB DSTool](../../reference/ydb-dstool/index.md) with [connection and authentication](../../reference/ydb-dstool/connect.md) configured. This example selects the first VDisk in every group of `/Root/testdb:ssd`:

```bash
ydb-dstool pool set --pool-name /Root/testdb:ssd --vdisk-heap-allocator-num-leading-disks 1
```

To remove the override and inherit the global count again:

```bash
ydb-dstool pool set --pool-name /Root/testdb:ssd --reset-vdisk-heap-allocator-num-leading-disks
```

Configuration changes do not restart running VDisks or change their current allocation mode. Apply the flag using the [feature-flag procedure](../../reference/configuration/feature_flags.md#configuration) and its required storage-node restart. A changed count takes effect at the next VDisk start after NodeWarden receives the updated configuration.

## Safe selective rollout {#selective-rollout}

Use a per-pool override to limit the initial rollout:

1. Keep the global count at 0 and set the candidate pool override to 1. The override can be staged while the feature flag is false without changing allocation.
2. Enable the feature flag and perform the required storage-node restart. With global count 0, only pools with a positive explicit override select VDisks. If the flag is already true, restart the candidate VDisks after setting the override.
3. Run `ydb-dstool pool list --columns PoolName VDiskHeapAllocatorNumLeadingDisks` to check the override, which is hidden in the default output. Generate the [final node configuration](../../reference/configuration/feature_flags.md#check-availability) to verify the effective flag, then check the VDisk allocation counters below.
4. Monitor capacity, defragmentation activity, device I/O, and latency. Increase the pool count or repeat the rollout for other pools only after the candidate operates acceptably.

## Verification and monitoring {#monitoring}

Each initialized VDisk publishes a mutually exclusive pair of dynamic counters:

- `HeapAllocatorStripe = 1` and `HeapAllocatorSizeClass = 0` indicate heap allocation.
- `HeapAllocatorSizeClass = 1` and `HeapAllocatorStripe = 0` indicate fixed-size allocation.

Donor VDisks are an exception: both gauges can be 0 even when they receive the pool setting.

In a pool with count 1, order number 0 should report heap allocation after restart, while other VDisks should report fixed-size allocation. Different modes within one group are supported.

Use the [space usage report](../vdisk-space-report.md#stripe-heap) to track `StripeHeap` used, free, and locked-free bytes and the amount of data stored in shared chunks. Monitor `DefragBytesRewritten` together with device utilization and request latency to assess the I/O cost of reclaiming fragmented space.

## Mixed mode and restart {#mixed-mode}

Enabling or disabling the allocator changes only new allocations. A VDisk can contain both formats indefinitely, and VDisks in the same storage group can use different modes. Reads remain transparent, and restart recovery supports both formats regardless of the mode selected for new writes.

A running VDisk keeps the mode selected at its start. To apply a changed global or per-pool count, restart it after NodeWarden receives the updated configuration. This makes it possible to expand or reduce the rollout one VDisk at a time after the feature flag has been applied.

## Disabling and rollback {#restart-and-rollback}

To stop new heap allocations in one pool, set its override to 0. After NodeWarden receives the updated configuration, restart the affected VDisks:

```bash
ydb-dstool pool set --pool-name /Root/testdb:ssd --vdisk-heap-allocator-num-leading-disks 0
```

After rollback, verify the allocation counters described above: every affected non-donor VDisk should report fixed-size allocation with `HeapAllocatorSizeClass = 1` and `HeapAllocatorStripe = 0`. If a storage node is offline when its pool override changes from 1 to 0, it can later start VDisks from cached configuration that still contains the old value. A subsequent BS_CONTROLLER update replaces the record but does not restart or reconfigure the running VDisk, so new heap allocations can continue. A VDisk that started from stale cached configuration must be restarted after NodeWarden receives the updated record, then its counters must be checked again.

The flag can remain enabled for other pools. Existing variable-size extents remain readable after the mode changes, and normal compaction and defragmentation can rewrite them over time. Disabling the allocator does not synchronously convert existing data.

Read support for variable-size extents is available starting with YDB 26.4.1.1. If any such extents remain on disk, do not roll back the binary to an earlier version, including YDB 26.3. Turning off the feature flag alone does not make existing data readable by earlier YDB versions.

## See also

- [{#T}](../distributed-storage.md)
- [{#T}](../vdisk-space-report.md)
- [{#T}](../../reference/configuration/feature_flags.md)

## Source and Test Map {#source-and-test-map}

Unit and development-cluster tests cover allocation, recovery, defragmentation, repeated restarts, mixed groups, metadata compaction, and pool overrides.

| Area | Source |
| --- | --- |
| Allocation and recovery | [Stripe heap](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugestripe.cpp), [HugeKeeper recovery](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugerecovery.cpp) |
| Defragmentation and SST placement | [Defragmentation](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_search.h), [compaction](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h) |
| Configuration and rollout | [NodeWarden](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/nodewarden/node_warden_vdisk.cpp), [feature flag](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto), [DSTool](https://github.com/ydb-platform/ydb/blob/main/ydb/apps/dstool/lib/dstool_cmd_pool_set.py) |
| Tests | [Development-cluster scenarios](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/ut_blobstorage/heap_allocator.cpp), [allocator unit tests](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugestripe_ut.cpp), [defragmentation unit tests](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_search_ut.cpp) |
