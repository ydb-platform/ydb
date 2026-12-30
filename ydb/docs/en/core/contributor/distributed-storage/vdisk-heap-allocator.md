# VDisk Heap Allocator

{% if feature_flags.enable_v_disk_heap_allocator == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_vdisk_heap_allocator`](../../reference/configuration/feature_flags.md) flag. Its behavior may change without backward compatibility, and the feature may never become generally available. Enabling the flag may cause errors, cluster instability, or make it impossible to change the YDB version. Do not enable this flag in production clusters. [Learn more](../../reference/configuration/feature_flags.md#experimental).

{% endnote %}
{% endif %}

This page describes the internal heap-allocator implementation. For configuration, monitoring, and rollback compatibility, see the [operator guide](../../devops/concepts/vdisk-heap-allocator.md).

## Data Placement {#utilization-model}

By default, a huge [LogoBlob](../../concepts/glossary.md#logoblob) occupies a fixed-size slot selected from a size class. The unused tail of that slot cannot hold another blob. The heap allocator uses contiguous variable-size extents aligned to [PDisk](../../concepts/glossary.md#pdisk) write blocks. This removes most size-class rounding apart from required alignment padding.

The same shared chunks can hold huge blobs and small metadata [SSTs](../../concepts/glossary.md#sst): Blocks SSTs contain tablet-generation locks, and Barriers SSTs contain garbage-collection barriers. Old fixed-size slots and new variable-size extents remain readable in either allocation mode.

Freed variable-size extents can leave fragmented free space. Defragmentation reads and rewrites live huge blobs, while compaction rewrites metadata, so that sparsely occupied chunks can be released.

## Mode Selection at Startup {#configuration}

Heap allocation requires both the feature flag and a leading-disk count greater than the VDisk's order number in its group. The mode is selected independently when each VDisk starts.

| Setting | Default | Purpose |
| --- | --- | --- |
| `feature_flags.enable_vdisk_heap_allocator` | `false` | Permits the heap allocator. Its protobuf name is `EnableVDiskHeapAllocator`, and it is marked `RequireRestart`. |
| `blob_storage_config.vdisk_heap_allocator_num_leading_disks` | `0` | Selects VDisks with order numbers from 0 through N-1 in every group. |
| Per-pool `VDiskHeapAllocatorNumLeadingDisks` | Inherits the global count | Replaces the global count for one storage pool, including an explicit value of 0. |

Configuration changes do not restart running VDisks. A changed count takes effect at the next VDisk start after NodeWarden receives the updated configuration.

If a storage node is offline when its pool setting changes, its VDisks can later start from cached configuration containing the old value. A subsequent BS_CONTROLLER update replaces the record but does not restart or reconfigure the running VDisk. After NodeWarden receives the updated record, such a VDisk must be restarted and its mode counters checked.

## Mixed Mode and Recovery {#mixed-mode}

Enabling and disabling affect only new allocations. A VDisk can contain both formats indefinitely, and VDisks in the same storage group can use different modes. Restart recovery supports both formats regardless of the mode selected for new writes. Normal compaction and defragmentation can gradually rewrite existing extents.

## Source and Test Map {#source-and-test-map}

Unit and development-cluster tests cover allocation, recovery, defragmentation, repeated restarts, mixed groups, metadata compaction, and pool overrides.

| Area | Source |
| --- | --- |
| Allocation and recovery | [Stripe heap](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugestripe.cpp), [HugeKeeper recovery](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugerecovery.cpp) |
| Defragmentation and SST placement | [Defragmentation](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_search.h), [compaction](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h) |
| Configuration and rollout | [NodeWarden](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/nodewarden/node_warden_vdisk.cpp), [feature flag](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto), [DSTool](https://github.com/ydb-platform/ydb/blob/main/ydb/apps/dstool/lib/dstool_cmd_pool_set.py) |
| Tests | [Development-cluster scenarios](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/ut_blobstorage/heap_allocator.cpp), [allocator unit tests](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/huge/blobstorage_hullhugestripe_ut.cpp), [defragmentation unit tests](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/defrag/defrag_search_ut.cpp) |
