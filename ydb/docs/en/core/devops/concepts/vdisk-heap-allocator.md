# VDisk Heap Allocator

{% if feature_flags.enable_vdisk_heap_allocator == false %}
{% note warning "Experimental feature" %}

This feature is under development and is disabled by default by the [`enable_vdisk_heap_allocator`](../../reference/configuration/feature_flags.md) flag. Its behavior may change without backward compatibility, and the feature may never become generally available. Enabling the flag may cause errors, cluster instability, or make it impossible to change the YDB version. Do not enable this flag in production clusters. [Learn more](../../reference/configuration/feature_flags.md#experimental).

{% endnote %}
{% endif %}

The VDisk heap allocator reduces disk-space losses when storing large objects. It packs data more densely than fixed-size slots and allows more data to occupy the same capacity. Existing data is not migrated automatically.

## When to Enable It {#when-to-enable}

Consider enabling it when disk capacity constrains the cluster and the [VDisk space usage report](../../contributor/vdisk-space-report.md) shows substantial `Huge.Total.Breakdown.SlotInternalFragmentationBytes` fragmentation. The largest benefit is possible with many large objects whose sizes do not match the available slot classes.

The side effect is additional background I/O during defragmentation. Start with one pool and a small number of VDisks, monitoring device load and request latency alongside capacity savings.

## Configuration {#configuration}

The allocator is disabled by default. It requires both the feature flag and a nonzero number of selected VDisks:

```yaml
feature_flags:
  enable_vdisk_heap_allocator: true
blob_storage_config:
  vdisk_heap_allocator_num_leading_disks: 1
```

A value of `1` enables the allocator on one VDisk in every storage group. A value of `0` selects no VDisks. Increase the number gradually after checking the results.

To limit activation to one pool, keep the global count at `0` and set an override with [YDB DSTool](../../reference/ydb-dstool/index.md):

```bash
ydb-dstool pool set --pool-name /Root/testdb:ssd --vdisk-heap-allocator-num-leading-disks 1
```

The example selects pool `/Root/testdb:ssd`. For connection and authentication settings, see [Connecting to a cluster](../../reference/ydb-dstool/connect.md).

Apply the flag using the [feature-flag procedure](../../reference/configuration/feature_flags.md#configuration) and restart the affected storage nodes. If the flag is already applied and only the selected VDisk count changes, restarting those VDisks after the node receives the updated configuration is sufficient. Check the effective flag in the [resolved configuration](../../reference/configuration/feature_flags.md#check-availability).

## Verification and Monitoring {#monitoring}

After the restart, each affected VDisk should report one of these modes:

- `HeapAllocatorStripe = 1` and `HeapAllocatorSizeClass = 0`: heap allocation is active;
- `HeapAllocatorSizeClass = 1` and `HeapAllocatorStripe = 0`: fixed-size slots are active.

Both values can be `0` for donor VDisks. If the mode does not change after a restart, ensure that the node has received the updated configuration and restart it again.

Use the [space usage report](../../contributor/vdisk-space-report.md#stripe-heap) to monitor `StripeHeap`, and track `DefragBytesRewritten` together with device utilization and request latency.

## Disabling and Compatibility {#restart-and-rollback}

To stop new heap allocations, set the selected VDisk count to `0` globally or for the required pool. After applying the configuration, restart the affected VDisks and check their mode counters.

```bash
ydb-dstool pool set --pool-name /Root/testdb:ssd --vdisk-heap-allocator-num-leading-disks 0
```

Previously written data remains readable and can be gradually rewritten by background processes. Different allocation modes on VDisks in one group are supported. Enabling and disabling do not perform synchronous data migration.

Reading data written by the heap allocator is supported starting with YDB 26.4.1.1. While such data remains on disk, do not roll back binaries to an earlier version, including YDB 26.3. Disabling the flag does not make this data readable by earlier versions.

The internal placement and recovery design is described in the [developer article](../../contributor/distributed-storage/vdisk-heap-allocator.md).
