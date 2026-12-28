# Small disks

On small disks, {{ ydb-short-name }} distributed storage allocates space in smaller units to reduce wasted space. A [PDisk](../../concepts/glossary.md#pdisk) manages space on a physical device or partition. A [VDisk](../../concepts/glossary.md#vdisk) stores part of a storage group's data on that PDisk. Separate feature flags control the optimizations for each component.

The thresholds on this page refer to the total capacity of a PDisk. When choosing devices for a cluster, follow the [disk subsystem requirements](system-requirements.md#hardware). To estimate the number of disks, see [{#T}](capacity-planning.md).

## Formatting PDisks smaller than 800 GiB {#enable-small-disk-optimization}

A PDisk allocates space in fixed-size blocks called chunks. The default target usable chunk size is 128 MiB. When a PDisk smaller than 800 GiB (about 859 GB) is formatted for the first time, `enable_small_disk_optimization` limits the target chunk size to 32 MiB. Smaller chunks allow finer-grained space allocation. The flag is enabled by default. When an already formatted PDisk starts, it reads the chunk size from the on-disk format.

### Space reserved for the PDisk log {#enable-pdisk-log-for-small-disks}

The PDisk log stores the records needed to recover the state of the storage system. On PDisks smaller than 800 GiB, the common log and data share a chunk pool when `enable_small_disk_optimization` is enabled and `enable_pdisk_log_for_small_disks` is disabled.

When `enable_pdisk_log_for_small_disks` is enabled, the common log and data have separate quotas on PDisks of any capacity. For PDisks smaller than 200 GiB, the size of the log reserve depends on the disk capacity. The flag is disabled by default. A new value takes effect after the {{ ydb-short-name }} node process restarts with the updated configuration.

## VDisk profile on PDisks smaller than 80 GiB {#enable-tiny-disks}

At VDisk startup, `enable_tiny_disks` enables a profile for PDisks smaller than 80 GiB (about 86 GB). For new indexes, the profile configures [compaction](../../concepts/glossary.md#compaction) to merge index files in smaller batches. When initializing storage for large [blobs](../../concepts/glossary.md#logoblob), the profile uses fewer size classes. This can reduce the number of partially filled chunks allocated across size classes.

The flag is enabled by default starting with version 26.4.1.1. You can enable it explicitly in the [`feature_flags` section of the cluster configuration](../../reference/configuration/feature_flags.md#configuration).

```yaml
feature_flags:
  enable_tiny_disks: true
```

### Restart and version compatibility {#restart-and-compatibility}

A change to `enable_tiny_disks` takes effect the next time the VDisk starts. The VDisk recovers existing index parameters and the layout for large blobs from its saved state. The profile determines the parameters when those structures are created.

With the flag enabled, the VDisk saves the state of its large-blob storage in Protobuf V2 format on PDisks of any capacity. Once that state has been written, the VDisk continues to use V2 with the flag disabled. Rolling back after enabling the flag requires version 26.2.1.1 or later. For general compatibility rules, see [{#T}](versioning.md#version-compatability).
