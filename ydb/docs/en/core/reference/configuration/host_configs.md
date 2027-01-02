# host_configs

A {{ ydb-short-name }} cluster consists of multiple nodes, and one or more typical server configurations are usually used for their deployment. To avoid repeating their description for each node, there is a `host_configs` section in the configuration file that lists the used configurations and assigned IDs.

## Syntax


```yaml
host_configs:
- host_config_id: 1
  drive:
  - path: <path_to_device>
    type: <type>
    disk_scope: <disk_scope>  # optional attribute
  - path: ...
- host_config_id: 2
  ...
```


The `host_config_id` attribute specifies a numeric configuration ID. The `drive` attribute contains a collection of descriptions of connected drives. Each description consists of two mandatory attributes:

- `path`: Path to the mounted block device, for example, `/dev/disk/by-partlabel/ydb_disk_ssd_01`
- `type`: Type of the device's physical media: `ssd`, `nvme`, or `rot` (rotational - HDD)

Use the optional `disk_scope` attribute to [group disks into failure domains within a server](#disk-scope).

## Examples

One configuration with ID 1 and one SSD disk accessible via `/dev/disk/by-partlabel/ydb_disk_ssd_01`:


```yaml
host_configs:
- host_config_id: 1
  drive:
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
    type: SSD
```


Two configurations with IDs 1 (two SSD disks) and 2 (three SSD disks):


```yaml
host_configs:
- host_config_id: 1
  drive:
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
    type: SSD
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_02
    type: SSD
- host_config_id: 2
  drive:
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
    type: SSD
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_02
    type: SSD
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_03
    type: SSD
```


## Configuring disk_scope {#disk-scope}

`disk_scope` is a string label that groups disks on the same server into [failure domains](../../concepts/glossary.md#fail-domain). You can reuse labels on different servers. When placement uses these labels, each domain holds at most one [VDisk](../../concepts/glossary.md#vdisk) from a given [storage group](../../concepts/glossary.md#storage-group).

### Four-node block-4-2 example {#disk-scope-example}

The [four-node `block-4-2` configuration](../../concepts/topology.md#reduced) requires two failure domains per server. Using a separate domain for every disk could place more than two VDisks from the same group on a server with more than two disks. Losing that server would exceed the group's fault tolerance.

The [`ydbd_slice` template](https://github.com/ydb-platform/ydb/blob/main/ydb/tools/ydbd_slice/baremetal/templates/block-4-2-4-nodes-fault-tolerant.yaml) uses `fail_domain_type: disk_scope` at the top level and in `domains[].storage_pool_kinds[]`. Older versions of `ydbd` reject this value in `config.yaml`. To support these versions, specify `geometry` explicitly for both the static group and the storage pools.

- Set `geometry` in [`self_management_config`](self_management_config.md#parameters) for the [static group](../../concepts/glossary.md#static-group).
- Set `geometry` in `storage_pool_types[].pool_config` for each [storage pool type](domains_config.md#domains-blob). Dynamic groups do not inherit the static group's placement settings.

In the following [configuration V2](../../devops/configuration-management/configuration-v2/config-overview.md) fragment, the realm levels select the data center. Setting `domain_level_end` to `60` includes the server location and `disk_scope` in the failure domain and excludes the individual disk ID.

Each server has four SSDs split evenly between `fail-domain-1` and `fail-domain-2`. In [`hosts`](hosts.md), set `host_config_id: 1` for all four servers and give each server a distinct location.

```yaml
config:
  erasure: block-4-2
  default_disk_type: SSD
  self_management_config:
    enabled: true
    geometry:
      realm_level_begin: 10
      realm_level_end: 20
      domain_level_begin: 10
      domain_level_end: 60
  storage_pool_types:
  - kind: ssd
    pool_config:
      box_id: 1
      geometry:
        realm_level_begin: 10
        realm_level_end: 20
        domain_level_begin: 10
        domain_level_end: 60
  host_configs:
  - host_config_id: 1
    drive:
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
      type: SSD
      disk_scope: fail-domain-1
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_02
      type: SSD
      disk_scope: fail-domain-1
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_03
      type: SSD
      disk_scope: fail-domain-2
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_04
      type: SSD
      disk_scope: fail-domain-2
```

Each storage group spans eight failure domains, two per server. Losing one server makes two VDisks in each group unavailable, which is the limit for `block-4-2`.

## Kubernetes Features {#host-configs-k8s}

The {{ ydb-short-name }} Kubernetes operator mounts NBS disks for Storage nodes at the path `/dev/kikimr_ssd_00`. To use them, the following `host_configs` configuration must be specified:


```yaml
host_configs:
- host_config_id: 1
  drive:
  - path: /dev/kikimr_ssd_00
    type: SSD
```


The example configuration files provided with the {{ ydb-short-name }} Kubernetes operator contain this section, and it does not need to be changed.
