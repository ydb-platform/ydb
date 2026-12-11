# table_service_config

The `table_service_config` section contains configuration parameters for the table service, including spilling settings.

## resource_manager {#resource-manager}

The `resource_manager` subsection specifies resource management parameters for the table service.

### Vector index level table cache

The vector index level table (`indexImplLevelTable`) [`vector_kmeans_tree`](../../dev/vector-indexes-kmeans-tree-type.md#index-structure) stores centroids that {{ ydb-short-name }} accesses at each step of descending the cluster tree during vector search. To avoid re-reading these centroids from the distributed storage on every query, {{ ydb-short-name }} can cache them in memory on each database node.

The cache is created separately on each node, uses LRU eviction, and gradually grows its size up to the specified limit.


```yaml
table_service_config:
  resource_manager:
    kqp_level_cache_max_size_bytes: 0
    kqp_level_cache_increase_batch_size_bytes: 33554432
```


#### resource_manager.kqp_level_cache_max_size_bytes

**Type:** `uint64`  
**Default:** `0` (cache disabled)  
**Description:** Maximum size of the vector index level table cache in bytes per database node. Setting a non-zero value enables the cache.

#### resource_manager.kqp_level_cache_increase_batch_size_bytes

**Type:** `uint64`  
**Default:** `33554432` (32 MiB)  
**Description:** Step size for increasing the level table cache. The cache grows in chunks of this size up to the value of `kqp_level_cache_max_size_bytes` and decreases by the same chunks when the limit is lowered.

### Query execution memory limits {#query-execution-memory-limits}

The `resource_manager` subsection sets the spilling threshold relative to the query memory pool on the [node](../../concepts/glossary.md#node). The size of this pool is controlled by the [`query_execution_limit_percent` / `query_execution_limit_bytes`](memory_controller_config.md#query-execution-limit) parameters in `memory_controller_config`.


```yaml
table_service_config:
  resource_manager:
    spilling_percent: 80
```


#### resource_manager.spilling_percent {#spilling-percent}

**Type:** `double`
**Default:** `80`
**Description:** The fill threshold of the query memory pool at which {{ ydb-short-name }} starts considering [spilling](../../concepts/query_execution/spilling.md) the preferred memory management method. The basis for calculation is the Query Processor pool, whose size is set by [`query_execution_limit_percent` / `query_execution_limit_bytes`](memory_controller_config.md#query-execution-limit).

When the total memory consumption by queries on a node exceeds `spilling_percent` percent of the available pool, computational operations that support spilling (Grace Hash Join, aggregations, etc.) receive a signal to offload intermediate data to disk instead of further increasing RAM consumption.

For example, with the default value of `80`, spilling is activated when the query pool is about 80% full.

The threshold applies to the total query memory pool on the node (size — see [`query_execution_limit_percent` / `query_execution_limit_bytes`](memory_controller_config.md#query-execution-limit)).

{% note info %}

`spilling_percent` does not set a limit on the size of spilling files on disk. Disk quotas are handled by [`local_file_config.max_total_size`](#local-file-config-max-total-size) in the `spilling_service_config` section.

{% endnote %}

##### Interaction with other parameters

| Parameter | Level | Role |
| --- | --- | --- |
| `query_execution_limit_percent` / `query_execution_limit_bytes` | Node (QP) | Query memory pool size |
| `spilling_percent` | Query / pool | Pool fill threshold after which spilling is preferred |
| `activities_limit_percent` | Node | Total memory limit for all activity components (QP, compaction, etc.) |

`spilling_percent` determines when the query pool on a node is so full that further growth in RAM should give way to spilling. `activities_limit_percent` limits the memory of activities overall and indirectly affects the available RAM, but does not replace the pool relative to which `spilling_percent` is calculated.

##### Recommendations

- Decrease `spilling_percent` (for example, to `70`) if you need to offload heavy queries to disk earlier and reduce the risk of exhausting the memory pool.
- Increase `spilling_percent` (for example, to `90`) if disk spilling too often degrades performance and the node has enough RAM.
- Coordinate `spilling_percent` with [`query_execution_limit_percent` / `query_execution_limit_bytes`](memory_controller_config.md#query-execution-limit): when increasing the query pool limit, you can raise the spilling threshold if the node has enough RAM.

## spilling_service_config

[Spilling](../../concepts/query_execution/spilling.md) is a memory management mechanism in {{ ydb-short-name }} that temporarily saves data to disk when RAM is insufficient.

### Enabling {#enable}

Spilling is enabled by default. The following parameter controls enabling and disabling the spilling service.

#### local_file_config.enable {#local-file-config-enable}

**Location:** `table_service_config.spilling_service_config.local_file_config.enable`
**Type:** `boolean`
**Default:** `true`
**Description:** Enables or disables the spilling service. When disabled (`false`), [spilling](../../concepts/query_execution/spilling.md) does not function, which may lead to errors when processing large amounts of data.

##### Possible errors

- `Spilling Service not started` / `Service not started` — attempt to use spilling when the Spilling Service is disabled. See [{#T}](../../troubleshooting/spilling/service-not-started.md)


```yaml
table_service_config:
  spilling_service_config:
    local_file_config:
      enable: true
```


### Main configuration parameters


```yaml
table_service_config:
  spilling_service_config:
    local_file_config:
      root: ""
      max_total_size: 21474836480
```


### Directory configuration

#### local_file_config.root {#root}

**Type:** `string`  
**Default:** `""` (temporary directory)  
**Description:** File directory for storing spilling files. The directory must be readable and writable by the `ydbd` process. If it is missing, {{ ydb-short-name }} creates it along with the missing parent directories, while with the `enable_strict_spilling_root` flag enabled it does not create it and fails to start, see [Requirements for the root directory](#root-requirements). If the value is empty, the OS temporary directory is used, see [Default directory](#default-root).

For each `ydbd` process, a separate directory is created inside `root`:

`spilling-tmp-<node_id>-<spilling_service_id>-<username>`

Where:

- `node_id`: [node](../../concepts/glossary.md#node) identifier
- `spilling_service_id`: unique instance identifier (a GUID) created once during [Spilling Service](../../contributor/spilling-service.md) initialization when the ydbd process starts
- `username`: OS username under which the `ydbd` process runs

Spilling files are stored inside each such directory.

Example of a full path to a spilling directory:

```bash
/tmp/spilling-tmp-1-1144b692-f1e5d361-f3960fe8-f607582e-kikimr
```

Where:

- `/tmp`: value of the `root` parameter (or the system temporary directory if `root` is not set)
- `1`: node identifier
- `1144b692-f1e5d361-f3960fe8-f607582e`: Spilling Service instance identifier
- `kikimr`: OS username

{% note info %}

Spilling is performed only on [database nodes](../../concepts/glossary.md#database-node).

{% endnote %}

##### Requirements for the root directory {#root-requirements}

If the `root` directory is missing, the `ydbd` process creates it along with the missing parent directories: the parent directories with mode `0755`, and `root` itself with mode `1777`, like `/tmp`. This way, nodes running under different OS users can share `root`, and the sticky bit prevents them from deleting each other's subdirectories. The modes of existing directories are not changed.

If the `enable_strict_spilling_root` flag is enabled in [feature_flags](feature_flags.md), {{ ydb-short-name }} does not create `root`: it must exist before the nodes start, and the cluster administrator or the deployment system has to create it in advance. The `ydbd` process only creates its own subdirectory inside `root`. The flag takes effect only after a node restart.

```yaml
feature_flags:
  enable_strict_spilling_root: true
```

All OS users that run database nodes need read and write access to `root`: a node creates its own subdirectory there, writes spilling files into it, and reads them back. If [static](../../concepts/glossary.md#static-node) and [dynamic](../../concepts/glossary.md#dynamic) nodes run under different OS users and share the same `root`, each of these users needs such access, for example, mode `1777`, where the sticky bit prevents users from deleting other users' subdirectories.

{% note warning %}

If spilling is enabled but the `root` directory is not readable and writable, the database node does not start. With the `enable_strict_spilling_root` flag, the node also does not start if `root` is missing. Make sure that `root` exists and is accessible on all database nodes before enabling the flag.

{% endnote %}

##### Default directory {#default-root}

If `root` is not set, the OS temporary directory of the `ydbd` process that runs the node is used:

- if the `TMPDIR` environment variable is set for the process, its value is used
- otherwise, `/tmp` is used

The requirements described above apply to this directory as well, but `/tmp` usually already exists with mode `1777` and needs no extra setup.

Nevertheless, it is recommended to set `root` explicitly, to a dedicated directory and preferably on a separate disk.

##### Directory cleanup at startup {#cleanup}

Each process start writes to its own directory with a new `spilling_service_id`, and spilling files are only needed while the process is running, so directories of previous runs are deleted. The cleanup runs asynchronously when the Spilling Service starts.

Directories whose `node_id` and `username` match the current process and whose `spilling_service_id` differs from the one of the current run are deleted. This way, disk space is reclaimed on the next node start after an abnormal process termination, such as `SIGKILL` or a power outage.

The following are not deleted:

- `root` itself: {{ ydb-short-name }} does not delete it, it only writes inside
- other nodes' directories (`spilling-tmp-<other_node_id>-...`): those nodes might be running right now
- directories with the same `node_id` but a different `username`: another `ydbd` process might be running under that OS user
- any foreign files and directories inside `root`: the name has to match the format completely, including a `spilling_service_id` that is a GUID

{% note info %}

In previous {{ ydb-short-name }} versions, the directories were named `node_<node_id>_<spilling_service_id>` and were created either directly in `root` (if it was set) or in `spilling-tmp-<username>` inside the system temporary directory (if `root` was not set). Such directories of this node are also deleted at startup, and both locations are inspected regardless of the current `root` value: directories left in the temporary directory are deleted even if `root` is now set explicitly. The shared `spilling-tmp-<username>` directory and other nodes' `node_<other_node_id>_*` directories are preserved: during a cluster upgrade, neighboring nodes may still write there in the old format.

{% endnote %}

##### Possible errors

- `Permission denied`: insufficient directory access permissions. See [{#T}](../../troubleshooting/spilling/permission-denied.md)

#### local_file_config.max_total_size {#local-file-config-max-total-size}

**Type:** `uint64` \n**Default:** `21474836480` (20 GiB) \n**Description:** Maximum total size of all spilling files on each [node](../../concepts/glossary.md#node). If the limit is exceeded, spilling operations fail with an error. The total spilling limit across the entire cluster equals the sum of `max_total_size` values from all nodes.

##### Recommendations

- Set the value based on available disk space

##### Possible errors

- `Total size limit exceeded: X/YMb`: maximum total size of spilling files exceeded. See [{#T}](../../troubleshooting/spilling/total-size-limit-exceeded.md)

### Memory management {#memory-management}

#### Relationship with memory_controller_config

Spilling activation is closely related to the memory controller settings. Detailed configuration of `memory_controller_config` is described in a [separate article](memory_controller_config.md).

The key parameter for spilling is **`activities_limit_percent`**, which determines the amount of memory allocated for query processing activities. This parameter affects the memory available for user queries and, consequently, the frequency of spilling activation.

#### Spilling threshold in resource_manager

The actual threshold at which computational operations switch to spilling is controlled by the [`resource_manager.spilling_percent`](#spilling-percent) parameter. It determines at what fill level of the Query Processor memory pool the intermediate query data starts being offloaded to disk. The pool size is set in [`memory_controller_config`](memory_controller_config.md#query-execution-limit). For more details, see the [Query execution memory limits](#query-execution-memory-limits) section.

#### Impact on spilling

- When `activities_limit_percent` increases, more memory is available for queries → spilling is activated less often
- When `activities_limit_percent` decreases, less memory is available for queries → spilling is activated more often
- When `spilling_percent` decreases, spilling is triggered at a lower fill level of the query pool
- When `spilling_percent` increases, tasks take longer to increase RAM consumption before switching to spilling

{% note warning %}

It is important to note that spilling itself also requires memory. If `activities_limit_percent` is set too high, memory may still run out despite spilling, because the spilling mechanism itself consumes memory resources.

{% endnote %}

### File system requirements

#### File descriptors

{% note info %}

For information on configuring file descriptor limits during initial deployment, see the [File descriptor limits](../../devops/deployment-options/manual/initial-deployment/deployment-preparation.md#file-descriptors) section.

{% endnote %}

### Configuration examples

#### High-load system

For maximum performance in high-load systems, it is recommended to increase the spilling size:


```yaml
table_service_config:
  spilling_service_config:
    local_file_config:
      root: ""
      max_total_size: 107374182400   # 100 GiB
```


#### Limited resources

For systems with limited resources, it is recommended to use conservative settings:


```yaml
table_service_config:
  spilling_service_config:
    local_file_config:
      root: ""
      max_total_size: 5368709120     # 5 GiB
```


### Full example


```yaml
table_service_config:
  spilling_service_config:
    local_file_config:
      enable: true
      root: "/var/spilling"
      max_total_size: 53687091200    # 50 GiB
```


## See also

- [Spilling concept](../../concepts/query_execution/spilling.md)
- [Spilling Service architecture](../../contributor/spilling-service.md)
- [Spilling troubleshooting](../../troubleshooting/spilling/index.md)
- [Memory controller configuration](memory_controller_config.md)
- [Monitoring {{ ydb-short-name }}](../../devops/observability/monitoring.md)
- [Performance diagnostics](../../troubleshooting/performance/index.md)

## Compilation cache warmup {#compile-cache-warmup}

At startup, a node uses query text from the caches of other nodes in the same database for [compilation cache warmup](../../concepts/query_execution/compile-cache-warmup.md). The settings take effect when the node starts. The example shows the default values.

```yaml
table_service_config:
  enable_compile_cache_warmup: true
  compile_cache_warmup_config:
    soft_deadline_seconds: 10
    hard_deadline_seconds: 20
    max_concurrent_compilations: 5
    max_queries_to_load: 1000
    max_nodes_to_request: 5
```

### enable_compile_cache_warmup

**Type:** `bool`

**Default:** `true`

**Description:** Enables compilation cache warmup on database nodes. To retrieve queries, the node needs the [`.sys/compile_cache_queries`](../../dev/system-views.md#compile-cache-queries) system view. The `feature_flags.enable_compile_cache_view` setting enables the view and defaults to `true`.

### compile_cache_warmup_config

| Parameter | Type | Default | Description |
| --- | --- | --- | --- |
| `soft_deadline_seconds` | `uint32` | `10` | Soft time limit in seconds for fetching and compiling queries. After this deadline, the node stops scheduling new compilations and waits for those in progress, up to the hard deadline. |
| `hard_deadline_seconds` | `uint32` | `20` | Maximum time in seconds from the start of warmup. If set below `soft_deadline_seconds`, the soft deadline value is used. At the hard deadline, warmup ends and the node can start serving clients. |
| `max_concurrent_compilations` | `uint32` | `5` | Maximum number of queries the node compiles concurrently during warmup. A value of `0` is treated as `1`. |
| `max_queries_to_load` | `uint32` | `1000` | Maximum number of queries selected for warmup. A positive `compile_query_cache_size` further limits this number. With `max_queries_to_load` set to `0`, the node selects at most one query. |
| `max_nodes_to_request` | `uint32` | `5` | Maximum number of nodes whose caches are queried during warmup. Set to `0` to remove this limit. |
