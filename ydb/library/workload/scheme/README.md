# Scheme workload

`ydb workload scheme` stresses schema operations through the public table, topic and scheme APIs.
Optional `init` creates an initial set of empty row tables and topics.
`run` executes the selected operations until `--duration` expires or no work remains.

This workload is available only in the [experimental CLI](../../../apps/ydb/experimental/ydb/README.md).
Build it from the repository root and save the example below as `scheme.yaml`.

```bash
./ya make --build relwithdebinfo ydb/apps/ydb/experimental/ydb
```

```yaml
path: scheme_load_001
operations:
  create: 16
  alter: 16
  describe: 32
  list: 1
tables:
  initial_count: 20
  count: 100
  partitions: 16
  alter_batch_size: 8
topics:
  initial_count: 10
  count: 50
  partitions: 8
  alter_batch_size: 4
```

```bash
YDB=./ydb/apps/ydb/experimental/ydb/ydb
# Optional preparation. Both positions of --path are supported.
"$YDB" -e grpc://localhost:2135 -d /local workload scheme --path scheme_load_001 init -f scheme.yaml --max-in-flight 8
"$YDB" -e grpc://localhost:2135 -d /local workload scheme run --path scheme_load_001 --config-file scheme.yaml --duration 5m
# Run only DESCRIBE and LIST on existing objects.
"$YDB" -e grpc://localhost:2135 -d /local workload scheme run -f scheme.yaml \
  --describe-max-in-flight 32 --list-max-in-flight 1
# Run without a YAML file.
"$YDB" -e grpc://localhost:2135 -d /local workload scheme --path scheme_load_002 run \
  --table-count 100 --table-partitions 16 --topic-count 50 --topic-partitions 8 \
  --create-max-in-flight 16 --alter-max-in-flight 16 --describe-max-in-flight 32
```

## Operations

Each `operations` value is a positive limit on unfinished operations, shared across both object types.
Omitted operations are disabled. An empty map, unknown operations and a total concurrency above 256 are rejected.
Limits do not prescribe operation ratios, rates or a strict sequence; the scheduler visits available operation kinds in round-robin order.

| Operation | Behavior |
|---|---|
| `create` | Creates missing objects up to each group's `count`. |
| `alter` | Alternately adds and drops a batch of columns or consumers. |
| `describe` | Repeatedly calls DescribeTable (including partition boundaries) or DescribeTopic. |
| `list` | Repeatedly calls ListDirectory on `path`, independently of object operations. |

Both commands accept `-t` / `--threads` (1 to 256, default 10) for the worker pool.
Workers start SDK calls asynchronously. Concurrency limits can exceed the thread count.
An object becomes available for ALTER and DESCRIBE as soon as its CREATE succeeds.
At most one object operation runs on a given object at a time, including DESCRIBE.
CREATE ends once the target is reached; other enabled operations continue until the deadline.
A CREATE-only run finishes when all objects exist, even before the deadline.

With no CLI limits or YAML `operations`, CREATE and ALTER are enabled with concurrency 1 each.
The YAML fields `create_concurrency` and `alter_concurrency` remain supported in this mode.
Combining either legacy field with `operations` in the same YAML file is an error.

## CLI overrides

Both commands accept an optional YAML file via `-f` or `--config-file`.
Explicit CLI values take precedence over YAML.

| Option | Effect |
|---|---|
| `--path PATH` | Sets the directory relative to the database. Accepted before or after `init` or `run`. Conflicting paths are rejected. |
| `--table-count N`, `--topic-count N` | Sets the target count for the corresponding group, adding it if absent. |
| `--table-partitions N`, `--topic-partitions N` | Sets the initial partition count per object in the corresponding group. The other group keeps its settings. |

Groups added through CLI default to one partition and ALTER batch size 1.
Each partition option requires its group in YAML or the corresponding count option.
An explicit `initial_count` cannot exceed the overridden `count`.
Set `initial_count` and `alter_batch_size` in YAML.

### Init

`init` creates each group's `initial_count` objects, even for a read-only run configuration.
`--max-in-flight N` limits concurrent CREATE operations across tables and topics (1 to 256).
If omitted, the limit comes from `operations.create` or the legacy `create_concurrency`, defaulting to 1.
With only LIST enabled and no object groups, `init` prepares the directory regardless of the limit.

### Run

| Option | Concurrent operations |
|---|---|
| `--create-max-in-flight N` | Create tables and topics. |
| `--alter-max-in-flight N` | Add or drop columns and consumers. |
| `--describe-max-in-flight N` | Describe tables and topics. |
| `--list-max-in-flight N` | List the workload directory. |

Specifying any of these limits replaces the entire YAML operation set.
For example, `--list-max-in-flight 1` runs only LIST even if YAML enables ALTER.
Each limit must be positive and their sum must be at most 256.
Without a file, specify `--path` and at least one object count, except for LIST-only runs.
LIST-only runs need only an existing `path` and skip inspection of configured object groups.

`--duration` defaults to 60 seconds. A number without a suffix denotes seconds, so `5m` and `300` are equivalent.
Duration and thread count are CLI-only settings.

## Objects and lifecycle

`path` is relative to the database. Either object group can be omitted.
`count` and `partitions` are required positive integers in YAML.
`alter_batch_size` ranges from 1 to 4096 for both tables and topics and defaults to 1.
This limit bounds client memory per ALTER. The server may allow fewer columns or consumers.
`initial_count` ranges from 0 to `count` and defaults to `count`; zero initial counts prepare only the directory.
The combined table and topic target count cannot exceed 1,000,000 to bound client-side scheduling memory.
`count` includes existing objects; `run` discovers the actual set independently of `initial_count`.
Objects are named `<path>/table_<i>` and `<path>/topic_<i>`.
`init` rejects existing objects it is asked to create.

Tables have a non-nullable `id Uint64` primary key; ALTER adds/drops nullable `extra_<i> Utf8` columns.
Topics initially have no consumers; ALTER adds/drops `reader_<i>` consumers.
Each ALTER changes the whole configured batch in one request.
Automatic partitioning is disabled. Tables use uniform initial partitioning; topics use a fixed active partition count.

`init` and runs with CREATE enabled prepare the directory if needed.
Runs without CREATE never create directories or objects; missing required objects fail validation.
Before traffic starts, existing object schemas are inspected and validated, including partition counts and settings.
A complete existing ALTER batch is dropped first; an absent batch is added first.
Partial batches, indexed tables and incompatible schemas fail validation before mutations start.
Preparation and validation requests are excluded from load operation counters and `--duration`.

At the deadline, interruption or first error, queued calls that have not started are skipped.
SDK requests already started are allowed to finish; skipped calls are not counted as successful.
The deadline can leave objects uncreated. A later run with CREATE enabled fills the remaining gaps.
Each SDK request has a two-minute client timeout. Errors stop new work; uncertain DDL outcomes are not retried.
Completed changes remain, and timed-out requests can still complete on the server.
Use a separate path for each independent experiment; do not run multiple writers against the same objects.

The command reports successful request counts by operation and elapsed time including setup and draining.
An error or interrupt exits with a nonzero status and leaves objects available for inspection.
Memory, SchemeShard counters and OOM evidence are collected separately from the server.
