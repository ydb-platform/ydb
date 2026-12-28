# Cluster maintenance

Use `admin cluster maintenance` to ask [CMS](../../../concepts/glossary.md#cms) for permission to temporarily take hosts, nodes, or physical disks out of service. The `lock` command creates a maintenance task and shows the result of the first attempt to obtain permissions. It does not stop or restart nodes.

{% include [experimental-commands](_includes/experimental-commands.md) %}

All `maintenance` commands require [cluster administrator privileges](../../configuration/security_config.md#security-access-levels). If `security_config.administration_allowed_sids` is not empty, it must include the SID of the user or one of their groups.

Specify [connection parameters](../connect.md) explicitly or select a profile with `-p`. These commands apply to the entire cluster. Omit the database path or specify the root domain, for example `-d /Root`. Use `--timeout DURATION` to set the timeout for each request (default: `30s`). A value without a unit is in milliseconds.

In the examples, `-p demo` selects the [profile](../profile/index.md) of a test cluster. The [global option](global-options.md) `-y` (`--assume-yes`) skips the confirmation prompt for commands that change the cluster state.

## Requesting permissions {#lock}

All targets in one `lock` command belong to a single task. By default, CMS can grant permissions independently for each target. The CLI generates a task ID (`Task`) and shows the state of each target:

- `PERFORMED`: permission granted. Finish the work before the deadline (`DEADLINE`, in UTC).
- `PENDING`: permission not yet granted. Do not start work. Run [`refresh`](#refresh) to retry.

A successful `lock` exit code does not mean all permissions were granted. Check the state of each target. A `--dry-run` never grants permissions.

| Option common to all `lock` commands | Description |
| --- | --- |
| `--duration TIME` | Required duration of the work. Specify a positive value with a unit, such as `5m` or `1h`. |
| `--require-all` | Request all permissions together or none. For multiple targets, this option requires the `enable_single_composite_action_group` flag on the server. Otherwise, the server returns `UNSUPPORTED`. |
| `--dry-run` | Check which permissions could be granted without creating a task. No confirmation is required. |
| `--priority N` | Priority from `-100` to `100`. Lower numbers mean higher priority. Default: `0`. |
| `--reason TEXT` | Reason for maintenance, up to 128 bytes. |
| `--availability-mode MODE` | Availability check mode: `strong` (default), `weak`, `smart`, or `force`. |

The `strong` mode allows at most one unavailable [VDisk](../../../concepts/glossary.md#vdisk) per affected storage group and one unavailable ring per [state storage](../../../concepts/glossary.md#state-storage) ring group. The `weak` mode tolerates more failures within the storage redundancy limits.

In `smart` mode, CMS tries `strong` first. If the check fails, CMS tries `weak` only under the following conditions:

- For a storage group, the task does not already lock another VDisk in that group.
- For a ring group, no ring in that group is restarting as part of the task.

The `smart` mode requires `enable_cms_smart_availability_mode` on the server. [Check feature availability](../../configuration/feature_flags.md#check-availability).

{% include [maintenance-require-all](../../../_includes/maintenance-require-all.md) %}

{% note warning %}

The `force` mode skips checks on storage groups and state storage. Maintenance in this mode can make data unavailable.

{% endnote %}

### Hosts {#lock-host}

Pass one or more space-separated host names to `lock host`. By default, the command requests permission for each entire host. With `--node-type storage` or `--node-type dynamic`, it finds matching [nodes](admin-node.md#list) only on the specified hosts and requests permissions for those nodes. If any host has no matching nodes, the command does not create a task.

```bash
{{ ydb-cli }} -p demo admin cluster maintenance lock host localhost --duration 5m --dry-run
{{ ydb-cli }} -p demo admin cluster maintenance lock host localhost --node-type storage --duration 5m --dry-run
```

### Nodes {#lock-node}

Pass one or more space-separated numeric [node IDs](admin-node.md#list) to `lock node`. Check whether nodes `1` and `2` could be taken out of service:

```bash
{{ ydb-cli }} -p demo admin cluster maintenance lock node 1 2 --duration 5m --dry-run
```

```text
Dry run: no task was created and no permissions were granted.
┌────────┬──────────────────┐
│ TARGET │ RESULT           │
├────────┼──────────────────┤
│ node 1 │ WOULD BE GRANTED │
│ node 2 │ NOT GRANTED      │
└────────┴──────────────────┘
```

On this cluster, CMS can grant permission for only one of the two nodes. Request permissions without `--dry-run`:

```bash
{{ ydb-cli }} -p demo -y admin cluster maintenance lock node 1 2 --duration 5m
```

Standard output:

```text
Task: maint-1e323a93-51b306fe-874c6b84-757ffab2
┌─────────────────────┬────────┬────────┬───────────┬─────────────────────┐
│ ACTION ID           │ ACTION │ TARGET │ STATE     │ DEADLINE (UTC)      │
├─────────────────────┼────────┼────────┼───────────┼─────────────────────┤
│ demo228745c4a8-p-11 │ lock   │ node 1 │ PERFORMED │ 2026-12-22 07:57:05 │
│ -                   │ lock   │ node 2 │ PENDING   │ -                   │
└─────────────────────┴────────┴────────┴───────────┴─────────────────────┘

Details:
  node 2 [DISABLED_NODES_LIMIT_REACHED]: Cannot lock node '2': too many unavailable nodes. Locked: 1, down: 0, total: 8, limit: 13%
```

Node `1` has a permission ID (`ACTION ID`). Permission for node `2` is pending because two unavailable nodes out of eight would exceed the 13% limit. The CLI prints suggested next commands to standard error. In the following examples, replace the task ID with the one returned by `lock`.

### Physical disks {#lock-pdisk}

To find the host and [physical disk](../../../concepts/glossary.md#pdisk) paths, list the disks with [{{ ydb-short-name }} DSTool](../../ydb-dstool/index.md). In this example, `http://node1.example.com:8765` is the monitoring endpoint of a storage node:

```bash
ydb-dstool -e http://node1.example.com:8765 pdisk list --columns NodeId:PDiskId FQDN Path
```

For `lock pdisk`, pass the `FQDN` value in the required `--host` option. List the absolute paths from the `Path` column for disks on that host, separated by spaces. For example, for two disks in a test cluster:

```bash
{{ ydb-cli }} -p demo admin cluster maintenance lock pdisk --host localhost /tmp/maint2287/pdisk1x27e_f4y.data /tmp/maint2287/pdisk1ttvpiwrh.data --duration 3m --dry-run
```

## Listing tasks {#list}

By default, `list` prints the current user's tasks, one row per target. To list another user's tasks, specify their security identifier with `list --user SID`. Unlike the global `--user` option, this filter does not change the authentication settings.

If the cluster requires a database path to identify the current user, specify the root domain in the connection parameters, for example `-d /Root`, or pass `list --user SID` explicitly.

```bash
{{ ydb-cli }} -p demo admin cluster maintenance list
```

```text
┌───────────────────────────────────────────┬────────┬───────────┬─────────────────────┐
│ TASK ID                                   │ TARGET │ STATE     │ DEADLINE (UTC)      │
├───────────────────────────────────────────┼────────┼───────────┼─────────────────────┤
│ maint-1e323a93-51b306fe-874c6b84-757ffab2 │ node 1 │ PERFORMED │ 2026-12-22 07:57:05 │
│ maint-1e323a93-51b306fe-874c6b84-757ffab2 │ node 2 │ PENDING   │ -                   │
└───────────────────────────────────────────┴────────┴───────────┴─────────────────────┘
```

## Inspecting a task {#get}

The `get TASK` command shows current actions, their IDs, deadlines, and any reasons for deferral returned by the server. It does not retry pending requests. Pass the task ID from `lock` or `list`:

```bash
{{ ydb-cli }} -p demo admin cluster maintenance get maint-1e323a93-51b306fe-874c6b84-757ffab2
```

## Releasing individual permissions {#complete}

The `complete TASK` command releases selected permissions in the `PERFORMED` state. It does not cancel `PENDING` requests. In addition to the task ID, supply at least one of the following options. Each option is repeatable.

| Option | Permission to release |
| --- | --- |
| `--host HOST` | A whole-host permission. Does not affect individual permissions for nodes or disks on that host. |
| `--node NODE_ID` | A node permission, including one requested through `lock host --node-type`. |
| `--action-id ID` | The permission identified by `ACTION ID`. Use this option for disks or if a target is ambiguous. |

The CLI checks the entire selection before sending the request. For example, if you specify `--node 1 --node 2` but only node `1` has a permission, the CLI fails without releasing the permission for node `1`.

After finishing work on node `1`, release its permission:

```bash
{{ ydb-cli }} -p demo -y admin cluster maintenance complete maint-1e323a93-51b306fe-874c6b84-757ffab2 --node 1
```

## Retrying pending requests {#refresh}

The `refresh TASK` command retries requests for targets in the `PENDING` state and immediately shows the result. After you release the permission for node `1`, CMS can grant permission for node `2`:

```bash
{{ ydb-cli }} -p demo -y admin cluster maintenance refresh maint-1e323a93-51b306fe-874c6b84-757ffab2
```

```text
Task: maint-1e323a93-51b306fe-874c6b84-757ffab2
┌─────────────────────┬────────┬────────┬───────────┬─────────────────────┐
│ ACTION ID           │ ACTION │ TARGET │ STATE     │ DEADLINE (UTC)      │
├─────────────────────┼────────┼────────┼───────────┼─────────────────────┤
│ demo228745c4a8-p-12 │ lock   │ node 2 │ PERFORMED │ 2026-12-22 07:57:07 │
└─────────────────────┴────────┴────────┴───────────┴─────────────────────┘
```

## Closing an entire task {#drop}

The `drop TASK` command releases all granted permissions and cancels all remaining requests in the task. In this example, close the task after finishing work on node `2`:

```bash
{{ ydb-cli }} -p demo -y admin cluster maintenance drop maint-1e323a93-51b306fe-874c6b84-757ffab2
```

Also use `drop` to cancel a [`drain`](admin-node.md#drain) or [`cordon`](admin-node.md#cordon) task. The `complete` command applies only to `lock` permissions.
