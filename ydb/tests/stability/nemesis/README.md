# Nemesis

Nemesis injects faults into a running YDB test cluster and tracks recovery.
Use it to [try one fault](#try-one-fault), [schedule repeated faults](#schedule-repeated-faults)
or [add a fault or check](#extend-nemesis). The scheduler is **off by default**.

## Start Nemesis

Build from the YDB repository root on Linux. Run the setup commands in the same shell.

```bash
./ya make --build relwithdebinfo ydb/tests/stability/nemesis
DIR="$PWD/ydb/tests/stability/nemesis"
NEMESIS="$DIR/nemesis"
```

The orchestrator serves its UI directly from the binary.
Choose one deployment mode. Use a dedicated test cluster and restrict access to
the API and UI to trusted operators. Anyone with access can inject faults.

### Local harness cluster

Start YDB first. Use the same user and PID namespace as the `ydbd` processes.
Replace `8765` with the monitoring port of any running node. Nemesis needs a
writable working directory to unpack its bundled YDB CLI.

```bash
(
  set -e
  run_dir=$(mktemp -d)
  cd "$run_dir"
  echo "Run directory: $run_dir"
  NEMESIS_INSTALL_ROOT="$run_dir" \
    "$NEMESIS" run --cluster-endpoint http://127.0.0.1:8765
)
```

Open [the local UI](http://127.0.0.1:31434/static/index.html). Leave the process
running and use a second terminal for API calls.

Nemesis discovers nodes, ports and PIDs from the loopback viewer. Local mode
supports tablet faults and pausing a static node with `SuspendNodeNemesis`.
It checks the PID and ports against `/proc` and uses a Linux pidfd to resume
the same process. It cannot restart a terminated process.

### Distributed cluster

Use the cluster YAML that describes the running YDB installation. You need SSH,
rsync and non-interactive sudo on the target hosts.

```bash
CLUSTER=/absolute/path/to/cluster.yaml
"$NEMESIS" install --yaml-config-location "$CLUSTER"
```

For a separate database template, append `--database-config-location /absolute/path/to/databases.yaml`.
If YDB logs live outside `/Berkanavt/kikimr/logs/`, set `--kikimr-logs-directory`.

The installer starts or replaces `nemesis-agent.service` on every listed host.
The first hostname in sorted order runs both the orchestrator and an agent.
Open the UI URL printed by the installer, usually `http://HOST:31434/static/index.html`.

The YAML must specify `static_erasure` or `erasure` and a `location.rack` for
each host. For `mirror-3-dc` include `location.data_center`. For a bridge, match
each `location.bridge_pile_name` to a name in `bridge_config.piles`. For disk
domains, link each host to its `host_configs[].drive[].path` entries via `host_config_id`.

## Try one fault

On a healthy eight-node `block-4-2` cluster with rack domains, try a short pause.
Keep **Nemesis Scheduler** stopped for this example.

1. In **Manual fault**, choose `SuspendNodeNemesis` and a static node. Check its
   host, port and pile. Set **Hold before automatic restore** to `10` seconds.
2. Click **Inject once**. Find the returned operation ID in **Operations**.
3. Check that execution reaches `succeeded`. Wait for automatic resume or click
   **Restore operation** to resume early.
4. Wait for `recovered` and check that the pile's budget is available again.
   Verify that your workload is succeeding.

### Run the same example via the API

Use Bash, curl and jq. For a distributed installation, replace the base URL
with the orchestrator URL. Inspect the available faults and targets first.

```bash
URL=http://127.0.0.1:31434
curl -fsS "$URL/api/faults" | jq '.[] | select(.available) | .name'
curl -fsS "$URL/api/targets?type=SuspendNodeNemesis" | jq .
```

Set `NODE_ID` to the node you selected. Pass the complete `target` object back
unchanged, including its port. The example requires exactly one match.

```bash
NODE_ID=2
(
  set -eo pipefail
  body=$(curl -fsS "$URL/api/targets?type=SuspendNodeNemesis" |
    jq -ce --argjson id "$NODE_ID" '
      [.[] | .target | select(.node_id == $id)] |
      if length == 1 then {type:"SuspendNodeNemesis", target:.[0], hold_sec:10}
      else error("Expected exactly one node") end')
  curl -sS -H 'Content-Type: application/json' \
    -d "$body" "$URL/api/operations" | jq -e 'if .status == "ok" then . else error(tostring) end'
)
```

HTTP 201 returns an `operation_id`. Use it to follow the operation. Repeat the
GET until the operation finishes.

```bash
ID=replace_with_operation_id
curl -fsS "$URL/api/operations" | jq --arg id "$ID" '.operations[] | select(.operation_id == $id)'
```

- `execution.status` gives the injection result. For `failed` or `unknown`,
  inspect `commands` and **Agent execution logs** before trying again.
- `state` tracks recovery separately. Guarded operations can reach `recovered`
  even after a failed injection. Faults without recovery tracking end at
  `accepted` on successful delivery.
- Only faults with `recovery_mode: "extract"` accept `hold_sec` (1–86400).
  Omit it for the catalog default. When `can_restore` is true, use
  `curl -fsS -X POST "$URL/api/operations/$ID/restore"` to restore early.

## Schedule repeated faults

**Start** uses the current profile. Check the enabled types first. To run only
node pauses, start with an explicit profile using the `URL` above.

```bash
curl -fsS -H 'Content-Type: application/json' \
  -d '{"enabled":["SuspendNodeNemesis"],"base_interval":30,"jitter":0,"max_per_tick":1}' \
  "$URL/api/scheduler/start"
curl -fsS "$URL/api/scheduler" | jq '{running, enabled_types, failure_budget, recovery_probe}'
```

This allows one new pause per 30-second tick. Pauses can overlap across ticks
while budget remains. The scheduler runs until stopped. Omitted profile fields
keep their current values.

```bash
curl -fsS -X POST "$URL/api/scheduler/stop"
curl -fsS "$URL/api/problems" | jq .
```

The scheduler returns `injection_statistics` per type, including unused enabled
types. The stability harness attaches the stop snapshot to Allure as **Nemesis
Injection Statistics**. Counts cover one scheduler run in the current orchestrator
process. The report reads the change in the orchestrator's monlib sensors
since scheduler start. Manual operations and late results from previous runs
are excluded. A new start after stop leaves the cumulative counters intact.

- `selected` counts scheduler choices. `rejected` counts admission refusals,
  including the `recovery_unavailable` subset. Its `bridge_not_ready` subset
  counts refusals due to unconfirmed bridge synchronization.
- `started` counts operations that reached dispatch. Each fan-out counts once.
- `succeeded` requires all commands to finish successfully. `failed` includes
  planning errors, failed delivery and agent errors. `pending` includes
  outstanding or unknown execution results at snapshot time. Recovery is
  tracked separately.

The same transitions produce `nemesis_metric` events and Monium sensors on
`/sensors`. Filter by `component=nemesis_orchestrator`, `nemesis` and
`source=boundary` (scheduler) or `source=manual`. The counters are
`NemesisInjectionSelected`, `NemesisInjectionStarted`, `NemesisInjectionSucceeded`,
`NemesisInjectionRejected` (reason `admission`, `recovery_unavailable` or
`bridge_not_ready`) and `NemesisInjectionFailed` (reason `planning`, `dispatch`
or `agent`). The `NemesisInjectionPending` gauge covers all outstanding operations
in the process. Existing agent and per-command metrics keep their original meaning.

**Stop** also requests early restoration of pending reversible faults, including
manual ones. Recovery checks continue. Before ending the test, check **Operations**
and the workload again. On a distributed cluster, run **Warden Checks → Run Checks**
for the test window to check liveness and safety. For automation, POST `start_time` and
`end_time` as Unix seconds to `/api/hosts/warden/start` and poll `GET /api/hosts/warden/results`.

## Understand admission and recovery

Manual requests and the scheduler share one [FaultEngine](internal/orchestrator/nemesis/fault_engine.py).
It reserves the full impact across all targets before sending commands to agents.
Each pile has independent storage and slot limits. A fault spanning piles must fit
every affected pile. These limits account for faults injected by Nemesis.
Check cluster health separately before starting.

Before a whole-pile injection and before releasing its reservation, storage
Viewers in all piles must agree on node counts and the primary, with all other
piles synchronized. Current Viewers must report complete database sync counts.
YDB 26.3 (`/viewer/cluster` version 8) lacks these counters. For this API only,
Nemesis requires matching, nonempty, fully operational storage groups in each
pile. Mixed evidence and incomplete views keep the reservation blocked.

| Resource | Limit |
| --- | --- |
| `block-4-2` storage | Two failure domains per pile |
| `mirror-3-dc` storage | One data center plus one domain in another data center per pile |
| `none` storage | No storage failures |
| Dynamic slots | 30% of each pile's slots, rounded down, with a minimum of one if slots exist |
| Whole pile | One cluster-wide reservation, exclusive with all other guarded faults. Requires a healthy, synchronized bridge |

A storage domain defaults to a rack within a data center. With `fail_domain_type: disk`,
`SafelyBreakDiskNemesis` targets a specific drive. Losing a node or running
`SafelyCleanupDisksNemesis` affects **all** its drives. A six-drive node therefore
exceeds the two-domain `block-4-2` limit. Tablet faults marked `BYPASS` use no
infrastructure budget and have a separate `max_bypass_per_tick` limit.

For reversible faults, the hold timer triggers restore. [RecoveryProbe](internal/orchestrator/nemesis/recovery_probe.py)
releases the budget after fresh health checks confirm recovery for the affected
targets. A delivery timeout can leave an active fault, so the reservation stays
in place. If progress stalls, check the following.

| Symptom | Where to look |
| --- | --- |
| Fault unavailable | `GET /api/faults` gives `unavailable_reason`. Available types still need an eligible target and budget. |
| Local topology stale or incomplete | `GET /api/discovery` shows age, errors and missing nodes. Changes wait for active operations to drain. Restart Nemesis after permanent removals or replacing the entire cluster. |
| Budget still held | Check `failure_budget.piles` and `recovery_probe` in `GET /api/scheduler`, then `GET /api/healthcheck` for unhealthy targets. Missing health data pauses budget release. |
| Check failed | `GET /api/problems` reports Nemesis problems. Warden results and application errors are separate. |

### Optional SQL recovery check

To require a workload-specific check, set `SQL_RECOVERY_DATABASE` and
`SQL_RECOVERY_QUERY_FILE` in the orchestrator's environment before startup.
Use an absolute file path. For distributed installations also set
`SQL_RECOVERY_ENDPOINT` (for example `grpc://HOST:2135`) in the orchestrator's
systemd environment. Supply YDB SDK credentials if required.

The read-only query must return one result set with one row and Boolean `ok=true`.
A workload that maintains a marker row could use this query.

```sql
SELECT COUNT(*) = 1 AND MIN(value) = "ready" AS ok
FROM recovery_marker WHERE id = 1;
```

New injections require a fresh successful check. Recovery also requires a
successful check started after injection or restore. Restore can still run
while SQL is unavailable.

## Stop Nemesis

Stop the scheduler and wait for recovery before an upgrade. For local runs,
press Ctrl+C. For a distributed installation, use the original YAML to stop
the orchestrator first and then the agents.

```bash
"$NEMESIS" stop --yaml-config-location "$CLUSTER"
```

`systemctl stop nemesis` stops the service on one host. On graceful shutdown
Nemesis attempts to restore outstanding effects and writes `shutdown.json` under
the install root (default `/Berkanavt/nemesis`). Check that report if shutdown
fails. A successful restore can precede YDB recovery. SIGKILL bypasses cleanup.

## Extend Nemesis

### Add a fault

For a reversible node fault, follow `SuspendNodeNemesis` from its catalog entry
to its runner. Keep the target selected by the caller throughout the operation.

1. Implement `inject_fault(payload)` and `extract_fault(payload)` like
   [ClusterSuspendNodeNemesis](internal/nemesis/runners/cluster_node.py).
   Read the exact target with [target_from_payload](internal/nemesis/runners/target_payload.py).
   Keep enough state to undo the effect, make restore safe to retry and raise on
   failure. Call the corresponding `on_success_*` hook only after success.
2. Export the runner from [runners](internal/nemesis/runners/__init__.py), import it in
   [cluster_entries.py](internal/nemesis/cluster_entries.py) and add a row beside
   `SuspendNodeNemesis` in `all_nemesis_type_entries()`. Add new modules to
   `PY_SRCS` in [ya.make](ya.make).
3. Set `target_kind` to what the user selects and `impact_scope` to everything
   the fault can disrupt. Use `GuardMode.FULL` for infrastructure faults.
   Use `recovery="extract"` and `auto_recovery_sec` for a reversible effect or
   `recovery="self"` for one that heals on its own. Check the matching
   [health predicate](internal/orchestrator/nemesis/hc_model.py).
4. Check [supports_boundary_scheduler](internal/nemesis/catalog.py). Both the UI
   and scheduler use it. Set `boundary_safe=True` on a custom planner entry only
   after verifying that it honors the reserved targets.

Use this existing row as a template. Replace the type name, runner and hold
period. The third value is catalog metadata. Scheduling uses `base_interval`.

```python
("SuspendNodeNemesis", ClusterSuspendNodeNemesis, 800, ImpactScope.NODE, TargetKind.NODE,
 {"recovery": "extract", "auto_recovery_sec": 90}),
```

Test the manual path first. To enable the fault by default on distributed
clusters, add it to [`_STABILITY_PROFILE`](internal/orchestrator/nemesis/boundary_scheduler.py).
Local mode requires a local runner in the `definitions` map in [app.py](app.py).

### Add a warden

| Check | Registration | Warden interface |
| --- | --- | --- |
| Cluster liveness | Add an `OrchestratorLivenessCheck` to [`ORCHESTRATOR_LIVENESS_CHECKS`](internal/orchestrator/orchestrator_warden_catalog.py), following `AllTabletsAlive` | `list_of_liveness_violations` property |
| Cluster safety | Add a `SafetyCheckSpec` to [`collect_orchestrator_cluster_safety_specs`](internal/orchestrator/orchestrator_warden_catalog.py), following `AllPDisksAreInValidState` | `list_of_safety_violations()` method |
| Host safety | Add a `SafetyCheckSpec` to [`collect_agent_safety_check_specs`](internal/agent/agent_warden_catalog.py), following `kikimr_grep_kernel_log` | `list_of_safety_violations()` method |

Return an empty list on success. Report violations as list entries and raise
if the check itself cannot run. Verify both clean and failing results.

### Verify a change

```bash
./ya make --build relwithdebinfo -tA ydb/tests/stability/nemesis/ut
```

Rebuild and run the changed fault on a test cluster through both the manual API
and a single-type scheduler profile. Verify the actual target, execution result,
restore and release of the affected pile's budget. Include a case that must be
rejected, such as a second fault that would exceed the budget.
