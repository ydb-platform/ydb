# Nemesis

Nemesis is a chaos testing tool for YDB clusters. It injects faults (kill nodes, block network, break disks, etc.) on a schedule and monitors cluster health through liveness and safety checks.

## What is Nemesis?

Nemesis is a distributed fault injection framework designed for stability testing of YDB clusters. It simulates real-world failures by:

- **Injecting faults** — killing processes, blocking network traffic, corrupting disks, stopping nodes, and more
- **Running on a schedule** — faults are injected automatically at configurable intervals
- **Monitoring health** — liveness checks verify the cluster is alive, safety checks detect errors in logs and metrics
- **Providing visibility** — a web UI shows active faults, execution history, and health check results

The tool runs as an orchestrator (central controller) plus per-host agents. The orchestrator plans which faults to inject and on which hosts; agents execute the faults locally and report results.

## How to Use Nemesis

### Installation

Deploy Nemesis to your cluster:

```bash
# Single-file config (cluster.yaml contains both hosts and database template)
nemesis install --yaml-config-location /path/to/cluster.yaml

# Two-file config (separate cluster.yaml and databases.yaml)
nemesis install \
    --yaml-config-location /path/to/config.yaml \
    --database-config-location /path/to/databases.yaml
```

The first host in the cluster configuration becomes the orchestrator; all other hosts become agents. Services are deployed as systemd units and started automatically.

### Accessing the UI

After installation, open the web UI:

```
http://<orchestrator_host>:31434/static/index.html
```

The UI shows:
- Available fault types grouped by category
- One scheduler, its profile and separate budgets for each pile
- Manual operations with exact targets, operation IDs and recovery progress
- Execution history and logs
- Liveness and safety check results

### Stopping Services

Stop all Nemesis services on the cluster:

```bash
nemesis stop --yaml-config-location /path/to/config.yaml
```

## High-Level Architecture

Nemesis consists of two main components:

### Orchestrator

The orchestrator is the central controller that:
- Maintains cluster state (hosts, health, active faults)
- Plans fault injection schedules
- Dispatches commands to agents via HTTP
- Runs liveness checks (cluster-wide health)
- Aggregates safety check results from agents
- Provides the web UI and HTTP API

### Agent

Each agent runs on a cluster host and:
- Receives fault injection commands from the orchestrator
- Executes faults locally (no SSH to other hosts)
- Runs safety checks on local logs and system state
- Reports execution results and health status back to the orchestrator

### Execution Flow

1. The scheduler chooses a fault and a target, or an operator selects them in the UI.
2. `FaultEngine` plans the operation, checks for conflicts and reserves the required failure budget.
3. The orchestrator sends each command to the agent responsible for its target.
4. The agent executes the command and reports the result.
5. For guarded faults, the orchestrator tracks recovery and releases the budget once health checks confirm it.

### Fault Categories

Nemesis supports several categories of fault injection:

- **Network** — isolate hosts from network, block DNS, skew time
- **Node** — kill node processes, stop/start nodes, suspend processes
- **Tablets** — kill specific tablet types, move tablets via Hive
- **Disk** — safely break/cleanup disks on nodes
- **Datacenter** — stop all nodes in a datacenter (multi-DC clusters)
- **Bridge pile** — stop all nodes in a bridge pile (bridge-enabled clusters)

## Chaos targets and failure model

Planning is entity-based (`ChaosTarget`), not host-only. Dispatch still goes to an agent host; the target says what to hit on that host (or cluster-wide for tablets).

| `target_kind` | Meaning |
|---|---|
| `host` | whole machine (time skew; network isolation if enabled) |
| `node` / `slot` / `disk` | YDB process / tenant slot / drive |
| `tablet` | Hive / tablet API (usually `guard_mode=BYPASS`) |
| `datacenter` / `pile` | topology fanout |

**Flow — boundary scheduler** (`boundary_scheduler.py`, what `deploy.py` starts and what drives scheduled chaos):

```text
tick: fill the budget up to the boundary
  → menu of (type, target) that currently fits the budget   (guard.budget_view)
  → pick uniformly → FaultEngine.inject(type, target)
      plan complete fanout → admission → guard.reserve(footprint) (atomic)
  → repeat while something fits; max_per_tick is only a burst fuse (default 16),
    tablet (BYPASS) chaos is capped separately by max_bypass_per_tick (default 1)
  → register recovery ownership → dispatch (payload includes chaos_target)
      planning/registration failure before sending releases any reservation;
      any delivery failure, including the first timeout, keeps the lease tracked
      and charged. Confirmation is paused during dispatch and requires newer HC.
  → RecoveryProbe releases the budget on healthcheck facts — never on a timer
       self    — the per-kind predicate holds (else: stuck past stuck_timeout_sec, budget kept)
       extract — dispatch the extract after auto_recovery_sec, then the same predicate
                 must confirm within confirm_timeout_sec (else: stuck, budget kept)
  → sleep base_interval ± jitter (default 15s — the healthcheck/probe cadence)
  → stop(): drains still-held toggle faults through their extract (leases move to confirm)
```

The scheduler controls timing and candidate selection. Both scheduled and manual
requests go through `FaultEngine`, which locks all targets in a compound plan
atomically before dispatch. Manual and automatic restores use the same
`RecoveryProbe` to avoid issuing concurrent restores for the same operation.

**Recovery predicates are per target kind** (`hc_model.py`, over the cluster-wide healthcheck each host's endpoint serves):

- `node` / `disk` — host endpoint answers **and** every pdisk/vdisk with the `"{node_id}-"` id prefix is GREEN (strict: BLUE resync / YELLOW SyncGuidRecovery block release until redundancy is restored).
- `slot` — alive compute nodes (non-empty `pools`) back to the pre-inject count. Without a fresh HC baseline the inject is skipped (boundary) or rejected with 503 (manual).
- `host` (time skew) — endpoint answers and `compute.clock_skew` is GREEN.
- `datacenter` — every DC endpoint answers and its nodes' storage is GREEN; without resolvable node ids the predicate never recovers (stuck, not silent release).

While healthcheck data is stale or no endpoint answers, the probe is *blind*: releases and stuck detection pause, but scheduled extracts still fire. Blindness is reported to `/api/problems` as `recovery_probe_blind` after the HC grace (`max_hc_age_sec`, 180s) on first boot, or at once when sight is lost; the entry resolves when sight returns. Without a probe wired, FULL-guarded types are not offered at all.

**Two independent budgets**, both from `cluster.yaml` (the erasure mode, `location.rack` / `data_center`). The erasure mode is read as `static_erasure` or `erasure` — `ydb/tools/cfg` accepts both spellings — at the top level or under `config:`, the same two places `hosts` is looked up:

- *Storage domains* — `block-4-2` allows two domains, `mirror-3-dc` allows one full realm plus one domain elsewhere, and `none` allows zero.
- *Slots* — killing a dynamic node does not reduce storage redundancy, so it draws from its own budget: ≤ 30% of the cluster's slots down at once (`total_slots × slot_fraction`, ≥1 on small clusters). Charged by `reserve` in the shared engine for boundary/manual. `filter_safe` checks both budgets; `reserve` repeats the check atomically.

The default storage domain is a rack within a data center. With
`fail_domain_type: disk`, each drive in the host's `host_configs[].drive` list
is a separate domain. Nemesis resolves the list by `host_config_id`.
`SafelyBreakDiskNemesis` reserves one drive and uses its exact path for injection
and restore. Node loss and `SafelyCleanupDisksNemesis` affect every drive on the
node. On a six-drive host with `block-4-2`, either operation exceeds the
two-domain budget. Datacenter faults count all affected drives.

**Bridge budgets are independent per pile.** Each pile has
its own erasure allowance and its own slot limit (`max(1, floor(pile_slots * 0.3))` when
slots exist). An unused allowance in one pile cannot be borrowed by another. A footprint
spanning piles must fit all affected budgets atomically. `/api/scheduler` and `/api/problems`
expose per-pile budgets in `failure_budget.piles` alongside the cluster totals.

`TargetTopology` resolves node/slot placement from inventory, separately from the agent's
address. This also supports several processes belonging to different piles on one physical
host. Whole-host and DC/pile impacts include their affected storage domains and slots.
Bridge hosts must name a configured `location.bridge_pile_name`; unresolved resource
placement is rejected instead of using a shared fallback budget. Whole-pile loss is not
made safe merely by having another pile: it still requires a separate bridge-aware policy.

**The failure model is mandatory.** An unusable `cluster.yaml` — missing, unparsable, no recognizable erasure mode, a host without `location.rack`, or (for `mirror-3-dc`) without `location.data_center` — raises `FailureModelConfigError` and the orchestrator refuses to start. There is no unguarded mode: chaos that ignores fault tolerance is worse than no chaos.

Whole-pile faults share one cluster-wide reservation. They require an empty infrastructure
budget and block other guarded faults until recovery. Disk and slot limits remain per pile.
Admission and release require a healthy bridge view from each pile, including database
synchronization. Release also waits for execution receipts and fresh resource health checks.
Tablet faults use BYPASS.

**Catalog fields** (in `cluster_entries.py`): `target_kind`, `impact_scope`, `guard_mode` (`FULL` — filtered and accounted for; `BYPASS` — costs no budget, for tablet chaos), optional `recovery` (`extract` for faults that stay applied until extracted), `auto_recovery_sec` (toggle faults: when the probe dispatches the extract), `stuck_timeout_sec` / `confirm_timeout_sec` (probe timeouts; defaults by scope: DISK 3600s, DATACENTER 1800s, else 900s), `supports_manual`, `boundary_safe` (a custom planner must opt in before the boundary scheduler may drive it — otherwise it could inject something other than the reserved target).

**Agent contract:** node/slot/disk runners require explicit ids in `chaos_target` (`node_id`, `slot_idx`, `ic_port`) — no hostname guessing.

**UI / API:**

- History shows the target (not only host)
- Manual fault selects a type and exact inventory target, shows host/pile/DC/rack placement, and optionally sets the hold duration for this operation only. Types whose planners cannot execute an explicitly reserved target are shown as unavailable.
- `GET /api/inventory` — hosts/nodes/slots used for planning
- `GET /api/scheduler`, `POST /api/scheduler/start|stop` — boundary scheduler state and profile (`enabled`, `base_interval`, `jitter`, `max_per_tick`, `max_bypass_per_tick`). Rejected with 400: invalid values, unknown type names, and types whose planner keeps its own target state (`supports_boundary_scheduler`)
- `GET /api/problems` — nemesis-side problems: faults that never recovered (budget still held), a blind recovery probe (no fresh healthcheck data), and a degraded inventory (harness unavailable → synthesized node ids, no slot chaos). `ydb/tests/stability/tests` fetches this when disabling nemesis and attaches it to the Allure report
- The Scheduler card shows run state, profile, separate storage/slot budgets per pile, per-pile recovery counts and problems. Operations shows both manual and scheduled faults, their delivery status and recovery progress; it can filter by pile. Stale compute counts are unknown, not zero.

**Metrics (orchestrator):**

Chaos lifecycle and failure-budget leases are emitted on the orchestrator (not on agents). Scraped via monlib `/sensors` on `nemesis_mon_port` (default 8666); each transition is also logged as `nemesis_metric {json}`.

| Event | Meaning |
|---|---|
| `fault.started` / `fault.extract_dispatched` / `fault.ended` / `fault.stuck` | What was shaken, where, and when the fault opened/closed |
| `budget.acquired` / `budget.released` | When an identity entered / left the failure-model budget |
| `budget.acquire_rejected` | `reserve` refused (budget full) |

Useful sensors: `NemesisFaultActive`, `NemesisFaultActiveTotal`, `NemesisBudgetHeld`, `NemesisBudgetImpairedRacks`, `NemesisBudgetImpairedSlots`, `NemesisBudgetMaxSlots`, counters `NemesisFaultStarted` / `Ended` / `Stuck`, `NemesisBudgetAcquired` / `Released`, `NemesisFaultHoldSecondsSum` + `NemesisFaultHoldCount`. All series carry a `nemesis` label (chaos class name, or `unknown`) so Monium legends like `{{nemesis}}` resolve. Agent counters such as `InjectCompleted` track command execution.

Each transition logs two lines on the orchestrator: a human-readable summary (`budget acquired: …`, `fault started: …`, …) and a machine-readable `nemesis_metric {json}` payload.

## Fault operations

### Manual operation API

- `GET /api/faults` lists types, availability/reasons and recovery metadata.
- `GET /api/targets?type=<name>` lists exact inventory targets with placement.
- `POST /api/operations` accepts `{"type": "...", "target": {...}, "hold_sec": 30}`.
  `hold_sec` is optional, bounded to 1–86400 seconds and only valid for extract-mode
  faults. It never mutates a shared planner or scheduler profile. The target must
  match an inventory entry, including its port. Success returns HTTP 201 and an
  `operation_id`; delivery acceptance does not mean execution or recovery.
- `GET /api/operations` returns active operations and up to 100 recent completed
  records for this orchestrator process lifetime. Delivery failures remain visible;
  guarded faults retain recovery ownership and their budget.
- `POST /api/operations/<operation_id>/restore` requests restore of that particular
  toggle. It never resolves a new operation by target identity. Completed operations
  are no-ops; unknown IDs return 404. The budget stays held until fresh observations
  confirm recovery. Automatic and manual restore use the same probe synchronization.
- `GET /api/history` lists recent command deliveries; agent execution logs remain
  separately available in the UI.

### Command delivery and execution results

`CommandDispatcher` records deliveries and metrics for scheduled and manual
operations. `AgentCommandTransport` passes the exact target to the local
`AgentExecutionService` or to a remote agent via `POST /api/processes`.
The agent address identifies where to run the command. The target identifies
the specific node, slot or disk on that host.

The agent acknowledges acceptance with an execution receipt. The orchestrator
polls for completion locally or via `GET /api/executions/<receipt>`. A delivery
timeout can occur after acceptance, so the transport reports the failure without
retrying the injection. `FaultEngine` keeps the reservation during recovery.

In the Operations view and `GET /api/operations`, `state` tracks the operation
lifecycle and `execution.status` reports the command outcome (`pending`, `running`,
`succeeded`, `failed`, `unknown` or `not_sent`). Each command includes its result,
exit code and bounded error text. A failed execution remains visible after YDB
recovers. `unknown` means the agent result is unavailable.

For faults that require an explicit restore, `RecoveryProbe` retries failed
restores and waits for successful execution and a fresh health check in each
affected pile before releasing the reservation.

## Extending Nemesis

### Adding a New Fault Type

To add a new chaos scenario:

1. **Create a runner class** — inherit from `MonitoredAgentActor` and implement `inject_fault` and `extract_fault`:

```python
from ydb.tests.stability.nemesis.internal.nemesis.monitored_actor import MonitoredAgentActor

class MyCustomNemesis(MonitoredAgentActor):
    """Description of what this fault does."""

    def inject_fault(self, payload=None):
        # Execute the fault locally on this host
        # Use subprocess for system commands, or call cluster APIs
        pass

    def extract_fault(self, payload=None):
        # Restore the system to normal state
        pass
```

2. **Register the type** — add an entry to `internal/nemesis/cluster_entries.py`:

```python
def all_nemesis_type_entries() -> dict[str, dict[str, Any]]:
    out = {}
    # ... existing entries ...

    out["MyCustomNemesis"] = {
        "runner": MyCustomNemesis(),
        "schedule": 300,  # default interval in seconds
        "ui_group": "MyGroup",  # must exist in NEMESIS_UI_GROUPS
        "target_kind": TargetKind.NODE,  # what planners select
        "impact_scope": ImpactScope.NODE,  # failure-model projection
        "guard_mode": GuardMode.FULL,
        # "supports_manual": False,  # if planner.manual() is unsupported
        # Optional: specify a custom planner
        # "planner_cls": MyCustomPlanner,
        # "planner_factory": lambda key: MyCustomPlanner(key),
    }
    return out
```

3. **Add a UI group** (if creating a new category) in `internal/nemesis/catalog.py`:

```python
NEMESIS_UI_GROUPS: dict[str, dict[str, str]] = {
    # ... existing groups ...
    "MyGroup": {
        "description": "My custom fault category",
    },
}
```

4. **Re-export the runner** from `internal/nemesis/runners/__init__.py`:

```python
from ydb.tests.stability.nemesis.internal.nemesis.runners.my_module import MyCustomNemesis

__all__ = [
    # ... existing exports ...
    "MyCustomNemesis",
]
```

### Custom Planners

By default, Nemesis uses `DefaultRandomHostPlanner`, which picks one random **candidate**
(`ChaosTarget` of the type's `target_kind`) per tick. For more complex behavior, create a custom planner.

Then register it in `cluster_entries.py`:

```python
out["MyCustomNemesis"] = {
    "runner": MyCustomNemesis(),
    "schedule": 300,
    "ui_group": "MyGroup",
    "planner_cls": MyCustomPlanner,  # or use planner_factory
}
```

### Adding a Liveness Check

Liveness checks run on the orchestrator and verify cluster-wide health:

1. Add to `internal/orchestrator/orchestrator_warden_catalog.py`:

```python
ORCHESTRATOR_LIVENESS_CHECKS: Tuple[OrchestratorLivenessCheck, ...] = (
    # ... existing checks ...
    OrchestratorLivenessCheck(
        name="MyLivenessCheck",
        description="Check something cluster-wide",
        build=lambda cluster: MyLivenessWarden(cluster),
    ),
)
```

2. Implement the warden class:

```python
class MyLivenessWarden:
    def __init__(self, cluster):
        self.cluster = cluster

    @property
    def list_of_liveness_violations(self) -> list[str]:
        # Return a list of violation messages, or empty list if OK
        violations = []
        # ... check cluster state ...
        return violations
```

### Adding a Safety Check

Safety checks run on agents (local logs) or the orchestrator (cluster state):

**Agent-side check** (access to local logs/dmesg):

1. Add to `internal/agent/agent_warden_catalog.py`:

```python
def collect_agent_safety_check_specs(ctx: AgentSafetyContext) -> List[SafetyCheckSpec]:
    return [
        # ... existing specs ...
        SafetyCheckSpec(
            name="MyAgentSafetyCheck",
            description="Check local logs for errors",
            build_warden=lambda: MyAgentSafetyWarden(ctx.kikimr_logs_directory),
        ),
    ]
```

2. Implement the warden:

```python
class MyAgentSafetyWarden:
    def __init__(self, logs_dir):
        self.logs_dir = logs_dir

    def list_of_safety_violations(self) -> list[str]:
        # Scan logs and return violation messages
        violations = []
        # ... grep logs for error patterns ...
        return violations
```

**Orchestrator-side check** (cluster-wide):

1. Add to `internal/orchestrator/orchestrator_warden_catalog.py`:

```python
def collect_orchestrator_cluster_safety_specs(cluster) -> List[SafetyCheckSpec]:
    return [
        # ... existing specs ...
        SafetyCheckSpec(
            name="MyClusterSafetyCheck",
            description="Check cluster state",
            build_warden=lambda: MyClusterSafetyWarden(cluster),
        ),
    ]
```

2. Implement the warden:

```python
class MyClusterSafetyWarden:
    def __init__(self, cluster):
        self.cluster = cluster

    def list_of_safety_violations(self) -> list[str]:
        # Check cluster state and return violations
        violations = []
        # ... query cluster APIs ...
        return violations
```

All safety wardens must implement `list_of_safety_violations() -> list[str]`.


### Planned CMS admission (not enabled yet)

CMS admission belongs in the shared FaultEngine, before dispatch by either the
boundary scheduler or manual operations. It must not be implemented as a separate
check in each scheduler. The proposed scheduler setting is `admission_policy`:

- `local` (default): current Nemesis failure model.
- `local_and_cms`: both per-pile budgets and a CMS permission are required.
- `cms` (subsequent stage): CMS supplies availability policy; Nemesis still owns
  operation conflicts, execution tracking and recovery. Fixed local erasure limits
  must not silently prevent exercising the cluster's own failure model in this mode.

These are design options, not currently accepted configuration values.

The protocol is defined in `ydb/core/protos/cms.proto`; the HTTP handlers in
`ydb/core/cms/http.cpp` expose `/cms/api/permissionrequest` and
`/cms/api/managepermissionrequest` on the monitoring endpoint. Use real permissions,
not `DryRun`: a preflight without a retained permission cannot protect concurrent
operations. Request the complete action set with partial permission disabled and
scheduling disabled. Keep permission IDs with the operation, renew their duration
while necessary, and complete them only after recovery. Reject unused permissions
when an operation is cancelled before dispatch. Permission expiry is not evidence
that the fault has recovered.

Planning must resolve the actual resources before requesting admission: a physical
host action includes all its affected processes, whereas a node/slot action uses
its concrete YDB node identity. Disk actions require a CMS device identity before
execution; choosing a random disk on the agent afterwards is incompatible with
this contract. DC/pile actions expand to the complete set of affected resources.
The action mapping and availability mode need explicit validation against the
supported YDB versions. `FORCE_RESTART`, which bypasses checks, is not an admission
safety policy. Actions without a faithful CMS mapping are rejected when CMS is
required, including actions otherwise marked as bypassing local budgets.

Denial, partial approval, unavailable CMS or a request timeout prevent injection;
there is no automatic fallback to local policy. Restore must remain possible
without requesting another permission. Integrate this lifecycle with atomic local
reservations and shutdown, including cleanup of permissions acquired before a
failed dispatch. Do not infer absence of an effect from a dispatch timeout.

Slot recovery captures a baseline for each affected pile. `RuntimeNodePiles`
refreshes `node ID -> pile` from the YDB monitoring endpoint
`/viewer/json/nodes?fields_required=SystemState`, using
`SystemState.Location.BridgePileName`; it does not infer a pile from the physical
host or cache dynamic IDs across restarts. The application tries the first two
configured monitoring endpoints. A deployment must expose this location field
and allow the monitoring request; an unavailable/incomplete mapping blocks bridge
slot admission and confirmation instead of falling back to the global count.
Non-bridge clusters use a cluster-wide count.

The healthcheck's compute nodes are partitioned using this current mapping, with
the minimum count across reporting endpoints for each pile. Growth in another
pile cannot confirm recovery. Missing bridge storage evidence also cannot confirm
a node/disk/group recovery; the affected node's storage must actually be observed
and GREEN. This is pile-level slot recovery, not proof that the same process has
returned: a replacement slot in the same pile may restore its population.

`FaultPlan` and the engine's admission extension receive the complete dispatch
plan before sending, including local-budget BYPASS faults. This extension currently
has no provider configured; it must not be mistaken for a CMS permission lifecycle.
Permission renewal/completion and the scheduler setting remain future work.

## Operating Nemesis

### Service shutdown and restoration

`nemesis run` handles SIGTERM and SIGINT explicitly. The signal handler only wakes
the main loop; shutdown then closes admission on the FaultEngine, boundary scheduler
and local execution service. It waits for current dispatch and agent actions,
restores retained impacts, then stops background checks and the HTTP server.
`atexit` is only an idempotent fallback.

Agents record recovery ownership before invoking a runner, including an inject
that subsequently fails. A successful extract removes that record; a failed one
remains visible in the shutdown report. Automatic/manual/shutdown extracts for
the same recorded effect do not execute twice. An agent receiving SIGTERM drains
its own state, independently of the orchestrator and service stop order.

When the orchestrator stops, it calls the internal `/api/agent/drain` endpoint
concurrently on remote agents and waits for execution completion, not just command
acceptance. A new orchestrator reopens fully-drained agents through the internal
`/api/agent/resume` endpoint before its first command on each host, including restore. A failed
resume is retried on the next command attempt; an agent processing its own SIGTERM
cannot reopen.
The `nemesis stop` command stops the orchestrator first while agents are available,
then stops agents. Drain active operations before upgrading the orchestrator
and agents together. All hosts must support the same execution receipt protocol.

Generated units use `TimeoutStopSec=150`, `KillMode=mixed` and the
`nemesis.service` alias. Thus `systemctl stop nemesis` first signals the Nemesis
main process, allowing its restoration helpers to finish. Reload the unit after changing these settings. The application deadline defaults to 120 seconds
(`SHUTDOWN_TIMEOUT_SEC`); keep the systemd deadline larger if changing it.

The result is saved to `$NEMESIS_INSTALL_ROOT/shutdown.json` (default
`/Berkanavt/nemesis/shutdown.json`) and failures are logged. Restore failure,
unreachable agents or deadline expiry produce an error report and a nonzero
Nemesis exit status. Successful cleanup means restore actions completed, not that
YDB has already rebuilt redundancy. SIGKILL/power loss is outside this graceful
shutdown contract; the in-memory action ledger is not a crash-recovery journal.

### Local cluster discovery

For ydbd processes on the orchestrator host, start with one reachable viewer URL:

```sh
nemesis run --cluster-endpoint http://localhost:8765
```

`CLUSTER_ENDPOINT` is also supported. This mode requires no cluster YAML and does
not use the deployment harness. Viewer configuration and node state supply
placement, erasure, pile membership and IC/gRPC/HTTP endpoints. For a harness cluster on Linux, use a loopback viewer and run Nemesis as the same
user in the same PID namespace. Nemesis checks the PID reported by the viewer
against the local process and its IC and monitoring ports. It can suspend a
static node, resume that same process and run the supported tablet faults. If all
local processes have been replaced, restart Nemesis to select the cluster again.

Local process faults require Linux pidfd support. Nemesis keeps the descriptor
until restore so a replacement process cannot receive the resume signal.
Tablet faults use the discovered gRPC endpoints. For disk-level geometry
(`DomainLevelEnd: 256`), discovery resolves each static node's drives through
`BlobStorageConfig.DefineBox` and `DefineHostConfig`. For harness configurations
without a box, discovery combines `ServiceSet.PDisks` with the drives reported by
the nodes. Missing drive information blocks discovery. Drain and restart Nemesis
when permanently removing a drive.

`TOPOLOGY_REFRESH_SEC` defaults to 15 and `TOPOLOGY_MAX_AGE_SEC` to 90. Inspect
`GET /api/discovery` for endpoints, generation, age, errors and deferred updates.
Topology/budget changes wait until existing effects and recovery leases finish;
endpoint failover continues during recovery. Each pile retains its own storage
and slot budget. A missing response does not remove a previously known resource
or free its budget. Dynamic node IDs are reconciled by host and IC port. Automatic
removal of retired dynamic slots is deliberately not inferred from disappearance.
Stale discovery rejects new injections but does not prevent restoration.

Automatic process discovery also reads `PID` from `/viewer/json/sysinfo`.
The bootstrap must expose `/viewer/config` and `/viewer/json/nodes`, including
SystemState endpoints and location. An incomplete response or unsupported erasure
is rejected.

### Discovery updates

Discovery keeps pile identity stable by name within one Nemesis installation;
reordering the cluster's pile list does not change budget ownership. Changing the
set of pile names or moving an existing node between piles requires draining and
restarting Nemesis. Unexplained disappearance of a previously discovered resource
blocks new injections; restoration stays available. For an intentional permanent
removal, drain and restart against the new inventory. Missing historical resources
are never usable as additional failure capacity.

`GET /api/discovery` distinguishes observation freshness, applied generation,
pending updates and `missing_nodes`. Unchanged observations refresh freshness
without changing generation, including while faults are active. Changed budgets
and targets are applied together through FaultEngine after existing owners drain.

### SQL workload recovery

To enable the optional SQL recovery check, set these variables on the orchestrator.

```sh
SQL_RECOVERY_DATABASE=/Root
SQL_RECOVERY_QUERY_FILE=/absolute/path/workload-recovery.sql
SQL_RECOVERY_TIMEOUT_SEC=10
# For YAML-based installations without endpoint discovery:
SQL_RECOVERY_ENDPOINT=grpc://localhost:2135
```

The query must read the workload's tables and return exactly one result set,
one row, and a Boolean `ok=true`. For example, for a workload-owned sentinel:

```sql
SELECT COUNT(*) = 1 AND MIN(value) = "ready" AS ok
FROM recovery_marker WHERE id = 1;
```

The table/data are owned by the campaign; Nemesis does not create or repair them.
The query runs in a snapshot read-only transaction, every five seconds after the
previous attempt. Connection, session acquisition and SQL execution each have
the configured timeout; an attempt has no retries. A fresh driver rotates among
currently discovered endpoints and uses SDK discovery. Configure normal SDK
credentials for authenticated clusters. Avoid unbounded scans in this query.
This is one database-level workload invariant, not proof of every application's
correctness or SQL routing to each pile.

When enabled, fresh SQL success is required before admitting any fault. The
failure budget is released only after both the existing per-pile healthcheck
predicates and a SQL check **started after injection/restore** pass. A failure,
missing observation or observation older than 30 seconds holds the budget.
SQL checks run separately, so an unavailable workload cannot prevent restore or
`systemctl stop nemesis`. Shutdown still confirms restoration of effects; it
does not claim that SQL has recovered. Scheduler and operations views display
SQL status and errors separately from healthcheck and execution results.
