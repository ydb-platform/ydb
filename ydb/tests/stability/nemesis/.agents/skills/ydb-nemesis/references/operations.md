# Distributed Nemesis operations

Paths are relative to the repository root. The CLI and HTTP details below come from ydb/tests/stability/nemesis/__main__.py, ydb/tests/stability/nemesis/internal/orchestrator/install.py, and ydb/tests/stability/nemesis/routers/orchestrator_router.py. Check the deployed revision when its responses differ.

## Build and deploy

1. Build on the selected Linux environment using the active build instructions:

   ```bash
   ./ya make --build relwithdebinfo ydb/tests/stability/nemesis
   ```

2. The resulting executable is ydb/tests/stability/nemesis/nemesis. The installer uses static/ beside the executable when present and falls back to the bundled UI. Override it with --static-location PATH. Relative paths resolve beside the executable.
3. Use the actual cluster YAML and, for a split configuration, the database template. The topology requires a recognized static_erasure or erasure and host location.rack; mirror-3-dc also requires location.data_center. Hosts/config may be top-level or under config. The first **sorted hostname** is the orchestrator; YAML order does not select it.
4. Inspect the destination before installation: install deploys and starts nemesis-agent.service on every configured host, uses sudo, and defaults to /Berkanavt/nemesis. --install-root changes files, but does not give the service a distinct name. It cannot isolate two installations on the same host by itself.
5. Once this deployment is within the task's scope, use the relevant form (replace example paths):

   ```bash
   ./ydb/tests/stability/nemesis/nemesis --help
   ./ydb/tests/stability/nemesis/nemesis install --yaml-config-location /absolute/cluster.yaml
   ```

   For a split config, append --database-config-location /absolute/databases.yaml. Set --kikimr-logs-directory to the actual YDB logs when the default /Berkanavt/kikimr/logs/ does not apply.

The default UI is http://ORCHESTRATOR:31434/static/index.html. Nemesis sensors default to 8666; the warden monitoring port defaults to 8765. The current CLI parses --mon-port but does not propagate it into settings; do not rely on it to change either endpoint. Installation starts services; check scheduler state separately. The test harness in ydb/tests/library/stability/deploy.py can start chaos as a subsequent step.

## Inspect before starting

Set NEMESIS_URL to the verified orchestrator URL, without a trailing slash. These commands use that variable:

```bash
curl --fail-with-body --silent --show-error --max-time 15 "$NEMESIS_URL/api/inventory"
curl --fail-with-body --silent --show-error --max-time 15 "$NEMESIS_URL/api/faults"
curl --fail-with-body --silent --show-error --max-time 15 "$NEMESIS_URL/api/scheduler"
curl --fail-with-body --silent --show-error --max-time 15 "$NEMESIS_URL/api/operations"
curl --fail-with-body --silent --show-error --max-time 15 "$NEMESIS_URL/api/problems"
```

1. Compare nodes/slots and their ports with the stand. Investigate degraded inventory or stale mappings before enabling affected faults.
2. Check /api/hosts/health for agent reachability and /api/healthcheck for YDB health. Resolve a blind recovery probe before guarded faults; an empty problems list alone is insufficient.
3. Check /api/scheduler for the active profile and /api/operations for ongoing faults and recovery before starting a campaign.
4. Select only catalog types appropriate to the requested failure model. A start request with omitted enabled retains the current profile, which initially includes disk, network, and clock faults. Never use an empty start body as a smoke check.

## Start and observe a bounded campaign

After a healthy workload baseline, this example enables only DataShard tablet restarts. Confirm the type exists and its cluster-wide targeting fits the experiment before using it:

```bash
curl --fail-with-body --silent --show-error --max-time 30 \
  -H 'Content-Type: application/json' \
  --data '{"enabled":["KillDataShardNemesis"],"base_interval":30,"jitter":0.2,"max_per_tick":1,"max_bypass_per_tick":1}' \
  "$NEMESIS_URL/api/scheduler/start"
```

1. The API has no campaign-duration field. The caller must enforce the chosen deadline and execute shutdown in a finally/cleanup path, including when the start response times out.
2. Tablet faults use BYPASS and do not consume the storage failure budget. They are not restricted to the workload's tables by this profile. Use explicit targeting in a reviewed stand adapter when other databases share the cluster.
3. FULL-guarded faults use separate storage-domain and slot budgets. erasure=none allows no storage-domain failures; compute-slot failures use their own budget.
4. For a manual fault, choose an available type from GET /api/faults and copy a target from `GET /api/targets?type=<name>`. POST /api/operations with type and target. For extract-mode faults, optionally include hold_sec.
5. Track the returned operation_id in GET /api/operations. Check execution.status and each command result alongside recovery state. On timeout, inspect ongoing operations before retrying. To restore a toggle early, `POST /api/operations/<operation_id>/restore`.
6. GET /api/history lists recent command deliveries. Preserve continuous orchestrator logs and fault timestamps for longer runs; nemesis_metric records describe lifecycle and budget transitions. Monitor /api/problems and /api/scheduler for stuck faults and held leases.

## Stop, recover, then stop services

Stop the scheduler and keep the orchestrator and agents running until recovery completes.

```bash
curl --fail-with-body --silent --show-error --max-time 60 -X POST "$NEMESIS_URL/api/scheduler/stop"
```

1. Verify that the scheduler is stopped. Wait for in-flight actions and extracts; the app-owned recovery probe continues after scheduler stop.
2. Inspect scheduler recovery_probe (tracked, confirming, stuck, blind, faults), failure_budget, host processes, healthcheck, and problems until recovery is confirmed or the experiment's recovery deadline expires. Nonzero tracked/confirming means recovery is pending; blind means health evidence is unavailable. Keep the services alive for pending extracts. Do not clear stuck state or restart the orchestrator merely to erase a held budget.
3. Request the experiment's time window: POST /api/hosts/warden/start with start_time/end_time Unix seconds (or since/until ISO timestamps), then poll GET /api/hosts/warden/results. Match started_at/completed_at to the new check run. Inspect every check's status, violations, errors, and missing hosts; top-level completed does not mean all checks passed. The default requested window is the last 24 hours, but some log wardens ignore it or filter only by file modification time. Check violation timestamps before attributing them to this campaign.
4. Run the independent workload/data audit described in experiments.md. Preserve failure evidence and distinguish recovered availability from correct data.
5. If service shutdown is requested and recovery is complete:

   ```bash
   ./ydb/tests/stability/nemesis/nemesis stop --yaml-config-location /absolute/cluster.yaml
   ```

   The CLI stops the orchestrator first, then the agents. Verify service states on all targeted hosts. On a custom stand, stop its actual service instead of the installer's fixed service name.
