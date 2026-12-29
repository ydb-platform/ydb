# Endpoint discovery across YDB SDKs

This manual test runs a single long-lived driver per process for C++, Go, Java,
.NET, Python and Python asyncio. It observes the drivers' own `ListEndpoints`
RPCs. It never writes to the database, calls an admin API or changes a balancer.
The operator prompts and report are in Russian.

## Build and run

Use Linux with OpenSSL, Go 1.26, Maven, JDK 17 or newer, .NET SDK 10 and
Python 3.12 with venv or uv. From this directory in a YDB checkout, run

```sh
./build.sh
.venv/bin/python -m unittest test_evidence
./probe local
```

The local fixture serves the real discovery protocol over TLS on loopback.
It advertises two different endpoint sets in turn and parks conditional requests
while the hash matches. It models immediate propagation of a flag change.
The SDKs keep their default discovery intervals, so allow several minutes.
The local run checks negotiation and instrumentation. Use live measurements
for propagation times on a cluster.

## Live run

Choose a test database and two approved balancer configurations A and B that
return different endpoint lists for that database. Keep the same TLS discovery
address throughout. Start at A with `EnableSubscriptionsInDiscovery` and
`EnableDiscoveryLongPolling` enabled. Record the original settings for cleanup.
Set `YDB_TOKEN` in the environment or use `--anonymous` for anonymous access.

```sh
./probe live --address host.example.org:2136 --database /Root/test
```

The default CA bundle is `/etc/ssl/certs/ca-certificates.crt`. Pass `--ca FILE`
to use another PEM bundle. Run in a terminal. At each prompt press Enter
immediately before the corresponding action, then wait for all six clients.
Avoid restarting clients or forcing an extra discovery.

1. Switch A to B while the drivers have long polls outstanding.
2. Disable `EnableDiscoveryLongPolling`. Wait for a successful regular refresh.
3. Switch B to A while the flag is off.
4. Enable `EnableDiscoveryLongPolling`. Wait for the drivers to resume long polling.
5. Switch A to B and then back to A at the two remaining prompts.

If the endpoint list stays the same, the measurement remains pending. A
balancer edit alone can leave a parked RPC on the original backend. Record
any separate rediscovery trigger in the experiment notes. Use Ctrl+C to
end an incomplete run. Restore the original configuration even if a run fails.

## Evidence

Each run creates a private directory under `runs/`. Open `report.html` to
compare clients, expand endpoint differences and check the RPC IDs. The same
measurements are in `timings.csv` and `summary.json`. To regenerate an interrupted
report, run `./probe report runs/<run-directory>`.

* `events.jsonl` contains UTC timestamps, monotonic nanoseconds, PIDs, operator
  marks and RPC IDs. The base64 fields are serialized `ListEndpointsRequest`
  and successful `ListEndpointsResult` messages. They include the database and
  endpoint topology. Keep these files private. Headers and tokens are omitted.
* `recv_s` measures time from the mark to the response. `request_s` measures
  time to the next request echoing the returned hash, including an empty hash
  on disable. A periodic switch has no hash acknowledgement.
* `hold_s` is the time a conditional RPC was already outstanding at the mark.
  `rpc_s` is the entire RPC duration. Compare `pending_rpc` (the long poll at
  the mark) with `rpc` (the call that delivered the new list). Check the request hash and any errors to
  distinguish a parked response from fallback to a full refresh.
* The collector timestamps messages from all processes on the same host.
  Live measurements include operator delay, configuration propagation, network
  and local logging. A repeated hash is evidence that discovery accepted the
  snapshot. The test makes no claims about SQL traffic or session migration.
* A completed scenario requires all six drivers to agree on the endpoint set.
  A change in endpoint order or hash alone does not count as a switch. Check
  the measured sets against the expected sites. There is no latency threshold.

The probes use client interceptors in C++, Go and Java. Python wraps the
generated discovery stub. The .NET probe uses the channel factory overload
on the SDK's internal driver type to observe unary gRPC frames. Recheck
these hooks when updating SDK versions.
