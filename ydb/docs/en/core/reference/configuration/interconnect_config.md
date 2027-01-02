# interconnect_config

The `interconnect_config` section configures the [actor system interconnect](../../concepts/glossary.md#actor-system-interconnect), the internal network transport between {{ ydb-short-name }} nodes. Interconnect v2 is an alternative TCP transport with asynchronous network I/O processing. It can improve the efficiency of node-to-node communication and supports traffic compression. Results depend on the workload, so monitor CPU, network usage, and latency during adoption.

This article describes prerequisites, activation, verification, migration, and rollback.

## Protocol Selection {#negotiation}

Interconnect v1 and v2 can run side by side in one cluster. A new session uses v2 only when both nodes support v2, start with a nonzero `v2_config.threads` value, and set `v2_config.enable: true`. Otherwise, the nodes establish a v1 session. An established session keeps its negotiated version.

Before migration, check the **Version** column on the [Nodes page](../ydb-ui/ydb-monitoring.md#node_list_page) and ensure that the documentation for those builds describes Interconnect v2. After configuration, the **Session** column in the [Interconnect Overview](../ydb-ui/interconnect-overview.md) shows each session's actual version. If it shows `v1`, check both nodes' versions and settings and inspect logs for v2 initialization errors.

## Prerequisites {#prerequisites}

- **TCP transport.** Set `interconnect_config.start_tcp: true` and check this setting in the effective cluster configuration.
- **Linux with `io_uring`.** Service and container policies must allow `ydbd` to use `io_uring`. If the policy forbids SQPOLL kernel polling threads, set `v2_config.enable_sqpoll: false`.
- **Encryption.** Both nodes must use compatible `interconnect_config.encryption_mode` values and compatible TLS settings for encrypted sessions. Do not disable encryption to adopt v2. See [Interconnect TLS](tls.md#interconnect).
- **CPU resources.** V2 workers and SQPOLL threads consume CPU. Check resource headroom with your node monitoring system.

## Enabling Interconnect v2 {#enabling}

Add the following fragment to the node configuration while preserving other settings:

```yaml
interconnect_config:
  start_tcp: true
  v2_config:
    enable: true
    threads: 2
```

Start with two workers per node when sufficient CPU headroom is available. After checking the load, increase the count only when the existing workers are heavily loaded and free CPU cores remain. A value of `0` disables v2 engine creation.

The example does not change encryption settings. Apply the same `enable` value to the startup configuration and centrally delivered cluster configuration when a node uses both methods. See [Configuration delivery methods](../../devops/configuration-management/compare-configs.md).

If a node fails to start because of v2 initialization, set `v2_config.threads: 0` and restart it to restore operation with v1. Then check `io_uring` and SQPOLL availability.

## Main Settings {#settings}

| Parameter | Default | Description |
| --- | --- | --- |
| `enable` | `false` | Enables v2 negotiation for new sessions. A central update applies without a restart, but existing sessions keep their version. |
| `threads` | `0` | Number of v2 workers. Zero disables v2 regardless of `enable`. Changing it requires a restart. |
| `enable_sqpoll` | `true` | Uses kernel-side submission polling. Disable it under security-policy restrictions or high kernel-poller load. Changing it requires a restart. |
| `checksum_events` | `false` | Adds event checksums for integrity diagnostics at additional CPU cost. A checksum mismatch terminates the receiving session with an error. Changing it requires a restart. |

Other `v2_config` parameters tune internal buffers and queues. Change them only during performance analysis with {{ ydb-short-name }} developers.

## Traffic Compression {#compression}

Interconnect v2 can compress traffic with Zstandard. This reduces transmitted data volume at additional CPU cost. Both nodes must offer and accept `ZSTD` for a session to use compression.

| Parameter | Default | Description |
| --- | --- | --- |
| `compression_codec` | `NONE` | Valid values are `NONE` and `ZSTD`. Both nodes must select `ZSTD` for compression. |
| `compression_level` | `1` | Compression level used when sending from this node. A higher level can compress more but requires additional CPU. |
| `compression_cross_data_center_only` | `false` | Compress only between nodes with different known `data_center` labels. Compression is disabled if either node's label is unknown. |

Compression settings apply at node startup. Check the negotiated mode in the **Compression** column of the [Interconnect Overview](../ydb-ui/interconnect-overview.md). Evaluate the result using network traffic volume and CPU consumption.

## Verification and Monitoring {#observability}

In the [Interconnect Overview](../ydb-ui/interconnect-overview.md), check:

- **Connected** shows `yes` for every expected peer;
- **Session** shows the expected `v1` or `v2` version;
- aggregate counters show the expected number of sessions for each version;
- when compression is enabled, **Compression** shows the negotiated mode.

For detailed diagnostics, open a peer page through **Peer node id**. The **Uring engine details** panel contains v2 session information.

Session lifecycle messages use the `INTERCONNECT_SESSION` log component. Set it to `INFO` (`6`) as described in [Per-component log settings](log_config.md#entry-objects). `ICS90` marks session creation, `ICS91` handshake completion, `ICS92` session termination, and `ICS99` a connection-registration error.

## Migrating from Interconnect v1 {#migration}

The goal is to move sessions to v2 without restarting the whole cluster at once and verify the result on every node.

1. Check the [prerequisites](#prerequisites) and node versions. Update builds first if necessary.
2. Set `v2_config.enable: true` and choose `threads` in the startup and centrally delivered configurations when both methods are used. Apply the configuration.
3. Perform a [rolling restart](../ydbops/rolling-restart-scenario.md) of static and dynamic nodes. V1 and v2 sessions can coexist during the transition.
4. After the restart, check **Connected**, **Session**, and **Compression** in every node's Interconnect Overview. Inspect logs, CPU load, network traffic, and latency. If a session remains on v1, check both participants' settings and v2 support.

## Rolling Back to Interconnect v1 {#rollback}

1. Set `v2_config.enable: false` in the startup and centrally delivered cluster configurations. To release workers as well, set `v2_config.threads: 0` in the startup configuration.
2. Apply the configuration and perform a rolling restart to replace existing sessions.
3. In the Interconnect Overview, confirm that expected peers are connected and use `v1`. Check logs for connection errors.

## Limitations {#limitations}

- Mutually negotiated TLS authentication without encryption uses v1 because TLS is applied only during authentication.
- Interconnect v2 uses TCP and does not transfer data over RDMA. Use v1 when RDMA is required.
- The current implementation does not support continuing a session over a new TCP connection. After connection loss, nodes establish a new session.

## See Also {#see-also}

- [Interconnect TLS](tls.md#interconnect)
- [Actor system configuration](actor_system_config.md)
- [Interconnect Overview](../ydb-ui/interconnect-overview.md)
- [Cluster monitoring](../../devops/observability/monitoring.md)
- [Rolling restart with `ydbops`](../ydbops/rolling-restart-scenario.md)
