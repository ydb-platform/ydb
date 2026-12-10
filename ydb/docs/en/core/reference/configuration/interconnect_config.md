# interconnect_config

The `interconnect_config` section configures the [actor system interconnect](../../concepts/glossary.md#actor-system-interconnect), the internal network transport between {{ ydb-short-name }} nodes. Interconnect v2 is an alternative TCP transport that uses the Linux `io_uring` asynchronous I/O interface and a dedicated worker pool for network I/O and event serialization. This article describes its prerequisites, settings, observability, migration from Interconnect v1, rollback, and current limitations.

Interconnect v1 and v2 can run side by side in one cluster. A new session uses v2 only when both nodes meet all of the following conditions:

- `v2_config.enable` is `true`.
- The node was started with a nonzero `v2_config.threads` value and could create the `io_uring` engine.
- `interconnect_config.encryption_mode` is `DISABLED`.

If either node does not support v2, has negotiation disabled, lacks the engine, or uses an encryption mode other than `DISABLED`, v2 is not selected. The normal v1 negotiation and encryption compatibility rules still apply. In particular, `REQUIRED` and `DISABLED` endpoints are incompatible: this is a handshake failure, not a fallback to unencrypted v1. The negotiated version remains unchanged for the lifetime of a successfully established session.

V2 can also negotiate an external data channel (XDC), a separate TCP connection for eligible payload sections. Compression can cover the main channel and optionally XDC.

## Prerequisites {#prerequisites}

Before enabling Interconnect v2, check the following requirements:

- **Compatible {{ ydb-short-name }} versions.** Both nodes must support Interconnect v2. When migrating an older cluster, first complete the rolling binary update. Nodes with different Interconnect capabilities can still communicate through v1.
- **TCP transport.** Set `interconnect_config.start_tcp` to `true`. Check this setting in the effective cluster configuration.
- **Linux with `io_uring`.** The `ydbd` process must be allowed to create `io_uring` instances. Container and security policies must not block the corresponding system calls. Linux 5.13 or newer is recommended for the default fixed-file and shared receive-buffer configuration. After startup, verify engine creation as described in [Metrics](#metrics).
- **No Interconnect encryption.** Set `interconnect_config.encryption_mode` to `DISABLED`. Check the effective configuration, not only the state of an individual existing session. See [Interconnect TLS](tls.md#interconnect) and [Limitations](#limitations).
- **CPU resources.** Account for the dedicated v2 workers configured by `threads`. With kernel submission polling (SQPOLL) enabled, also account for kernel polling threads. Check CPU headroom with operating-system tools such as `top` or your node monitoring system before increasing these values.

{% note warning %}

Interconnect v2 does not support TLS. Do not disable Interconnect encryption unless your security requirements permit unencrypted traffic between {{ ydb-short-name }} nodes.

{% endnote %}

## Enabling Interconnect v2 {#enabling}

To enable v2, add `v2_config` to `interconnect_config`, choose a positive number of workers, and enable negotiation. The following example is a configuration fragment. Merge it into the top-level static configuration or into the `config` section of the cluster configuration, preserving unrelated settings:

```yaml
interconnect_config:
  start_tcp: true
  encryption_mode: DISABLED
  v2_config:
    enable: true
    threads: 2
```

The value `threads: 2` is an example, not a universal sizing recommendation. Select it according to the node workload and available CPU resources.

A nonzero `threads` value creates the v2 engine at node startup even when `enable` is `false`. This allows you to prepare nodes before enabling negotiation. Only `enable` is applied online. Changes to every other `v2_config` setting require a node restart.

An online change to `enable` affects handshakes for new sessions. Existing sessions retain their negotiated version, including when v1 resumes an existing session over another TCP connection. See [Migrating from Interconnect v1](#migration).

## Configuration settings {#settings}

Except for `enable`, all settings in this section are read at node startup. Apply changes through your usual cluster configuration workflow and perform a [rolling restart](../ydbops/rolling-restart-scenario.md) when required.

### General settings {#general-settings}

| Parameter | Default | Description |
| --- | --- | --- |
| `enable` | `false` | Enables v2 negotiation during new connection handshakes. This is the only v2 setting that can be changed online. It has no effect on a node without a running v2 engine. |
| `threads` | `0` | Number of dedicated v2 worker threads, excluding internal `io_uring` threads. Zero disables engine creation and prevents v2 negotiation regardless of `enable`. |
| `checksum_events` | `false` | Adds an XXH3-64 checksum to serialized events and validates it on receipt. This is intended for integrity diagnostics and adds CPU overhead. It does not encrypt or authenticate traffic. |
| `enable_preserialize_events` | `false` | Serializes outgoing events on the Interconnect session mailbox before passing them to the v2 engine. This moves serialization work from the v2 worker to the actor-system Interconnect pool and changes CPU load distribution. |

### `io_uring` settings {#uring-settings}

Use these settings to tune submission polling and socket or buffer registration. Change them only with appropriate load measurements because they affect both user-space and kernel CPU consumption.

| Parameter | Default | Description |
| --- | --- | --- |
| `enable_sqpoll` | `true` | Uses kernel-side submission polling for v2 `io_uring` rings. If the kernel poller is saturated while v2 workers still have CPU headroom, set this to `false` so workers submit operations themselves. |
| `rings_per_shard` | `1` | Number of `io_uring` rings per v2 worker. Each ring can have its own SQPOLL thread. Increase this value for poller-bound workloads; increase `threads` for serializer-bound workloads. |
| `sq_thread_idle_ms` | `2000` | Time in milliseconds that an SQPOLL kernel thread remains awake while idle before sleeping. Lower values reduce idle CPU consumption; higher values keep the poller warm for lower latency. Effective only with `enable_sqpoll: true`. |
| `share_rings_among_threads` | `false` | Shares kernel worker pools and SQPOLL threads between rings belonging to different v2 workers. This reduces the number of kernel polling threads from approximately `threads * rings_per_shard` to `rings_per_shard`. |
| `enable_fixed_files` | `true` | Registers session sockets in each ring's fixed-file table to reduce per-operation file-descriptor overhead. If registration is unsupported or the table is full, v2 falls back to ordinary file descriptors. |
| `fixed_files_per_ring` | `4096` | Number of entries reserved in each ring's fixed-file table. The main and external-data-channel sockets consume separate entries. Sessions beyond the table capacity use ordinary file descriptors. |
| `enable_provided_buffers` | `true` | Uses a shared receive-buffer pool for sessions whose read buffer is at its minimum size. If no shared buffer is available, v2 uses a session buffer instead. |
| `pool_buf_count` | `128` | Number of shared receive buffers reserved per ring. Each buffer has the size specified by `min_read_buffer_size_kb`, so this setting directly affects memory reservation. |

### Buffer and serialization-window settings {#buffer-settings}

Buffer sizes are specified in kibibytes (KiB) and adapt between the configured minimum and maximum. When `tcp_socket_buffer_size` is set, it also caps the maximum read-buffer and serialization-window sizes, but never below their configured minimums.

| Parameter | Default | Description |
| --- | --- | --- |
| `min_write_buffer_size_kb` | `4` | Initial and minimum size of scratch space used for outgoing bytes that must be copied. |
| `max_write_buffer_size_kb` | `256` | Maximum size of outgoing write scratch space. Aliased payloads do not use this buffer. The active serialization window can impose a smaller effective cap. |
| `min_read_buffer_size_kb` | `4` | Initial and minimum main-socket read-buffer size. Sessions at this size can use the shared receive-buffer pool. |
| `max_read_buffer_size_kb` | `256` | Maximum main-socket read-buffer size. |
| `min_serialize_window_size_kb` | `4` | Initial and minimum per-socket window for serialized bytes awaiting write completion. |
| `max_serialize_window_size_kb` | `256` | Maximum per-socket serialization window. Main and external-data-channel sockets have independent windows. When the external data channel is active, the main-socket window is additionally capped at 64 KiB. |

### Compression settings {#compression-settings}

Interconnect v2 can compress session traffic with Zstandard. Compression is negotiated separately for each new session. It is used only when both nodes set `compression_codec: ZSTD` and both nodes' cross-data-center policies allow compression for that peer. Nodes can use different compression levels and savings thresholds.

| Parameter | Default | Description |
| --- | --- | --- |
| `compression_codec` | `NONE` | Compression offered and accepted by this node. Possible values are `NONE` and `ZSTD`. Both nodes must select `ZSTD` for the session to use compression. |
| `compression_level` | `1` | Zstandard level used by this node's sender. Zero selects the library default level 3, and negative values select faster levels. Values outside the supported Zstandard range are clamped. Peers can use different levels. |
| `compress_external_data_channel` | `false` | Also offers compression for the external data channel. It is used only when both nodes enable this setting and the external data channel itself is enabled and established. |
| `compression_cross_data_center_only` | `false` | Offers and accepts compression only when both nodes have known `data_center` labels and those labels differ. Equal labels count as the same data center even across [bridge piles](../../concepts/glossary.md#pile). If either label is unknown, compression is disabled for the session. |
| `compression_min_savings_per_mille` | `125` | Minimum wire-size reduction required to send a compressed block instead of raw bytes, in thousandths of the uncompressed size and including framing. The default `125` requires at least 12.5% savings. Zero accepts any strictly positive saving. Values above `1000` are clamped to `1000`. |

If a block does not meet the savings threshold, v2 sends it without compression. Compression reduces transferred data volume but does not provide confidentiality.

## Observability {#observability}

Interconnect v2 diagnostics include node-level metrics, structured logs, and per-peer web pages. Use them together: the presence of the engine does not prove that a particular session negotiated v2.

### Metrics {#metrics}

V2 creates metrics in the `interconnect` group with the `subsystem=uring` label. The `shard` label identifies the v2 worker context. They are available on each node's monitoring port, by default `8765`, at the following JSON endpoint:

```text
http://<ydb-server-address>:<ydb-port>/counters/counters=interconnect/json
```

Where:

- `<ydb-server-address>` is the node address, for example `ydb-node.example.com`.
- `<ydb-port>` is the node monitoring port, for example `8765`. Use `https` when TLS is enabled for monitoring.

For browser and Prometheus access, use the corresponding endpoints described in [Accessing metrics via the web interface](../../devops/observability/monitoring.md#web-metrics). The metrics are created when the engine starts, even if `enable` is `false`. Therefore, `subsystem=uring` confirms engine creation, while `SessionsRegistered` and the per-peer web page confirm actual v2 usage.

Most v2 sensors are cumulative counters. Calculate rates over time for throughput and activity monitoring. Important sensors include:

| Metrics | Description |
| --- | --- |
| `SessionsRegistered`, `SessionsUnregistered` | Number of v2 session registrations and unregistrations submitted to the engine. Growth of `SessionsRegistered` confirms that v2 sessions are being created. |
| `EventsSent` | Number of outgoing events submitted to the v2 engine. |
| `EventsReceivedCallback`, `EventsReceivedActorSystem` | Number of incoming events delivered through direct receive callbacks and through the actor system, respectively. |
| `BytesSent`, `BytesReceived` | Number of bytes written to and read from v2 sockets, including the main and external-data-channel sockets. |
| `BytesCopied`, `BytesAliased` | Number of outgoing bytes handled by copying and by aliasing existing payload buffers during serialization. |
| `SQEAllocated`, `SubmitCount`, `CQEProcessed` | Number of allocated submission entries, submission calls, and processed completion entries. Useful for analyzing `io_uring` batching and activity. |
| `EventWakeups`, `PushedAsFirst`, `PushedTotal` | Worker wakeups and commands queued to workers. `PushedAsFirst` counts commands that arrived on an empty queue. |
| `ReadsToPool`, `ReadsToBuffer`, `ReadsNoBufs` | Reads served by the shared pool and session buffers, and cases when an empty shared pool forced use of a session buffer. |
| `ReadUnavail`, `WriteUnavail` | Read and write completions reporting temporary socket unavailability. |
| `DeadPeersDetected` | Number of peers disconnected because no input activity arrived within the dead-peer timeout. |
| `OutOfOrderCameIn`, `OutOfOrderProcessed` | Number of events queued due to out-of-order delivery and later released in order. |
| `SessionsMigratedIn`, `SessionsMigratedOut` | Number of sessions moved between v2 workers during load balancing. |
| `DirectReceiveCallbacksRegistered`, `DirectReceiveCallbacksUnregistered` | Lifecycle counts for direct receive callbacks. |
| `CompressedBatches`, `CompressionMisses` | Number of main-channel batches sent compressed and number that missed the savings threshold and were sent raw. |
| `CompressedXdcBlocks`, `XdcCompressionMisses` | Corresponding counts for external-data-channel blocks. |
| `CompressedLogicalBytes`, `CompressedWireBytes` | Uncompressed input size and actual wire size for blocks that were compressed. Their ratio shows savings on compressed blocks; raw blocks and misses are not included. |
| `RawStages` | Number of raw staging operations that emitted data on a compression-enabled session. |

The `TotalTime/` counters accumulate nanoseconds spent in specific engine activities. Available operations are `CompleteWaitTotalTime`, `SubmitTotalTime`, `ApplyBytesReadTotalTime`, `ApplyBytesWrittenTotalTime`, `SerializeEventTotalTime`, `ReceiveCallbackTotalTime`, `ProcessCompletionsTotalTime`, `ProcessPendingCommandsTotalTime`, `ProcessTouchedSessionsTotalTime`, `SerializeTotalTime`, `DestroyEventsTotalTime`, and `CompressTotalTime`. For example, `TotalTime/SerializeTotalTime` tracks serialization time and `TotalTime/CompressTotalTime` tracks compression time.

Timing histograms in nanoseconds include `CommandDeliveryTime`, `EventToWireTime`, `CommandExecTime`, and `SubmitExecTime`. `CompletionsProcessedAtOnce` and `SubmissionsProcessedAtOnce` show completion and submission batch sizes. Use them to distinguish queueing, serialization, compression, and submission bottlenecks.

### Logs {#logs}

V2 session lifecycle messages use the `INTERCONNECT_SESSION` log component. Set its level to `INFO` (`6`) to record normal session creation and termination; the default level does not include these messages. See [Per-component log settings](log_config.md#entry-objects).

| Marker | Level | Meaning |
| --- | --- | --- |
| `ICS90` | `INFO` | A v2 session was created. |
| `ICS91` | `INFO` | The handshake completed. The message includes the negotiated compression mode. |
| `ICS92` | `INFO` | The v2 session terminated. The message includes the disconnect reason. |
| `ICS93`, `ICS94` | `INFO` | A reconnect or reestablish request terminated the v2 session because v2 does not support session continuation. |
| `ICS99` | `ERROR` | The v2 engine failed to register the connection. |

The `CMS_CONFIGS` component reports `interconnect v2 negotiation switched` at `NOTICE` level when the online `enable` value changes. If `enable` is `true` but no engine exists, it logs a warning explaining that the node will continue to negotiate v1 and must be restarted with nonzero `threads` and working `io_uring`. Handshake and proxy diagnostics use the `INTERCONNECT` component.

### Web monitoring {#web-monitoring}

To verify the negotiated version for a particular peer, open the [Interconnect Overview](../ydb-ui/interconnect-overview.md) page and follow the peer link. Check for the **Session (v2)** panel and review the v2 engine diagnostics described on that page. Use this per-peer check after migration or rollback because engine metrics can exist while established sessions still use v1.

## Migrating from Interconnect v1 {#migration}

Migration is performed per session and supports mixed v1/v2 operation. The controlled procedure below first prepares the engine on every node, then enables negotiation, and finally replaces existing v1 sessions. If Interconnect encryption is enabled, complete a separate migration to unencrypted v1 before starting this procedure. If encryption must remain enabled, keep using v1.

1. **Complete any required binary update.** Ensure that every node that must use v2 supports the settings described in this article.

2. **Prepare startup settings.** Set `v2_config.enable: false`, choose a nonzero `v2_config.threads`, and configure any other startup-only settings. Ensure that `start_tcp: true` and `encryption_mode: DISABLED` are also set. Apply the configuration using your usual [configuration management procedure](../../devops/configuration-management/index.md).

3. **Restart nodes.** Perform a [rolling restart](../ydbops/rolling-restart-scenario.md) of static and dynamic nodes. The engine starts on every prepared node, but all sessions continue to negotiate v1 because `enable` is `false`.

4. **Verify engine creation.** On every node, open the [JSON metrics endpoint](#metrics) and confirm that sensors with `subsystem=uring`, including `SessionsRegistered`, exist. Their values can still be zero. Check `CMS_CONFIGS` logs for warnings about a missing engine. Do not proceed until every intended node has a working engine.

5. **Enable negotiation.** Set `v2_config.enable: true` and apply the cluster configuration. No restart is needed for this setting. New sessions between prepared nodes negotiate v2; sessions involving an unprepared node continue with v1. Existing sessions remain unchanged.

6. **Replace existing v1 sessions.** Perform another rolling restart for a deterministic full cutover. Alternatively, wait for old sessions to terminate and be replaced during normal node maintenance or failures. Merely continuing an existing session over another TCP connection does not change its version.

7. **Verify the cutover.** On each node's [Interconnect Overview](#web-monitoring), inspect peer pages and confirm the **Session (v2)** panel. Check that `SessionsRegistered` grows, `Connected` is `yes`, and no new handshake or engine-registration errors appear. If compression is enabled, also check the `Compression` column and compression metrics.

During configuration propagation, some nodes can temporarily have different `enable` values. This is safe: such peers negotiate v1 until both sides enable v2.

## Rolling back to Interconnect v1 {#rollback}

Rollback also affects only new sessions:

1. Set `v2_config.enable: false` and apply the cluster configuration. New sessions negotiate v1, while existing v2 sessions continue running.

2. To complete rollback immediately, perform a rolling restart or otherwise terminate and replace the remaining v2 sessions. Until they are replaced, they retain v2.

3. Verify that peer pages no longer show **Session (v2)** after their old sessions have been replaced.

The engine can remain running with `enable: false` for a later reenable. To release its dedicated workers and resources, set `threads: 0` and perform another rolling restart only after rollback is complete.

## Limitations {#limitations}

The following limitations apply to the current Interconnect v2 implementation:

- **No TLS encryption.** V2 has no encrypted data path and is not negotiated under other `encryption_mode` values. The usual v1 encryption compatibility requirements still apply. If node-to-node traffic must be encrypted or authenticated with Interconnect TLS, use v1.
- **No Remote Direct Memory Access (RDMA) data transfer.** The v2 data plane uses TCP sockets through `io_uring`; v2 sessions do not use RDMA even when RDMA is configured. If RDMA transport is required, use v1.
- **No session continuation.** A v2 session cannot continue over a replacement TCP connection. A lost connection terminates the session, after which the nodes establish a new session instead of resuming the old one.
- **No in-place protocol switch.** Changing `enable` does not convert an established session. The old session must be terminated and replaced because its transport version is fixed during the initial handshake. Resuming that session over another TCP connection is not enough.

## See also {#see-also}

- [Interconnect TLS](tls.md#interconnect)
- [Actor system configuration](actor_system_config.md)
- [Interconnect Overview](../ydb-ui/interconnect-overview.md)
- [Logging configuration](log_config.md)
- [Cluster monitoring](../../devops/observability/monitoring.md)
- [Rolling restart with `ydbops`](../ydbops/rolling-restart-scenario.md)
