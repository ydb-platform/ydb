# interconnect_config

The `interconnect_config` section configures the [actor system interconnect](../../concepts/glossary.md#actor-system-interconnect), the internal network transport between {{ ydb-short-name }} nodes. Interconnect v2 is an alternative TCP transport that uses the Linux `io_uring` asynchronous I/O interface and a dedicated worker pool for network I/O and event serialization. This article describes its prerequisites, encryption and TLS negotiation, settings, observability, migration from Interconnect v1, rollback, and current limitations.

Interconnect v1 and v2 can run side by side in one cluster. For a new session to use v2, both nodes must support it, have a running v2 engine, and have `v2_config.enable` set to `true`. Otherwise the nodes attempt a v1 handshake under the usual encryption compatibility rules.

V2 can also negotiate an external data channel (XDC), a separate TCP connection for eligible payload sections. Compression can cover the main channel and optionally XDC.

## Encryption and TLS {#encryption}

On builds that include [#63166](https://github.com/ydb-platform/ydb/pull/63166), v2 supports Interconnect TLS on both the main channel and XDC. Assuming both peers support v2, have running engines, set `v2_config.enable: true`, and use compatible TLS settings where needed, symmetric negotiation produces the following results:

| Local `encryption_mode` | Peer `encryption_mode` | Negotiated session |
| --- | --- | --- |
| `DISABLED` | `DISABLED` | Plaintext v2 |
| `DISABLED` | `OPTIONAL` | Plaintext v2 in either direction |
| `DISABLED` | `REQUIRED` | Handshake failure |
| `OPTIONAL` | `OPTIONAL` | Encrypted v2 |
| `OPTIONAL` | `REQUIRED` | Encrypted v2 |
| `REQUIRED` | `REQUIRED` | Encrypted v2 |

An established session keeps its negotiated version. A mutually negotiated `tls_auth_only` session remains on v1 because the authentication-only secure socket is detached after the handshake. If only one side requests auth-only, compatible encrypted pairs can still negotiate encrypted v2.

Builds without [#63166](https://github.com/ydb-platform/ydb/pull/63166) retain the earlier behavior. This applies at least to builds `26.4.1.1` through `26.4.1.11`. A `DISABLED` initiator can negotiate plaintext v2 with a `DISABLED` or `OPTIONAL` peer. An `OPTIONAL` initiator connecting to `DISABLED` uses plaintext v1. Compatible encrypted pairs use v1, and a `REQUIRED`/`DISABLED` pair fails the handshake. On these builds, keep using v1 if node-to-node traffic must be encrypted.

## Prerequisites {#prerequisites}

Before enabling Interconnect v2, check the following requirements:

- **Compatible {{ ydb-short-name }} versions.** Check the **Version** column on the [Nodes page](../ydb-ui/ydb-monitoring.md#node_list_page) for each peer. Builds `26.4.1.1` through `26.4.1.4` support v2 without compression or TLS and [online changes to `enable`](https://github.com/ydb-platform/ydb/pull/53161). Compression and compression counters require a build that includes [v2 Zstandard support](https://github.com/ydb-platform/ydb/pull/62210). The overview **Compression** column and compression mode in `ICS91` were added separately in [#62315](https://github.com/ydb-platform/ydb/pull/62315). TLS for v2, including XDC, requires [#63166](https://github.com/ydb-platform/ydb/pull/63166). To check a specific build, look up its tag or revision and verify that `TInterconnectConfig.TV2Config` in `ydb/core/protos/config.proto` contains `CompressionCodec`. This field confirms compression support, not the presence of the overview and log diagnostics.
- **TCP transport.** Set `interconnect_config.start_tcp` to `true`. Check this setting in the effective cluster configuration.
- **Linux with `io_uring`.** Linux 5.13 or newer is recommended for the default fixed-file and shared receive-buffer settings. Check that the service and container policies allow `ydbd` to create rings and, with the default settings, to start kernel submission polling threads (SQPOLL). If the policies allow ordinary rings but restrict SQPOLL, set `v2_config.enable_sqpoll: false` before restarting the node.
- **Interconnect encryption mode and TLS.** Verify that both peers use compatible `interconnect_config.encryption_mode` values and, for encrypted sessions, compatible TLS settings. See [Encryption and TLS](#encryption) and [Interconnect TLS](tls.md#interconnect).
- **CPU resources.** Account for the dedicated v2 workers configured by `threads` and any SQPOLL threads. Check CPU headroom with operating-system tools such as `top` or your node monitoring system before increasing these values.

{% note warning %}

Builds without [#63166](https://github.com/ydb-platform/ydb/pull/63166) do not support TLS for v2. Do not disable Interconnect encryption on current builds merely to use v2. If node-to-node traffic must be encrypted, use encrypted v2 on supporting builds or keep using v1.

{% endnote %}

## Enabling Interconnect v2 {#enabling}

To enable v2, add `v2_config` to `interconnect_config`, choose a positive number of workers, and enable negotiation. The following plaintext example is a configuration fragment. Merge it into the top-level static configuration or into the `config` section of the cluster configuration, preserving unrelated settings:

```yaml
interconnect_config:
  start_tcp: true
  encryption_mode: DISABLED
  v2_config:
    enable: true
    threads: 2
```

The `DISABLED` setting in this example permits plaintext sessions. For encrypted v2 on builds that include [#63166](https://github.com/ydb-platform/ydb/pull/63166), keep compatible TLS settings and use compatible `OPTIONAL` or `REQUIRED` modes on both peers as shown in [Encryption and TLS](#encryption).

The value `threads: 2` is an example, not a universal sizing recommendation. Select it according to the node workload and available CPU resources.

A positive `threads` value starts engine initialization at node startup, even with `enable: false`. If the initial probe cannot create a plain `io_uring` ring, the node starts with v1. If the probe succeeds but a configured worker ring fails to initialize, `ydbd` aborts during startup. To restore v1 in that case, set `v2_config.threads: 0` in the startup configuration and restart the node.

A centrally delivered configuration update applies `enable` to new sessions as soon as the node receives it. A node configured solely from a local static YAML file reads the new value at its next restart. An existing v1 session can resume over a new TCP connection and keep using v1. See [Configuration delivery methods](../../devops/configuration-management/compare-configs.md) and [Migrating from Interconnect v1](#migration).

## Configuration settings {#settings}

The tables below list the fields of `interconnect_config.v2_config`. Changes to any field except `enable` take effect at node startup. Apply them with a [rolling restart](../ydbops/rolling-restart-scenario.md).

### General settings {#general-settings}

| Parameter | Default | Description |
| --- | --- | --- |
| `enable` | `false` | Enables v2 negotiation for new sessions on a node with a running v2 engine. A central configuration update applies this setting online. Existing sessions retain their negotiated version. |
| `threads` | `0` | Number of dedicated v2 worker threads, excluding internal `io_uring` threads. Zero disables engine creation and prevents v2 negotiation regardless of `enable`. |
| `checksum_events` | `false` | Adds an XXH3-64 checksum to outgoing events for integrity diagnostics, at additional CPU cost. Every receiver verifies a nonzero checksum regardless of its own setting. On builds that include [#64627](https://github.com/ydb-platform/ydb/pull/64627), a mismatch rejects the corrupted event and terminates the receiving v2 session with `FormatError`, while `ydbd` stays alive. Earlier builds, including `26.4.1.1` through `26.4.1.4`, abort the receiving `ydbd` process. |
| `enable_preserialize_events` | `false` | Moves serialization of events forwarded through the session mailbox to the session actor's executor pool. It applies to events that still need serialization. Direct sends bypass the mailbox and leave serialization to the v2 worker. |

### `io_uring` settings {#uring-settings}

Use these settings to tune submission polling and socket or buffer registration. Change them only with appropriate load measurements because they affect both user-space and kernel CPU consumption.

| Parameter | Default | Description |
| --- | --- | --- |
| `enable_sqpoll` | `true` | Uses kernel-side submission polling for v2 `io_uring` rings. If the kernel poller is saturated while v2 workers still have CPU headroom, set this to `false` so workers submit operations themselves. |
| `rings_per_shard` | `1` | Number of `io_uring` rings per v2 worker. Each worker requires at least one ring. Each ring can have its own SQPOLL thread. Increase this value if polling limits throughput, or increase `threads` if serialization limits throughput. |
| `sq_thread_idle_ms` | `2000` | Idle time in milliseconds before an SQPOLL kernel thread sleeps. Zero selects the default of 2000 ms. Shorter positive timeouts reduce idle CPU consumption. Longer timeouts keep the poller awake for lower latency. Effective only with `enable_sqpoll: true`. |
| `share_rings_among_threads` | `false` | Shares kernel worker pools and SQPOLL threads between rings belonging to different v2 workers. This reduces the number of kernel polling threads from approximately `threads * rings_per_shard` to `rings_per_shard`. |
| `enable_fixed_files` | `true` | Registers session sockets in each ring's fixed-file table to reduce per-operation file-descriptor overhead. If registration is unsupported or the table is full, v2 falls back to ordinary file descriptors. |
| `fixed_files_per_ring` | `4096` | Number of entries reserved in each ring's fixed-file table. The main and external-data-channel sockets consume separate entries. Sessions beyond the table capacity use ordinary file descriptors. |
| `enable_provided_buffers` | `true` | Uses a shared receive-buffer pool for plaintext main-socket reads from sessions whose read buffer is at its minimum size. Encrypted v2 main-socket reads always use session buffers. If no shared buffer is available, v2 uses a session buffer instead. |
| `pool_buf_count` | `128` | Number of shared receive buffers reserved per ring. Each buffer has the size specified by `min_read_buffer_size_kb`, so this setting directly affects memory reservation. |

### Buffer and serialization-window settings {#buffer-settings}

The six sizes below are in kibibytes (KiB). The separate `interconnect_config.tcpsocket_buffer_size` setting uses bytes. For example, `65536` caps the read buffer and serialization window at 64 KiB, subject to their configured minimums. Zero leaves the v2 limits in effect.

| Parameter | Default | Description |
| --- | --- | --- |
| `min_write_buffer_size_kb` | `4` | Initial and minimum size of scratch space used for outgoing bytes that must be copied. |
| `max_write_buffer_size_kb` | `256` | Maximum size of outgoing write scratch space. Aliased payloads do not use this buffer. The active serialization window can impose a smaller effective cap. |
| `min_read_buffer_size_kb` | `4` | Initial and minimum main-socket read-buffer size. Plaintext sessions at this size can use the shared receive-buffer pool described by `enable_provided_buffers`. |
| `max_read_buffer_size_kb` | `256` | Maximum main-socket read-buffer size. |
| `min_serialize_window_size_kb` | `4` | Minimum per-socket window for serialized bytes awaiting write completion. It also sets the step by which the window grows or shrinks. |
| `max_serialize_window_size_kb` | `256` | Maximum per-socket serialization window. Main and XDC sockets have independent windows. With XDC, the main window has an additional 64 KiB cap unless its configured minimum is larger. |

Each serialization window starts at its effective maximum. With default sizes, the main window starts at 256 KiB without XDC. With XDC, the main window starts at 64 KiB and the XDC window at 256 KiB.

### Compression settings {#compression-settings}

Interconnect v2 can compress session traffic with Zstandard. Compression is negotiated separately for each new session. It is used only when both nodes set `compression_codec: ZSTD` and both nodes' cross-data-center policies allow compression for that peer. Nodes can use different compression levels and savings thresholds.

| Parameter | Default | Description |
| --- | --- | --- |
| `compression_codec` | `NONE` | Compression offered and accepted by this node. Possible values are `NONE` and `ZSTD`. Both nodes must select `ZSTD` for the session to use compression. |
| `compression_level` | `1` | Zstandard level used by this node's sender. Zero selects the library default level 3, and negative values select faster levels. Values outside the supported Zstandard range are clamped. Peers can use different levels. |
| `compress_external_data_channel` | `false` | Also offers compression for XDC. Both peers must enable this setting and `interconnect_config.enable_external_data_channel` (default `true`) and establish the external channel. |
| `compression_cross_data_center_only` | `false` | Offers and accepts compression only when both nodes have known `data_center` labels and those labels differ. Equal labels count as the same data center even across [bridge piles](../../concepts/glossary.md#pile). If either label is unknown, compression is disabled for the session. |
| `compression_min_savings_per_mille` | `125` | Minimum wire-size reduction required to send a compressed block instead of raw bytes, in thousandths of the uncompressed size and including framing. The default `125` requires at least 12.5% savings. Zero accepts any strictly positive saving. Values above `1000` are clamped to `1000`. |

On an idle session, v2 sends the first write uncompressed. While a write is in flight, v2 can compress queued data. In the [compression metrics](#metrics), an isolated small request can therefore increase `RawStages` without increasing `CompressionMisses`, even if the data would compress well.

## Observability {#observability}

Interconnect v2 diagnostics include node-level metrics, structured logs, and per-peer web pages. Use them together: the presence of the engine does not prove that a particular session negotiated v2.

### Metrics {#metrics}

All v2 workers on a node publish their counters and histograms in the `interconnect` group under `subsystem=uring` and `shard=0`. To identify the worker serving an individual session, look for `OwnerShard` in the peer's **Uring engine details** panel. The JSON endpoint uses the node's monitoring port (default `8765`).

```text
http://<ydb-server-address>:<ydb-port>/counters/counters=interconnect/json
```

Where:

- `<ydb-server-address>` is the node address, for example `ydb-node.example.com`.
- `<ydb-port>` is the node monitoring port, for example `8765`. Use `https` when TLS is enabled for monitoring.

For browser and Prometheus access, see [Accessing metrics via the web interface](../../devops/observability/monitoring.md#web-metrics). The `subsystem=uring` group appears when the engine starts, even with `enable: false`. To check a current session's version, use the **Session** column in the [Interconnect Overview](../ydb-ui/interconnect-overview.md) on builds that include [#63051](https://github.com/ydb-platform/ydb/pull/63051), or open the peer page on older builds.

Most v2 sensors are cumulative counters. Calculate rates over time for throughput and activity monitoring. Important sensors include:

| Metrics | Description |
| --- | --- |
| `SessionsRegistered`, `SessionsUnregistered` | Number of v2 session registrations and unregistrations submitted to the engine. Growth of `SessionsRegistered` confirms that v2 sessions are being created. |
| `EventsSent` | Number of outgoing events submitted to the v2 engine. |
| `EventsReceivedCallback`, `EventsReceivedActorSystem` | Count events delivered through direct receive callbacks and through the actor system, respectively, during main-socket reads. These counters can undercount successful deliveries when the final payload bytes arrive on XDC. |
| `BytesSent`, `BytesReceived` | Number of bytes written to and read from v2 sockets, including the main and external-data-channel sockets. |
| `BytesCopied`, `BytesAliased` | Number of outgoing bytes handled by copying and by aliasing existing payload buffers during serialization. |
| `SQEAllocated`, `SubmitCount`, `CQEProcessed` | Number of allocated submission entries, submission calls, and processed completion entries. Useful for analyzing `io_uring` batching and activity. |
| `EventWakeups`, `PushedAsFirst`, `PushedTotal` | Worker wakeups and commands queued to workers. `PushedAsFirst` counts commands that arrived on an empty queue. |
| `ReadsToPool`, `ReadsToBuffer`, `ReadsNoBufs` | Reads served by the shared pool and session buffers, and cases when an empty shared pool forced use of a session buffer. Encrypted v2 main-socket reads always use session buffers and increase `ReadsToBuffer`, so `ReadsToPool=0` is legitimate in a TLS-only v2 cluster. |
| `ReadUnavail`, `WriteUnavail` | Read and write completions reporting temporary socket unavailability. |
| `DeadPeersDetected` | Number of peers disconnected because no input activity arrived within the dead-peer timeout. |
| `OutOfOrderCameIn`, `OutOfOrderProcessed` | Number of events queued due to out-of-order delivery and later released in order. |
| `SessionsMigratedIn`, `SessionsMigratedOut` | Number of sessions moved between v2 workers during load balancing. |
| `DirectReceiveCallbacksRegistered`, `DirectReceiveCallbacksUnregistered` | Lifecycle counts for direct receive callbacks. |
| `CompressedBatches`, `CompressionMisses` | Number of main-channel batches sent compressed and number that the compressor sent raw because it could not meet the savings threshold. |
| `CompressedXdcBlocks`, `XdcCompressionMisses` | Corresponding counts for XDC blocks. An XDC block can also be sent raw and counted as a miss if there is too little space for its compression descriptor on the main channel. |
| `CompressedLogicalBytes`, `CompressedWireBytes` | Uncompressed input bytes and v2 protocol bytes before TLS record framing for compressed blocks only. For an interval in which the logical count increased, the percentage saved on those blocks is `100 × (1 − ΔCompressedWireBytes / ΔCompressedLogicalBytes)`, where `Δ` is the counter increase over that interval. This calculation excludes TLS record overhead. |
| `RawStages` | Number of raw staging operations that emitted data on a compression-enabled session. |

The `TotalTime/` counters accumulate nanoseconds spent in specific engine activities. Available operations are `CompleteWaitTotalTime`, `SubmitTotalTime`, `ApplyBytesReadTotalTime`, `ApplyBytesWrittenTotalTime`, `SerializeEventTotalTime`, `ReceiveCallbackTotalTime`, `ProcessCompletionsTotalTime`, `ProcessPendingCommandsTotalTime`, `ProcessTouchedSessionsTotalTime`, `SerializeTotalTime`, `DestroyEventsTotalTime`, and `CompressTotalTime`. For example, `TotalTime/SerializeTotalTime` tracks serialization time and `TotalTime/CompressTotalTime` tracks compression time.

Timing histograms in nanoseconds include `CommandDeliveryTime`, `EventToWireTime`, `CommandExecTime`, and `SubmitExecTime`. `CompletionsProcessedAtOnce` and `SubmissionsProcessedAtOnce` show completion and submission batch sizes. Use them to distinguish queueing, serialization, compression, and submission bottlenecks.

### Logs {#logs}

V2 session lifecycle messages use the `INTERCONNECT_SESSION` log component. Set its level to `INFO` (`6`) to record normal session creation and termination; the default level does not include these messages. See [Per-component log settings](log_config.md#entry-objects).

| Marker | Level | Meaning |
| --- | --- | --- |
| `ICS90` | `INFO` | A v2 session was created. |
| `ICS91` | `INFO` | The handshake completed. Builds that include [#62315](https://github.com/ydb-platform/ydb/pull/62315) also include the negotiated compression mode. Compression support from [#62210](https://github.com/ydb-platform/ydb/pull/62210) alone does not add this diagnostic. |
| `ICS92` | `INFO` | The v2 session terminated. The message includes the disconnect reason. |
| `ICS93`, `ICS94` | `INFO` | A reconnect or reestablish request terminated the v2 session because v2 does not support session continuation. |
| `ICS99` | `ERROR` | The v2 engine failed to register the connection. |

The `CMS_CONFIGS` component reports `interconnect v2 negotiation switched` at `NOTICE` level when the online `enable` value changes. If `enable` is `true` but no engine exists, it logs a warning explaining that the node will continue to negotiate v1 and must be restarted with nonzero `threads` and working `io_uring`. Handshake and proxy diagnostics use the `INTERCONNECT` component.

### Web monitoring {#web-monitoring}

On builds that include [#63051](https://github.com/ydb-platform/ydb/pull/63051), the **Session** column in the [Interconnect Overview](../ydb-ui/interconnect-overview.md) shows `v1` or `v2` for each peer, and aggregate counters show the numbers of connected v1 and v2 peers. On older builds, find a peer with `yes` in **Connected** and click its ID in **Peer node id**. The **Session (v2)** panel identifies a v2 session and the **Session** panel identifies v1. Use the peer page on any supporting build for detailed v2 counters.

## Migrating from Interconnect v1 {#migration}

Migration is performed per session and supports mixed v1/v2 operation. The controlled procedure below first prepares the engine on every node, then enables negotiation, and finally replaces existing v1 sessions. Choose plaintext or encrypted v2 according to [Encryption and TLS](#encryption) before preparing the settings. Builds without [#63166](https://github.com/ydb-platform/ydb/pull/63166) require plaintext v2, so keep using v1 on those builds if encryption must remain enabled.

1. **Check the server builds.** Verify the [version prerequisites](#prerequisites) for v2 and any compression settings you plan to use. Complete any required rolling binary update.

2. **Prepare startup settings.** Set `v2_config.enable: false`, choose a positive `v2_config.threads`, and configure any other startup-only settings. Set `start_tcp: true`. Configure `encryption_mode` and TLS settings for the chosen mode according to [Encryption and TLS](#encryption). Use your [configuration management procedure](../../devops/configuration-management/index.md) to update the configuration each target node reads at startup.

3. **Restart nodes.** Perform a [rolling restart](../ydbops/rolling-restart-scenario.md) of static and dynamic nodes. The engine starts on every prepared node, but all sessions continue to negotiate v1 because `enable` is `false`.

4. **Verify engine creation.** On each target node, open the [JSON metrics endpoint](#metrics) and check for `SessionsRegistered` under `subsystem=uring`. A value of zero is expected before the first v2 session. Enable negotiation once every target node has a working engine.

5. **Enable negotiation.** Set `v2_config.enable: true` in the startup configuration and centrally delivered cluster configuration, as applicable. On Configuration V1 static nodes that use both delivery methods, synchronize both values to `true` before the final rolling restart in step 6. Such a node can establish its session to Console using the startup value before receiving the online value. The online update does not convert that session, so a rolling restart with different values can leave it on v1. Apply the central configuration and wait for it to reach each target node. Check the [`CMS_CONFIGS` logs](#logs) for a missing-engine warning once the change arrives. For nodes using only a local static file, distribute the edited file before the restart in step 6.

6. **Replace existing v1 sessions.** Perform the final rolling restart only after verifying that startup and centrally delivered `enable` values match on every node using both delivery methods. The restart replaces the old sessions and also applies the new `enable` value on file-only nodes. Instead of restarting nodes that received `enable: true` online, you can explicitly terminate the old v1 sessions during normal maintenance and verify that their replacements use v2. An online update by itself is insufficient: it does not convert an existing session, and a v1 session that resumes over another TCP connection keeps using v1.

7. **Verify the cutover.** On each node's [Interconnect Overview](../ydb-ui/interconnect-overview.md), check that expected peers show `yes` in **Connected**. On builds that include [#63051](https://github.com/ydb-platform/ydb/pull/63051), use the per-peer **Session** column and aggregate connected v1/v2 peer counts to confirm the cutover without opening each peer page. On older builds, click each ID in **Peer node id** and look for **Session (v2)**. Use peer pages for detailed v2 counters. New v2 sessions increase `SessionsRegistered`. Check the logs for handshake or engine-registration errors. If you enabled compression, check the negotiated mode in **Compression** on builds that include [#62315](https://github.com/ydb-platform/ydb/pull/62315) and compression activity in the [metrics](#metrics) on builds that include [#62210](https://github.com/ydb-platform/ydb/pull/62210).

During configuration propagation, some nodes can temporarily have different `enable` values. New sessions between such peers negotiate v1 until both sides enable v2. Existing sessions do not change version when the online value arrives.

## Rolling back to Interconnect v1 {#rollback}

1. Set `v2_config.enable: false` in the startup configuration and centrally delivered cluster configuration, as applicable. On Configuration V1 static nodes that use both delivery methods, synchronize both values to `false` before the final rolling restart. If you want to release the v2 workers, also set `v2_config.threads: 0` in each target node's startup configuration. Keep a positive thread count if you want the engine ready for a later switch to v2.

2. Apply the central configuration update and distribute the edited local files, as applicable. When engines are retained, a node that starts with `enable: true` can establish a v2 session to Console before receiving `enable: false` online. The online update does not convert that session. Perform the final [rolling restart](../ydbops/rolling-restart-scenario.md) only after verifying that startup and centrally delivered values match on every node using both delivery methods. The restart replaces the v2 sessions, applies local file changes, and releases the workers on nodes configured with `threads: 0`. Instead of restarting nodes that received `enable: false` online, you can explicitly terminate the existing v2 sessions during normal maintenance and verify that their replacements use v1. An online update by itself does not convert an existing session.

3. On the [Interconnect Overview](../ydb-ui/interconnect-overview.md), confirm that each peer expected to reconnect shows `yes` in **Connected**. On builds that include [#63051](https://github.com/ydb-platform/ydb/pull/63051), use the per-peer **Session** column and aggregate connected v1/v2 peer counts to verify the rollback. On older builds, click each peer's ID in **Peer node id** and verify that its page shows the plain **Session** panel for v1. A disconnected peer can have no session panel at all.

## Limitations {#limitations}

The following limitations apply to the current Interconnect v2 implementation:

- **No v2 with mutually negotiated TLS authentication only.** A mutually negotiated `tls_auth_only` session uses v1 because the secure socket is detached after authentication. Compatible encrypted sessions without mutual auth-only negotiation can use v2.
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
