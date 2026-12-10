# Interconnect Overview

Overview of cluster node interconnects. Available at:

```text
http://<endpoint>:8765/actors/interconnect/overview
```

Where `<endpoint>` is the address of a cluster node, for example `ydb-node.example.com`. The default monitoring port is `8765`. Use `https` when monitoring TLS is enabled.

Shows, for every other node:

* ping
* system clock difference
* connection availability
* last written error

To identify the transport version, find a peer with `yes` in **Connected** and click its ID in **Peer node id**. The peer page shows **Session** for v1 or **Session (v2)** for v2. For v2, the **Uring engine details** panel shows socket state, buffers, queues, and traffic.

On builds with compression support, the overview's **Compression** column shows which channels use Zstandard. `none` means compression is off, `zstd main` covers the main channel, and `zstd main+xdc` also covers the external data channel (XDC).

On these builds, open **Uring engine details** for a v2 session to measure savings on all its outgoing traffic. Compare the increases in `MainLogicalSent` and `MainWireSent` over the same interval. If XDC is active, add the increases in `XdcLogicalSent` and `XdcWireSent` to the respective totals. Before comparing the samples, check that `SessionID` on the peer page has not changed. A new session starts with zero counters, so samples from different sessions cannot be compared.

For v2 configuration, metrics, logs, migration, rollback, and limitations, see [interconnect_config](../configuration/interconnect_config.md).

