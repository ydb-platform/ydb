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

On builds that include [#63051](https://github.com/ydb-platform/ydb/pull/63051), the per-peer **Session** column shows `v1` or `v2`, and aggregate counters show the numbers of connected v1 and v2 peers. Use them to verify migration or rollback without opening each peer page. On older builds, find a peer with `yes` in **Connected** and click its ID in **Peer node id**. The peer page shows **Session** for v1 or **Session (v2)** for v2. For detailed v2 diagnostics, the **Uring engine details** panel shows socket state, buffers, queues, traffic, and counters.

Compression and compression counters were added in [#62210](https://github.com/ydb-platform/ydb/pull/62210). On builds that also include [#62315](https://github.com/ydb-platform/ydb/pull/62315), the overview's **Compression** column shows which channels use Zstandard. `none` means compression is off, `zstd main` covers the main channel, and `zstd main+xdc` also covers the external data channel (XDC).

On builds with compression support from [#62210](https://github.com/ydb-platform/ydb/pull/62210), open **Uring engine details** for a v2 session to measure savings on all its outgoing traffic. Compare the increases in `MainLogicalSent` and `MainWireSent` over the same interval. If XDC is active, add the increases in `XdcLogicalSent` and `XdcWireSent` to the respective totals. `MainWireSent` and `XdcWireSent` count v2 protocol bytes before TLS record framing. The [`CompressedWireBytes`](../configuration/interconnect_config.md#metrics) metric uses the same boundary, so savings calculated from these counters exclude TLS record overhead. Before comparing the samples, check that `SessionID` on the peer page has not changed. A new session starts with zero counters, so samples from different sessions cannot be compared.

For v2 configuration, metrics, logs, migration, rollback, and limitations, see [interconnect_config](../configuration/interconnect_config.md).

