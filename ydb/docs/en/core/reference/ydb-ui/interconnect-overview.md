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

For Interconnect v2, follow a peer link and check for the **Session (v2)** panel. The **Uring engine details** panel shows socket state, adaptive buffers, queues, traffic, and compression statistics. The overview's **Compression** column shows the negotiated mode: `none`, `zstd main`, or `zstd main+xdc`.

For v2 configuration, metrics, logs, migration, rollback, and limitations, see [interconnect_config](../configuration/interconnect_config.md).

