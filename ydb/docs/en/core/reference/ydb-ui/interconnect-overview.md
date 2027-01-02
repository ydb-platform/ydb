# Interconnect Overview

Overview of cluster node interconnects. Available at:

```text
http://<endpoint>:8765/actors/interconnect/overview
```

Where `<endpoint>` is the address of a cluster node, for example `ydb-node.example.com`. The default monitoring port is `8765`. Use `https` when monitoring TLS is enabled.

Shows, for every other node:

* ping;
* system clock difference;
* connection availability;
* last recorded error.

The **Session** column shows the `v1` or `v2` protocol version for each peer, and aggregate counters show the number of connected peers using each version. Use them to verify migration and rollback. The **Compression** column shows the session's negotiated compression mode.

For detailed diagnostics, click a peer ID in **Peer node id**. The peer page shows session information, with the **Uring engine details** panel available for v2 connection state, traffic, and counters.

For v2 configuration, verification, migration, rollback, and limitations, see [interconnect_config](../configuration/interconnect_config.md).
