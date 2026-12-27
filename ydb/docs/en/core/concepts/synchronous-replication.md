# Synchronous replication

{% include [feature_enterprise.md](../_includes/feature_enterprise.md) %}

In [bridge mode](bridge.md), {{ ydb-short-name }} synchronously replicates data between parts of a single cluster called *piles*. Each pile uses its own [storage topology](topology.md#cluster-config). A write to [bridged storage](bridge.md#storage-pools) must succeed in every participating pile. If a pile becomes unavailable, request processing pauses until replication to that pile is disabled.

See [how bridge mode works and handles failures](bridge.md#description).
