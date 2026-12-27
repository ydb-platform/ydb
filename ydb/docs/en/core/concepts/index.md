# Concepts {{ ydb-short-name }}

This documentation section covers the fundamental concepts and architectural principles of {{ ydb-short-name }}. This information will help you better understand what happens when you study more practical content that can be found in [other sections designed for specific roles](#see-also).

The following topics provide comprehensive coverage of the core functionality of {{ ydb-short-name }}, from high-level architecture and data model to advanced capabilities such as transactions, indexing, and federated queries.

- [Glossary](glossary.md)
- [Analytical capabilities](./analytics/index.md)
- [Stream processing](./streaming-query/index.md)
- [Architecture](architecture/index.md)
- [Database connection](connect.md)
- [Schema objects](datamodel/index.md)
- [Cluster topology](topology.md)
- [Query execution](query_execution/index.md)
- [Transactions](transactions.md)
- [Data import and export](data-import-export.md)
- [Database migration](data-import-export.md#migration)
- [Change Data Capture (CDC)](cdc.md)
- [Time to Live (TTL) and data eviction to external storage](ttl.md)
- [Table data compression](compression.md)
- [Database limitations](limits-ydb.md)
{% if feature_async_replication %}
- [Asynchronous replication](asynchronous-replication.md)
{% endif %}
- [Backup and restore](backup.md)
- [Bridge mode](./bridge.md)
- [Data transfer](./transfer.md)

## See also {#see-also}

- [{#T}](../devops/index.md)
- [{#T}](../dev/index.md)
- [{#T}](../security/index.md)
