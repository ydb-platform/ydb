# System database views

To obtain system information about the database state, you can refer to system views. They are available from the root of the database tree and use the system path prefix `.sys`.

{% note info %}

Frequent access to system views leads to additional load on the database, especially in the case of a large database size. Exceeding a frequency of 1 query per second is not recommended.

{% endnote %}

## Partitions {#partitions}

The following system view stores detailed information about [partitions](../concepts/datamodel/table.md#partitioning_row_table) of database tables:

* `partition_stats` — contains information about instantaneous metrics and cumulative counters of operations. The former include, for example, CPU load data or the number of running [transactions](../concepts/transactions.md). The latter include the total number of rows read.

It is intended, for example, for identifying unevenly loaded partitions or displaying the size of data in them.

Instantaneous metrics (`NodeId`, `AccessTime`, `CPUCores`, etc.) contain instantaneous values.
Cumulative (non-instantaneous) metrics (`RowReads`, `RowUpdates`, `LocksAcquired`, etc.) store accumulated values since the last start of the tablet (`StartTime`) serving the partition.

View structure:

| Column | Description | Data type | Instantaneous/Cumulative |
| --- | --- | --- | --- |
| `OwnerId` | Table SchemeShard ID.<br/>Key: `0`. | `Uint64` | Instant |
| `PathId` | Path identifier in SchemeShard.<br/>Key: `1`. | `Uint64` | Instant |
| `PartIdx` | Partition sequence number.<br/>Key: `2`. | `Uint64` | Instantaneous |
| `FollowerId` | Identifier of the [replica](../concepts/glossary.md#tablet-follower) of the partition tablet. A value of 0 means the leader.<br/>Key: `3`. | `Uint32` | Instantaneous |
| `DataSize` | Approximate data size of the partition in bytes. | `Uint64` | Instantaneous |
| `RowCount` | Approximate number of rows. | `Uint64` | Instant |
| `IndexSize` | Partition index size in bytes. | `Uint64` | Instantaneous |
| `CPUCores` | Instantaneous load value on the partition (fraction of CPU core time spent by the partition actor). | `Double` | Instant |
| `TabletId` | Partition tablet identifier. | `Uint64` | Instantaneous |
| `Path` | Full path to the table. | `Utf8` | Momentary |
| `NodeId` | Node ID on which the partition is currently served. | `Uint32` | Instantaneous |
| `StartTime` | Last start time of the partition tablet. | `Timestamp` | Instantaneous |
| `AccessTime` | Last read moment from the partition. | `Timestamp` | Instantaneous |
| `UpdateTime` | Last write moment to the partition. | `Timestamp` | Instant |
| `RowReads` | Number of reads by key. | `Uint64` | Cumulative |
| `RowUpdates` | Number of written rows. | `Uint64` | Cumulative |
| `RowDeletes` | Number of deleted rows. | `Uint64` | Cumulative |
| `RangeReads` | Number of reads by key range. | `Uint64` | Cumulative |
| `RangeReadRows` | Number of rows read in ranges. | `Uint64` | Cumulative |
| `InFlightTxCount` | Number of running transactions. | `Uint64` | Instant |
| `ImmediateTxCompleted` | Number of completed [single-shard transactions](../concepts/glossary.md#transactions). | `Uint32` | Cumulative |
| `CoordinatedTxCompleted` | Number of completed [distributed transactions](../concepts/glossary.md#transactions). | `Uint64` | Cumulative |
| `TxRejectedByOverload` | Number of transactions cancelled due to [high load](../troubleshooting/performance/queries/overloaded-errors.md). | `Uint64` | Cumulative |
| `TxRejectedByOutOfStorage` | Number of transactions cancelled due to insufficient storage space. | `Uint64` | Cumulative |
| `TxCompleteLag` | Transaction execution delay (how far transactions lag behind the scheduled time). | `Interval` | Instantaneous |
| `LastTtlRunTime` | Last start time of partition cleanup by TTL | `Timestamp` | Instant |
| `LastTtlRowsProcessed` | Number of partition rows checked during the last TTL cleanup | `Uint64` | Instant |
| `LastTtlRowsErased` | Number of partition rows deleted during the last TTL cleanup | `Uint64` | Instant |
| `LocksAcquired` | Number of acquired [locks](../contributor/datashard-locks-and-change-visibility.md). | `Uint64` | Cumulative |
| `LocksWholeShard` | Number of set [whole-shard locks](../contributor/datashard-locks-and-change-visibility.md#whole-shard-locks). | `Uint64` | Cumulative |
| `LocksBroken` | Number of [broken locks](../contributor/datashard-locks-and-change-visibility.md#broken-locks). | `Uint64` | Cumulative |

### Query examples {#partitions-examples}

Top 5 most loaded partitions among all database tables:


```yql
SELECT
    Path,
    PartIdx,
    CPUCores
FROM `.sys/partition_stats`
ORDER BY CPUCores DESC
LIMIT 5
```


List of database tables with sizes and current load:


```yql
SELECT
    Path,
    COUNT(*) as Partitions,
    SUM(RowCount) as Rows,
    SUM(DataSize) as Size,
    SUM(CPUCores) as CPU
FROM `.sys/partition_stats`
GROUP BY Path
```


List of database tables with the highest number of broken locks:


```yql
SELECT
    Path,
    COUNT(*) as Partitions,
    SUM(LocksBroken) as TotalLocksBroken
FROM `.sys/partition_stats`
GROUP BY Path
ORDER BY TotalLocksBroken DESC
```


## Top queries {#top-queries}

The following system views store data for analyzing user queries.

Maximum total query execution time:

* `top_queries_by_duration_one_minute` — data is divided into minute intervals, contains data for the last 6 hours.
* `top_queries_by_duration_one_hour`: data is split into hourly intervals, contains data for the last 2 weeks.

The largest number of bytes read from the table:

* `top_queries_by_read_bytes_one_minute` — data is split into minute intervals, contains data for the last 6 hours.
* `top_queries_by_read_bytes_one_hour` — data is split into hour intervals, contains data for the last 2 weeks.

Maximum CPU time spent:

* `top_queries_by_cpu_time_one_minute` — data is split into minute intervals, contains data for the last 6 hours.
* `top_queries_by_cpu_time_one_hour` — data is split into hour intervals, contains data for the last 2 weeks.

Queries with the same text are combined, and the query with the maximum value of the corresponding metric is included in the output.
Each time interval (minute or hour) contains the TOP-5 queries executed in that time interval.

Fields providing information about CPU time spent (...`CPUTime`) are expressed in microseconds.

Query text is limited to 10 kilobytes.

All views have the same structure:

| Column | Description |
| --- | --- |
| `IntervalEnd` | End time of the minute or hour interval for which statistics were collected.<br/>Type: `Timestamp`.<br/>Key: `0`. |
| `Rank` | Query rank in the top.<br/>Type: `Uint32`.<br/>Key: `1`. |
| `QueryText` | Query text.<br/>Type: `Utf8`. |
| `Duration` | Total query execution time.<br/>Type: `Interval`. |
| `EndTime` | End time of query execution.<br/>Type: `Timestamp`. |
| `Type` | Query type ("data", "scan", "script").<br/>Type: `String`. |
| `ReadRows` | Number of rows read.<br/>Type: `Uint64`. |
| `ReadBytes` | Number of bytes read.<br/>Type: `Uint64`. |
| `UpdateRows` | Number of rows written.<br/>Type: `Uint64`. |
| `UpdateBytes` | Number of bytes written.<br/>Type: `Uint64`. |
| `DeleteRows` | Number of rows deleted.<br/>Type: `Uint64`. |
| `DeleteBytes` | Number of bytes deleted.<br/>Type: `Uint64`. |
| `Partitions` | Number of table partitions involved in query execution.<br/>Type: `Uint64`. |
| `UserSID` | User security ID.<br/>Type: `String`. |
| `ParametersSize` | Size of query parameters in bytes.<br/>Type: `Uint64`. |
| `CompileDuration` | Query compilation duration.<br/>Type: `Interval`. |
| `FromQueryCache` | Whether the prepared query cache was used.<br/>Type: `Bool`. |
| `CPUTime` | Total CPU time used for query execution (microseconds).<br/>Type: `Uint64`. |
| `ShardCount` | Number of shards involved in query execution.<br/>Type: `Uint64`. |
| `SumShardCPUTime` | Total CPU time spent in shards.<br/>Type: `Uint64`. |
| `MinShardCPUTime` | Minimum CPU time spent in shards.<br/>Type: `Uint64`. |
| `MaxShardCPUTime` | Maximum CPU time spent in shards.<br/>Type: `Uint64`. |
| `ComputeNodesCount` | Number of compute nodes involved in query execution.<br/>Type: `Uint64`. |
| `SumComputeCPUTime` | Total CPU time spent in compute nodes.<br/>Type: `Uint64`. |
| `MinComputeCPUTime` | Minimum CPU time spent in compute nodes.<br/>Type: `Uint64`. |
| `MaxComputeCPUTime` | Maximum CPU time spent in compute nodes.<br/>Type: `Uint64`. |
| `CompileCPUTime` | CPU time spent on query compilation.<br/>Type: `Uint64`. |
| `ProcessCPUTime` | CPU time spent on general query processing.<br/>Type: `Uint64`. |

### Query examples {#top-queries-examples}

Top queries by execution time. The query is run against the `.sys/top_queries_by_duration_one_minute` view:


```yql
PRAGMA AnsiInForEmptyOrNullableItemsCollections;
$last = (
    SELECT
        MAX(IntervalEnd)
    FROM `.sys/top_queries_by_duration_one_minute`
);
SELECT
    IntervalEnd,
    Rank,
    QueryText,
    Duration
FROM `.sys/top_queries_by_duration_one_minute`
WHERE IntervalEnd IN $last
```


Queries that read the most bytes. The query is run against the `.sys/top_queries_by_read_bytes_one_minute` view:


```yql
SELECT
    IntervalEnd,
    QueryText,
    ReadBytes,
    ReadRows,
    Partitions
FROM `.sys/top_queries_by_read_bytes_one_minute`
WHERE Rank = 1
```


## Detailed query information {#query-metrics}

The following system views contain detailed query information:

* `query_metrics_one_minute` — data is split into minute intervals, contains up to 256 queries for the last 6 hours.
* `query_metrics_one_hour` — data is split into hourly intervals and kept for two weeks. Each interval contains up to 256 queries.

The hourly view accumulates query statistics over the hour and updates as minute intervals are processed. A query can make the hourly top 256 even if it did not appear in any minute's top 256. Data for the current hour may be incomplete, and its `IntervalEnd` is the upcoming hour boundary.

The [`collect_hour_metric`](../reference/configuration/feature_flags.md) flag controls the collection of new hourly metrics. The view remains available when collection is disabled.

Each row of the view contains information about multiple queries with the same text that occurred during the interval. The view fields contain the minimum, maximum, and total values for each tracked query characteristic. Within the interval, queries are sorted in descending order of total CPU time spent.

Limitations:

* query text is limited to 10 kilobytes.
* statistics may be incomplete if the database is under heavy load.

View structure:

| Column | Description |
| --- | --- |
| `IntervalEnd` | End time of the minute interval for which statistics were collected<br/>Type: `Timestamp`.<br/>Key: `0`. |
| `Rank` | Query rank within the interval (by SumCPUTime field).<br/>Type: `Uint32`.<br/>Key: `1`. |
| `QueryText` | Query text.<br/>Type: `Utf8`. |
| `Count` | Number of query runs.<br/>Type: `Uint64`. |
| `SumDuration` | Total query duration.<br/>Type: `Interval`. |
| `MinDuration` | Minimum query duration.<br/>Type: `Interval`. |
| `MaxDuration` | Maximum query duration.<br/>Type: `Interval`. |
| `SumCPUTime` | Total CPU time spent.<br/>Type: `Uint64`. |
| `MinCPUTime` | Minimum CPU time spent.<br/>Type: `Uint64`. |
| `MaxCPUTime` | Maximum CPU time spent.<br/>Type: `Uint64`. |
| `SumReadRows` | Total number of rows read.<br/>Type: `Uint64`. |
| `MinReadRows` | Minimum number of rows read.<br/>Type: `Uint64`. |
| `MaxReadRows` | Maximum number of rows read.<br/>Type: `Uint64`. |
| `SumReadBytes` | Total number of bytes read.<br/>Type: `Uint64`. |
| `MinReadBytes` | Minimum number of bytes read.<br/>Type: `Uint64`. |
| `MaxReadBytes` | Maximum number of bytes read.<br/>Type: `Uint64`. |
| `SumUpdateRows` | Total number of rows written.<br/>Type: `Uint64`. |
| `MinUpdateRows` | Minimum number of rows written.<br/>Type: `Uint64`. |
| `MaxUpdateRows` | Maximum number of rows written.<br/>Type: `Uint64`. |
| `SumUpdateBytes` | Total number of bytes written.<br/>Type: `Uint64`. |
| `MinUpdateBytes` | Minimum number of bytes written.<br/>Type: `Uint64`. |
| `MaxUpdateBytes` | Maximum number of bytes written.<br/>Type: `Uint64`. |
| `SumDeleteRows` | Total number of rows deleted.<br/>Type: `Uint64`. |
| `MinDeleteRows` | Minimum number of rows deleted.<br/>Type: `Uint64`. |
| `MaxDeleteRows` | Maximum number of rows deleted.<br/>Type: `Uint64`. |
| `LocksBrokenAsBreaker` | Number of locks broken by this query.<br/>Type: `Uint64`. |
| `LocksBrokenAsVictim` | Number of locks of this query that were broken.<br/>Type: `Uint64`. |

{% note info %}

This statistic does not include:

* Locks broken due to schema changes, TTL, asynchronous replication
* Locks broken due to partition splitting or merging
* Locks broken during tablet restart
* Locks broken when committing interactive transactions (when COMMIT is executed as a separate query)

{% endnote %}

### Query examples {#query-metrics-examples}

Top 10 queries over the last 6 hours by total number of rows written in a minute interval:


```yql
SELECT
    SumUpdateRows,
    Count,
    QueryText,
    IntervalEnd
FROM `.sys/query_metrics_one_minute`
ORDER BY SumUpdateRows DESC LIMIT 10
```


Recent queries that read the most bytes per minute:


```yql
SELECT
    IntervalEnd,
    SumReadBytes,
    MinReadBytes,
    SumReadBytes / Count as AvgReadBytes,
    MaxReadBytes,
    QueryText
FROM `.sys/query_metrics_one_minute`
WHERE SumReadBytes > 0
ORDER BY IntervalEnd DESC, SumReadBytes DESC
LIMIT 100
```


## Detailed information about session queries {#query-sessions}

The `.sys/query_sessions` system view contains information about current sessions, running queries, and queued queries.

| Column | Description |
| :--- | :--- |
| `SessionId` | Unique session identifier.<br/>Type: `Utf8`.<br/>Key: `0`. |
| `NodeId` | Identifier of the node where the session is running.<br/>Type: `Uint32`. |
| `State` | Current session state.<br/>Type: `Utf8`. |
| `Query` | Text of the queued or running query. An empty string when the session is `IDLE`.<br/>Type: `Utf8`. |
| `QueryCount` | Number of queries executed within this session.<br/>Type: `Uint32`. |
| `ClientAddress` | Network address of the client that initiated the session.<br/>Type: `Utf8`. |
| `ClientPID` | Process ID (PID) of the client application.<br/>Type: `Utf8`. |
| `ClientUserAgent` | Client software information (User-Agent).<br/>Type: `Utf8`. |
| `ClientSdkBuildInfo` | Client SDK build information.<br/>Type: `Utf8`. |
| `ApplicationName` | Application name specified by the client when connecting.<br/>Type: `Utf8`. |
| `SessionStartAt` | Session start (creation) time.<br/>Type: `Timestamp`. |
| `QueryStartAt` | Time when the query started executing. Returns `NULL` in the `IDLE` and `QUEUED` states.<br/>Type: `Timestamp`. |
| `StateChangeAt` | Time of the last session state change. For `QUEUED`, this is when the query entered the queue. For `EXECUTING`, this is when execution started.<br/>Type: `Timestamp`. |
| `UserSID` | Security ID of the user owning the session.<br/>Type: `Utf8`. |
| `WmPoolId` | ID of the resource pool where the query is queued or running.<br/>Type: `Utf8`. |
| `WmClassifiedBy` | How the resource pool was selected for the query.<br/>Type: `Utf8`. |
| `WmState` | Deprecated. Always returns `NULL`.<br/>Type: `Utf8`. |
| `WmEnterTime` | Deprecated. Always returns `NULL`.<br/>Type: `Timestamp`. |
| `WmExitTime` | Deprecated. Always returns `NULL`.<br/>Type: `Timestamp`. |
| `DurationUs` | Execution time of the current query since `QueryStartAt`, in microseconds. Time spent waiting in the Workload Manager queue is not included.<br/>Type: `Uint64`. |
| `CpuTimeUs` | CPU time accumulated by the current query according to the latest statistics snapshot, in microseconds.<br/>Type: `Uint64`. |
| `ComputeMemoryBytes` | Total current memory quota of the query's compute tasks, in bytes.<br/>Type: `Uint64`. |
| `ReadIngressBytesRate` | Average rate at which data from sources arrives at the query's compute tasks between consecutive statistics snapshots, in bytes per second.<br/>Type: `Uint64`. |

The `DurationUs`, `CpuTimeUs`, `ComputeMemoryBytes`, and `ReadIngressBytesRate` columns contain values only for a running query. While the session is waiting for a new query or the query is waiting in the Workload Manager queue, the values are `NULL`.

The `CpuTimeUs`, `ComputeMemoryBytes`, and `ReadIngressBytesRate` columns are filled from query execution statistics snapshots. Collection of these statistics is controlled by the [`enable_kqp_runtime_stats`](../reference/configuration/feature_flags.md) flag, which is enabled by default. If the flag is disabled, these three columns are `NULL` even for a running query. The flag does not affect `DurationUs`. To check the flag value on your cluster, follow [these instructions](../reference/configuration/feature_flags.md#check-availability).

The values of these columns come from the latest published statistics snapshot. The first snapshot is published within about 30 seconds after the query starts executing. If part of the query runs on other cluster nodes, the first snapshot is usually published within a few seconds. Until the first snapshot, these columns are `NULL`. Subsequent snapshots are published every 30 seconds, so the values may lag behind the current state of the query.

In the first snapshot, `ReadIngressBytesRate` is `NULL` because calculating a rate requires two measurements. In later snapshots, the value is also `NULL` if no fresh query execution statistics report has arrived since the previous publication. A value of `0` means that a fresh report was received, but the read bytes counter did not increase.

The `State` field has the following values.

* `IDLE` — the session is waiting for a query.
* `QUEUED` — the query is waiting in the Workload Manager queue.
* `EXECUTING` — the query is running.

The `WmClassifiedBy` field indicates how the resource pool was selected.

* `USER` — the user explicitly specified the pool.
* `CLASSIFIER: <name>` — the named classifier selected the pool.
* `NONE` — no classifier matched, so the query was routed to the `default` pool.
* `SHARED_READING` — the system selected a pool for a streaming query that uses shared reading.

When the session is `IDLE` or Workload Manager is disabled, both `WmPoolId` and `WmClassifiedBy` return `NULL`.

### Query examples {#query-sessions-examples}

View all active sessions:


```yql
SELECT * FROM `.sys/query_sessions`
```


Top 20 longest running queries:


```yql
SELECT
    Query,
    SessionId,
    NodeId,
    QueryStartAt
FROM `.sys/query_sessions`
WHERE State = 'EXECUTING'
ORDER BY QueryStartAt ASC
LIMIT 20
```


Top 20 running queries by data read rate:


```yql
SELECT
    Query,
    SessionId,
    DurationUs,
    CpuTimeUs,
    ComputeMemoryBytes,
    ReadIngressBytesRate
FROM `.sys/query_sessions`
WHERE State = 'EXECUTING'
  AND ReadIngressBytesRate IS NOT NULL
ORDER BY ReadIngressBytesRate DESC
LIMIT 20
```


Search for application sessions filtered by Workload Manager pool:


```yql
SELECT
    SessionId,
    Query,
    State,
    WmClassifiedBy,
    ClientAddress
FROM `.sys/query_sessions`
WHERE ApplicationName = 'my_analytics_app'
  AND WmPoolId = 'heavy_queries'
```


### Terminating a session {#terminate-session}

To terminate a selected session and its running query, copy its `SessionId` and submit a separate [`KILL SESSION`](../yql/reference/syntax/kill-session.md) query:

```yql
KILL SESSION `ydb://session/3?node_id=52910&id=MWFmNGYwYTAtYzJkN2RhOWEtZmFkMDhlMTUtZjU0ZDE0OTA%3D`;
```

Replace the example ID with a value from the query results. See the [statement reference](../yql/reference/syntax/kill-session.md#permissions) for the required permissions and operation result.

## Query compilation cache {#compile-cache-queries}

The following system view contains information about queries stored in the compilation cache on all cluster nodes:

* `compile_cache_queries` — contains information about queries in the compilation cache of all cluster nodes.

{% note warning %}

The `compile_cache_queries` system view is not available in serverless mode.

{% endnote %}

Each cluster node has its own cache of compiled queries. All sessions on the node share this cache and can reuse a matching plan without recompiling the query.

The system view `compile_cache_queries` provides data on the cache state on all or selected cluster nodes. When querying this view, requests are sent to each node unless a restriction on `NodeId` is specified in the `WHERE` condition. The response returns current information about the cache contents for each node, and the resulting table combines the received data.

At startup, a node uses this view for [compilation cache warmup](../concepts/query_execution/compile-cache-warmup.md). It compiles selected queries before it starts serving clients.

View structure:

| Column | Description |
| --- | --- |
| `NodeId` | Node ID where the query is stored in the cache.<br/>Type: `Uint32`.<br/>Key: `0`. |
| `QueryId` | Unique query ID in the node cache.<br/>Type: `Utf8`.<br/>Key: `1`. |
| `Query` | Query text. If the query exceeds 10 KB, it is truncated.<br/>Type: `Utf8`. |
| `AccessCount` | Number of accesses to the compiled plan while it is in the cache, including the first access after compilation.<br/>Type: `Uint64`. |
| `CompiledAt` | Query compilation time.<br/>Type: `Timestamp`. |
| `UserSID` | Security ID of the user on whose behalf the query was compiled. May be empty for system queries.<br/>Type: `Utf8`. |
| `LastAccessedAt` | Time of the last access to the query compilation result in the cache.<br/>Type: `Timestamp`. |
| `CompilationDurationMs` | Query compilation duration in milliseconds.<br/>Type: `Uint64`. |
| `Warnings` | Warnings that occurred during query compilation.<br/>Type: `Utf8`. |
| `Metadata` | Compilation metadata in JSON format. The `parameters` key contains query parameter names and types. Parameter values are never stored. Only the metadata system user can see the `user_group_sids` key. It contains an array of the user's group IDs, or `null` if the number of groups or the total size of their IDs exceeds the limit. Older entries may omit this key.<br/>Type: `Utf8`. |
| `IsTruncated` | Flag indicating whether the query text was truncated due to exceeding the 10 KB limit.<br/>Type: `Bool`. |
| `QueryType` | Query type, one of:<br/>`QUERY_TYPE_SQL_DML` — Table Service<br/>`QUERY_TYPE_SQL_GENERIC_QUERY` — Query Service<br/>`QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY` — Query Service in concurrent mode<br/>May be empty for old entries.<br/>Type: `Utf8`. |
| `Syntax` | Query syntax, one of:<br/>`SYNTAX_YQL_V1` — YQL<br/>`SYNTAX_UNSPECIFIED` — for old entries without syntax information<br/>`SYNTAX_PG` — deprecated value for entries compiled before the removal of experimental PostgreSQL compatibility; new queries with this syntax are not accepted<br/>Type: `Utf8`. |
| `Kind` | Entry kind, one of:<br/>`PLAN` — compiled query plan<br/>`PRE_CBO_GRAPH` — query graph saved before cost-based optimization. The plan is rebuilt from it without the stages that precede cost-based optimization<br/>Nodes of earlier versions return `NULL`.<br/>Type: `Utf8`. |

### Example queries {#compile-cache-queries-examples}

View all queries in the compilation cache:


```yql
SELECT * FROM `.sys/compile_cache_queries`
```


Top 20 most popular queries by number of accesses from 3 nodes:


```yql
SELECT
    Query,
    SUM(AccessCount) AS Hits
FROM `.sys/compile_cache_queries`
WHERE NodeId IN (50000, 50001, 50003)
GROUP BY Query
ORDER BY Hits DESC
LIMIT 20
```


Activity statistics by user:


```yql
SELECT
    UserSID,
    COUNT(DISTINCT QueryId) AS Plans,
    SUM(AccessCount) AS Hits,
    AVG(CompilationDurationMs) AS AvgCompileMs
FROM `.sys/compile_cache_queries`
GROUP BY UserSID
ORDER BY Hits DESC
```


Search for queries with long compilation:


```yql
SELECT
    Query,
    NodeId,
    CompilationDurationMs,
    AccessCount
FROM `.sys/compile_cache_queries`
WHERE CompilationDurationMs > 1000
ORDER BY CompilationDurationMs DESC
```


Number of entries of each kind on each node:


```yql
SELECT
    NodeId,
    Kind,
    COUNT(*) AS Entries
FROM `.sys/compile_cache_queries`
GROUP BY NodeId, Kind
ORDER BY NodeId, Kind
```


## History of overloaded partitions {#top-overload-partitions}

The following system views contain a history of high load moments on individual partitions of database tables:

* `top_partitions_one_minute` — data is split into minute intervals, contains history for the last 6 hours.
* `top_partitions_one_hour` — data is split into hour intervals, contains history for the last 2 weeks.

Partitions with peak load over 70% (`CPUCores` > 0.7) are included in the views. Within one interval, partitions are ranked by peak load value.

Both views contain the same set of fields:

The view keys are:

* `IntervalEnd` — interval end time;
* `Rank` — partition rank by peak load `CPUCores` in this interval.

For example, if a table has 10 partitions, then `top_partitions_one_hour` for the hour interval `"20.12.2024 10:00-11:00"` will return 10 rows sorted in descending order of `CPUCores`. They will have `Rank` from 1 to 10 and the same `IntervalEnd` `"20.12.2024 11:00"`.

| Column | Description |
| --- | --- |
| `IntervalEnd` | End time of the minute or hour interval for which statistics are collected.<br/>Type: `Timestamp`.<br/>Key: `0`. |
| `Rank` | Partition rank within the interval (by `CPUCores`).<br/>Type: `Uint32`.<br/>Key: `1`. |
| `TabletId` | Tablet ID serving the partition.<br/>Type: `Uint64`. |
| `FollowerId` | Replica ID of the partition tablet. [Replica](../concepts/glossary.md#tablet-follower) value 0 means leader.<br/>Type: `Uint32` |
| `Path` | Full table path.<br/>Type: `Utf8`. |
| `PeakTime` | Peak time within the interval.<br/>Type: `Timestamp`. |
| `CPUCores` | Peak load value on the partition (fraction of CPU core time spent by the partition actor).<br/>Type: `Double`. |
| `NodeId` | Node ID where the partition was located at the peak.<br/>Type: `Uint32`. |
| `DataSize` | Approximate partition size in bytes at the peak.<br/>Type: `Uint64`. |
| `RowCount` | Approximate row count at the peak.<br/>Type: `Uint64`. |
| `IndexSize` | Partition index size in the tablet at the peak.<br/>Type: `Uint64`. |
| `InFlightTxCount` | Number of transactions in progress at the peak.<br/>Type: `Uint32`. |

### Example queries {#top-overload-partitions-examples}

The following query outputs partitions with CPU consumption over 70% in the specified time interval, with tablet IDs and their sizes at the time of exceeding. The query is run against the `.sys/top_partitions_one_minute` view, which contains data for the last 6 hours broken down by minute intervals:


```yql
SELECT
    IntervalEnd,
    CPUCores,
    Path,
    TabletId,
    DataSize
FROM `.sys/top_partitions_one_minute`
WHERE CPUCores > 0.7
AND IntervalEnd BETWEEN Timestamp("2000-01-01T00:00:00Z") AND Timestamp("2099-12-31T00:00:00Z")
ORDER BY IntervalEnd desc, CPUCores desc
```


The following query outputs partitions with CPU consumption over 90% in the specified time interval, with tablet IDs and their sizes at the time of exceeding. The query is run against the `.sys/top_partitions_one_hour` view, which contains data for the last 2 weeks broken down by hourly intervals:


```yql
SELECT
    IntervalEnd,
    CPUCores,
    Path,
    TabletId,
    DataSize
FROM `.sys/top_partitions_one_hour`
WHERE CPUCores > 0.9
AND IntervalEnd BETWEEN Timestamp("2000-01-01T00:00:00Z") AND Timestamp("2099-12-31T00:00:00Z")
ORDER BY IntervalEnd desc, CPUCores desc
```


## Partition history with broken locks {#top-tli-partitions}

The following system views contain the history of moments with a non-zero number of broken [locks](../contributor/datashard-locks-and-change-visibility.md) `LocksBroken` in individual partitions of database tables:

* `top_partitions_by_tli_one_minute` — data is broken down into minute intervals, contains history for the last 6 hours.
* `top_partitions_by_tli_one_hour` — data is broken down into hourly intervals, contains history for the last 2 weeks.

The views output the top 10 partitions with a non-zero number of broken locks `LocksBroken`. Within a single interval, partitions are ranked by the number of broken locks `LocksBroken`.

The view keys are:

* `IntervalEnd` - the end time of the interval.
* `Rank` - the rank of the partition by the number of broken locks `LocksBroken` in this interval.

For example, `top_partitions_by_tli_one_hour` for an hourly interval `"20.12.2024 10:00-11:00"` will output 10 rows sorted in descending order of `LocksBroken`. They will have `Rank` from 1 to 10 and the same `IntervalEnd` `"20.12.2024 11:00"`.

Both views contain the same set of fields:

| Column | Description |
| --- | --- |
| `IntervalEnd` | The end time of the minute or hour interval for which statistics were collected.<br/>Type: `Timestamp`.<br/>Key: `0`. |
| `Rank` | The rank of the partition within the interval (by `LocksBroken`).<br/>Type: `Uint32`.<br/>Key: `1`. |
| `TabletId` | ID of the tablet serving the partition.<br/>Type: `Uint64`. |
| `FollowerId` | ID of the partition tablet [replica](../concepts/glossary.md#tablet-follower). Value 0 means the leader.<br/>Type: `Uint32` |
| `Path` | Full path to the table.<br/>Type: `Utf8`. |
| `LocksAcquired` | Number of locks set "on a key range" in this interval.<br/>Type: `Uint64`. |
| `LocksWholeShard` | Number of locks set "on the entire partition" in this interval.<br/>Type: `Uint64`. |
| `LocksBroken` | Number of broken locks in this interval.<br/>Type: `Uint64`. |
| `NodeId` | ID of the node where the partition was located at the peak time.<br/>Type: `Uint32`. |
| `DataSize` | Approximate size of the partition in bytes at the peak time.<br/>Type: `Uint64`. |
| `RowCount` | Approximate number of rows at the peak time.<br/>Type: `Uint64`. |
| `IndexSize` | Size of the partition index in the tablet at the peak time.<br/>Type: `Uint64`. |

### Query examples {#top-tli-partitions-examples}

The following query outputs partitions in the specified time interval, with tablet IDs and the number of broken locks. The query is run against the `.sys/top_partitions_by_tli_one_minute` view:


```yql
SELECT
    IntervalEnd,
    LocksBroken,
    Path,
    TabletId
FROM `.sys/top_partitions_by_tli_one_hour`
WHERE IntervalEnd BETWEEN Timestamp("2000-01-01T00:00:00Z") AND Timestamp("2099-12-31T00:00:00Z")
ORDER BY IntervalEnd desc, LocksBroken desc
```


{% if feature_resource_pool %}

## Resource pool information {#resource_pools}

The `resource_pools` system view contains information about [settings](../yql/reference/syntax/create-resource-pool.md#parameters) of [resource pools](../concepts/glossary.md#resource-pool).

System view structure:

| Column | Description |
| --- | --- |
| `Name` | Resource pool name.<br/>Type: `Utf8`.<br/>Key: `0`. |
| `ConcurrentQueryLimit` | Maximum number of concurrently executing queries in the resource pool.<br/>Type: `Int32`. |
| `QueueSize` | Maximum queue size.<br/>Type: `Int32`. |
| `DatabaseLoadCpuThreshold` | CPU load threshold of the entire database, in percent, after which queries are not sent for execution and remain in the queue.<br/>Type: `Double`. |
| `TotalCpuLimitPercentPerNode` | Percentage of available CPU that all queries on the node can use in this resource pool.<br/>Type: `Double`. |
| `TotalCpuGuaranteePercentPerNode` | Guaranteed share of CPU for the pool on each node, as a percentage. A value of `-1` means no guarantee is set.<br/>Type: `Double`. |

### Example {#resource_pools-examples}

The following query outputs information about the settings of the resource pool named `default`:


```yql
SELECT
    Name,
    ConcurrentQueryLimit,
    QueueSize,
    DatabaseLoadCpuThreshold,
    TotalCpuLimitPercentPerNode
FROM `.sys/resource_pools`
WHERE Name = "default";
```

{% endif %}

{% if feature_resource_pool_classifier %}

## Resource pool classifier information {#resource_pools_classifiers}

The `resource_pools_classifiers` system view contains information about [settings](../yql/reference/syntax/create-resource-pool-classifier.md#common-parameters) of [resource pool classifiers](../concepts/glossary.md#resource-pool-classifier).

System view structure:

| Column | Description |
| --- | --- |
| `Name` | Resource pool classifier name.<br/>Type: `Utf8`.<br/>Key: `0`. |
| `Rank` | Priority of selecting the resource pool classifier.<br/>Type: `Int64`. |
| `MemberName` | User or group of users that will be sent to the specified resource pool.<br/>Type: `Utf8`. |
| `ResourcePool` | The name of the resource pool to which queries will be sent.<br/>Type: `Utf8`. |

### Example {#resource_pools_classifiers-examples}

The following query outputs information about the settings of the resource pool classifier named `olap`:


```yql
SELECT
    Name,
    Rank,
    MemberName,
    ResourcePool
FROM `.sys/resource_pools_classifiers`
WHERE Name = "olap";
```

{% endif %}

## Users, groups, and access rights {#auth}

The following system views contain information about users, access groups, user membership in groups, and access rights granted to groups or directly to users.

### Information about users {#users}

The `auth_users` view contains a list of local [users](../concepts/glossary.md#access-user) {{ ydb-short-name }}. It does not include users authenticated through external systems such as LDAP.

Administrators have full access to this view. Regular users can only view their own data.

Table structure:

| Column | Description |
| --- | --- |
| `Sid` | User [SID](../concepts/glossary.md#access-sid).<br />Type: `Utf8`.<br />Key: `0`. |
| `IsEnabled` | Indicates whether login is allowed for this user; used for explicit blocking by an administrator. Independent of `IsLockedOut`.<br />Type: `Bool`. |
| `IsLockedOut` | Indicates that this user is automatically blocked due to exceeding the number of failed authentications. Does not depend on `IsEnabled`.<br />Type: `Bool`. |
| `CreatedAt` | User creation time.<br />Type: `Timestamp`. |
| `LastSuccessfulAttemptAt` | Time of last successful authentication.<br />Type: `Timestamp`. |
| `LastFailedAttemptAt` | Time of last failed authentication.<br />Type: `Timestamp`. |
| `FailedAttemptCount` | Number of failed authentications.<br />Type: `Uint32`. |
| `PasswordHash` | JSON string containing the password hash, salt, and hashing algorithm.<br />Type: `Utf8`. |

### Information about groups

The `auth_groups` view contains a list of [access groups](../concepts/glossary.md#access-group).

Only administrators have access to this view.

Table structure:

| Column | Description |
| --- | --- |
| `Sid` | Group [SID](../concepts/glossary.md#access-sid).<br />Type: `Utf8`.<br />Key: `0`. |

### Information about group membership

The `auth_group_members` view contains information about membership in [access groups](../concepts/glossary.md#access-group).

Only administrators have access to this view.

Table structure:

| Column | Description |
| --- | --- |
| `GroupSid` | Group SID.<br />Type: `Utf8`.<br />Key: `0`. |
| `MemberSid` | Group member SID. Can be either a user SID or a group SID.<br />Type: `Utf8`.<br />Key: `1`. |

### Information about access rights {#information-about-access-rights}

The views contain a list of granted [access rights](../concepts/glossary.md#access-right).

Include two views:

* `auth_permissions`: Explicitly granted access rights.
* `auth_effective_permissions`: Effective access rights considering [inheritance](../concepts/glossary.md#access-right-inheritance).

In this view, the user sees only those [access objects](../concepts/glossary.md#access-object) for which they have the `ydb.granular.describe_schema` right.

Table structure:

| Column | Description |
| --- | --- |
| `Path` | Path to the access object.<br />Type: `Utf8`.<br />Key: `0`. |
| `Sid` | SID of the [access subject](../concepts/glossary.md#access-subject).<br />Type: `Utf8`.<br />Key: `1`. |
| `Permission` | Name of the [access right](../yql/reference/syntax/grant.md#permissions-list) {{ ydb-short-name }}.<br />Type: `Utf8`.<br />Key: `2`. |

#### Example queries

Getting explicitly granted rights on an access object - the `my_table` table:


```yql
SELECT *
FROM `.sys/auth_permissions`
WHERE Path = "my_table"
```


Getting effective rights on an access object - the `my_table` table:


```yql
SELECT *
FROM `.sys/auth_effective_permissions`
WHERE Path = "my_table"
```


Getting rights granted to user `user3`:


```yql
SELECT *
FROM `.sys/auth_permissions`
WHERE Sid = "user3"
```


### Information about owners of access objects {#auth-owners}

The `auth_owners` view displays information about [owners](../concepts/glossary.md#access-owner) of [access objects](../concepts/glossary.md#access-object).

In this view, the user sees only those [access objects](../concepts/glossary.md#access-object) for which they have been granted the `ydb.granular.describe_schema` right.

Table structure:

| Column | Description |
| --- | --- |
| `Path` | Path to the access object.<br />Type: `Utf8`.<br />Key: `0`. |
| `Sid` | SID of the access object owner.<br />Type: `Utf8`. |

## Streaming queries {#streaming}

### Viewing information about streaming queries {#streaming_queries}

The system view `streaming_queries` contains information about all created [streaming queries](../concepts/streaming-query/streaming-query.md).

In this view, the user sees only those [streaming queries](../concepts/streaming-query/streaming-query.md) for which they have been granted the `ydb.granular.describe_schema` right.

Table structure:

| Column | Description |
| --- | --- |
| `Path` | Full path to the query.<br />Type: `Utf8`.<br />Key: `0`. |
| `Status` | Query execution status, one of: <br />`CREATING` - query is being created, <br />`CREATED` - query created but not started, <br />`STARTING` - query is starting, <br />`RUNNING` - query is running, <br />`STOPPING` - query is stopping, <br />`STOPPED` - query stopped, <br />`SUSPENDED` - query completed with error and is waiting for backoff to retry, <br />Type: `Utf8` |
| `Issues` | Query execution errors in JSON format<br />Type: `Utf8` |
| `Plan` | Query plan in JSON format<br />Type: `Utf8` |
| `Ast` | Query AST<br />Type: `Utf8` |
| `Text` | Query text<br />Type: `Utf8` |
| `Run` | Whether the query is currently being run by the user<br />Type: `Bool` |
| `ResourcePool` | Name of the resource pool the query was bound to ( [see example](../yql/reference/syntax/create-streaming-query.md#examples))<br />Type: `Utf8` |
| `RetryCount` | Number of query restarts<br />Type: `Uint64` |
| `LastFailAt` | Time of the last query execution error<br />Type: `Timestamp` |
| `SuspendedUntil` | Time when an attempt will be made to resume a stopped query<br />Type: `Timestamp` |
