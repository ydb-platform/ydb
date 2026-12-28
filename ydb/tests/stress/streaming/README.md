# Streaming stress workload

The workload exercises streaming queries and validates their output. Optional
streamlookup join (SLJ) probes run alongside the existing windowed workload and
look up **local YDB tables**. Deprecated generic lookup sources are excluded.

## Topic workloads

Run the streaming binary with `--exactly-once`, `--read-from` or `--text-change`.
All three accept `--endpoint`, `--database`, `--path`, `--duration` and
`--partitions-count`. Pass `--mon-endpoint` for each execution node to
verify checkpoint progress. Each workload creates its own objects under a
fresh path and removes them on exit. Long runs repeat in five-minute
intervals to bound the number of message IDs held in memory.

## Exactly-once topic writes

`tests/test_exactly_once.py` runs `--exactly-once` with four partitions.
Enable exactly-once topic writes and deferred publication on the cluster.
Supply the writer token through `YDB_ACCESS_TOKEN_CREDENTIALS`.

The producer keeps writing numbered messages while the workload stops and
resumes the query. Each recovery must deliver the backlog and complete a
new checkpoint. After the final batch the workload waits for two more
checkpoints, checks for unfinished publications belonging to the query and
compares both topics' end offsets with the acknowledged count. This catches
trailing duplicates while allowing SDK redelivery.

## READ_FROM under load

`tests/test_read_from.py` runs `--read-from` with three
queries against one four-partition topic. Two use named consumers, one reading
directly and one through a shared external source. The third reads locally
without a consumer. The producer keeps writing across all four phases.

1. Start with `LATEST`. Skip both committed and uncommitted history and require
   every message acknowledged after all readers start.
2. Commit both consumers to the end of each partition. Rewind to a timestamp
   between two batches and check the exact range of replayed IDs.
3. Stop and resume without `READ_FROM`. Check delivery across the restart,
   including writes while stopped, and reject replay of the checkpointed prefix.
4. Advance the consumers again. Replay the entire input using `EARLIEST` and
   a relative timestamp predating the test, then drain the final writes.

Each phase checks every input partition and checkpoint progress for all three
queries. The test counts duplicates separately to allow at-least-once delivery.
`stress_default_duration` sets the total sampling time across the four phases.

## Query text changes under load

`tests/test_text_change.py` runs `--text-change` with checkpoints, advanced
watermarks, `EnableStreamingQueryStateRecompute` and `EnableHoppingWindowStartCheck`.
The producer writes numbered batches to a local topic with four partitions
and sends the same IDs with event timestamps to a single ordered partition
read through an external YDB source. This isolates window completeness from
cross-partition event ordering.

The stateless query tags messages with its revision. Every revision must
read all partitions, and every acknowledged ID must arrive at least once.
The window query starts with three-second windows and a one-second hop.
After two checkpoints, `ALTER` shrinks the windows to two seconds. The new
query must reproduce a closed window using only previously consumed data.
`CREATE OR REPLACE` then adds an outer aggregation and sets `OUTPUT_FROM`
halfway between two window ends. Neither change uses `FORCE`.

The producer continues writing during both changes. It holds event time
fixed until the replay checks pass, then advances it again. The test checks
every output count against the acknowledged batches, allows complete
duplicates and rejects early output. Watermark-only messages close the
remaining windows before the final drain. The duration is split across
the three revisions, with extra time for checkpoints and replay.

## SLJ coverage

The probes use a small named scenario matrix rather than all combinations:

- Row and column tables; composite primary-key lookups and non-primary-key
  lookups returning multiple matches; `LEFT JOIN` and `LEFT JOIN ANY`.
- Repeated/hot keys, cold keys exceeding cache capacity, misses, null keys,
  incorrect composite-key components, and matched rows with null payloads.
- Default settings, `MaxCachedRows` 0 (cache disabled), 1, and a small cache;
  `FullscanLimit` 0 and limits below/at/above the initial table size;
  `MaxDelayedRows 0`; explicit Map and Hash shuffle modes.
- Payload updates, deletion, and insertion of a previously missing key, followed
  by validation of positive and negative cache refresh after TTL expiry.
- Dropping and recreating an isolated lookup table to exercise query failure,
  retry, and recovery.
- Lookup activity sensors, disabled/enabled fullscan checks, and per-task cache
  size upper bounds for caches of size 0 and 1. Observations are retained across
  query restarts; key distribution and task counts are not assumed.

## Validation and test entry points

A Python oracle checks unaggregated result values and requires the expected
matches for each input. Validation tolerates at-least-once delivery, reader
redelivery, and different valid `ANY` matches after replay. Recovery allowances
for the temporarily empty table are limited to the affected query and batches.
The final output is drained after checkpoint progress and validated as well.
Exact output multiplicity is not asserted because replay can add valid rows.

`tests/test_streamlookup.py` contains fast mocked validator tests.
`tests/test_workload.py` starts a real cluster and enables the SLJ probes and
required server settings. Standalone runs enable them with `--streamlookup` and
provide `--mon-endpoint` for every execution node. `--duration` controls traffic
generation in seconds; setup, recovery checks, and draining add time.

## Deferred work and limits

- SLJ-specific watermarks and `HoppingWindow` result validation were deferred
  after replay/late-event failures. Investigating that behavior is separate
  follow-up work; the existing windowed workload remains covered.
- Fullscan sensors confirm requests and respect for `FullscanLimit 0`; they do
  not distinguish complete from incomplete fullscan caches at the table-size
  boundary. Stronger assertions remain possible follow-up work.
- MultiGet coverage is outside the current scope.
