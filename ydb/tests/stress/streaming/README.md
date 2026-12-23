# Streaming stress workload

The workload exercises streaming queries and validates their output. Optional
streamlookup join (SLJ) probes run alongside the existing windowed workload and
look up **local YDB tables**. Deprecated generic lookup sources are excluded.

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
`tests/test_workload.py` covers the original windowed workload on a real cluster.
To run the additional probes, pass `--streamlookup` and provide `--mon-endpoint`
for every execution node. Enable local StreamLookup joins, fullscan, shuffle
mode and streaming query counters on the cluster. The `--duration` option controls
traffic generation in seconds. Setup, recovery checks and draining add time.

## Deferred work and limits

- SLJ-specific watermarks and `HoppingWindow` result validation were deferred
  after replay/late-event failures. Investigating that behavior is separate
  follow-up work; the existing windowed workload remains covered.
- Fullscan sensors confirm requests and respect for `FullscanLimit 0`; they do
  not distinguish complete from incomplete fullscan caches at the table-size
  boundary. Stronger assertions remain possible follow-up work.
- MultiGet coverage is outside the current scope.
