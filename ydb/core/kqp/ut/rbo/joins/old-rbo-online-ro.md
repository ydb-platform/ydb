# Old RBO can return an impossible semi-join match under consistent OnlineRO

A single `SELECT` returns `"new"` even though no committed state contains the join key in both tables. This reproduces on `main` at `72e4ed4ff7e` with the old RBO explicitly selected.

## Run the regression test

From the repository root, run the failing case in [the isolation suite](kqp_rbo_semi_join_isolation_ut.cpp).

```bash
set -o pipefail
./ya make --build relwithdebinfo -DUSER_LDFLAGS=-Wl,--strip-debug -tA ydb/core/kqp/ut/rbo/joins \
    -F 'KqpRboSemiJoinIsolation::OldRbo-StreamLookup-SnapshotRO' 2>&1 | tail -n 75
```

Use `-F 'KqpRboSemiJoinIsolation::OldRbo*'` to include the three old-RBO controls or `-F 'KqpRboSemiJoinIsolation::*'` for both optimizers. The test expects zero rows. A failure showing one row containing `"new"` demonstrates the bug.

## Setup

The failing case sets `EnableNewRBO=false`, `EnableKqpDataQueryStreamIdxLookupJoin=false`, and `DisableOnlineRO=false`. It sets the cost-based optimization level to 0 to keep the plan stable. The old-RBO case leaves the row-table fallback setting at its default.

The reader uses `OnlineRO` with `allow_inconsistent_reads=false`. The writer uses one serializable read-write transaction. The source has a single shard and its join column `k` is outside the primary key. The destination is initially empty.

```sql
CREATE TABLE src (id Uint32, k Uint32, PRIMARY KEY (id));
CREATE TABLE dst (k Uint32, v String, PRIMARY KEY (k));
INSERT INTO src (id, k) VALUES (10u, 1u);
```

## Interleaving

1. The reader starts the query below. With streaming disabled, old RBO first reads `src` and materializes key 1.

   ```sql
   SELECT v FROM dst WHERE k IN (SELECT k FROM src);
   ```

2. The test holds the first data executer's `TEvTxResponse` before it reaches the session. This keeps the lookup from starting. The test stops intercepting new replies so the writer can commit both statements together.

   ```sql
   DELETE FROM src WHERE id = 10u;
   INSERT INTO dst (k, v) VALUES (1u, "new");
   ```

3. The test releases the reader's reply. The second physical transaction looks up key 1 in `dst` and finds `"new"`.

| Committed state | Keys in src | Keys in dst | Expected query result |
| --- | --- | --- | --- |
| Before the write | 1 | Empty | Empty |
| After the write | Empty | 1 | Empty |

The event barrier makes the interleaving deterministic. Running the SQL alone does not force the commit between the phases.

## Why this happens

[Old RBO](../../../opt/logical/kqp_opt_log_join.cpp) uses `DqPrecompute` when streaming is disabled. [NeedSnapshot](../../../common/kqp_tx.cpp) skips native OnlineRO. The [data executer](../../../executer_actor/kqp_data_executer.cpp) can execute the single-shard source read immediately. The [read actor](../../../runtime/kqp_read_actor.cpp) keeps the shard's snapshot locally, so the first reply carries no valid snapshot for the session to reuse. The later stream lookup has an unknown shard set and acquires a snapshot after the writer commits.

With `SnapshotRO`, the two phases share a snapshot. With streaming enabled, the reader finishes both reads in one physical transaction before the writer starts.

## Results

| Reader mode | Streaming | Old RBO on main and the lookup branch | New RBO on main | New RBO on the lookup branch |
| --- | --- | --- | --- | --- |
| Consistent OnlineRO | Off | **Returned `"new"`** | Empty | **Returned `"new"`** |
| Consistent OnlineRO | On | Empty | Empty | Empty |
| SnapshotRO | Off | Empty | Empty | Empty |
| SnapshotRO | On | Empty | Empty | Empty |

These results come from `main` at `72e4ed4ff7e` and the lookup branch at `a48958ce6bc`. The two failing cases on the branch reported the same diagnostic.

```text
Key 1 was never in both tables. Got [[["new"]]], phases=2, first reply had snapshot=0
```

The new-RBO cases explicitly disable row-table fallback. On `main`, new RBO kept both reads in one phase with streaming disabled. The lookup branch introduced a second phase for that case, exposing the same issue as old RBO.
