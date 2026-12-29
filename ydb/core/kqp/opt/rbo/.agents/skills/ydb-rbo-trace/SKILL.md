---
name: ydb-rbo-trace
description: "Use when capturing, inspecting, comparing or sharing YDB new RBO optimizer traces in HTML logs."
---

# Inspect an RBO trace

1. Keep reports and exports private. They can contain SQL, literals and schema details. For capture or recovery, see [the trace guide](../../../html_log/README.md).
2. From the YDB root, use Node.js 20+ and set `report` to the HTML path. Narrow results with `--match`, page with `--offset` and use `--json` for full values.

```sh
trace=ydb/core/kqp/opt/rbo/html_log/tools/optimizer-trace.cjs
node "$trace" summary "$report"
node "$trace" overview "$report" --limit 4
```

3. Set `entry` to a number or a unique title such as `@TPCH Q9`. Repeat for each RBO root in the summary, e.g. `series='RBO 2'`.

```sh
node "$trace" summary "$report" "$entry"
series=RBO
node "$trace" changes "$report" "$entry" --series "$series" --limit 4
node "$trace" scan "$report" "$entry" --series "$series" --last --op Join --group-by JoinAlgo,JoinImplementation --limit 4
```

4. For two runs, set `before` to the earlier log and select `entry` there. Pair exact SQL with `--by text`. Use `--first` for the earliest difference or omit it for final plans. Treat missing, incomplete or misaligned pairs as unverified.

```sh
node "$trace" compare "$before" "$report" --entry "$entry" --by text --series "$series" --first
```

5. For a changed pair from `compare`, set `a` and `b` to its two references, keeping `after:`. For a pair from `changes`, use `"$report"` as input and omit `--source`.

```sh
node "$trace" diff "$before" "$a" "$b" --source "after=$report" --limit 4
node "$trace" info "$before" "$b" --source "after=$report" --limit 4
```

6. Add `--node ID` to `info` using that side’s ID from `diff --json`, or `--tab TITLE` for a listed tab. For exchanges, check `"$entry/last:$series"` for Stages. Cite the rule, tile and changed value. To share privately, replace `diff` with `show` and `--limit 4` with `-o review.html` at a fresh path.
