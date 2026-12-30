# RBO HTML traces

Set `NEW_RBO_LOG` to an absolute HTML filename to record optimized queries in
one self-contained viewer. Leave it unset to disable capture. Use a fresh path
for a new run. Appending to an existing v7 archive keeps its original viewer.
The archive format is v7. Its embedded records use optimizer trace schema v3.
For a different viewer build, use a fresh path or repack with the current CLI.
Hosted reports also work when a browser blocks blob workers or WebAssembly.
They reuse the sandboxed viewer's JavaScript implementation where needed.

Each KQP compilation supplies its own SQL and optional title. Setting the SDK
request trace ID to `rbo:My query` labels an existing capture `My query` (up to
128 bytes). A trace ID alone never enables capture. File-only traces stay out
of the KQP Node preview. KQP suppresses both destinations for statements its
sensitive-query check flags. Treat all other logs as containing private SQL,
literals and schema information.

## Capture the benchmarks

Run the suites in order from the YDB worktree root to put the 22 TPC-H queries
first and the 99 TPC-DS queries second. In a workspace with `balance` installed,
use the same destination for both runs.

```bash
set -o pipefail
report="$(mktemp -d)/rbo.html"
for suite in TPCH_YQL TPCDS_YQL; do
    balance ./ya make --build relwithdebinfo -tA ydb/core/kqp/ut/rbo/workloads \
        -F "KqpRboYql::${suite}" --test-env="NEW_RBO_LOG=$report" 2>&1 | tail -n 12 || break
done
printf '%s\n' "$report"
```

The writer commits a complete tile with a small checkpoint after the record.
Payloads use independent Brotli streams at quality 1. Only the active query
holds the writer lock. After a process crash, open the file as is, use
`recover`, or append again. The reader and the next writer ignore the suffix
after the last checkpoint. Use `tail FILE --limit 3` in the CLI for the last
saved steps and `overview FILE --incomplete` for older interrupted queries.
The closing marker commits a whole query. YDB
flushes the file on close, so a machine crash or disk failure can lose more.
The 128 MiB document budget rolls over to another part of the same archive.
Keep the HTML comments when copying the file.

A busy file gets a separate sibling so one compiler does not wait on another.
An incompatible archive stays intact. YDB first tries a sibling ending in
`.fallback.v7.html`. Check the log for the actual destination in either case.

The trace contains SQL and can include literal values. Keep captures private.
Use **Final RBO plan** for estimates, column types, the final stage graph and
execution decisions. **Final physical query** shows the result after lowering.
A physical stage exposes its GUID and logical ID in operator details. Fresh
IDs do not count as plan changes. Stage settings that affect the program
remain in the AST. Switch to **Text** on an AST tile to read, copy or search
its source. The CLI exposes the same source with `plan --mode text`.

Press **/** to search plans. **Enter** and **Shift+Enter** move between
occurrences. **Escape** in the search bar clears the highlights and keeps
your place. The **×** button clears the search and keeps the input focused.

Click an input column in a label or field to visit its producer. **Columns**
lists IDs, generated names and the types available at their definitions.
The CLI accepts the same ID in `plan`, `info`, `show` or `image` with `--node %58`.
If two producers share an ID the entry has no jump target.

Normal capture reads available types, estimates and liveness. It follows
existing column bindings without asking a rewrite to allocate new IDs.
A new Replicate binding appears only after the optimizer creates it.
Set `NEW_RBO_LOG_TYPES=1` alongside
`NEW_RBO_LOG` for type annotation at intermediate steps. This diagnostic
option adds work and can simplify expressions earlier. Leave it off when
checking which rule changed an expression or measuring compilation overhead.

Output columns reuse a dictionary per plan. Each operator keeps an ordered
list of references. A type change such as an outer join making a column
nullable gets a separate entry, so the two sides retain their own types.

## Inspect one compilation in YDB

Open **KQP Node** → **RBO traces** on the compiling node
(`/actors/kqp_node?view=rbo`). With the new optimizer enabled, begin the
query text with the exact comment `/* rbo-trace */`. Compile the query,
then refresh the page. Use `/* rbo-trace types */` to request intermediate
types just for this compilation with the same access checks. Select a timestamp or use **Save HTML**. The actor
owns the capture through compilation. A cache hit without compilation adds
nothing. YDB skips statements identified as sensitive for this preview.

The page keeps four captures per node for five minutes. Each has an 8 MiB
record budget and can end at a partial checkpoint. The preview is in memory.
Set `NEW_RBO_LOG` separately for crash recovery. The file writer keeps
recording if the preview fills up. The admin check covers capture and reads.
With enforced authentication configure `AdministrationAllowedSIDs`. On a
development node with authentication off and an empty admin list, anyone
with monitoring access can read these explicit captures.

## Find and share a change

Use Node.js 20+ from the YDB root. Set `report` to the log path. The included
CLI reads the records without executing the HTML. It uses shared code in `js/` for both
inspection and exports. Keep `js/` and `tools/` together.
The [agent guide](../.agents/skills/ydb-rbo-trace/SKILL.md)
has the short workflow.

```bash
trace=ydb/core/kqp/opt/rbo/html_log/tools/optimizer-trace.cjs
node "$trace" summary "$report"
node "$trace" summary "$report" "@TPCH Q9"
node "$trace" overview "$report" --match "TPCH Q9" --limit 3
node "$trace" changes "$report" 9 --series RBO --match Broadcast --limit 1
node "$trace" plan "$report" 9/last:RBO --limit 6
node "$trace" show "$report" 9/first:RBO 9/last:RBO -o q9.html
node "$trace" recover "$report" --compact -o shared.html
```

Select entries by number or exact title, for example `"@TPCH Q9/last:RBO"`.
Use the entry number for duplicate titles or titles containing a slash.
Select tiles by ID from `overview`, a unique step title or either end of a
named series. The first RBO root uses `RBO`. Further roots use `RBO 2` and so on. Logical and physical ASTs
have separate histories. The CLI and viewer compare execution choices,
including requested shuffles, join implementations and installed exchanges.
Estimates and inferred distributions are visible metadata. They do not
create changes on their own.

To compare two compilations of the same queries, ask for
`compare before.html after.html --by text --series RBO`. This pairs the exact
SQL, including comments and whitespace, even if timestamps or query order
changed. The default pairs titles. The tool reports changed pairs and flags
ambiguous or incomplete ones. Use the paired selectors of a changed row
with `diff` or `show`. Pass `--source after=after.html` to resolve references
that start with `after:`. This also works for `plan` and `info`.

Add `--first` to find the earliest difference in a series, even if the
final plans match. `--entry` selects an entry in the earlier report. The
CLI checks stage, group and step titles in order. A mismatch stops the
comparison as unverified. `--json` includes the preceding matching pair
when available. For example, with `before` set to the earlier log path,

```bash
node "$trace" compare "$before" "$report" --entry 9 --series RBO --by text --first --json
```

Use `scan` to test several fields on the same operator across the log.
The step title includes every RBO root. With `--series RBO --last` only the
last saved plan of the first series per trace is eligible, even if a run
stopped early. Add `--count` for totals, or use `--json` for full values.
Use `--group-by` to count observed combinations with one representative
tile and operator per combination.

```bash
node "$trace" scan "$report" --title "Final RBO plan" --op Join --where LeftShuffleBy --where RightShuffleBy
node "$trace" scan "$report" --title "Final RBO plan" --op Join --group-by JoinAlgo,JoinImplementation
node "$trace" scan "$report" --title "Optimize CBO tree" --tab Joins --where label=LeftOnly --limit 3
```

The last command gives a tile and edge ID for each condition. For
TPC-DS Q69 in the combined report, open the exclusion of customers with web
sales in the interactive viewer, or export that same Compact region to SVG
using only Node. Use `--graph-node rel-5` instead of `--edge hyperedge-5` to
select the web_sales relation. The SVG embeds Geist Sans. The viewer supports panning
and Ctrl or Cmd with the wheel to zoom around the pointer.

```bash
node "$trace" show "$report" 91/tile-67 --tab Joins --edge hyperedge-5 --info-height 360 -o exclusion.html
node "$trace" image "$report" 91/tile-67 --tab Joins --edge hyperedge-5 -o exclusion.svg
```

Use `serve` to host a snapshot on loopback. With Playwright and its Chromium
browser installed next to the CLI, export a full view or either diagram as a PNG.

```bash
node "$trace" image "$report" "9/title:Optimize CBO tree" --tab Joins --diagram -o joins.png
node "$trace" image "$report" 9/last:RBO --tab Stages --diagram -o stages.png
node "$trace" image q9.html 1 --size 1440x880 -o q9.png
node "$trace" serve "$report" 9/last:RBO
```

## Inspect a join

At **Optimize CBO tree**, open **Joins**. The Compact diagram uses the
relations and join conditions from the solver's actual search graph. The
trace copies the labels and forward edges at search time. Each region
shows the participants of one hyperedge, including multi-relation sides.
Select a relation or a connection to find the corresponding inputs in the
plan. **Search** shows the algorithm, outcome and planning time.

After stage assignment, the join strategy describes the distribution
chosen for the operator. A cross join broadcasts its right input. The
implementation is BlockHash for a block join and FlatMap for a row join.
A full join without keys collects both sides in a single task. Look at
**Left exchange** and **Right exchange** for the installed connections.

When the join optimizer requests a distribution, **Shuffles** opens on
**Inputs**. An empty set of requested keys means the join can reuse the
existing partitioning on that side. A missing request leaves the decision
to physical planning. The **DFSM** and **NFSM** views expose the optimizer's
orderings and transitions when available. Change the column spelling to
match EXPLAIN while inspecting an equality.

For example, TPC-DS Q97 in the combined report requests a shuffle on the
left and reuses partitioning on the right. Select the connection to see both
operators. Compare it with the exchanges at **Assign physical stages**.

```bash
node "$trace" info "$report" 119/tile-36 Shuffles --limit 2
node "$trace" image "$report" 119/tile-36 --tab Shuffles --edge join-0-left-request --diagram -o requested.png
```

## Follow an exchange

In the **Stages** diagram, hover over a stage to see its operators, including
shared reads. Hover over a connection to see the operator that sends the data
and the operator that consumes it. The receiver has a warmer outline. Click
to keep either selection while scrolling. Escape clears it.

The emitter resolves the connection through the consumer's bound input.
Two parallel edges between the same stages can therefore lead to different
operators. An edge without an input binding has no plan link.

The diagram keeps connection labels short. Hover or select a shuffle to see
its keys, spill policy and hash in the tab strip. The receiving operator's
Details show the final function beside the input and explain whether YDB
matched ColumnShard partitioning or used its default. This explanation comes
from the actual branch taken during hash propagation. Two policies that
choose the same function have the same execution diff.

Compare two **Stages** diagrams with A and B. The viewer matches stages
by their operators and marks changed connections, even when only their
hash functions differ. TPC-H Q9 illustrates a single assignment. Q20 shows
both a default and a ColumnShard choice in the same plan.

```bash
node "$trace" diff "$report" 9/tile-57 9/tile-60 --graph Stages
node "$trace" info "$report" 9/tile-60 --node op-37 HashFunction
node "$trace" show "$report" 20/tile-74 20/tile-77 --tab Stages -o hash.html
```

On a physical AST, inspect **Channel** on the connection to see what the
receiving stage actually accepts. The viewer distinguishes rows, wide rows
and blocks by reading the corresponding typed program argument. Untyped
inputs have no channel field. The hash alone cannot tell you the format.

For example, TPC-H Q21 has two hash shuffles feeding one semi join. With
`DefaultHashShuffleFuncType` set to `HASH_V1`, the physical optimizer skips
block propagation on a stage with multiple HashV1 inputs. With `HASH_V2`,
both inputs in this plan carry blocks after the physical peephole pass.
Compare the final physical queries to see where the conversions disappeared.

```bash
node "$trace" diff v1.html "21/title:Final physical query" "v2:21/title:Final physical query" --source "v2=$report" --match ChannelFormat
```

## Extend the capture

Keep operator and rule code independent of HTML and the wire format.

- For an existing property, read it from the snapshot in
  [kqp_rbo_trace.cpp](../traces/kqp_rbo_trace.cpp). For a new operator,
  add its full label and optional graph abbreviation in
  [kqp_rbo_trace_format.cpp](../traces/kqp_rbo_trace_format.cpp).
  Project its existing bindings in
  [kqp_rbo_trace_columns.cpp](../traces/kqp_rbo_trace_columns.cpp).
  Avoid lazy getters that allocate IDs, run analysis or rebind expressions.
- For a choice that disappears in the next rewrite, record its small value
  when chosen, as in `RecordHashChoice`. Use the stage edge or operator as
  the key within the current root. Only execution decisions belong in
  `comparisonFields`. Test both a changed decision and an unchanged
  estimate-only variant.
- For a rule-specific tab, register `AddPostBuildEnricher` while a rule is
  active. Resolve operator targets after the tree exists, as in
  [the CBO adapter](../rules/traces/kqp_cbo_trace.cpp). Never put optimizer
  work in `Capture`. A snapshot failure closes the sink and preserves
  the most recent checkpoint as incomplete. A failed join graph capture
  leaves the search running and reports the missing graph in **Joins**.

## Edit the viewer

The browser starts in [28_bootstrap.js](js/28_bootstrap.js). Both the
browser and the [CLI reader](js/reader.js) use the same schema validators,
payload decoder, comparison code and hypergraph layout. Edit the JavaScript
or [CSS](js/trace_view.css) here. Use a fresh archive to see changes to the
viewer embedded by the binary. CLI exports use the current files directly.

- Start with [payload decoding](js/01_trace_decode.js) and
  [trace state](js/03_trace_state.js) for data and state changes.
- [Plan comparison](js/04_plan_diff.js), [tree rendering](js/17_tree_view.js)
  and [the graph layout](js/17_plan_dagre_layout.js) handle plans.
- [Viewer commands](js/27_viewer_commands.js) and
  [initial views](js/27_initial_views.js) connect the UI and CLI exports.
- Keep optimizer decisions, labels and bindings in [traces](../traces) and
  [CBO traces](../rules/traces). Shared display code consumes the resulting
  records.

### Building and testing

The normal build runs [a Python script](tools/assemble_viewer.py) using
the standard library. It checks vendored inputs, orders modules by their
imports, wraps each in a private scope and embeds the fonts. No JavaScript
runs during the build. Node.js and the TypeScript compiler are optional
development tools. The binary contains the script and resources. Each HTML
file is self-contained.

Use named imports at the top and a final export list, as in the other
modules. Imports use relative paths, single quotes and the file extension.
Keep the dependency graph acyclic. Export functions and constants, since
the assembler binds each name once. Add a new browser module to the
`IN` list in [ya.make](ya.make). Keep type-only imports in JSDoc and
shared definitions in [js/types](js/types). See [vendor notes](js/vendor/README.md)
before updating a dependency.

Run these from the YDB root for a quick check without rebuilding KQP.
The first command needs Node.js 20+ and Python 3. It checks the browser
script produced by both build paths and exercises the CLI on a small
comparison. The second runs the optional strict type check if a recent
TypeScript compiler is installed. It emits no files.

```bash
viewer=ydb/core/kqp/opt/rbo/html_log
node --test "$viewer/tests/viewer.test.cjs"
tsc -p "$viewer/jsconfig.json"
```
