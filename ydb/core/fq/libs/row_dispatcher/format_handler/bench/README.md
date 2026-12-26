# Alternative-schema JSON parser benchmark

Build and measure from the repository root:

```bash
YA_SOURCE_ROOT="$PWD" ./ya make --build release \
    ydb/core/fq/libs/row_dispatcher/format_handler/bench
python3 ydb/core/fq/libs/row_dispatcher/format_handler/bench/run.py \
    --cpu 1 --iterations 1000 --repeats 5 --output /tmp/projection-release.json
```

Choose an available CPU suitable for the host, or omit `--cpu`. Use release or
profile builds for timing and memory comparisons: relwithdebinfo enables ownership
and other debug checks, which affect both. Run measurements after concurrent
builds and tests have finished.

The runner interleaves the three modes in deterministic randomized order and
reports median nanoseconds per row, legacy/shared throughput ratio, and the
shared/common time ratio. The JSON artifact includes every repetition, compilation
time in microseconds, input bytes, and retained quota. Quota is accounting, not RSS.
Schema compilation, input generation and ten warmup iterations are outside timing;
parsing, output construction, consumer status checks and output cleanup are timed.

- `legacy`: existing raw-capture and replay implementation.
- `common`: shared Struct/List plans, with mixed Dict/Tuple nodes using replay.
- `shared`: all supported object and array projection combinations.

Common Struct/List nodes use the same compiled routing in the last two modes;
Dict/Tuple support is selected when compiling the schema. This compares their
runtime dispatch, rather than two independently maintained parser implementations.

The matrix includes a unique-type baseline; Json plus wide, deep, list-heavy and larger
schemas; Struct/Dict and Tuple/List combinations; and 2/8/32 narrow schemas with
0/2/8 common escaped-string fields. Narrow schemas select distinct integer fields
from 64-field objects, through two levels of lists. Zero overlap measures disjoint
selections; greater overlap exercises shared decoding and independently owned
string outputs. Json scenarios request every integer field in the typed schema.

A single case can be run directly:

```bash
ydb/core/fq/libs/row_dispatcher/format_handler/bench/json-projection-bench \
    shared narrow 8 2 1000 64 2 4
```

Arguments are mode, scenario, schema count, common string-field count, iterations,
JSON object width, nesting depth, and list length. Json/unique scenarios require
one typed schema. The program verifies successful column statuses and returns all
quota after parser destruction. Differential unit tests validate output contents.

## Release results (2026-12-18)

Intel Core Ultra 7 165H, Linux x86-64, CPU 1 pinned (performance core).
Release build, 1,000 measured rows per repetition, five interleaved repetitions per
mode; no concurrent builds/tests. Each row contains one top-level projected value.
These are same-binary comparison modes, not separately built historical revisions.
Host microbenchmarks are not a service-throughput guarantee.

| Case | Legacy ns/row | Shared ns/row | Throughput ratio | Shared/common time |
| --- | ---: | ---: | ---: | ---: |
| unique | 11982 | 12095 | 0.991 | 0.974 |
| json-wide | 32076 | 29349 | 1.093 | 1.011 |
| json-deep | 77671 | 72246 | 1.075 | 0.989 |
| json-lists | 146139 | 138751 | 1.053 | 1.019 |
| json-large | 1038830 | 948319 | 1.095 | 0.998 |
| tuple-list | 473 | 446 | 1.061 | 0.903 |
| struct-dict | 4045 | 4225 | 0.957 | 0.975 |
| narrow-2-0 | 23592 | 14082 | 1.675 | 0.994 |
| narrow-2-2 | 23041 | 15771 | 1.461 | 0.970 |
| narrow-2-8 | 32202 | 22609 | 1.424 | 1.015 |
| narrow-8-0 | 69886 | 20528 | 3.404 | 0.999 |
| narrow-8-2 | 73729 | 26162 | 2.818 | 1.013 |
| narrow-8-8 | 102258 | 41676 | 2.454 | 0.984 |
| narrow-32-0 | 267884 | 43895 | 6.103 | 0.974 |
| narrow-32-2 | 283270 | 61982 | 4.570 | 1.012 |
| narrow-32-8 | 397575 | 115165 | 3.452 | 0.990 |

`narrow-N-K` means N projections with K common escaped-string fields, plus a
distinct integer field per projection. Mixed-container support stays enabled:
the largest common-workload shared/common increase is 1.9%, below the planned 5%
threshold. Struct/Dict is 4.5% slower than legacy on this small payload (about
180 ns/row); this rare-case tuning is postponed. Tuple/List improves slightly.

Retained quota in the 174,081-byte `json-large` case falls from 11 MiB to 9 MiB.
The unique case retains 6 MiB in every mode. Narrow cases retain 7 MiB in every
mode. These include input/parser/output reservations and coarse 1 MiB quota
increments; they are not heap or resident-memory measurements. All quota returns
at parser destruction.

Median schema initialization is 73 us for the unique shared case, 481 us for
`json-wide`, 1,470 us for `json-large`, and 584 us for `narrow-32-8`. Corresponding
legacy times are 80, 487, 1,397 and 535 us. Compilation remains outside timed rows;
projection plans trade some initialization work for cheaper repeated parsing.

Remaining costs include full Json validation, independently owned output values,
and replay at incompatible primitive/container subtrees. Runtime mismatches retry
the batch through legacy parsing; optimizing frequent failures is postponed.

## Review follow-up resource limits

Compilation of each top-level projection group now has an optimization budget:
1,024 nodes and 16,384 accumulated targets. Exceeding either discards the partial
plan and uses isolated replay for that group, preserving schema acceptance and
parsing semantics. This bounds expansion of nested Tuple/List and Struct/Dict
mixtures. The results above predate this guard.

Leaf replays and whole-field legacy replays share one parser, padded buffer and
quota reservation per topic parser. A 128-field Int32/Int64 regression retains
one 1 MiB replay reservation rather than one per field. The input buffer remains
charged separately to the MiniKQL allocator. The main and replay parsers use one
commented helper for the conservative simdjson memory estimate.

Post-review release rerun used the same CPU pin, 1,000 rows and five interleaved
repetitions per mode, after builds/tests finished. Narrow projections improve
1.42–5.98x and Json pairs 1.07–1.11x against legacy in this binary. Unique is
within 1%; retained quotas above are unchanged. Absolute times are substantially
higher than the earlier run, so they should not be compared across revisions as
an estimate of patch overhead. Shared/common differences reach 8.8% even on
common Struct/List plans that execute the same decoder, indicating timing noise;
this run does not establish a fresh mixed-support overhead bound.

```text
case | legacy ns | shared ns | speedup | shared/common
unique | 32047 | 31804 | 1.008 | 1.049
json-wide | 76484 | 69923 | 1.094 | 0.964
json-deep | 181247 | 163643 | 1.108 | 0.935
json-lists | 345545 | 320498 | 1.078 | 1.006
json-large | 2380803 | 2226403 | 1.069 | 1.002
tuple-list | 1227 | 1015 | 1.209 | 0.923
struct-dict | 9330 | 8918 | 1.046 | 0.987
narrow-2-0 | 56381 | 35532 | 1.587 | 1.039
narrow-2-2 | 59066 | 37865 | 1.560 | 1.020
narrow-2-8 | 77851 | 54721 | 1.423 | 1.088
narrow-8-0 | 166184 | 48482 | 3.428 | 0.989
narrow-8-2 | 177652 | 59811 | 2.970 | 1.042
narrow-8-8 | 236569 | 95015 | 2.490 | 1.019
narrow-32-0 | 610407 | 102025 | 5.983 | 0.971
narrow-32-2 | 695259 | 138315 | 5.027 | 1.004
narrow-32-8 | 947876 | 247763 | 3.826 | 0.981
```

Raw repetitions: `/tmp/shared-projection-review-release-results.json` on the
measurement host. These are quota counters, not RSS measurements.

## Per-client projection errors (2026-12-21)

JSON delivery now opts into dense parsed columns with sparse row-level failures.
A typed mismatch retries the buffered batch using isolated field decoders. Strict
mode fails only clients requesting a failed projection at an eligible offset;
skip mode excludes only those clients' invalid rows before PureCalc evaluation.
Optional nulls remain valid. Original row indexes and message offsets are retained,
and message completion no longer depends on an original row that may be skipped.
The legacy parser consumer contract remains available for consumers that do not
opt into failure views. No query/wire settings, conversions or ownership checks
changed. Malformed-message recovery and resource failures keep shared handling.

Successful-input comparison uses the saved pre-change release binary and the new
release binary, pinned to CPU 1, with seven randomized interleaved repetitions.
Unique uses 10,000 iterations; other cases use 1,000. No concurrent builds/tests.
The names and shapes are the same as above; narrow-2 and narrow-8 use two shared
string fields, and narrow-32 uses eight. Retained quota is unchanged in all six.

| Case | Baseline ns/row | Isolation ns/row | Change |
| --- | ---: | ---: | ---: |
| unique | 12465 | 12351 | -0.91% |
| json-wide | 28884 | 29605 | +2.50% |
| json-large | 956906 | 961227 | +0.45% |
| narrow-2 | 16198 | 15821 | -2.33% |
| narrow-8 | 26920 | 26300 | -2.30% |
| narrow-32 | 116372 | 118067 | +1.46% |

The full-dispatch benchmark includes two clients requesting Int32 and Int64 plus
a shared integer filter column. Each message contains 1,000 rows. An exceptional
message has one Int32 overflow at its first row; the Int64 client accepts it.
It validates delivered row counts and releases all quota on destruction. Message
generation, filter compilation and ten warmup messages are outside timing; parsing,
filtering, serialization and draining output are included.

```bash
# Arguments: number of messages, pass percentage, error every N messages (0=never).
taskset -c 1 ydb/core/fq/libs/row_dispatcher/format_handler/bench/json-projection-bench \
    dispatch 500 10 100
```

Five interleaved repetitions, 500 messages per repetition:

| Pass percentage | Error every N messages | ns/input row | Retained quota |
| --- | ---: | ---: | ---: |
| 100 | never | 172 | 13 MiB |
| 100 | 100 | 173 | 13 MiB |
| 100 | 1 | 209 | 13 MiB |
| 10 | never | 333 | 17 MiB |
| 10 | 100 | 330 | 17 MiB |
| 10 | 1 | 363 | 17 MiB |

The 100% scenario has no filter; 10% compiles a simple PureCalc predicate. These
are different pipelines, not a measurement of the benefit of filtering or sharing.
One exceptional message in 100 is one bad row in 100,000 input rows: its timing
impact is within about 1% here. An error in every message costs about 22% or 9%
respectively. Failed batches deliberately replay all fields, including unique
ones, so an abandoned decoder cannot affect other projections. Frequent-error
optimization remains postponed. Failure diagnostics and row selections reserve
quota only on exceptional paths and release it after use; retained quota is not
peak allocation or RSS.

Raw samples: `/tmp/projection-isolation-release-results.json`; measurement runner:
`/tmp/run-isolation-benchmarks.py` on the measurement host (random seed 63523).
Early sharing of values remains postponed: the current refcount checks are a
safety net, and preventing PureCalc from retaining the last reference remains the
lifetime invariant. This stage preserves independently owned outputs.
