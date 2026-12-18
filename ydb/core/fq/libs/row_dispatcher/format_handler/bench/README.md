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
