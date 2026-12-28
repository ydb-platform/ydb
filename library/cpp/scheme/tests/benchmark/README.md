# Protobuf conversion benchmarks

The benchmarks compare the existing `TValue::From(message, mapAsDict)` with
`TValue::From(message, mapAsDict, pool)`. Each shared-pool iteration creates a
fresh pool. Both modes include conversion and destruction; `FromToJson` also
includes JSON serialization. Protobuf input construction is outside the timed
loop. Scalars, nested messages and maps are measured at several sizes.

Run from `library/cpp/scheme`:

```bash
ya make -r -t tests/benchmark --test-stderr
```

For a local timing comparison, build in release mode, then run the same binary
on an otherwise idle CPU. Repeat measurements and compare their medians:

```bash
ya make -r tests/benchmark
tests/benchmark/scheme-protobuf-benchmark --benchmark_min_time=0.2s --benchmark_repetitions=3
```

Measure peak RSS in a fresh process for each mode. Running both modes in one
process can retain allocator pages from the previous case and distort the
comparison. One iteration avoids Google Benchmark calibration allocations:

```bash
/usr/bin/time -v tests/benchmark/scheme-protobuf-benchmark --benchmark_filter='^FromToJson/Messages/Legacy/4096$' --benchmark_min_time=1x
/usr/bin/time -v tests/benchmark/scheme-protobuf-benchmark --benchmark_filter='^FromToJson/Messages/SharedPool/4096$' --benchmark_min_time=1x
```

RSS includes the process baseline, the protobuf input and, for `FromToJson`, the
JSON string. It is not a precise count of live `TValue` allocations. Time metrics
from differently loaded machines are not directly comparable.

## External protobuf fixture

An optional local fixture enables four `External` benchmarks. It consists of a
decoded protobuf message and a binary `FileDescriptorSet` produced by `protoc
--include_imports --descriptor_set_out=...`, with dependencies before their users.
This allows testing production-shaped messages without service dependencies in
the library or production dumps in the source tree.

For a saved Picrobot state, set:

```bash
ya download sbr:14384604715 --untar --output=/tmp/scheme-shared-pool-fixture
export SCHEME_PROTOBUF_BENCHMARK_INPUT=/tmp/scheme-shared-pool-fixture/state.pb
export SCHEME_PROTOBUF_BENCHMARK_DESCRIPTOR=/tmp/scheme-shared-pool-fixture/schema.pb
export SCHEME_PROTOBUF_BENCHMARK_TYPE=NMarket.NPicrobot.TPicrobotState
export SCHEME_PROTOBUF_BENCHMARK_CLEAR_FIELD=ImageMetaData
```

The adjacent `picrobot-state-fixture.tar.gz.external` describes this resource.
It contains the frozen Doctor picture state `14356806835` and its descriptors.
The decoded protobuf is 12,441,140 bytes. All nested repeated fields were checked:
the largest is `OfferBatch` with 59,494 items, so the fixture has no `ui16` index
overflow. Counts and SHA-256 hashes are recorded in the archive's `manifest.json`.

Then run each mode in a fresh process, repeating the commands for comparison:

```bash
/usr/bin/time -v tests/benchmark/scheme-protobuf-benchmark --benchmark_filter='^FromToJson/External/Legacy/1$' --benchmark_min_time=1x
/usr/bin/time -v tests/benchmark/scheme-protobuf-benchmark --benchmark_filter='^FromToJson/External/SharedPool/1$' --benchmark_min_time=1x
```

Loading the descriptor, reading/parsing the protobuf and clearing the optional
field happen before the timed loop. RSS includes those operations. This measures
the library conversion; Picrobot-specific response normalization and YT/zstd
decoding are outside its scope. A fresh shared pool is created for each iteration.

Use the filter above to select a single external case. Without the input
environment variable the external cases are not registered, so ordinary CI runs
do not load the large fixture. When it is set, an unfiltered invocation runs
the external cases as well as the synthetic ones.

For an independent output comparison, set
`SCHEME_PROTOBUF_BENCHMARK_OUTPUT=/tmp/legacy.json` for one legacy `FromToJson`
iteration and `/tmp/shared.json` for its shared-pool counterpart, then compare
the files. Writing is outside the timed interval; leave this variable unset for
performance measurements.
