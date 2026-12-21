# Binary CDC replication checks

Run from the YDB repository root. The first command runs the codec, worker, controller and S3 bootstrap tests. The second runs libFuzzer with coverage instrumentation and keeps the corpus local.

```bash
./ya make --build relwithdebinfo -tA ydb/core/tx/replication/service/ut_json_change_record ydb/core/tx/replication/service/ut_table_writer ydb/core/tx/replication/controller/ut_schema_change -F '*BinaryCdc*' 2>&1 | tail
./ya make --build relwithdebinfo -tA ydb/core/tx/replication/service/fuzz_binary_cdc --fuzzing --fuzz-local-store --fuzz-runs=100000 2>&1 | tail
```

Replay one saved input with `--fuzz-case`.

```bash
./ya make --build relwithdebinfo -tA ydb/core/tx/replication/service/fuzz_binary_cdc --fuzz-case="$PWD/crash-input" 2>&1 | tail
```

The target tries raw envelopes and recomputes checksums for mutated row and schema bodies so that mutations reach the semantic checks. The first three input bytes also supply physical IDs for two existing columns and an optional new column. Both value columns have type `Uint32`. The target checks that a successful write preserves the operation, key, tag order and native value bytes. It rejects a tag swap after collection and rejects stale rows after a column swap or a drop and recreation under the same name.

The controller and DataShard failure paths are exercised by the actor tests. The fuzzer itself runs the decoder and the conversion to an apply request. It assumes the source collector received the correct tag-to-value mapping. The 64-bit checksum detects accidental inconsistencies and does not authenticate the producer.
