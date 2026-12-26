# Query replay log

`query_replay_yt --query FILE` reads one binary protobuf capture or one legacy JSON object. The filename extension does not matter. The tool writes a binary `<query_id>-repro.pb` on compilation errors and plan mismatches. Pass that file back to `--query` to reproduce the result.

## Override compiler flags

Use `--feature-flag` and `--table-service-flag` with local files or YT jobs. Repeat either option to set several fields.

```bash
query_replay_yt --query capture.pb \
    --feature-flag EnableColumnStatistics=false \
    --table-service-flag EnableNewRBO=true \
    --table-service-flag DefaultCostBasedOptimizationLevel=4 \
    --table-service-flag SpillingServiceConfig.LocalFileConfig.Enable=true
```

Use the exact field names from [TFeatureFlags](../../core/protos/feature_flags.proto) and [TTableServiceConfig](../../core/protos/table_service_config.proto). Specify nested fields with dots. Singular scalar fields accept protobuf text values such as `true`, `false`, `4` or `Released`. String fields take the literal text after the first `=`. Unknown fields and invalid values fail before the job starts.

Each compilation starts from its own capture or the legacy defaults. Explicit values take precedence, including `false`. The last assignment to a field wins. Setting `SpillingServiceConfig.LocalFileConfig.Enable` also overrides the captured KQP spilling setting. Repro files include the applied overrides. The original input stays unchanged.

## Transport

The table service flag `QueryReplayVersion` defaults to `V1`. KQP continues to send the original JSON message with `"version":"1.0"` when the flag is absent or set to `V1`. Changing the version invalidates the compile cache because it stores serialized messages for later uploads.

Set `TableServiceConfig.QueryReplayVersion` to `V2` to enable protobuf capture. KQP then passes one serialized [TQueryReplay](../../core/protos/kqp_replay.proto) to each `IQueryReplayBackend::Collect` call. Preserve record boundaries and bytes, including NULs and newlines. In YT, store each payload unchanged in a `String` column named `replay_message`. Deploy the reader and binary-safe ingestion before switching the producer. The backend that uploads production logs is external to this repository.

The mapper checks each row independently. An absent or null `replay_message` selects the original flattened columns. Existing JSON files and tables need no conversion. The old format uses C-escaped SQL and may store parameter types, GUC settings and metadata as JSON strings. The reader also accepts inline objects and arrays. It supports both base64-encoded metadata protobufs (encoding 1, the default) and readable metadata (encoding 2).

The failure table keeps its existing columns and size limits. Use source captures or repro files for replay. Failure rows can contain truncated text. Malformed or unsupported messages produce `qr_internal_error` in YT and a nonzero exit code in local mode.

## Versioning

Version 1 uses JSON. Version 2 stores raw SQL, parameter types and table metadata directly in protobuf. The query plan and PostgreSQL settings retain their existing serialized representations. The separate JSON returned by full query diagnostics is unchanged.

Keep field 1 (`FormatVersion`) and all existing wire tags stable. Add optional fields with compatible defaults for additive changes. Reserve deleted field numbers. For an incompatible change, assign a new version, retain the old decoding path in [DecodeMessage](format/replay.cpp), and convert old records to the current in-memory representation before compiling. Test both versions before changing the producer. Unknown versions fail explicitly.

## Optimizer inputs

Version 2 can also carry the effective feature flags and table service configuration of the successful compilation attempt. Replay applies these settings before compiling. Older JSON and v2 records without the fields use the replay defaults.

`KqpEnableSpilling` preserves the KQP setting required for shared stages in addition to the table service spilling flag. `NewRboTableInputs` records ordered partition keys and any row count or byte size overrides for the query's tables. Replay applies the overrides separately so the measured statistics in `TableMetadata` remain intact.

Index descriptors and their implementation tables are stored under each table in `Indexes` and `SecondaryGlobalIndexMetadata`. This preserves candidates that lost index selection. Each implementation includes column definitions, keys, row count and data size. Check `StatsLoaded` before using the counts.

New RBO records its statistics requests and the available results in `ColumnStatistics`, keyed by full table or index implementation path. Statistics v1 stores distinct counts, count-min sketches, equi-width histograms and multi-column equi-height histograms. Keep its `FormatVersion` independent of the enclosing record. Increment it when changing the native sketch or histogram encoding and keep a reader for prior versions. Offline compilation uses only captured data. The legacy optimizer ignores this section.

`NewRboRuleFirings` lists each successful rule application in execution order with its stage and rule name. Repeated applications appear separately. Capture works without tracing or column statistics. Only the successful compilation attempt contributes entries. A cache hit can skip stages. Replay treats the list as diagnostic data and runs the optimizer with the captured settings. Older records and legacy optimizer captures have an empty list.

## Known replay limitations during rollout

Older QR binaries can report `Module StatisticsInternal is not registered` for ANALYZE queries using HLLCreate, CMSCreate or EWHCreate. Group these exact missing-module diagnostics as one replay environment limitation when reviewing historical runs. The current tool links the server module and classifies a missing registration as `qr_internal_error`. Errors in individual functions of a registered module remain compilation errors.

For a single INSERT RETURNING, the JSON plan may list the returned columns instead of the written columns. QR checks the physical sink for the same table before accepting the projection. A mismatch includes both original column lists.
