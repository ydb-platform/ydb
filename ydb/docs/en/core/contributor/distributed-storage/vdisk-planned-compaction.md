# VDisk planned compaction

VDisk planned compaction helps YDB reclaim storage space effectively when a [PDisk](../../concepts/glossary.md#pdisk) is running low on free chunks. It prevents concurrent [compactions](../../concepts/glossary.md#compaction) on the [VDisks](../../concepts/glossary.md#vdisk) sharing that PDisk from consuming the remaining space with their output and leaving too little room to finish.

The mechanism is enabled by default and operates automatically under space pressure. It prioritizes level compactions by estimated space reclamation, runs them one at a time per PDisk, and reserves space for the selected compaction before writing. This page describes activation, thresholds, observable effects, and rollback.

## Activation and verification {#activation}

The `enable_vdisk_planned_compaction` feature flag is enabled by default. An explicitly configured value overrides the default, so check the effective value in the [generated cluster configuration](../../reference/configuration/feature_flags.md#check-availability). To enable the mechanism explicitly, use:

```yaml
feature_flags:
  enable_vdisk_planned_compaction: true
```

Keep the flag value consistent for a PDisk and all VDisks it serves. Changing the flag requires restarting the affected storage nodes; existing processes keep their previous behavior until restart.

## When arbitration operates {#space-pressure}

PDisk space colors represent increasing space exhaustion, from `GREEN` to `BLACK`. Arbitration uses the worst effective color of the shared chunk pool and its dynamic VDisk owners. Owner quotas and allocation reserves can therefore start arbitration even when the shared pool has a better color.

The `PDiskControls.CompactionAdmissionColor` immediate control sets the starting threshold. Its default is `YELLOW` (20). Valid values are `GREEN` (0), `CYAN` (10), `LIGHT_YELLOW` (15), `YELLOW` (20), `LIGHT_ORANGE` (30), `PRE_ORANGE` (35), `ORANGE` (40), `RED` (50), and `BLACK` (60). Changes take effect without a restart. Setting `GREEN` keeps arbitration active at all space levels.

Hysteresis prevents frequent mode switches near the threshold. With the default setting, arbitration starts at `YELLOW` or worse, remains active at `LIGHT_YELLOW`, and stops when the effective color improves to `CYAN` or `GREEN`.

With `CYAN`, arbitration starts at `CYAN` or worse, and hysteresis keeps it active even after the effective color returns to `GREEN`. Unlike `GREEN`, the `CYAN` setting does not start arbitration from an inactive state at `GREEN`.

Outside arbitration, VDisks schedule level compactions independently. When pressure starts, compactions already in progress finish, and subsequent level compactions require PDisk permission. When pressure ends, VDisks return to independent scheduling, while a compaction already selected by PDisk finishes.

## How candidates are selected {#arbitration}

Each eligible VDisk estimates how many chunks its candidate compaction would require and how many it would free. PDisk selects a currently feasible candidate with the largest estimated net space gain and grants one job permission to run. It repeats the choice after each job as the available work and space change.

Positive net gain is not required for selection. Space reclamation is therefore prioritized but not guaranteed: for example, rewriting live metadata SSTs during shredding can consume exactly as many chunks as it releases.

Before writing, the selected VDisk calculates the required output space and reserves the chunks. If the reservation cannot be made, the job stops before writing, and PDisk retries as space or compaction work changes. Reserving output up front and serializing new jobs protect the remaining free space from concurrent temporary output.

## Observable effects and limitations {#effects}

- Under sustained pressure, an individual VDisk can wait longer for level compaction because jobs on its PDisk run sequentially. This favors completing work with the best estimated space gain over starting multiple jobs that may exhaust the remaining space. Different PDisks still run their selected compactions concurrently.
- If completed compactions release enough chunks, the effective space color can recover. Arbitration then disengages according to the hysteresis described above.
- Only level compaction of the `LogoBlobs`, `Blocks`, and `Barriers` indexes participates. Fresh compaction of recent write buffers continues independently, so this mechanism does not serialize the Fresh path. Level compaction is enabled by default; read-only VDisks and VDisks in donor mode do not participate because they do not run this work.
- Planned output uses reserved exclusive chunks and does not allocate new Huge slots or [shared stripe chunks](../vdisk-space-report.md#stripe-heap). Data that an unplanned compaction might move to a new Huge slot can remain inline, which keeps output within the reservation.
- The limit is one selected level compaction per PDisk, reflecting competition for that physical device's free chunks. It is not a cluster-wide or storage-group-wide limit.
- Outside planned mode, `MaxActiveCompactionsPerPDisk` continues to limit level compactions through the existing token broker when configured. Under space pressure, PDisk permission replaces token acquisition for new planned jobs.

## Restart and rollback {#restart-rollback}

If tight PDisk space colors are enabled, set `enable_tight_pdisk_space_colors: false` and restart the affected storage nodes before disabling planned compaction or Fresh space projection (`enable_vdisk_fresh_space_projection`). Disabling tight colors applies the configured chunk-space thresholds, so check the effective thresholds, including any `ChunkBaseLimitPerMille` capacity override, and ensure sufficient free-space headroom before disabling either safeguard. A nonzero override can provide a smaller free-space reserve than tight mode. Keep both safeguards enabled while tight thresholds remain active: disabling either one does not change the PDisk thresholds.

PDisk and VDisk decide whether to participate at startup. To disable planned compaction, set `enable_vdisk_planned_compaction: false` and restart the affected storage nodes with a consistent configuration. This restores independent level-compaction scheduling.

Arbitration state is held in memory and is discarded on restart. Normal VDisk recovery handles an unfinished compaction. Plans and permissions have no persistent on-disk format, so disabling the mechanism does not require converting existing VDisk data.

## See also {#see-also}

- [{#T}](../distributed-storage.md)
- [{#T}](../vdisk-space-report.md)
- [Feature flag configuration](../../reference/configuration/feature_flags.md#configuration)

## Source and test map {#sources}

- Scheduling and space control: [blobstorage_pdisk_compaction_arbiter.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/pdisk/blobstorage_pdisk_compaction_arbiter.cpp) and [blobstorage_pdisk_impl.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/pdisk/blobstorage_pdisk_impl.cpp).
- VDisk integration and output planning: [blobstorage_hullactor.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.cpp), [blobstorage_hullcompact.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompact.h), and [blobstorage_hullcompactworker.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h).
- Flag and control schemas: [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto) and [config.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/config.proto).

Unit tests in `ydb/core/blobstorage/pdisk/blobstorage_pdisk_compaction_arbiter_ut.cpp` cover scheduling, thresholds, retries, and bidder loss. `ydb/core/blobstorage/ut_blobstorage/comp_defrag.cpp` contains `PlannedCompactionOneAtATimePerPDisk`; VDisk space-model and compaction-strategy tests cover output planning and forecasts.
