# VDisk Planned Compaction

This page describes the internal implementation of compaction coordination under space pressure. For configuration and operational effects, see [VDisk planned compaction](../../devops/concepts/vdisk-planned-compaction.md).

## Starting Arbitration {#space-pressure}

PDisk space colors represent increasing space exhaustion, from `GREEN` to `BLACK`. Arbitration uses the worst effective color of the shared chunk pool and its dynamic VDisk owners. Owner quotas and allocation reserves can therefore start arbitration even when the shared pool has a better color.

The `PDiskControls.CompactionAdmissionColor` immediate control sets the starting threshold. Its default is `YELLOW` (20). Valid values are `GREEN` (0), `CYAN` (10), `LIGHT_YELLOW` (15), `YELLOW` (20), `LIGHT_ORANGE` (30), `PRE_ORANGE` (35), `ORANGE` (40), `RED` (50), and `BLACK` (60). Setting `GREEN` keeps arbitration active at all space levels.

Hysteresis prevents frequent mode switches near the threshold. With the default setting, arbitration starts at `YELLOW` or worse, remains active at `LIGHT_YELLOW`, and stops when the effective color improves to `CYAN` or `GREEN`.

With `CYAN`, arbitration starts at `CYAN` or worse, and hysteresis keeps it active even after the effective color returns to `GREEN`. Unlike `GREEN`, the `CYAN` setting does not start arbitration from an inactive state at `GREEN`.

Outside arbitration, VDisks schedule level compactions independently. When pressure starts, compactions already in progress finish, and subsequent level compactions require PDisk permission. When pressure ends, VDisks return to independent scheduling, while a compaction already selected by PDisk finishes.

## Selecting and Running Jobs {#arbitration}

Each eligible VDisk estimates how many chunks its candidate compaction would require and how many it would free. PDisk selects a currently feasible candidate with the largest estimated net space gain and grants one job permission to run. It repeats the choice after each job as the available work and space change.

Positive net gain is not required for selection. Space reclamation is prioritized but not guaranteed: for example, rewriting live metadata SSTs during shredding can consume exactly as many chunks as it releases.

Before writing, the selected VDisk calculates the required output space and reserves the chunks. If the reservation cannot be made, the job stops before writing, and PDisk retries as space or compaction work changes.

## Mechanism Boundaries {#effects}

- The limit is one selected level compaction per PDisk. Selected compactions on different PDisks can run concurrently. There is no cluster-wide or storage-group-wide limit.
- Only level compaction of the `LogoBlobs`, `Blocks`, and `Barriers` indexes participates. Fresh compaction of recent write buffers continues independently.
- Read-only VDisks and VDisks in donor mode do not participate because they do not run this work.
- Planned output uses reserved exclusive chunks and does not allocate new Huge slots or [shared stripe chunks](../vdisk-space-report.md#stripe-heap). Data that an unplanned compaction might move to a new Huge slot can remain inline.
- Outside planned mode, `MaxActiveCompactionsPerPDisk` continues to limit level compactions through the existing token broker when configured. Under space pressure, PDisk permission replaces token acquisition for new planned jobs.

## Restart {#restart}

PDisk and VDisk decide whether to participate at startup. Arbitration state is held in memory and is discarded on restart. Normal VDisk recovery handles an unfinished compaction. Plans and permissions have no persistent on-disk format.

## Source and Test Map {#sources}

- Scheduling and space control: [blobstorage_pdisk_compaction_arbiter.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/pdisk/blobstorage_pdisk_compaction_arbiter.cpp) and [blobstorage_pdisk_impl.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/pdisk/blobstorage_pdisk_impl.cpp).
- VDisk integration and output planning: [blobstorage_hullactor.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.cpp), [blobstorage_hullcompact.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompact.h), and [blobstorage_hullcompactworker.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h).
- Flag and control schemas: [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto) and [config.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/config.proto).

Unit tests in `ydb/core/blobstorage/pdisk/blobstorage_pdisk_compaction_arbiter_ut.cpp` cover scheduling, thresholds, retries, and bidder loss. `ydb/core/blobstorage/ut_blobstorage/comp_defrag.cpp` contains `PlannedCompactionOneAtATimePerPDisk`; VDisk space-model and compaction-strategy tests cover output planning and forecasts.
