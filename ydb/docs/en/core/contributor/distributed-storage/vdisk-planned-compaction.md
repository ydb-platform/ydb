# VDisk planned compaction

VDisk planned compaction is a mechanism that schedules background [compaction](../../concepts/glossary.md#compaction) according to the amount of space it can reclaim. A [PDisk](../../concepts/glossary.md#pdisk) coordinates the [VDisks](../../concepts/glossary.md#vdisk) that share its physical device and lets them run level compactions one at a time when space is scarce.

Independent compactions can each reserve part of the remaining space and leave too little for any of them to finish. Planned compaction instead compares the available jobs, grants one job permission to run, called a lease, per PDisk, and reserves the selected job's output chunks before writing them. This page describes its scheduling, configuration, failure handling, and interaction with other compaction mechanisms.

## Activation and scope {#activation}

The `enable_vdisk_planned_compaction` feature flag controls the mechanism. It is enabled by default in the current implementation and requires a process restart when changed:

```yaml
feature_flags:
  enable_vdisk_planned_compaction: true
```

Check the effective value in the [generated cluster configuration](../../reference/configuration/feature_flags.md#check-availability). Keep the value consistent for a PDisk and all VDisks it serves. PDisk creates its arbiter at startup, and each VDisk level-index actor registers with that arbiter at startup only when the flag is enabled.

The mechanism covers level compaction of the three persistent LSM indexes that Hull maintains in a VDisk: `LogoBlobs`, `Blocks`, and `Barriers`. Each index registers as a separate bidder, so one VDisk can have up to three bidders. Level compaction must be enabled, which is the default. Read-only VDisks and VDisks in donor mode do not register bidders because they do not run this kind of compaction.

## Space-pressure threshold {#space-pressure}

PDisk space colors represent increasing space exhaustion, from `GREEN` to `BLACK`. The `PDiskControls.CompactionAdmissionColor` immediate control sets the space color at which arbitration starts. Its default is `YELLOW` with numeric value `20`. Valid values are `GREEN` (0), `CYAN` (10), `LIGHT_YELLOW` (15), `YELLOW` (20), `LIGHT_ORANGE` (30), `PRE_ORANGE` (35), `ORANGE` (40), `RED` (50), and `BLACK` (60). Changes to this control take effect without a restart.

PDisk uses the worst effective color of the shared chunk pool and its dynamic VDisk owners. Owner quotas and allocation reserves can therefore engage arbitration while the shared pool still has a better color. Setting the control to `GREEN` keeps arbitration active regardless of the current color.

The threshold has hysteresis to avoid switching modes when space fluctuates around one boundary. With the default `YELLOW` setting, arbitration starts at `YELLOW` or worse, remains active at `LIGHT_YELLOW`, and stops when the effective color improves to `CYAN` or `GREEN`.

## Arbitration and scheduling {#arbitration}

PDisk runs an event-driven arbiter. Space changes, new compaction work, bidder registration, and lease release trigger scheduling actions; the arbiter has no polling timer.

1. When space pressure starts, PDisk opens a bidding round and asks every registered level-index actor for a candidate. A round waits for all current bidders. A bidder that is already running a level compaction answers after that job finishes.
2. Each VDisk runs its normal compaction selector and forecasts the candidate's `NeedChunks`, the number of output chunks, and `FreeChunks`, the chunks occupied by its inputs plus reclaimed garbage from [Huge](../vdisk-space-report.md#components), the large-blob allocator. It returns the forecast without starting the job.
3. PDisk considers candidates whose output reservation currently fits. It chooses the largest net gain, calculated as `FreeChunks - NeedChunks`. If net gains are equal, it chooses the candidate with the smaller `NeedChunks`.
4. PDisk grants the winner a lease. No other lease is granted on that PDisk until the winner releases it. The VDisk then selects the job again to account for changes since its bid.
5. A completed, empty, or aborted leased job releases the lease. While pressure remains active, the release starts another round. New data or metadata that creates compaction work also triggers a new round through a dirty notification.
6. If no candidate fits, PDisk retains the bids while space is unchanged. When space changes, it retries the cached candidates and opens another round if none fits. The new round also refreshes empty bids that may have resulted from a stale local space-budget observation.

This is a greedy choice made again after every lease, not a precomputed global schedule. The lease covers the entire PDisk, including all eligible indexes on all its VDisks. Different PDisks arbitrate independently and can each run one leased compaction.

When pressure starts, a compaction that is already running continues to completion. New level compactions then start only through a lease. When pressure ends, open bidding rounds are cancelled and VDisks return to independent scheduling, while an already leased job keeps its lease until it finishes.

## Planning and writing {#planning}

A leased job performs a planning pass without writing data. The planner replays the compaction decisions and calculates the exact number of output chunks. If the plan needs chunks, VDisk requests all of them from PDisk in one housekeeping reservation before starting the write pass.

The write pass uses only the reserved chunks. Planned output goes into exclusive chunks and does not allocate new Huge slots or [shared stripe chunks](../vdisk-space-report.md#stripe-heap). Data that an unplanned job might move into a new Huge slot can therefore remain inline. These placement rules keep the actual output within the reservation.

If PDisk cannot satisfy the reservation, the job aborts before writing and releases its lease. A job that exceeds its plan also aborts, and unused reservations are returned. Successful jobs publish their results through the usual VDisk compaction commit path.

## Lifecycle and rollback {#lifecycle}

Bids, rounds, and leases exist only in memory. PDisk removes a bidder when its owner is reinitialized, its actor disappears, or a message to it is undeliverable. Removing a lease holder starts a new round. Stale messages from older bidding rounds or owner incarnations are ignored. An actor restart discards its in-memory arbitration state, and normal VDisk recovery handles an unfinished compaction.

Changing `enable_vdisk_planned_compaction` requires restarting the affected storage nodes because both PDisk and VDisk decide whether to participate at startup. Disabling the flag and restarting restores independent level-compaction scheduling. Plans and leases have no persistent on-disk format, so disabling the mechanism does not require converting existing VDisk data.

## Interaction with other compaction paths {#interactions}

Fresh compaction of recent write buffers continues to run independently; planned arbitration serializes level compaction only. This scope addresses competition for output chunks in the persistent Hull indexes without delaying the Fresh path that admits recent writes.

Outside planned mode, the existing `MaxActiveCompactionsPerPDisk` compaction-token broker continues to limit level compactions when configured. Under space pressure, the PDisk lease replaces token acquisition for new planned jobs, and a job that already holds a token releases it when the job finishes.

The one-lease limit applies to arbitration on one PDisk. It does not impose a cluster-wide or storage-group-wide compaction limit.

## Source and test map {#sources}

- [blobstorage_pdisk_compaction_arbiter.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/pdisk/blobstorage_pdisk_compaction_arbiter.cpp): bidding rounds, candidate ranking, hysteresis, and lease lifecycle.
- [blobstorage_pdisk_impl.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/pdisk/blobstorage_pdisk_impl.cpp): PDisk integration, effective-space checks, and runtime controls.
- [blobstorage_hullactor.cpp](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullactor.cpp): VDisk registration, bids, lease use, and interaction with compaction tokens.
- [blobstorage_hullcompact.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompact.h) and [blobstorage_hullcompactworker.h](https://github.com/ydb-platform/ydb/blob/main/ydb/core/blobstorage/vdisk/hullop/blobstorage_hullcompactworker.h): exact planning, reservation, and planned writes.
- [feature_flags.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/feature_flags.proto) and [config.proto](https://github.com/ydb-platform/ydb/blob/main/ydb/core/protos/config.proto): flag defaults and `CompactionAdmissionColor`.

Unit tests in `ydb/core/blobstorage/pdisk/blobstorage_pdisk_compaction_arbiter_ut.cpp` cover ranking, fitting, hysteresis, retries, and bidder loss. `ydb/core/blobstorage/ut_blobstorage/comp_defrag.cpp` contains `PlannedCompactionOneAtATimePerPDisk`. The VDisk space-model and compaction-strategy unit tests cover output planning and forecasts.

## See also {#see-also}

- [{#T}](../distributed-storage.md)
- [{#T}](../vdisk-space-report.md)
- [Feature flag configuration](../../reference/configuration/feature_flags.md#configuration)
