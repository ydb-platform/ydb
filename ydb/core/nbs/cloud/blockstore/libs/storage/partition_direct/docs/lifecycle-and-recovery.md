# NBS direct-partition lifecycle and recovery

This page describes partition ownership and recovery policy. The shared
[DirectBlockGroup](../../../../../../../../docs/en/core/contributor/distributed-storage/direct-block-groups.md),
[DDisk](../../../../../../../../docs/en/core/contributor/distributed-storage/ddisk.md),
and [PersistentBuffer](../../../../../../../../docs/en/core/contributor/distributed-storage/persistent-buffer.md)
pages own the allocation and wire contracts. [Data path](data-path.md)
describes normal writes, reads and record identity.

## Allocation and startup

The [partition tablet](../../partition_direct_tablet/partition_direct_actor.cpp)
persists volume configuration, DBG connections, vChunk configuration and
dirty-map state in its local database. Initial allocation sends
`TEvControllerAllocateDDiskBlockGroup` with the partition tablet ID, configured
DDisk/PB pool names and 32 legacy `Queries`. Query IDs are 0 through 31;
`TargetNumVChunks` is the volume's rounded-up 4 GiB region count. This is the
current NBS initial-allocation policy, not a universal DBG shape.

[part_storepartitionids.cpp](../../partition_direct_tablet/part_storepartitionids.cpp)
persists the returned connections before starting the fast path. Each DBG
gets an executor and a `TDirectBlockGroup`; regions create vChunks from
persisted configs, or use the initial rotating roles when none exist.
`TVChunk` loads persisted DDisk state before restoring PB records.

[TDirectBlockGroup](../direct_block_group_impl.cpp) establishes separate PB
and DDisk connections. DDisk connections also have a session-lock phase and
an incrementing session sequence number for reconnects. Initial readiness
requires the configured minimum locked DDisk sessions and a PB connection
quorum. The transport retains connect credentials and returned session
information; subsequent wire operations use the shared DDisk token contract.
Blocked-generation errors cause the partition to stop rather than serving
with stale ownership.

For a PB connection, `TICStorageTransportActor` retains the successful
`TEvConnect` response while it obtains a single-use token through
`TEvGetPersistentBufferRegistrationToken` and sends `TEvRegisterPersistentBuffer`
with that token and the connection's tablet/generation/DBG identity. Registration
`BUSY` or `OVERLOADED` responses retry after 100 ms within the same connection
attempt, reusing the token without extending its lifetime. Token acquisition
errors complete the connection attempt with an error. An expired or consumed
token produces `OUTDATED`; the caller must start a new connection attempt to
obtain a fresh token. After registration succeeds or is rejected as a duplicate,
the transport probes with `TEvListPersistentBuffer`. Only a successful probe
completes the connection promise successfully. This prevents an existing
but retiring registration from being published as a usable PB connection.
The later recovery listing still supplies the records to the dirty map.

## Restoring PB records

`DoListPBuffers` snapshots all non-removed DBG slots, including appended hosts,
and passes that host mask to [TRestoreRequestExecutor](../restore_request.cpp).
The executor lists every selected host once and replies after all have
responded, naming the hosts whose list failed. Temporarily unavailable hosts
remain in the mask. The DBG keeps the collected records and lists the failed
hosts again with an exponential backoff from 100 ms to 10 s and no attempt
limit, so a listing error never publishes a partial list. A host cannot be
removed until the list is published: before that the drain check sees no
records. The retry stops when the DBG is destroyed or its tablet generation is
blocked. A vChunk stop wakes the IO waiting for the restore with an error. The
DBG aggregates PB metadata by vChunk through
`RestoreDBGPBuffers`. `TVChunk::UpdateDirtyMap` inserts each recovered record's
original `(Generation, Lsn)`, range and host into the dirty map. Reads and
writes wait for the vChunk's dirty-map readiness future.

The dirty map merges replicas of the same key. A recovered record without a
PB quorum starts in `PBufferIncompleteWrite`; it becomes written after a
quorum is known. Restored data resumes the normal flush and erase machinery.
PB's own restart replay is a separate layer described in the shared PB page.

`TInflightInfo` registers incomplete records in `ReadyToClone`, but the current
vChunk maintenance path does not consume that queue. The presence of the state
is not evidence of an implemented automatic PB re-replication worker. Reads
overlapping such a record wait on its quorum-ready future. Tests of
complete-quorum restart do not establish behavior for this case.

## Flush and erase gates

The per-record progression is:

```text
PendingWrite -- write quorum --> Written --> Flushing --> Flushed
IncompleteWrite -- restored quorum --^                     |
                                                          v
                                                        Erased
```

[TVChunk::DoFlush](../vchunk.cpp) obtains dirty-map hints and creates one
[TFlushRequestExecutor](../flush_request.cpp) per PB-source/DDisk-destination
batch. `SyncWithPBuffer` is the NBS facade method; its current wire event is
unified `TEvSync`. The destination DDisk pulls the identified PB records.

The gates in [TBlocksDirtyMap](../dirty_map/dirty_map.cpp) and
[TInflightInfo](../dirty_map/inflight_info.cpp) are:

1. A PB record must have write quorum before it is flushable.
2. Normal maintenance waits for `SyncRequestsBatchSize` ready records. Forced
   maintenance lowers the batch threshold to one; it does not bypass the
   correctness gates.
3. At least three desired, enabled DDisks must be available. Flush targets
   **all** desired enabled DDisks, which may be more than the initial three.
4. Overlapping DDisk reads or range synchronization postpone the flush
   to every DDisk. A range synchronization does so from the moment it is
   registered, also while it waits to start. A pending Sync of an
   overlapping range postpones the flush to its DDisk only; see below. A
   postponed record stays queued for flush.
5. The source is preferably the confirmed PB at the destination's host
   position; otherwise another confirmed PB is used. The same position is
   a logical pairing, not a physical locality guarantee.
6. A record becomes flushed only after every desired enabled destination
   confirms and at least three confirmations exist. A failure clears that
   destination's requested bit and requeues the record. A request timeout
   is reported as a failure, but the bit stays set until the transport
   request completes, because the DDisk may still apply that Sync.
7. PB locks postpone erase. Erase also waits for durable behind state
   when the record overlaps a tracked outdated range.

The dirty map keeps, per DDisk, every Sync it sent until the transport
request completes; only this registry says whether a Sync is still
pending at a DDisk. The requested and confirmed bits of a record count
its flush progress, and a response is applied only to a record that
still has that request. Disabling a host drops its unconfirmed requested
bits at once, so its pending Syncs become orphaned: no record requests
them, and their responses change no record. Removing a DDisk from the
config does the same and also drops its confirmed bits. A pending Sync,
orphaned or not, postpones every other Sync of an overlapping range to
its DDisk and the DDisk's range synchronization: DDisk allows only one
active Sync per block set. A record that still needs that DDisk is
flushed to the other DDisks and stays queued; the cleanup pass sends the
rest after the pending Sync completes.

Only completion of the transport request ends this wait. The flush
request timeout ends only the caller's accounting of the request. The
transport request completes when DDisk answers, when the request fails
before DDisk accepts it (it is not delivered, or the DDisk session is
reset while the request waits for it), or when the node of the DDisk
disconnects. After a disconnect DDisk may still run the Sync. The DBG
then opens a new DDisk session before it sends another Sync to that
DDisk, and DDisk rejects the rest of a Sync of a replaced session.

The direct-session transport (`UseDirectSessionTransport`, off by
default) completes a request in one more case, and the registry does not
protect against it. This transport creates a new reply route for a node
each time it sends a connect request to that node, also when the
interconnect session is unchanged, and fails the requests that wait on
the previous route with a "Session broken" error. A retried PB
connection is an example of such a connect request. The DDisk session
stays the same, so DDisk may still apply a Sync that failed this way
after the dirty map released its range, and can overwrite the data of a
later Sync to the same blocks.

A Sync that never completes keeps its block range blocked on its DDisk.
For example, in a cross-node flush DDisk can wait for its source read
indefinitely if the source node dies after it received the read, while
the node of the DDisk stays connected. The effects:

- While that DDisk is enabled, a record over the range cannot finish
  flushing, and newer overlapping records wait behind it. Their PB
  records are kept, so every further write to the range adds to the PB
  usage.
- While the host of that DDisk is disabled, records complete their flush
  on the remaining DDisks if at least three of them are enabled. The
  range stays blocked on that DDisk after the host returns.
- If that DDisk is fresh, its range synchronization stops at the chunk
  that contains the range, and the DDisk stays fresh. While the
  synchronization of that chunk waits to start, no record that overlaps
  the chunk is flushed to any DDisk (gate 4), and their PB records are
  kept as well.
- While the copier of that DDisk waits, a stop of the vChunk does not
  complete, and neither does a partition deletion, which waits for it.
  This holds for any running copier; see the copier description below.
- A record that cannot finish flushing stays in the dirty map. The
  restore barrier of the vChunk cannot pass its key, and neither can PB
  barrier cleanup, which is bounded by the smallest live PB key across
  all vChunks.

A tablet restart ends the wait: the new generation opens new DDisk
sessions, and DDisk rejects the rest of a Sync of a replaced session.

Write completion starts flush work. Flush completion starts erase and state
persistence. The cleanup timer retries small tails when no write or flush
request awaits its reply. Its forced pass still honors read locks, host
availability and the persist-before-erase condition. While records stay
queued for flush or erase, the pass schedules the timer again, so a record
postponed by a lock, a range synchronization, a pending Sync or an older
record is retried after the blocker is released. The vChunk also schedules
the timer each time the dirty map queues a record for flush or erase, for
example when a PB lock is released, a host is enabled again or records are
restored.

Explicit erase batches erase by lsn. They target the PB positions, handoffs
included, where every write got a response and none of them failed. They are
separate requests to each PB. Failed erases are eligible for retry. An erase of
a missing key responds `OK`, so it cannot prove that a write which failed or
never responded will not land later. A disabled host does not respond to
erases. A host that has a copy and a write still in flight is waited for: a
success is erased by lsn, a failure is left to the barrier. The restore barrier
of the vChunk finishes a flushed record whose only unerased copies are on
disabled hosts, on hosts where a write failed, or on hosts where no copy was
observed:

1. The dirty map takes the largest key among such records that no read holds
   as the barrier target. The target stays below every record that is not
   flushed yet, because recovery drops everything up to the barrier.
2. The target is saved in the local database together with the dirty map
   state.
3. Once that state is committed, the records at or below the barrier count as
   erased and leave the dirty map.
4. On restart, recovery skips PB copies at or below the persisted barrier. The
   copies left on these hosts are removed by PB barrier cleanup, which is a
   separate mechanism; see
   [Barrier cleanup and deletion](#barrier-cleanup-and-deletion).

Belated successful writes have a separate erase queue. For the disk-level
meaning of exact erases, compact erase records and barriers, use the shared PB
page.

## Persisted DDisk state and repair

[TDDiskState](../dirty_map/ddisk_state.cpp) keeps the ranges that do not have
up-to-date data in its Behind field. Only the continuous prefix before the
first Behind range can be read. Successful flush and copy operations remove
their ranges from Behind, while a flush missed by a lagging DDisk adds its
range.

For a touched vChunk, adding a DDisk initializes its Behind field to the full
range; for an untouched vChunk, it starts empty. A configuration change and
the corresponding Behind state are committed atomically. Flush results
update the Behind field, incrementing the dirty-map state generation.
`DoPersistDirtyMap` sends standalone state updates through the same ordered
transaction queue in
[part_updatevchunkstate.cpp](../../partition_direct_tablet/part_updatevchunkstate.cpp).
Only transaction completion advances the dirty map's persisted generation.
`CheckEraseAbility` records which generation must be durable before an
overlapping PB record can be erased. This preserves the information needed
to repair a lagging DDisk after restart.

[TDDiskDataCopier](../ddisk_data_copier.cpp) repairs missing or stale ranges
selected by `GetFreshRange`. It takes the volume copy budget, establishes a
range-sync barrier, and waits for conflicting flushes. It then obtains normal
dirty-map read hints and reads the current data, potentially combining PB and
DDisk sources, before `WriteBlocksToDDisk` writes the destination.

Copies are currently capped at 1 MiB; progress notifications occur every
8 MiB. Retryable errors use backoff; non-retryable errors complete the copier
with an error. Successful `EndRangeSync` updates readable/repair state.
`TVChunk` persists progress and configuration changes. This algorithm uses
partition memory and ordinary read/write operations; do not describe it as
one peer-to-peer DDisk wire sync.

A vChunk stop asks its copiers to stop and waits for them. A copier reports
the stop when it starts its next range, but the vChunk releases the copier
at once, and a released copier takes no further step. So the stop of a
vChunk does not complete while one of its copiers is running: copying a
range, or waiting for conflicting flushes.

## Host growth and recovery of allocation intent

Host health and vChunk configuration are separate: temporary unavailability
does not itself remove a host's DDisk role. Promotion, demotion and evacuation
update host roles; new/fresh destinations need repair before they
can serve their full range.

[part_add_host_to_dbg.cpp](../../partition_direct_tablet/part_add_host_to_dbg.cpp)
serializes add-host work with one tablet-wide in-flight slot and checks the
persisted connection count against `MaxHostCount`. It persists an add-host
intent before contacting BSC. The request uses `DefineDirectBlockGroup` with
the desired final DDisk/PB counts and chunks per DDisk. Replaying that target
state is idempotent.

The response is checked for the expected DBG ID, exactly one additional
DDisk/PB position and no duplicate returned endpoint. The updated connection
list and removal of the intent are persisted together before notifying the
fast path. `TDirectBlockGroup::OnAddHostResult` appends connections and starts
sessions for the new position. Other DBGs keep their existing connections.

[part_loadstate.cpp](../../partition_direct_tablet/part_loadstate.cpp) reloads
an outstanding intent after restart; the tablet replays it after the fast
path becomes ready. Keep initial allocation and growth separate when
updating this code: the former still uses legacy allocation queries and the
latter uses the desired-state operation.

## Barrier cleanup and deletion

`TFastPathService` periodically gathers the smallest live PB key across all
vChunks/DBGs. Pending writes participate so their records cannot be erased
before write completion. A vChunk still restoring contributes an LSN-zero
blocking bound. With a nonzero minimum, cleanup sends the LSN immediately
below it; repeated bounds are deduplicated per PB endpoint. The current code
skips a cleanup pass if it finds no minimum or a zero bound.

For partition deletion,
[delete_partition.cpp](../../partition_direct_tablet/delete_partition.cpp)
stops the fast path and starts
[TPartitionCleanupActor](../../partition_direct_tablet/partition_cleanup_actor.cpp).
Cleanup sends `TEvUnregisterPersistentBuffer` for every tablet/DBG registration
in the persisted connections. Endpoints are deduplicated within each DBG,
so two DBGs sharing a PB still produce separate unregister requests. Each
successful response follows the PB's maximum-barrier write, twice the
registration timeout, and durable removal of the barrier. Cleanup treats
an absent registration (`INCORRECT_REQUEST`) as already removed and retries
`BUSY` after 100 ms within its existing 60-second timeout. It waits for all
PB registrations before deleting DDisk tablet chunks and requesting BSC
deallocation. This is an explicit resource lifecycle; stopping an ordinary
worker or completing a user write does not imply deletion of its DBG.

Useful integration cases include `ShouldRestorePartitionAfterRestart`,
`ShouldNotBarrierEraseUnerasedRecords`, `ShouldNotResendSameBarrierToPBuffer`,
`ShouldKeepOtherDBGConnectionsWhenAddingHosts`, and the `ShouldDeletePartition`
family in [partition_direct_ut.cpp](../../partition_direct_tablet/partition_direct_ut.cpp).
