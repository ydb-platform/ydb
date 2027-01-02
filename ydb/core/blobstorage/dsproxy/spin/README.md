# VDisk recovery epochs during a DSProxy request

[recovery_epoch.pml](recovery_epoch.pml) asks whether DSProxy can return OK
using a disk that lost the write and recovered without learning about it.

Consider a normal mirror-3-dc Put to A, B and C in different realms.
A writes its copy and replies. A wipe leaves the group generation unchanged,
so the request continues. A recovers using B's baseline while B's write is
still delayed. C's realm supplies no baseline. If the proxy just counts
three successes after B and C reply, A can be back in service with no
record of the blob. This is the race in
[TestPutToReconnectedDisk](../../ut_blobstorage/recovery_epoch.cpp) when
B is a replacement whose queue was disconnected at the start.

## Running the checks

Use Python 3, SPIN and a C compiler on the verification host. From the
repository root run

```sh
python3 -B ydb/core/blobstorage/dsproxy/spin/check.py
python3 -B ydb/core/blobstorage/dsproxy/spin/check.py --case put --case ignore-unknown
```

The runner prints the temporary results directory. Each case contains the
model, generation and compiler logs, and `search.txt`. For violations,
`trail.txt` replays the events, including the sampled and received epochs
and whether a mismatch overtook a status request. An incomplete search or a missing
expected assertion fails the run. Remove the results directory after review.

## What SPIN checks

Each enabled event runs atomically. Applying a write and forming its reply,
delivering that reply, answering a status request, delivering the status,
wiping a disk, taking individual baselines and finishing recovery can all
interleave. A wipe cannot recall replies that have already left the disk.

* [The donor](../../vdisk/skeleton/blobstorage_syncfullhandler.cpp) changes
  its volatile epoch before taking a lost-data snapshot. The
  [response path](../../vdisk/common/vdisk_response.cpp) stamps the epoch
  after the operation is visible in Hull. The model combines visibility and
  stamping in one step. A donor keeps its database incarnation GUID. A wipe
  changes both identifiers. Small fresh values stand for collision-free IDs.
* [DSProxy](../dsproxy_request.cpp) samples the group before the first send,
  including disks that might only be used later. A successful data reply
  with a different nonzero epoch advances the request-wide mismatch count
  and replaces that disk's sample. A zero sample models a disconnected queue.
  A zero **reply** models a peer without epoch support.
* [Put](../dsproxy_put.cpp) checks after each reply.
  [Block](../dsproxy_quorum_tracker.h) checks once it has a candidate quorum.
  Each stale vote needs a new request sent after the latest mismatch.
  [Queue status batching](../../backpressure/queue_backpressure_client.cpp)
  guarantees a fresh probe. A matching GUID confirms only the mismatch count
  at issue. A changed GUID causes a rewrite. A status reply never advances
  the epoch sample. With one request in flight per disk, `stale[d]` stores
  exactly the comparison `issueCount[d] != NumRecoveryEpochMismatches`.
  Each mismatch sets it on all disks. Only a new send clears it for a disk.
* The independent `known[d]` bit follows writes, wipes and
  [baseline contents](../../vdisk/skeleton/blobstorage_syncfull.cpp).
  For Block it represents the block record. For Put it represents blob
  ingress, which can survive through another donor. A baseline carries no
  blob payload. At OK the model freezes the votes and stops further writes
  and wipes. It lets pending recoveries finish, then asserts that **every
  counted disk knows the operation**. This permits a wipe after a valid
  acknowledgement while still checking the eventual recovery outcome.
  With bounded losses and successful deliveries the request must also
  reach OK. An earlier deadlock leaves `init` in an invalid end state.

## Bounds

One request runs in a fixed generation with one outstanding message per
participating disk. [Recovery](../../vdisk/syncer/blobstorage_syncer_recoverlostdata.cpp)
excludes the wiped domain. The model takes each selected donor's snapshot
once and combines completion of baseline and commit quorums. It omits
incremental sync, so a later repair cannot hide a missed baseline.

| Case | Votes | Recovery and failures |
| --- | --- | --- |
| `put` | One copy in each of three normal mirror-3-dc realms. Disk 1 can be selected late. | One or both other writers supply a baseline. Up to two wipes, including overlapping recoveries and a second wipe of the same disk. |
| `put-status-error` | Same Put | One status may fail without a GUID, invalidating the vote and triggering a rewrite. |
| `block` | Idempotent Block on any two of three included disks in mirror-3-dc `DC_SOLO_INV2`. | Both peers supply baselines. Up to two sequential wipes. The third reply can race with confirmations. |
| `block42` | Six of eight block-4-2 disks. Two commands are delayed beyond OK. All initial epochs are known. | One wipe of disk 0 by symmetry. A six-disk recovery quorum needs at least four of the other five voters even if both delayed disks participate. |

For the [mirror layouts](../../groupinfo/blobstorage_groupinfo_mirror3dc_state.h),
the [quorum check](../../groupinfo/blobstorage_groupinfo_quorum_mirror3dc.cpp)
requires that the missing domains cannot hide an ensured layout. In the
normal case the missing domains already include A. Omitting both B and C
would hide a 1+1+1 layout. Two other disks in A's realm plus all three in
B's suffice, so B alone can be the intersection. In the single included
realm both the write and ensured layouts require two copies.

## Controls and limits

`reach-rewrite` must exhibit OK after the proxy resends a write to a new
incarnation that recovered without the operation. The following cases
must instead violate `known[d]`.

| Case | Change |
| --- | --- |
| `no-fence`, `block-no-fence`, `block42-no-fence` | Keep the donor epoch across a recovery snapshot. |
| `early-stamp` | Use the epoch at write issue, before the write is visible. |
| `late-sample` | Resample a replacement when its write is sent. |
| `ignore-unknown` | Ignore the first nonzero epoch from disk 1 when its initial sample was zero. |
| `ignore-guid` | Allow a different incarnation to confirm an old vote. |
| `receipt-time` | Credit status at delivery, even if a later mismatch overtook the response. |
| `legacy` | Disk 1 sends no epoch. This demonstrates the limit of epoch checks alone. |

Like the fast-wipe integration tests, the model allows recovery inside
[the proxy cooldown](../../../base/blobstorage.h). It deliberately omits
the [startup delay](../../vdisk/syncer/blobstorage_syncer.cpp) and reply
expiry that protect mixed-version groups. The legacy trace therefore makes
no claim about a deployment with those time limits enforced.

The checks cover the acknowledgement protocol. Payload reconstruction,
phantom detection, concurrent requests on the same disk, group changes,
timeouts, and the separate index-restore read-round restart are outside
the model. The [integration tests](../../ut_blobstorage/recovery_epoch.cpp)
also exercise MultiPut, restoring reads, garbage collection and replication.
