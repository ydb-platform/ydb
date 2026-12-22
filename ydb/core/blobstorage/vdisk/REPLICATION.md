# VDisk Replication Architecture

This document describes full VDisk replication: the recovery process that fills a
new or incomplete VDisk with the blob parts it must store. It focuses on component
ownership, resource-control boundaries, and the data flow between source VDisks and
the destination VDisk.

Full replication scans the destination's Hull LogoBlob index, finds locally missing blob
parts, reads those parts from peers or a donor, reconstructs them when necessary,
and writes them into the destination's local Hull database.

## Binding model

The same replication operation crosses several ownership scopes. In particular,
an actor running for one VDisk may consume a limiter owned by its node or PDisk.

| Component or resource | Binding | Responsibility |
|---|---|---|
| NodeWarden | Node | Creates PDisks and VDisks, creates the node replication broker, and distributes shared replication quoters to local VDisks. |
| `TReplBroker` | Node, with token queues per local PDisk | Serializes replication sessions on each PDisk, orders them by group health when enabled, and limits aggregate in-flight replication memory on the node. |
| PDisk read/write quoters | One pair per PDisk | Limit aggregate replication reads from and replication writes to that physical disk across all VDisks using it. |
| Node request/response quoters | Node | Limit aggregate replication network traffic across all local VDisks. |
| VDisk Skeleton | VDisk | Owns the destination's Hull and PDisk contexts, starts the replication scheduler, persists recovered huge blobs, and publishes the resulting VDisk state. |
| `TReplCtx` | VDisk replication lifetime | Shares the destination VDisk, Hull, PDisk, group, configuration, monitoring, and write-accounting objects with replication children. |
| `TReplScheduler` | Destination VDisk | Owns the complete replication pass, peer queues, donor order, replication-token lifecycle, quantum progression, retry/relaxation, and completion reporting. |
| `TGroupStatusTracker` | One active replication scheduler | Polls all other VDisks in the group and converts their status into this scheduler's replication-token priority. |
| Backpressure queue clients | Destination scheduler, one client per source and queue class | Maintain connectivity and flow control from a destination VDisk to every peer VDisk and donor it may read. |
| `THullReplJobActor` | One destination VDisk quantum | Batches peer reads or starts a donor proxy, consumes results in plan order, and coordinates writes and phantom checks. |
| `THullReplPlannerActor` | One quantum; Batch pool | Scans a Hull snapshot and constructs the bounded set of missing parts to recover. |
| DSProxy | Group on the destination node | Fetches or reconstructs requested physical parts through the scheduler's peer queues and handles separate phantom checks. |
| `TVDiskProxyActor` | At most one per donor quantum | Batches donor `VGet` requests, prefetches ordered results, and accounts for memory and incoming traffic. |
| VDisk query/read actors | Source VDisk | Serve replication `VGet` requests and apply source-side PDisk-read and node-response limits. |
| `TRecoveryMachine` | One quantum | Generates metadata locally, reconstructs missing parts when possible, prepares recovered records, and identifies unresolved blobs. |
| `TReplSstStreamWriter` | Destination VDisk, one quantum | Builds and commits replicated small-blob SST data to the destination Hull LogoBlob level index. |
| Group topology and quorum checker | Group metadata, read locally | Determine which parts belong on the destination and, optionally, how urgent its recovery is under the group's failure model. |

`PDisk` binding in this table means a physical-disk resource boundary, not that
the replication scheduler runs inside the PDisk actor. A node can host several
PDisks, each PDisk can host several VDisks, and every VDisk belongs to one group.

## Component and data flow

```mermaid
flowchart LR
    subgraph SourceNode[Source node]
        SQ[Backpressure queue]
        SVD[Source VDisk query path]
        SPDQ[Source PDisk read quoter]
        SPD[Source PDisk]
        SRQ[Node response quoter]
        SQ --> SVD --> SPDQ --> SPD
        SVD --> SRQ
    end

    subgraph DestinationNode[Destination node]
        SK[VDisk Skeleton]
        RS[TReplScheduler]
        GST[TGroupStatusTracker]
        RB[TReplBroker]
        JOB[THullReplJobActor]
        PLAN[THullReplPlannerActor]
        DS[DSProxy]
        PQ[Peer queue clients]
        VP[TVDiskProxyActor]
        DQ[Donor queue client]
        RM[TRecoveryMachine]
        W[TReplSstStreamWriter / huge-blob path]
        DPWQ[Destination PDisk write quoter]
        DPD[Destination PDisk]

        SK --> RS
        RS <--> GST
        RS <--> RB
        RS --> JOB
        JOB <--> PLAN
        JOB <-->|Peer parts| DS
        DS <--> PQ
        JOB <-->|Donor parts| VP
        VP <--> DQ
        JOB <--> RB
        JOB --> RM --> W --> DPWQ --> DPD
        W --> SK
        VP <--> RB
    end

    PQ --> SQ
    DQ --> SQ
    SRQ --> PQ
    SRQ --> DQ
    GST -. VStatus polls .-> SVD
```

The diagram shows one representative source. A quantum uses either group peers
through DSProxy or a single donor through `TVDiskProxyActor`. After a donor scan,
the scheduler passes unresolved blobs to the next donor or to group peers.

## Lifecycle of a replication pass

### 1. Creation and commencement

After VDisk recovery has produced the Hull and PDisk contexts, Skeleton creates a
`TReplCtx` and a long-lived `TReplScheduler`. The context is specific to that VDisk;
it contains the current group information and references to local storage state,
but it does not own node-wide quotas.

The scheduler creates backpressure queue clients for all group peers. It also
creates two queue clients for every configured donor: an asynchronous replication
read queue and a fast online-read queue. A donor is an older VDisk slot retained in
read-only donor mode to accelerate copying into its replacement. Donors are tried
before ordinary group peers and are dropped through NodeWarden after they have been
successfully exhausted.

Replication may start immediately or remain in the relaxation state until
`EvCommenceRepl`, depending on VDisk startup configuration and front-end state.

### 2. Planning a quantum

The scheduler creates one `THullReplJobActor`. The job starts a
`THullReplPlannerActor` in the Batch pool. The planner repeatedly takes consistent
Hull snapshots and scans the LogoBlob index from the saved key.

For every kept blob it compares ingress information with
`PartsWeMustHaveLocally()`. Missing local parts become recovery tasks. Garbage that
is no longer kept by barriers is skipped. Planning is bounded both by the recovery
machine's task capacity and `ReplMaxQuantumBytes`; `ReplPlanQuantum` also limits how
long one planner activation scans before it yields and takes another snapshot.

Planning happens before the replication token is acquired. This prevents scarce
PDisk admission from being held while the Batch-pool scan prepares work.

### 3. Admission on the destination PDisk

Once a non-empty plan is ready, the job sends `TEvReplStarted` and waits for
`TEvReplResume`. The scheduler asks the node-local `TReplBroker` for a token keyed
by the destination `PDiskId`.

The broker grants at most one token per local PDisk. This token is a concurrency
control, not a bytes-per-second quota. The scheduler also waits until a donor queue
is connected or enough group-peer queues are connected; after a timeout it allows
the job to attempt progress and handle individual request failures.

If replication-token priority is disabled, requests use the default priority and
the broker preserves FIFO order. If it is enabled, the scheduler first waits for a
group-status result as described in [Replication-token priority](#replication-token-priority).

### 4. Reading peers or a donor

After `TEvReplResume`, a job reading from peers batches physical part IDs by tablet,
keeping all requested parts of a blob together. Each `TEvGet` pins the planned group
generation and identifies the destination VDisk. DSProxy excludes that VDisk from
source reads and sends `VGet` requests through the scheduler's dedicated
`AsyncRead` queues.
`TReplicationGetStrategy` fetches exact copies or reconstructs the requested parts
from other available parts. DSProxy returns stored part bytes without decrypting
them. The job consumes batches in plan order even when replies arrive out of order.

For donor reads, the job starts one `TVDiskProxyActor` to fetch exact parts through
the donor's asynchronous queue. The proxy delivers results in request order. The
job assembles each blob even when its parts span multiple replies. On either path,
`TRecoveryMachine` generates zero-sized metadata parts locally. A metadata-only
plan requires no peer reads or donor proxy.

Both paths use the request quoter's packet size to bound batches and reserve
memory in `TReplBroker` before sending reads. The broker allows one oversized
request when no other memory tokens are outstanding. The peer job reserves space
for all potential source parts and adjusts the reservation to the returned payload
size. The donor proxy reserves the expected part sizes and adjusts the reservation
to the serialized `VGetResult` size.

On the source VDisk, the PDisk replication-read quoter limits physical chunk reads
and the node replication-response quoter delays the completed `VGetResult` before
sending it. On the destination node, peer queue clients charge arriving replies
to the replication-request quoter, including late replies to accelerated reads.
The job waits for throttling outside the GET deadline and releases the memory
token before handing the batch to recovery. Bounded prefetch limits buffered
results while the writer is blocked. The donor proxy applies the same request
quoter and releases each token after processing the corresponding reply in order.

### 5. Recovery and destination writes

`TRecoveryMachine` prepares records from available parts, including partial
successes, and tracks any parts still missing. A failed read cannot establish
that a blob is a phantom. For unresolved phantom candidates in a peer pass, the
job sends separate `PhantomCheck` requests to DSProxy using full blob IDs and the
planned group generation. Only a confirmed `NODATA` lets the job report a phantom
to Skeleton. The job waits for Skeleton to commit the result before finishing.

Recovered small blobs are accumulated by `TReplSstStreamWriter`, written as Hull
SST chunks, and committed through the destination LogoBlob level-index actor.
Recovered huge blobs are sent through Skeleton's huge-blob path. Both physical
write paths use the destination PDisk's replication-write quoter before issuing
the write.

The read and write limits therefore apply at different physical locations:

- a peer read consumes the source PDisk's read quota;
- the recovered record consumes the destination PDisk's write quota;
- node network and memory limits are shared by all replication running on that
  node.

### 6. Quantum completion and final state

The job returns `TEvReplFinished` with its next scan key, statistics, EOF state,
and any records that could not be recovered. The scheduler either starts another
quantum while retaining the token or cooperatively releases the token if a more
urgent request is waiting.

At the end of a full scan, unresolved blobs are retried in later passes after
`ReplTimeInterval`. A completely successful pass reports `EReplDone::Finished` to
Skeleton. Skeleton combines replication completion with durability and scrub state
before publishing the VDisk as `READY`; otherwise it remains `REPLICATING`.

The scheduler is long-lived even after successful replication so it can continue
to serve monitoring and lifecycle events. Group-generation changes are forwarded
to peer queues and the group-status tracker. Shutdown poisons child actors and
returns any requested or held broker token.

## Replication-token priority

`EnableReplTokenPriority` changes only contention for the per-PDisk replication
token. It does not alter byte-rate quotas, the erasure algorithm, or which blobs a
VDisk must recover.

While a scheduler is actively replicating, its `TGroupStatusTracker` sends
`TEvVStatus` to every other VDisk in the group. A peer counts as healthy only when
the response is `OK`, the VDisk has joined the group, and it reports both replication
and durability replication complete. For compatibility, a missing
`DurabilityReplicated` field from an older peer retains the legacy healthy status;
an explicitly false value makes the peer unhealthy. The destination itself,
nonresponding peers, and unhealthy peers are treated as failed for this calculation.

The group quorum checker returns the number of additional worst-placed fail-domain
failures required to violate the active failure model. This number is the token
priority: a smaller value means greater urgency. The calculation accounts for the
erasure scheme and failure-domain/failure-realm layout, not only the raw number of
failed VDisks. Mirror-3-dc additionally uses the generation-specific group state,
realm roles, and active layout, so an excluded realm is not evaluated as though the
group were still in its normal three-realm policy.

Priority ordering is strict and has no aging or bounded-wait guarantee. Priority 0
means that the group is already outside its failure model and it continues to take
precedence over groups that are one additional failure away from violation whenever
their requests are queued together. A full pass that leaves unresolved blobs still
releases its token and waits for `ReplTimeInterval` before retrying. This pause may
let less urgent work run, but it is not a fairness guarantee: continuous
higher-priority replication can indefinitely delay lower-priority replication.
Balancing uses the default, lowest token priority and can likewise wait indefinitely
under continuous prioritized replication demand.

The tracker waits up to three seconds for a poll and starts the next poll five
seconds after completing the current one. It sends only changed priorities to its
scheduler. The broker stores an arbitrary number of priority levels and uses FIFO
within each level. If a higher-priority request appears, a holder that declared
yield support receives `TEvYieldReplToken`; active replication yields after its
current quantum, while a scheduler waiting for peer queues can yield immediately.
`TEvYieldReplToken` is a one-way request from the broker. At a safe boundary the holder
releases the token, then registers a fresh request with its latest priority. If the
holder's priority becomes more urgent while a yield is pending, the waiter selected by
the earlier decision may receive the token before the fresh request is registered. A
yield-capable replication waiter is then preempted at its next quantum boundary; a
holder without cooperative yield keeps the token until its normal release. This
temporary priority inversion has no strict latency bound, but it does not duplicate or
leak the token: every request still has one terminal release, and current priorities
apply again after re-registration.

The scheduler subscribes to runtime feature-flag notifications. Disabling
`EnableReplTokenPriority` stops the active tracker, resets an outstanding request to
the default priority, disables its yield capability, and cancels a pending advisory
yield. Enabling it starts tracking for the active pass and updates an outstanding
request before the first current health score arrives.

A priority result is tagged with the BlobStorage group generation for which it was
calculated. On a generation change the scheduler invalidates its cached score and
downgrades any registered broker request to the default priority until the first poll
of the new generation completes. Results from older generations are ignored. The
tracker emits the first result of every generation even when its numeric value equals
the previous generation's score.

The tracker is bound to a destination scheduler, not shared by the group. If two
VDisks of the same group replicate concurrently, both poll the group and compute
their priorities independently, potentially on different nodes. The broker is
also node-local, so priority orders only token contenders sharing a PDisk on that
node; it does not form a cluster-wide replication queue.

Enabling the feature also changes replication-start latency and control traffic.
The first token request waits for the first group-status result; when a peer does
not respond, this can add the full three-second poll timeout. Every active tracker
then performs its own group-wide poll, so concurrent replication of multiple VDisks
from one group duplicates these requests. Poll traffic scales with the number of
active destination schedulers and the group width. Rollout should therefore monitor
token priority, token preemptions, token waiting/holding state, replication start
latency, and VStatus traffic, especially in clusters with unavailable peers.
`ReplIsWaitingForToken` distinguishes an actual registered broker request from the
earlier planning phase, while cumulative `ReplTokenGrants` records short handoffs that
may complete between monitoring samples.

## Rate and resource controls

NodeWarden reads `TReplBrokerConfig` and supplies shared quoter objects to every
local VDisk. Runtime configuration updates change the existing quoter objects, so
active replication observes new rates without restarting its VDisk.

| Setting | Enforcement point | Effective scope |
|---|---|---|
| `TotalRequestBytesPerSecond` | Peer queue clients and the donor `TVDiskProxyActor` on the requesting node | Aggregate per node |
| `TotalResponseBytesPerSecond` | Source VDisk query actor before sending a replication response | Aggregate per node |
| `MediaTypeQuota.ReadBytesPerSecond` | Source VDisk/PDisk read boundary | Aggregate per PDisk; configured by media type |
| `MediaTypeQuota.WriteBytesPerSecond` | Destination replication write paths | Aggregate per PDisk; configured by media type |
| `MaxInFlightReadBytes` | Memory tokens in `TReplBroker` | Aggregate per node; fixed when the broker starts |
| Replication token | `TReplBroker` queue selected by destination `PDiskId` | One active holder per PDisk |
| VDisk queue/backpressure settings | Queue client between destination and one source | Per source connection/client |
| `ReplMaxQuantumBytes` and request/prefetch settings | Replication job and donor proxy batching | Per destination VDisk job |

The per-PDisk quoters are separate objects even when two PDisks have the same media
type and configured rate. All local VDisks on one PDisk share that PDisk's objects.
The two node quoters and the broker memory budget are shared across PDisks.

Balancing also consumes some replication quoters and the broker's per-PDisk token,
but it uses the default token priority and does not participate in cooperative
priority yielding. It is a co-consumer of these resources, not part of the full
VDisk replication state machine described above.

## Source map

| Area | Source |
|---|---|
| Scheduler, group-status tracker, pass lifecycle | [`repl/blobstorage_repl.cpp`](repl/blobstorage_repl.cpp) |
| Replication context | [`repl/blobstorage_replctx.h`](repl/blobstorage_replctx.h) |
| Broker token and memory protocol | [`repl/blobstorage_replbroker.h`](repl/blobstorage_replbroker.h) |
| Broker implementation | [`repl/blobstorage_replbroker.cpp`](repl/blobstorage_replbroker.cpp) |
| Quantum planner, peer batches, donor processing, phantom checks, and writes | [`repl/blobstorage_hullrepljob.cpp`](repl/blobstorage_hullrepljob.cpp) |
| Peer source selection and reconstruction | [`../dsproxy/dsproxy_strategy_get_replication.h`](../dsproxy/dsproxy_strategy_get_replication.h) |
| Peer queue routing | [`../dsproxy/dsproxy_request.cpp`](../dsproxy/dsproxy_request.cpp) |
| Local recovery and record preparation | [`repl/blobstorage_replrecoverymachine.h`](repl/blobstorage_replrecoverymachine.h) |
| Small-blob SST writer | [`repl/blobstorage_hullreplwritesst.h`](repl/blobstorage_hullreplwritesst.h) |
| Donor request proxy and memory accounting | [`repl/blobstorage_replproxy.cpp`](repl/blobstorage_replproxy.cpp) |
| Source PDisk-read enforcement | [`query/query_readactor.cpp`](query/query_readactor.cpp) |
| Source network-response enforcement | [`query/query_extr.cpp`](query/query_extr.cpp) |
| Skeleton ownership and completion handling | [`skeleton/blobstorage_skeleton.cpp`](skeleton/blobstorage_skeleton.cpp) |
| VDisk configuration and shared quoter references | [`common/vdisk_config.h`](common/vdisk_config.h), [`common/vdisk_context.h`](common/vdisk_context.h) |
| NodeWarden service and runtime configuration | [`../nodewarden/node_warden_impl.cpp`](../nodewarden/node_warden_impl.cpp) |
| Per-PDisk quoter creation | [`../nodewarden/node_warden_pdisk.cpp`](../nodewarden/node_warden_pdisk.cpp) |
| Quoter propagation into VDisks | [`../nodewarden/node_warden_vdisk.cpp`](../nodewarden/node_warden_vdisk.cpp) |
| Configuration schema | [`../../protos/blobstorage.proto`](../../protos/blobstorage.proto) |
| Group failure-model priority | [`../groupinfo/blobstorage_groupinfo.cpp`](../groupinfo/blobstorage_groupinfo.cpp) |
