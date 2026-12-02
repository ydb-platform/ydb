# Reverse replication after a standalone topic switchover

A planned switchover from topic A to topic B promotes B after the forward
mirror drains. Rotation then starts B → A using the original topic A as the
destination. A keeps its path ID, retained messages, and application consumers.
The reverse mirror appends from A's existing end offset in each partition.

Standalone topics use the partition mirrorer and a generated important source
consumer. The controller exposes that consumer as
`DescribeReplicationResult::Item.source_changefeed_name` for the topic mapping.
The same field identifies a changefeed for table replication. The topic path
uses the value directly as a consumer name on the source topic. The proposal
covers explicit standalone-topic mappings with row consistency and fixed,
unsplit partitions. Table CDC streams use the existing table switchover flow.

## Forward handoff

Fence client modifications on A and B. Keep internal mirror writes and
replication offset commits enabled. After the fence takes effect, record the
durable end offset of each partition on A. Wait until the forward replication
consumer has committed through those ends and B has applied the messages and
application-consumer offsets. A mirror consumer's commit proves message
delivery through that offset. Application-consumer offset propagation needs
its own check.

Finish forward replication with ordinary `STATE = 'DONE'`. Persist a handoff
record on B containing the stable identities of A and B, the partition IDs,
and the drained end offsets. Bind the record to completion of the detach so a
restart cannot publish a handoff for an active or paused mirror. Keep the
record available after a plain drop of the old replication. B can then accept
client writes. Keep A fenced for reverse attachment. Both directions use
plain `DROP ASYNC REPLICATION` for cleanup during rotation.

## Reverse attachment

On A, use an explicit standalone-topic mapping and
`BOOTSTRAP = 'SWITCHOVER'` to request B → A. Keep the existing administrator
check for SWITCHOVER. Resolve the saved handoff against the source and
destination topic identities, including the cluster and database. A recreated
topic at the same path or an independently populated topic with matching
offsets cannot prove the history required for attachment.

Create a new important mirror consumer on B before checking its retained
ranges. For every partition, require matching topology and
`B.start <= A.end == handoff.end <= B.end`. End offsets are exclusive, so
`A.end` is the next offset to read. Recheck the range when the mirrorer opens
or reopens a read session. If retention or a committed-offset jump would skip
required messages, surface a replication error. The reverse attach path
cannot use the mirrorer's existing gap recovery for this case.

Persist the destination identity and attach intent before activating mirroring.
Claim A with a conditional SchemeShard update against its path ID and schema
version. A live or paused replication still owns its destination. Release
ownership only through a terminal transition, and make attach, detach, and
cleanup compare the expected owner before changing the topic. After restart,
an attach by the same owner is idempotent. Cleanup from an earlier owner
cannot detach a newer mirror. A reverse destination is a pre-existing topic,
so replication cleanup must preserve it, including on a cascade request.

```text
handoff = describeCompletedHandoff(B)
verifyTopicPairAndPartitions(handoff, A, B)
reverseConsumer = ensureImportantConsumer(B, reverseReplication)

for partition in handoff.partitions:
    next = durableEnd(A, partition)
    retained = retainedRange(B, partition)
    require next == handoff.end[partition]
    require retained.start <= next <= retained.end

persistAttachIntent(reverseReplication, A.id, reverseConsumer, handoff.id)
claimDestination(A.id, A.schemaVersion, reverseReplication)
startMirroring(B, A, reverseConsumer)

onReadSessionStart(partition):
    next = durableEnd(A, partition)
    require next is within the source's retained range or at its end
    resumeAt(next)
```

By binding ownership and the checkpoint to stable topic identities, the same
procedure supports a subsequent rotation in the opposite direction. Copy
application-consumer offsets by name without rewinding a destination
consumer. Bound applied consumer offsets by the durable destination end.
Keep the temporary mirror consumer separate from application consumers,
including across a second rotation.

The current entry points for the change are
[`dst_creator.cpp`](dst_creator.cpp) for destination admission,
[`dst_alterer.cpp`](dst_alterer.cpp) for attach and detach, and
[`mirrorer.cpp`](../../../persqueue/pqtablet/partition/mirrorer/mirrorer.cpp)
for resuming the read at the durable destination end.
