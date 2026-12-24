# MLP partition consumer

Topics rules: [`AGENTS.md`](../../../AGENTS.md).

`TStorage` (`mlp_storage.h`) holds one consumer's inflight messages.

The fast zone (`Messages`) and the slow zone (`SlowMessages`) are where message
rows are stored. Every offset in the slow zone is less than every offset in
the fast zone. The zones do not interleave: this is an invariant.
Keep-message-order does not use them. With `KeepMessageOrder`,
each message group is a separate offset list in `TMessageGroups`: messages of
one group are linked by `TMessage::NextMessageGroupIdOffset` in increasing
offset order. The current head is `TSingleMessageGroupIdInfo::FirstOffset`.

## KeepMessageOrder

`KeepMessageOrder` is fixed when the consumer is created. Do not change it
later: `ALTER CONSUMER` rejects `keep_messages_order`, and
`UpdateStorageConfig` aborts if the stored value and the new config differ.

Applies to messages that have a message group. Inside one group:

* A message is given out by setting it to `Locked`, one at a time, in
  strictly increasing offset order. Only the current head can be returned.
  Later messages wait.
* Every message except the head is `Unprocessed` or `Delayed`.
* The head may also be `Locked` or `DLQ` (waiting to be moved to the
  dead-letter queue). `Locked` is the in-processing status; there is no
  separate processing status.
* A committed message is removed from the group immediately. The next offset
  becomes the head; if it was the last message, the group goes away. The row
  may still sit in the fast or slow zone as `Committed` until compaction — it
  is no longer in the group list.
* A `Delayed` message holds every message after it in the same group. Do not
  skip it and do not give those later messages out while it stays `Delayed`.
  The same holds while the head is `Locked` or `DLQ`: the group is not
  readable (`TLockedGroup::IsAccessible`).

When `KeepMessageOrder` is true, do not read or commit a message in the middle
of its group. Only the current head may be given out for reading, and only
the current head may be committed. A later message in the same group stays
unreadable and uncommittable until every message before it has left the group.

When `KeepMessageOrder` is false, messages of one group may be set to
`Locked` in any order. Several of them may be `Locked` at the same time. The
head-only rules above do not apply.

## Split and merge

If this partition was created by a split or a merge and `KeepMessageOrder` is
true, the parents finish every message of a group before this partition may
set one to `Locked`. Do not `Lock` that group here until all parents have
finished it. A split has one parent, a merge has two.

Parents publish this as `TExternalLockedMessageGroupsId`. While a parent
still holds the group, `TLockedGroup::LockedParent` is set and the group is
not readable. That flag is not the message status `Locked`.

## Lock

A message stays `Locked` for a limited time. When that time expires and the
message has not been committed, it returns to the queue and can be set to
`Locked` again.

How many times a message may be given out is configured
(`MaxProcessingAttempts`). When that count is exceeded, the dead-letter
policy decides: `DEAD_LETTER_POLICY_MOVE` moves the message to the DLQ,
`DEAD_LETTER_POLICY_DELETE` deletes it. With the policy off, the message
only returns to the queue.

## Fairness across groups

When `TStorage` holds several message groups, set messages to `Locked` from
different groups. Do not pick the group whose head has the smallest offset,
and do not keep setting messages of one group to `Locked` while other groups
still have a message to give.

The group order is `UnlockedMessageGroupsIdViewOrder`. After a group is
served, `RotateGroupsOrder` moves it to the back, so the next message set to
`Locked` comes from another group. Inside one group the order is unchanged:
with `KeepMessageOrder`, still only the head, by increasing offset. Fairness
only chooses which group goes next.

## Retention

`Compact` deletes messages past retention.

* Delete from the slow zone first. Touch the fast zone only when the slow
  zone has no messages left.
* In the fast zone, walk from the first message toward the last. Stop at the
  first message that retention must keep. Leave every message after it,
  including ones that are already past retention. The fast zone is a
  contiguous offset range, and `WriteTimestamp` is not monotonic, so a later
  message can expire before an earlier one. Do not open a hole to delete it.
* A message can leave `TStorage` and be sent to enrichment
  (`CreateMessageEnricher`) before the API response is built. Retention can
  delete it in that window, and then the API response omits it. This race is
  an implementation characteristic, not a bug. Do not "fix" it.

## Persisted state

Snapshot (`TMLPStorageSnapshot`) and WAL (`TMLPStorageWAL`) stay backward
compatible in both directions. New code deserializes state written by the
previous version. Without an explicit switch, serialization keeps writing a
form the previous version can read.

A change that breaks that compatibility ships only behind a feature flag.
Until the flag is on, read and write the old format.
