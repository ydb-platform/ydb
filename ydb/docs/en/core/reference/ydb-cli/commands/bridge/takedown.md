# admin cluster bridge takedown

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

Use the `admin cluster bridge takedown` command to perform [planned disable](../../../../concepts/bridge.md#takedown) of a pile. If you are disabling the current `PRIMARY`, you must specify the new `PRIMARY`.

{% include [danger-warning](../_includes/danger-warning.md) %}

General command syntax:

```bash
{{ ydb-cli }} [global options...] admin cluster bridge takedown [options...]
```

* `global options` — global parameters.
* `options` — [subcommand parameters](#options).

View command help:

```bash
{{ ydb-cli }} admin cluster bridge takedown --help
```

## Subcommand parameters {#options}

#|
|| Name | Description ||
|| `--pile <pile>` | Name of the pile to take out of the cluster. ||
|| `--new-primary <pile>` | Name of the pile that should become the new `PRIMARY` if the current `PRIMARY` is being disabled. ||
|#

## Requirements {#requirements}

- If you are disabling the current `PRIMARY`, you must specify `--new-primary` and choose a pile in the `SYNCHRONIZED` state.

### Check ordinary storage after a rejoin {#ordinary-storage}

This applies to ordinary `mirror-3-dc` groups that span piles in clusters with [mixed storage modes](../../../../concepts/bridge.md#storage-pools). A rejoined pile can reach `SYNCHRONIZED` before ordinary VDisks have caught up with writes acknowledged during the outage. VDisks that stayed running can continue to report `READY` and `Replicated = true` after reconnecting.

1. Identify the ordinary pools by name in [`.sys/ds_storage_pools`](../../../../devops/observability/system-views.md#ds_storage_pools). Use both `BoxId` and `StoragePoolId` to find their `mirror-3-dc` groups in [`.sys/ds_groups`](../../../../devops/observability/system-views.md#ds_groups).
2. Immediately before takedown, query the storage controller from a cluster node for the current group layout and VSlot status:

   ```bash
   ydbd admin bs config invoke --proto 'Command { QueryBaseConfig {} }'
   ```

   In a successful response, use each group's active `VSlotId` entries and match them to the VSlots of the current generation. Map `NodeId` to its pile using the cluster topology. Exclude the target pile and count only slots with `Status = "READY"` and `Ready = true`. Require `ReadOnly = false` for both the slot and its PDisk. Match the PDisk by `NodeId` and `PDiskId`. For a group with `Mirror3dcState = NORMAL` (the default when omitted) and all three `FailRealms` in state `INCLUDED`, a necessary condition for write quorum is that the remaining slots cover all three `FailRealmIdx` values with at least one `FailDomainIdx` each, or two realms with at least two distinct domains each. Defer takedown if the group state, layout, or status is unknown, or if you cannot verify the applicable quorum.
3. Use [`.sys/ds_vslots`](../../../../devops/observability/system-views.md#ds_vslots) to monitor replication. Match `GroupId` and `GroupGeneration` to `GroupId` and `Generation` in `.sys/ds_groups`. The view is refreshed periodically and has no timestamp for the observation. Even the controller's current VSlot status cannot establish that writes from this outage have caught up. If you cannot independently verify that catch-up has finished for the affected groups, defer the takedown.

## Examples {#examples}

Take `SYNCHRONIZED` pile `pile-b` out of the cluster:

```bash
{{ ydb-cli }} admin cluster bridge takedown --pile pile-b
```

Take `PRIMARY` pile `pile-a` out of the cluster and transition `pile-b` from `SYNCHRONIZED` to `PRIMARY`:

```bash
{{ ydb-cli }} admin cluster bridge takedown --pile pile-a --new-primary pile-b
```

### Verifying the result {#verify}

Verify the resulting pile states with the [list](list.md) command:

```bash
{{ ydb-cli }} admin cluster bridge list

pile-a: PRIMARY
pile-b: DISCONNECTED
```

If you disabled the current `PRIMARY` with `--new-primary`, verify that the chosen pile has become `PRIMARY`:

```bash
{{ ydb-cli }} admin cluster bridge list

pile-a: DISCONNECTED
pile-b: PRIMARY
```
