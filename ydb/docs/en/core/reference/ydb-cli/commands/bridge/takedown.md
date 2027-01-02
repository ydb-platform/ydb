# admin cluster bridge takedown

{% include [feature_enterprise.md](../../../../_includes/feature_enterprise.md) %}

Use the `admin cluster bridge takedown` command to perform [planned disable](../../../../concepts/bridge.md#takedown) of a pile. If you are disabling the current `PRIMARY`, you must specify the new `PRIMARY`.

{% include [experimental-command](../_includes/experimental-command.md) %}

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

1. Run `ReadStoragePool` from a cluster node to read the storage pool configuration. Set `BoxId` to `18446744073709551615` to request pools from all boxes.

   ```bash
   ydbd admin bs config invoke --proto 'Command { ReadStoragePool { BoxId: 18446744073709551615 } }'
   ```

   In the successful response, select the `StoragePool` entries with `BridgeMode: false`. The controller returns the stored mode. A pool name is user-defined and stays the same when the mode changes. Use each pool's pair of `BoxId` and `StoragePoolId` values to find its `mirror-3-dc` groups in [`.sys/ds_groups`](../../../../devops/observability/system-views.md#ds_groups).
2. Use [`.sys/ds_vslots`](../../../../devops/observability/system-views.md#ds_vslots) to monitor replication. Match `GroupId` and `GroupGeneration` to `GroupId` and `Generation` in `.sys/ds_groups`. The view is refreshed periodically and has no timestamp for the observation.

   {{ ydb-short-name }} provides no general check for whether writes acknowledged during a specific outage have reached the rejoined VDisks in ordinary groups. Use a cluster-specific operational procedure if it verifies catch-up for the affected groups. If no such procedure is available or the result is inconclusive, defer the takedown.
3. Immediately before takedown, query the storage controller from a cluster node for the current group layout and VSlot status:

   ```bash
   ydbd admin bs config invoke --proto 'Command { QueryBaseConfig {} }'
   ```

   In a successful response, use each group's active `VSlotId` entries and match them to the VSlots of the current generation. Map `NodeId` to its pile using the cluster topology. Exclude the target pile and count only slots with `Status = "READY"` and `Ready = true`. Match each slot to its PDisk by `NodeId` and `PDiskId`. Exclude slots with `ReadOnly: true` on either the slot or the PDisk.

   Group the remaining slots by `FailRealmIdx` and count distinct `FailDomainIdx` values within each realm. In the text output, treat an omitted `FailRealmIdx` or `FailDomainIdx` inside a `VSlot` as zero.

   For a standard `mirror-3-dc` group (three realms, three domains per realm, one VDisk per domain) with `Mirror3dcState = NORMAL` (the default when omitted) and all three `FailRealms` in state `INCLUDED`, the failure model requires all three domains in one realm and at least two in another. The minimum is `3+2+0` in any order. With `2+2+0`, defer the takedown. Also defer it if you cannot determine the group state, layout, or slot status, or verify the applicable quorum.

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
