# Removing storage groups

As a [database](../../concepts/glossary.md#database) evolves, it may end up with more [storage groups](../../concepts/glossary.md#storage-group) than it needs: for example, after data has been deleted, or after the database was temporarily expanded. Each storage group occupies [slots](../../concepts/glossary.md#slot) on [PDisks](../../concepts/glossary.md#pdisk), so unused groups keep cluster resources that could be given to other databases.

Removing storage groups lets you return some of the groups of a database back to the cluster. The data stored in the removed groups is moved to the remaining groups of the same [storage pool](../../concepts/glossary.md#storage-pool), after which the removed groups are deleted and their [VDisks](../../concepts/glossary.md#vdisk) and PDisk slots are freed.

{% note info %}

This procedure differs from [{#T}](virtual_storage_groups_decommit.md). Decommissioning with virtual groups replaces a physical group with a virtual one, which keeps serving the original group ID. Removing storage groups, as described in this article, makes the tablets of the database stop using the removed groups completely, so no virtual groups are created.

{% endnote %}

## How it works

Storage groups are allocated to a database in *storage units*: one storage unit of a given kind corresponds to one storage group in the database's storage pool of that kind (for example, `/Root/db1:ssd` for the `ssd` kind). To remove storage groups, you decrease the number of storage units of the database with the `admin database storage-units remove` command in the {{ ydb-short-name }} CLI. The cluster then carries out the following steps in the background.

1. **Changing the required number of groups.** [Console](../../concepts/glossary.md#console) saves the new required number of storage units and replies to the request right away. The database switches to the `REMOVING_STORAGE_UNITS` state.
1. **Selecting groups to remove.** Console asks [Hive](../../concepts/glossary.md#hive) to shrink the storage pool to the new size. Hive automatically selects the groups to remove and marks them as inactive. New data is no longer placed into inactive groups. If the database has its own Hive, the root Hive forwards the request to it, and both of them take part in the process.
1. **Moving tablet channels.** Every [tablet](../../concepts/glossary.md#tablet) [channel](../../concepts/glossary.md#channel) that currently writes to an inactive group is reassigned to one of the remaining groups of the pool. From this moment on, tablets write new data only to the remaining groups. Reassigning a channel restarts the tablet, which usually takes fractions of a second.
1. **Moving the data.** Old data written before the channels were reassigned is still stored in the inactive groups. Hive asks every tablet that has such data to rewrite it: the tablet [compacts](../../concepts/glossary.md#compaction) all its data into the new groups and deletes the old copies. Tablets are processed one at a time. After a tablet finishes, Hive restarts it, and the tablet stops referencing the inactive groups.
1. **Deleting the groups.** When no tablet references the inactive groups, Hive reports this to Console. Console deletes the groups in the [distributed storage](../../concepts/glossary.md#distributed-storage), which frees their VDisks and PDisk slots. The number of allocated storage units decreases, and the database returns to the `RUNNING` state.

{% note info %}

The database remains available for reads and writes during removal. Affected tablets restart when their channels are reassigned and after they finish moving data. Requests to a restarting tablet may be briefly delayed. Compacting and rewriting data from the groups being removed also increases load on the database and storage system.

{% endnote %}

The duration of the process depends mostly on the amount of data stored in the removed groups and on the number of tablets that have data in them: it can range from seconds for an empty database to hours for large ones.

## Limitations

* At least one storage unit of each kind must remain in the database. A request that removes all storage units of a kind is rejected.
* Storage units can only be removed from dedicated databases. Serverless databases don't support this operation.
* You specify how many groups to remove. The system selects the groups automatically.
* The remaining groups of the pool must have enough free space and throughput to accommodate the data moved from the removed groups.

## Removing storage units

Use a [{{ ydb-short-name }} CLI profile](../../reference/ydb-cli/profile/index.md) with cluster administrator credentials. The examples use a profile named `prod-root` and specify the target database by its absolute path, `/Root/db1`. If your profile already connects to the target database, you can omit `--database-path`.

### Check the current allocation

Check the database state and the number of requested and allocated storage units for the pool you want to shrink.

```bash
{{ ydb-cli }} -p prod-root admin database status --database-path /Root/db1 --format json
```

For example, suppose you want to remove three of the database's eight SSD groups, leaving five. The database is `RUNNING`, and both `required_resources.storage_units` and `allocated_resources.storage_units` show eight groups of kind `ssd`.

**Estimate disk usage.** On the database page in {{ ydb-short-name }} UI, open **Info → Storage** and check **VDisk Raw Usage** and **Capacity Alert** for the groups in `/Root/db1:ssd`. For eight equally sized groups with evenly distributed data, reducing the count to five multiplies average usage by `8 / 5`. For example, 40% becomes about 64%. Individual VDisks can fill unevenly. Check the fullest VDisks and leave headroom for compaction and new writes. The [storage capacity planning guide](../../devops/concepts/capacity-planning.md#hardware-estimation) uses 85% VDisk Raw Usage for sizing.

**Estimate peak disk load.** In Grafana, open **Distributed Storage Performance Metrics** and select all groups in the target pool. For a representative busy period, compare **Total Cost** with **DiskTimeAvailable** at the same point in time. For example, if the pool used 45% of its available disk time at peak, the same workload on five equally capable groups would use about 72% on average (`45% × 8 / 5`). Check individual groups for peaks that the pool average hides and allow for extra I/O while tablets rewrite data.

### Start the removal

```bash
{{ ydb-cli }} -p prod-root admin database storage-units remove --database-path /Root/db1 ssd:3
```

Confirm the change when prompted. The argument `ssd:3` requests removal of three SSD groups, reducing the requested count from eight to five. To change several pools in one command, pass one space-separated `KIND:COUNT` argument per kind.

The command checks that the requested group count decreased and reports an error if it cannot confirm the change. After a successful return, data movement and physical release of the groups can still be in progress.

### Track the removal

Run the same `admin database status` command periodically. For the example above, check the `state` and the `count` for `unit_kind` equal to `ssd` in each resource list.

| Stage | Database state | Requested groups | Allocated groups |
| --- | --- | --- | --- |
| Before removal | `RUNNING` | 8 | 8 |
| Removal in progress | `REMOVING_STORAGE_UNITS` | 5 | 8 |
| Removal complete | `RUNNING` | 5 | 5 |

To see which tablets still reference groups being removed, see [Shrink Pool in the Hive web-viewer](../../reference/ydb-ui/hive.md#shrink-pool).

If removal stalls, check the issues reported by `admin database status`.

### Change or cancel a removal in progress

Suppose you requested removal of three of the eight SSD groups and removal is still in progress. The requested count is now five. Choose one of the following options.

**Full cancellation.** To restore the original count of eight, add three groups:

```bash
{{ ydb-cli }} -p prod-root admin database storage-units add --database-path /Root/db1 ssd:3
```

**Partial cancellation.** To keep six of the original eight groups, add one group to the requested five:

```bash
{{ ydb-cli }} -p prod-root admin database storage-units add --database-path /Root/db1 ssd:1
```

After running the chosen command, check the result:

```bash
{{ ydb-cli }} -p prod-root admin database status --database-path /Root/db1 --format json
```

In `required_resources.storage_units`, find the entry with `unit_kind` set to `ssd`. Its `count` should be eight for full cancellation or six for partial cancellation. When the change is complete, `allocated_resources.storage_units` will show the same SSD group count.

Groups that are still present can become active again. Data that has already moved stays in its new groups. To extend the removal instead, run `storage-units remove` with the additional number of groups to remove.

### Use the commands in scripts

For both `storage-units remove` and `storage-units add`, place `--assume-yes` before `admin` to skip interactive confirmation. To guard against concurrent changes, pass the `generation` from the status check as `--expected-generation N`.

If the command times out or the connection drops, run `admin database status` before retrying. Check `count` for the affected `unit_kind` in `required_resources.storage_units`. If it already matches your target, skip the retry even if the allocated count is still catching up. Otherwise, use the difference between the requested count and your target to determine how many groups to add or remove.
