# Removing storage groups from a database

As a [database](../../concepts/glossary.md#database) evolves, it may end up with more [storage groups](../../concepts/glossary.md#storage-group) than it needs: for example, after data has been deleted, or after the database was temporarily expanded. Each storage group occupies [slots](../../concepts/glossary.md#slot) on [PDisks](../../concepts/glossary.md#pdisk), so unused groups keep cluster resources that could be given to other databases.

Removing storage groups lets you return some of the groups of a database back to the cluster. The data stored in the removed groups is moved to the remaining groups of the same [storage pool](../../concepts/glossary.md#storage-pool), after which the removed groups are deleted and their [VDisks](../../concepts/glossary.md#vdisk) and PDisk slots are freed.

{% note info %}

This procedure differs from [{#T}](virtual_storage_groups_decommit.md). Decommissioning with virtual groups replaces a physical group with a virtual one, which keeps serving the original group ID. Removing storage groups, as described in this article, makes the tablets of the database stop using the removed groups completely, so no virtual groups are created.

{% endnote %}

## How it works

Storage groups are allocated to a database in *storage units*: one storage unit of a given kind corresponds to one storage group in the database's storage pool of that kind (for example, `/Root/db1:ssd` for the `ssd` kind). To remove storage groups, you decrease the number of storage units of the database with the `admin database storage-units remove` command in the {{ ydb-short-name }} CLI. The cluster then carries out the following steps in the background.

1. **Changing the required number of groups.** [Console](../../concepts/glossary.md#console) saves the new required number of storage units and replies to the request right away. The database switches to the `REMOVING_STORAGE_UNITS` state.
1. **Selecting groups to remove.** Console asks [Hive](../../concepts/glossary.md#hive) to shrink the storage pool to the new size. Hive selects the groups that currently store the least amount of data and marks them as inactive. New data is no longer placed into inactive groups. If the database has its own Hive, the root Hive forwards the request to it, and both of them take part in the process.
1. **Moving tablet channels.** Every [tablet](../../concepts/glossary.md#tablet) [channel](../../concepts/glossary.md#channel) that currently writes to an inactive group is reassigned to one of the remaining groups of the pool. From this moment on, tablets write new data only to the remaining groups. Reassigning a channel restarts the tablet, which usually takes fractions of a second.
1. **Moving the data.** Old data written before the channels were reassigned is still stored in the inactive groups. Hive asks every tablet that has such data to rewrite it: the tablet [compacts](../../concepts/glossary.md#compaction) all its data into the new groups and deletes the old copies. Tablets are processed one at a time. After a tablet finishes, Hive restarts it, and the tablet stops referencing the inactive groups.
1. **Deleting the groups.** When no tablet references the inactive groups, Hive reports this to Console. Console deletes the groups in the [distributed storage](../../concepts/glossary.md#distributed-storage), which frees their VDisks and PDisk slots. The number of allocated storage units decreases, and the database returns to the `RUNNING` state.

{% note info %}

The database stays fully available during the whole process: users can read and write data as usual. However, moving the data creates additional load on the database and on the storage system: tablets compact and rewrite all their data stored in the removed groups.

{% endnote %}

The duration of the process depends mostly on the amount of data stored in the removed groups and on the number of tablets that have data in them: it can range from seconds for an empty database to hours for large ones.

## Limitations

* At least one storage unit of each kind must remain in the database. A request that removes all storage units of a kind is rejected.
* Storage units can only be removed from dedicated databases. Shared and serverless databases don't support this operation.
* You can't choose which groups are removed: Hive selects them automatically, preferring the groups with the least amount of data.
* The remaining groups of the pool must have enough free space and throughput to accommodate the data moved from the removed groups.

## Removing storage units

Use a [{{ ydb-short-name }} CLI profile](../../reference/ydb-cli/profile/index.md) with cluster administrator credentials. The examples use a profile named `prod-root` and specify the target database by its absolute path, `/Root/db1`. If your profile already connects to the target database, you can omit `--database-path`.

### Check the current allocation

Check the database state and the number of requested and allocated storage units for the pool you want to shrink.

```bash
{{ ydb-cli }} -p prod-root admin database status --database-path /Root/db1 --format json
```

For example, suppose the database is `RUNNING` and both `required_resources.storage_units` and `allocated_resources.storage_units` show eight groups of kind `ssd`. Before removing three groups, check that the five remaining groups can serve the workload and hold the data.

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

If removal stalls, check the issues reported by `admin database status`.

### Change or cancel a removal in progress

To keep one of the three groups scheduled for removal, add one storage unit back with `storage-units add`. To cancel the entire reduction from eight to five, add back all three in a single command.

```bash
{{ ydb-cli }} -p prod-root admin database storage-units add --database-path /Root/db1 ssd:3
```

Groups that are still present can become active again. Data that has already moved stays in its new groups. To extend the removal instead, run `storage-units remove` with the additional number of groups to remove.

### Use the commands in scripts

For both `storage-units remove` and `storage-units add`, place `--assume-yes` before `admin` to skip interactive confirmation. To guard against concurrent changes, pass the `generation` from the status check as `--expected-generation N`. The CLI generates an idempotency key and reuses it on network retries. If a script needs to retry the same change after restarting, supply an explicit `--idempotency-key KEY` on the first attempt and reuse it with the original generation on each retry.
