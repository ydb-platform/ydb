# Managing replication

The action depends on whether you want to pause change application, make the replicas writable, or delete the replication instance. Before changing the state, [check the replication status and lag](../../recipes/async-replication/migration.md#replication-lag).

## Pausing and resuming replication {#pause-and-resume}

To pause change application, set the replication state to `PAUSED`. The source continues to accumulate changes in its changefeeds, and connected replicas remain read-only. To resume replication, set the state to `STANDBY`. If change retention is limited, account for the age of pending records, the length of the pause, and the time needed to process them after resuming. See the [ALTER ASYNC REPLICATION examples](../../yql/reference/syntax/alter-async-replication.md#examples) for the commands. After resuming, check the status and verify that the lag is decreasing.

## Asynchronous Replication Completion {#done}

After replication is completed, replicas become available both for reading and writing. Before completion, stop writes to the source and verify that the remaining changes have been applied, as described in [Verifying readiness for cutover](../../recipes/async-replication/migration.md#readiness).

{% note info %}

You cannot resume completed asynchronous replication.

{% endnote %}

{% note warning %}

{{ ydb-short-name }} currently supports only **forced** completion of asynchronous replication, when no additional checks are performed for data consistency, replication lag, etc.

{% endnote %}

To complete asynchronous replication, use the [ALTER ASYNC REPLICATION](../../yql/reference/syntax/alter-async-replication.md) YQL expression. After running the command, wait for the `done` field to replace `running` in the replication description and verify writes using the application account. See the [application cutover step](../../recipes/async-replication/migration.md#cutover) for the checks.

## Dropping an Asynchronous Replication Instance {#drop}

When you drop an asynchronous replication instance:

* By default, the operation removes the changefeeds created for replication on the source tables. Once the changefeeds are removed, you can add and delete columns in the source tables again.
* If you specify `FORCE`, the operation skips source cleanup. Manually remove any remaining changefeeds.
* Optionally, all replicas are deleted.
* Asynchronous replication instance is deleted.

{% note warning %}

If asynchronous replication is dropped without prior [completion](#done) and replica objects are not deleted, they will remain available only for reading. Do not use dropping as a substitute for completing replication. `DROP ASYNC REPLICATION ... CASCADE` also deletes the replica objects.

{% endnote %}

{% note warning %}

Before running `DROP ASYNC REPLICATION` with `FORCE`, [describe the replication instance](../../reference/ydb-cli/commands/scheme-describe.md) in the target database. For example, run the following command for an instance named `my_replication`.

```bash
{{ ydb-cli }} scheme describe my_replication
```

In the `Items` section, record the source object path from the `Source` column and the changefeed name from the `Changefeed` column for each changefeed. Use these values to remove the changefeeds manually when the source becomes available again. As long as a changefeed exists, restrictions on schema changes still apply to its source table.

{% endnote %}

To drop an asynchronous replication instance, use the [DROP ASYNC REPLICATION](../../yql/reference/syntax/drop-async-replication.md) YQL expression.
